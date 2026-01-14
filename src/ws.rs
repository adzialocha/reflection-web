use std::{net::SocketAddr, sync::Arc};

use axum::{
    extract::{
        ConnectInfo, Path, State, WebSocketUpgrade,
        ws::{Message, WebSocket},
    },
    http::StatusCode,
    response::IntoResponse,
};
use futures_util::{SinkExt, StreamExt};
use reflection_doc::document::DocumentId;
use serde::{Deserialize, Serialize};
use tokio::sync::{broadcast, mpsc, oneshot};

use crate::{http::AppState, service::Command};

#[derive(Debug, Deserialize)]
#[serde(tag = "type", content = "data")]
pub enum ClientMessage {
    InsertText { pos: i32, text: String },
    DeleteRange { start: i32, end: i32 },
}

#[derive(Clone, Debug, Serialize)]
#[serde(tag = "type", content = "data")]
pub enum SubscriptionMessage {
    Ready,
    Text { text: String },
    TextInserted { pos: i32, text: String },
    RangeDeleted { start: i32, end: i32 },
}

pub async fn ws_handler(
    ws: WebSocketUpgrade,
    State(state): State<Arc<AppState>>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    Path(document_id): Path<String>,
) -> impl IntoResponse {
    let (from_client_tx, from_client_rx) = mpsc::unbounded_channel::<ClientMessage>();
    let (reply_tx, reply_rx) = oneshot::channel();

    let Ok(document_id) = DocumentId::from_hex(&document_id) else {
        return (StatusCode::BAD_REQUEST, format!("invalid document id")).into_response();
    };

    if let Err(err) = state
        .service_tx
        .send(Command::Subscribe {
            document_id,
            from_client_rx,
            reply: reply_tx,
        })
        .await
    {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("something went wrong: {err}"),
        )
            .into_response();
    }

    let Ok(from_subscription_rx) = reply_rx.await else {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("something went wrong"),
        )
            .into_response();
    };

    ws.on_upgrade(move |socket| handle_socket(socket, addr, from_subscription_rx, from_client_tx))
}

async fn handle_socket(
    socket: WebSocket,
    _client_addr: SocketAddr,
    mut from_subscription_rx: broadcast::Receiver<SubscriptionMessage>,
    from_client_tx: mpsc::UnboundedSender<ClientMessage>,
) {
    let (mut tx, mut rx) = socket.split();

    let mut tx_task = {
        tokio::spawn(async move {
            while let Ok(message) = from_subscription_rx.recv().await {
                let Ok(bytes) = serde_json::to_vec(&message) else {
                    break;
                };

                if tx.send(Message::Binary(bytes.into())).await.is_err() {
                    break;
                }
            }
        })
    };

    let mut rx_task = tokio::spawn(async move {
        while let Some(Ok(message)) = rx.next().await {
            match message {
                Message::Binary(bytes) => match serde_json::from_slice::<ClientMessage>(&bytes) {
                    Ok(message) => {
                        if from_client_tx.send(message).is_err() {
                            break;
                        }
                    }
                    Err(_) => {
                        break;
                    }
                },
                Message::Close(_) => {
                    break;
                }
                _ => continue,
            }
        }
    });

    // If one of the tasks quits, we abort the other as well.
    tokio::select! {
        _ = (&mut tx_task) => {
            rx_task.abort();
        },
        _ = (&mut rx_task) => {
            tx_task.abort();
        }
    }
}
