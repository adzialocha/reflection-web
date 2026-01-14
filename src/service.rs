use std::{collections::HashMap, sync::Arc};

use anyhow::Result;
use glib::types::StaticType;
use reflection_doc::{
    document::{Document, DocumentId},
    identity::PrivateKey,
    service::{ConnectionMode, Service},
};
use tokio::sync::{broadcast, mpsc, oneshot};

use crate::ws::{ClientMessage, SubscriptionMessage};

#[derive(Debug)]
pub enum Command {
    Subscribe {
        document_id: DocumentId,
        #[allow(unused)]
        from_client_rx: mpsc::UnboundedReceiver<ClientMessage>,
        reply: oneshot::Sender<broadcast::Receiver<SubscriptionMessage>>,
    },
}

pub async fn run_reflection_service(mut rx: mpsc::Receiver<Command>) -> Result<()> {
    let private_key = PrivateKey::new();
    let service = Arc::new(Service::new(&private_key, None));

    service.startup().await?;
    service.set_connection_mode(ConnectionMode::Network);

    let mut documents = HashMap::<
        DocumentId,
        (
            Document,
            glib::SignalGroup,
            broadcast::Sender<SubscriptionMessage>,
        ),
    >::new();

    while let Some(command) = rx.recv().await {
        match command {
            Command::Subscribe {
                document_id,
                mut from_client_rx,
                reply,
            } => {
                let (_document, from_subscription_rx) = match documents.get(&document_id) {
                    Some((document, _, from_subscription_tx)) => {
                        let text = document.text();
                        let rx = from_subscription_tx.subscribe();
                        let _ = from_subscription_tx.send(SubscriptionMessage::Ready);
                        let _ = from_subscription_tx.send(SubscriptionMessage::Text { text });
                        (document.clone(), rx)
                    }
                    None => {
                        let document_handlers =
                            glib::SignalGroup::with_type(Document::static_type());

                        let (from_subscription_tx, from_subscription_rx) =
                            broadcast::channel::<SubscriptionMessage>(1024);

                        {
                            let from_subscription_tx = from_subscription_tx.clone();

                            document_handlers.connect_local(
                                "text-inserted",
                                false,
                                move |values| {
                                    let pos: i32 = values.get(1).unwrap().get().unwrap();
                                    let text: &str = values.get(2).unwrap().get().unwrap();

                                    let _ = from_subscription_tx.send(
                                        SubscriptionMessage::TextInserted {
                                            pos,
                                            text: text.to_string(),
                                        },
                                    );

                                    None
                                },
                            );
                        }

                        {
                            let from_subscription_tx = from_subscription_tx.clone();

                            document_handlers.connect_local(
                                "range-deleted",
                                false,
                                move |values| {
                                    let start: i32 = values.get(1).unwrap().get().unwrap();
                                    let end: i32 = values.get(2).unwrap().get().unwrap();

                                    let _ = from_subscription_tx
                                        .send(SubscriptionMessage::RangeDeleted { start, end });

                                    None
                                },
                            );
                        }

                        let context = glib::MainContext::ref_thread_default();
                        let document =
                            service.join_document_with_main_context(&document_id, &context);
                        document.subscribe().await;

                        document_handlers.set_target(Some(&document));

                        let _ = from_subscription_tx.send(SubscriptionMessage::Ready);

                        documents.insert(
                            document_id,
                            (document.clone(), document_handlers, from_subscription_tx),
                        );

                        (document, from_subscription_rx)
                    }
                };

                tokio::spawn(async move {
                    while let Some(_message) = from_client_rx.recv().await {
                        // TODO: To make this work we would need to be able to distinct between
                        // local text changes and remote ones, otherwise this will end up in an
                        // loop where we send our own text changes back to the frontend.
                    }
                });

                let _ = reply.send(from_subscription_rx);
            }
        }
    }

    Ok(())
}
