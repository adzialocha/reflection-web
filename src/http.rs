use std::{
    net::{Ipv4Addr, SocketAddr},
    sync::Arc,
};

use axum::{Router, routing::any};
use tokio::sync::mpsc;
use tower_http::{
    services::{ServeDir, ServeFile},
    trace::{DefaultMakeSpan, TraceLayer},
};
use tracing::info;

use crate::{service::Command, ws::ws_handler};

pub struct AppState {
    pub service_tx: mpsc::Sender<Command>,
}

pub async fn run_http_server(service_tx: mpsc::Sender<Command>, port: u16) -> anyhow::Result<()> {
    let shared_state = Arc::new(AppState { service_tx });

    let app = Router::new()
        .route_service("/p/{document_id}", ServeFile::new("static/index.html"))
        .route("/ws/{document_id}", any(ws_handler))
        .fallback_service(ServeDir::new("static"))
        .layer(
            TraceLayer::new_for_http()
                .make_span_with(DefaultMakeSpan::default().include_headers(true)),
        )
        .with_state(shared_state);

    let listener = tokio::net::TcpListener::bind((Ipv4Addr::UNSPECIFIED, port)).await?;
    info!("listening on {}", listener.local_addr()?);

    axum::serve(
        listener,
        app.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .await?;

    Ok(())
}
