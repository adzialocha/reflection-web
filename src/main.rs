mod http;
mod service;
mod ws;

use std::thread;

use crossbeam::select;
use tokio::sync::mpsc;
use tracing::error;

use crate::http::run_http_server;
use crate::service::{Command, run_reflection_service};

const HTTP_SERVER_PORT: u16 = 3000;

fn main() -> anyhow::Result<()> {
    setup_logging();

    let (tx, rx) = mpsc::channel::<Command>(32);
    let (close_signal_tx, close_signal_rx) = crossbeam_channel::unbounded::<anyhow::Result<()>>();

    // Launch thread with Reflection backend.
    {
        let close_signal_tx = close_signal_tx.clone();

        thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build();

            let result = match rt {
                Ok(rt) => rt.block_on(async move {
                    run_reflection_service(rx).await?;
                    anyhow::Ok(())
                }),
                Err(err) => Err(err.into()),
            };

            let _ = close_signal_tx.send(result);
        });
    };

    // Launch thread with HTTP server frontend.
    thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build();

        let result = match rt {
            Ok(rt) => rt.block_on(async move {
                run_http_server(tx, HTTP_SERVER_PORT).await?;
                anyhow::Ok(())
            }),
            Err(err) => Err(err.into()),
        };

        let _ = close_signal_tx.send(result);
    });

    // Terminate application on SIGINT or panic in one of the threads.
    let sigint_signal = ctrl_channel()?;
    loop {
        select! {
            recv(close_signal_rx) -> err => {
                error!("thread failed: {err:?}");
                return err.unwrap();
            }
            recv(sigint_signal) -> _ => {
                return Ok(());
            }
        }
    }
}

fn ctrl_channel() -> Result<crossbeam_channel::Receiver<()>, ctrlc::Error> {
    let (tx, rx) = crossbeam_channel::unbounded();
    ctrlc::set_handler(move || {
        let _ = tx.send(());
    })?;
    Ok(rx)
}

fn setup_logging() {
    if std::env::var("RUST_LOG").is_ok() {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
            .try_init();
    }
}
