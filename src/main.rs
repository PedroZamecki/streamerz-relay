//! streamerz-relay: settings from the environment (see .env.example), then serve until SIGTERM.
use std::sync::Arc;
use streamerz_relay::{Options, Relay, config, serve};

fn main() {
    let config = match config::read(|name| std::env::var(name).ok()) {
        Ok(config) => config,
        Err(e) => {
            eprintln!("Cannot start: {e}");
            std::process::exit(1);
        }
    };
    // One thread handles far more than Kick sends, with less memory and no waking of others.
    let workers = std::env::var("WORKERS")
        .ok()
        .and_then(|w| w.parse().ok())
        .unwrap_or(1usize)
        .clamp(1, 64);
    let mut runtime = match workers {
        1 => tokio::runtime::Builder::new_current_thread(),
        _ => tokio::runtime::Builder::new_multi_thread(),
    };
    // Has no effect with a single thread.
    runtime.worker_threads(workers);
    let runtime = runtime
        .max_blocking_threads(4)
        .enable_all()
        .build()
        .expect("runtime");
    runtime.block_on(async move {
        let address = format!("{}:{}", config.host, config.port);
        let mode = config.auth.mode();
        let relay: Arc<Relay> = match Relay::new(config, Options::default()) {
            Ok(relay) => relay,
            Err(e) => {
                eprintln!("Cannot start: data folder: {e}");
                std::process::exit(1);
            }
        };
        let listener = match tokio::net::TcpListener::bind(&address).await {
            Ok(listener) => listener,
            Err(e) => {
                eprintln!("Cannot start: {address}: {e}");
                std::process::exit(1);
            }
        };
        relay.start();
        eprintln!(
            "Streamerz Kick relay ({mode}) listening on {}",
            listener
                .local_addr()
                .map(|a| a.to_string())
                .unwrap_or(address)
        );
        serve(relay, listener, stop()).await;
    });
}

async fn stop() {
    use tokio::signal::unix::{SignalKind, signal};
    let mut term = signal(SignalKind::terminate()).expect("signal");
    let mut int = signal(SignalKind::interrupt()).expect("signal");
    tokio::select! {
        _ = term.recv() => {},
        _ = int.recv() => {},
    }
}
