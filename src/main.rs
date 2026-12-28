mod circuit;
mod config;
mod limiter;
mod proxy;
mod telemetry;

use std::env;
use std::net::SocketAddr;
use std::sync::Arc;

use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder;
use tokio::net::TcpListener;
use tracing::{error, info};
use tracing_subscriber::EnvFilter;

use crate::config::ProxyConfig;
use crate::proxy::{handle_request, spawn_health_checker, ProxyState};

#[tokio::main]
async fn main() {
    let env_filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("aegis_proxy=info"));
    tracing_subscriber::fmt().with_env_filter(env_filter).init();

    let config_path = env::var("AEGIS_CONFIG").unwrap_or_else(|_| "config.toml".to_string());
    let config = match ProxyConfig::from_file(&config_path) {
        Ok(cfg) => cfg,
        Err(err) => {
            error!(error = %err, "configuration error");
            std::process::exit(1);
        }
    };

    let addr: SocketAddr = config.listen_addr.parse().expect("validated listen_addr");
    let listener = match TcpListener::bind(addr).await {
        Ok(l) => l,
        Err(err) => {
            error!(addr = %addr, error = %err, "failed to bind listener");
            std::process::exit(1);
        }
    };

    let state = Arc::new(ProxyState::new(&config));
    let health_task = spawn_health_checker(Arc::clone(&state));
    info!(
        addr = %addr,
        ui = %format!("http://{addr}/_aegis/ui"),
        routes = config.routes.len(),
        "aegis-proxy listening"
    );

    loop {
        tokio::select! {
            accept_res = listener.accept() => {
                match accept_res {
                    Ok((stream, remote_addr)) => {
                        let io = TokioIo::new(stream);
                        let state = Arc::clone(&state);
                        tokio::spawn(async move {
                            let svc = service_fn(move |req| {
                                handle_request(Arc::clone(&state), req, remote_addr)
                            });
                            if let Err(err) = Builder::new(TokioExecutor::new())
                                .serve_connection(io, svc)
                                .await
                            {
                                error!(remote = %remote_addr, error = %err, "connection error");
                            }
                        });
                    }
                    Err(err) => {
                        error!(error = %err, "accept error");
                    }
                }
            }
            _ = tokio::signal::ctrl_c() => {
                info!("shutdown signal received, stopping aegis-proxy");
                break;
            }
        }
    }

    health_task.abort();
}
