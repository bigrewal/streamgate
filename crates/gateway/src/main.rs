mod admission;
mod cancel;
mod grpc;
mod metrics;
mod rest;
mod upstream;

use std::sync::Arc;
use std::time::Duration;

use crate::metrics::install as install_metrics;
use admission::Gateway;
use grpc::CompleteServiceImpl;
use proto::streamgate::v1::completion_server::CompletionServer;
use rest::create_router;
use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;
use upstream::{Upstream, mock::MockLlm, ollama::Ollama};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    tracing_subscriber::fmt()
        .json()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .try_init()?;
    let metrics_handle = install_metrics()?;
    tracing::info!("starting gateway");

    let addr = "0.0.0.0:50051"
        .parse()
        .expect("Invalid gRPC listen address");

    let max_inflight = std::env::var("MAX_INFLIGHT")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(64);
    let max_queue = std::env::var("MAX_QUEUE")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(128);
    let acquire_timeout_ms = std::env::var("ACQUIRE_TIMEOUT_MS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(250);
    let upstream_kind = std::env::var("UPSTREAM").unwrap_or_else(|_| "mock".to_owned());
    let backend: Arc<dyn Upstream> = match upstream_kind.as_str() {
        "mock" => {
            let endpoint = std::env::var("MOCK_UPSTREAM_URL")
                .unwrap_or_else(|_| "http://127.0.0.1:50052".to_owned());
            Arc::new(MockLlm::connect(endpoint).await?)
        }
        "ollama" => {
            let base_url =
                std::env::var("OLLAMA_URL").unwrap_or_else(|_| "http://127.0.0.1:11434".to_owned());
            let default_model = std::env::var("OLLAMA_MODEL").ok();
            Arc::new(Ollama::new(&base_url, default_model))
        }
        other => return Err(format!("unsupported UPSTREAM: {other}").into()),
    };
    let gateway = Arc::new(Gateway::new(
        backend,
        max_inflight,
        max_queue,
        Duration::from_millis(acquire_timeout_ms),
    ));

    let rest_gateway = Arc::clone(&gateway);

    let rest_metrics_handle = metrics_handle.clone();
    let rest_api_handle = tokio::spawn(async move {
        let rest_api_router = create_router(rest_gateway, rest_metrics_handle);
        let listener = TcpListener::bind("0.0.0.0:8080").await.unwrap();
        tracing::info!(address = "0.0.0.0:8080", "REST server listening");
        axum::serve(listener, rest_api_router).await.unwrap();
    });

    let grpc_server = tonic::transport::Server::builder()
        .add_service(CompletionServer::new(CompleteServiceImpl::new(Arc::clone(
            &gateway,
        ))))
        .serve(addr);

    tokio::select! {
        result = grpc_server => {
            tracing::info!(?result, "gRPC server exited");
        }
        result = rest_api_handle => {
            tracing::info!(?result, "REST server exited");
        }
    }

    Ok(())
}
