use std::sync::Arc;

use proto::streamgate::v1::{GenerateRequest, completion_server::Completion};
use tonic::{Request, Response, Status};
use tracing::Instrument;
use uuid::Uuid;

use crate::{admission::Gateway, upstream::TokenStream};

pub struct CompleteServiceImpl {
    gateway: Arc<Gateway>,
}

impl CompleteServiceImpl {
    pub fn new(gateway: Arc<Gateway>) -> Self {
        Self { gateway }
    }
}

#[tonic::async_trait]
impl Completion for CompleteServiceImpl {
    type GenerateStream = TokenStream;

    async fn generate(
        &self,
        request: Request<GenerateRequest>,
    ) -> Result<Response<Self::GenerateStream>, Status> {
        let req = request.into_inner();
        let span = tracing::info_span!(
            "request",
            request_id = %Uuid::new_v4(),
            transport = "grpc",
            model = %req.model
        );
        let mock_stream = self
            .gateway
            .generate(req, span.clone())
            .instrument(span)
            .await?;

        Ok(Response::new(mock_stream))
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{Arc, Mutex},
        time::Duration,
    };

    use futures::stream;
    use proto::streamgate::v1::{
        GenerateRequest, completion_client::CompletionClient, completion_server::CompletionServer,
    };
    use tokio::{net::TcpListener, sync::oneshot};
    use tokio_stream::wrappers::TcpListenerStream;
    use tokio_util::sync::CancellationToken;
    use tonic::{Status, transport::Server};

    use super::CompleteServiceImpl;
    use crate::{
        admission::Gateway,
        upstream::{TokenStream, Upstream},
    };

    struct PendingUpstream {
        cancellation: Arc<Mutex<Option<CancellationToken>>>,
    }

    #[tonic::async_trait]
    impl Upstream for PendingUpstream {
        async fn generate(
            &self,
            _request: GenerateRequest,
            cancellation: CancellationToken,
        ) -> Result<TokenStream, Status> {
            *self.cancellation.lock().expect("cancellation lock") = Some(cancellation);
            Ok(Box::pin(stream::pending()))
        }
    }

    #[tokio::test]
    async fn dropping_grpc_client_stream_cancels_upstream_and_releases_permit() {
        let cancellation = Arc::new(Mutex::new(None));
        let upstream: Arc<dyn Upstream> = Arc::new(PendingUpstream {
            cancellation: Arc::clone(&cancellation),
        });
        let gateway = Arc::new(Gateway::new(upstream, 1, 1, Duration::from_secs(1)));
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("test listener");
        let address = listener.local_addr().expect("listener address");
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let service = CompletionServer::new(CompleteServiceImpl::new(Arc::clone(&gateway)));

        let server = tokio::spawn(async move {
            Server::builder()
                .add_service(service)
                .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                    let _ = shutdown_rx.await;
                })
                .await
        });

        let mut client = CompletionClient::connect(format!("http://{address}"))
            .await
            .expect("test client");
        let response = client
            .generate(GenerateRequest {
                prompt: "cancel".to_owned(),
                model: "mock".to_owned(),
                max_tokens: 10,
            })
            .await
            .expect("generate response");

        assert_eq!(gateway.inflight(), 1);
        drop(response.into_inner());

        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                let cancelled = cancellation
                    .lock()
                    .expect("cancellation lock")
                    .as_ref()
                    .is_some_and(CancellationToken::is_cancelled);
                if cancelled && gateway.inflight() == 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("gRPC stream cancellation");

        let _ = shutdown_tx.send(());
        server.await.expect("server task").expect("server shutdown");
    }
}
