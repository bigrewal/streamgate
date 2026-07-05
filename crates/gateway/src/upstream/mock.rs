use async_stream::stream;
use futures::StreamExt;
use proto::streamgate::v1::{GenerateRequest, completion_client::CompletionClient};
use tokio_util::sync::CancellationToken;
use tonic::{Request, Status, transport::Channel};

use crate::upstream::{TokenStream, Upstream};

pub struct MockLlm {
    client: CompletionClient<Channel>,
}

impl MockLlm {
    pub async fn connect(endpoint: String) -> Result<Self, tonic::transport::Error> {
        let client = CompletionClient::connect(endpoint).await?;
        Ok(Self { client })
    }
}

#[tonic::async_trait]
impl Upstream for MockLlm {
    async fn generate(
        &self,
        request: GenerateRequest,
        cancellation: CancellationToken,
    ) -> Result<TokenStream, Status> {
        let mut client = self.client.clone();
        let response = tokio::select! {
            biased;
            _ = cancellation.cancelled() => {
                return Err(Status::cancelled("request cancelled before upstream started"));
            }
            response = client.generate(Request::new(request)) => response?,
        };
        let mut upstream = response.into_inner();

        let output = stream! {
            loop {
                tokio::select! {
                    biased;
                    _ = cancellation.cancelled() => break,
                    item = upstream.next() => {
                        match item {
                            Some(item) => yield item,
                            None => break,
                        }
                    }
                }
            }
        };

        Ok(Box::pin(output))
    }
}
