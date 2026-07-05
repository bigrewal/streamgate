pub mod mock;
pub mod ollama;

use std::pin::Pin;

use futures::Stream;
use proto::streamgate::v1::{GenerateRequest, TokenChunk};
use tokio_util::sync::CancellationToken;
use tonic::Status;

pub type TokenStream = Pin<Box<dyn Stream<Item = Result<TokenChunk, Status>> + Send + 'static>>;

#[tonic::async_trait]
pub trait Upstream: Send + Sync {
    async fn generate(
        &self,
        request: GenerateRequest,
        cancellation: CancellationToken,
    ) -> Result<TokenStream, Status>;
}
