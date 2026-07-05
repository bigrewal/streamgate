use std::{env, net::SocketAddr, pin::Pin, time::Duration};

use async_stream::stream;
use futures::Stream;
use proto::streamgate::v1::{
    GenerateRequest, TokenChunk,
    completion_server::{Completion, CompletionServer},
};
use tonic::{Request, Response, Status, transport::Server};

type TokenStream = Pin<Box<dyn Stream<Item = Result<TokenChunk, Status>> + Send + 'static>>;

struct WorkerSlotGuard {
    completed: bool,
}

impl WorkerSlotGuard {
    fn acquire() -> Self {
        println!("mock upstream slot acquired");
        Self { completed: false }
    }

    fn complete(&mut self) {
        self.completed = true;
    }
}

impl Drop for WorkerSlotGuard {
    fn drop(&mut self) {
        let outcome = if self.completed {
            "completed"
        } else {
            "cancelled"
        };
        println!("mock upstream slot freed: {outcome}");
    }
}

struct MockCompletion {
    token_delay: Duration,
    total_tokens: u32,
}

#[tonic::async_trait]
impl Completion for MockCompletion {
    type GenerateStream = TokenStream;

    async fn generate(
        &self,
        request: Request<GenerateRequest>,
    ) -> Result<Response<Self::GenerateStream>, Status> {
        let requested_tokens = request.into_inner().max_tokens;
        let token_count = requested_tokens.min(self.total_tokens);
        let token_delay = self.token_delay;

        let tokens = ["Be ", "nice ", "- Mock ", "LLM"];
        let output = stream! {
            let mut slot = WorkerSlotGuard::acquire();

            for index in 0..token_count {
                tokio::time::sleep(token_delay).await;
                yield Ok(TokenChunk {
                    text: tokens[index as usize % tokens.len()].to_owned(),
                    done: false,
                });
            }

            slot.complete();
            yield Ok(TokenChunk {
                text: String::new(),
                done: true,
            });
        };

        Ok(Response::new(Box::pin(output)))
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let address: SocketAddr = env::var("MOCK_UPSTREAM_ADDR")
        .unwrap_or_else(|_| "127.0.0.1:50052".to_owned())
        .parse()?;
    let delay_ms = env::var("MOCK_TOKEN_DELAY_MS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(100);
    let total_tokens = env::var("MOCK_TOTAL_TOKENS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(4);

    let service = MockCompletion {
        token_delay: Duration::from_millis(delay_ms),
        total_tokens,
    };

    println!("Mock upstream listening on {address} (delay={delay_ms}ms, tokens={total_tokens})");

    Server::builder()
        .add_service(CompletionServer::new(service))
        .serve(address)
        .await?;

    Ok(())
}
