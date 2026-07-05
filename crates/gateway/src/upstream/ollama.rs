use async_stream::stream;
use futures::StreamExt;
use proto::streamgate::v1::{GenerateRequest, TokenChunk};
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;
use tonic::Status;

use crate::upstream::{TokenStream, Upstream};

pub struct Ollama {
    client: reqwest::Client,
    generate_url: String,
    default_model: Option<String>,
}

impl Ollama {
    pub fn new(base_url: &str, default_model: Option<String>) -> Self {
        Self {
            client: reqwest::Client::new(),
            generate_url: format!("{}/api/generate", base_url.trim_end_matches('/')),
            default_model,
        }
    }
}

#[derive(Serialize)]
struct OllamaRequest {
    model: String,
    prompt: String,
    stream: bool,
    options: OllamaOptions,
}

#[derive(Serialize)]
struct OllamaOptions {
    num_predict: u32,
}

#[derive(Deserialize)]
struct OllamaChunk {
    #[serde(default)]
    response: String,
    #[serde(default)]
    done: bool,
    error: Option<String>,
}

#[tonic::async_trait]
impl Upstream for Ollama {
    async fn generate(
        &self,
        request: GenerateRequest,
        cancellation: CancellationToken,
    ) -> Result<TokenStream, Status> {
        let model = if request.model.is_empty() {
            self.default_model
                .clone()
                .ok_or_else(|| Status::invalid_argument("model is required for Ollama"))?
        } else {
            request.model
        };
        let body = OllamaRequest {
            model,
            prompt: request.prompt,
            stream: true,
            options: OllamaOptions {
                num_predict: request.max_tokens,
            },
        };
        let response = tokio::select! {
            biased;
            _ = cancellation.cancelled() => {
                return Err(Status::cancelled("request cancelled before Ollama started"));
            }
            response = self.client.post(&self.generate_url).json(&body).send() => {
                response.map_err(|error| Status::unavailable(format!("Ollama request failed: {error}")))?
            }
        };

        if !response.status().is_success() {
            let status = response.status();
            let message = response
                .text()
                .await
                .unwrap_or_else(|_| "unable to read Ollama error response".to_owned());
            return Err(Status::unavailable(format!(
                "Ollama returned {status}: {message}"
            )));
        }

        let mut bytes = response.bytes_stream();
        let output = stream! {
            let mut buffer = Vec::new();

            loop {
                let next = tokio::select! {
                    biased;
                    _ = cancellation.cancelled() => break,
                    next = bytes.next() => next,
                };

                match next {
                    Some(Ok(chunk)) => {
                        buffer.extend_from_slice(&chunk);
                        while let Some(newline) = buffer.iter().position(|byte| *byte == b'\n') {
                            let line: Vec<_> = buffer.drain(..=newline).collect();
                            if let Some(chunk) = parse_chunk(&line) {
                                let done = chunk.as_ref().is_ok_and(|chunk| chunk.done);
                                yield chunk;
                                if done {
                                    return;
                                }
                            }
                        }
                    }
                    Some(Err(error)) => {
                        yield Err(Status::unavailable(format!("Ollama stream failed: {error}")));
                        break;
                    }
                    None => {
                        if let Some(chunk) = parse_chunk(&buffer) {
                            yield chunk;
                        }
                        break;
                    }
                }
            }
        };

        Ok(Box::pin(output))
    }
}

fn parse_chunk(line: &[u8]) -> Option<Result<TokenChunk, Status>> {
    let line = line.strip_suffix(b"\n").unwrap_or(line);
    let line = line.strip_suffix(b"\r").unwrap_or(line);
    if line.is_empty() {
        return None;
    }

    let chunk: OllamaChunk = match serde_json::from_slice(line) {
        Ok(chunk) => chunk,
        Err(error) => {
            return Some(Err(Status::internal(format!(
                "invalid Ollama stream chunk: {error}"
            ))));
        }
    };
    if let Some(error) = chunk.error {
        return Some(Err(Status::internal(format!("Ollama error: {error}"))));
    }

    Some(Ok(TokenChunk {
        text: chunk.response,
        done: chunk.done,
    }))
}

#[cfg(test)]
mod tests {
    use axum::{Router, routing::post};
    use futures::StreamExt;
    use proto::streamgate::v1::GenerateRequest;
    use tokio::net::TcpListener;
    use tokio_util::sync::CancellationToken;

    use super::{Ollama, parse_chunk};
    use crate::upstream::Upstream;

    #[test]
    fn parses_stream_chunk() {
        let chunk = parse_chunk(b"{\"response\":\"hello\",\"done\":false}\n")
            .expect("chunk")
            .expect("valid chunk");

        assert_eq!(chunk.text, "hello");
        assert!(!chunk.done);
    }

    #[test]
    fn maps_ollama_stream_error() {
        let error = parse_chunk(b"{\"error\":\"model failed\"}\n")
            .expect("chunk")
            .expect_err("Ollama error");

        assert!(error.message().contains("model failed"));
    }

    #[tokio::test]
    async fn streams_generate_response_from_http_api() {
        let app = Router::new().route(
            "/api/generate",
            post(|| async {
                concat!(
                    "{\"response\":\"hello \",\"done\":false}\n",
                    "{\"response\":\"world\",\"done\":false}\n",
                    "{\"response\":\"\",\"done\":true}\n"
                )
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("Ollama test listener");
        let address = listener.local_addr().expect("listener address");
        let server = tokio::spawn(async move { axum::serve(listener, app).await });
        let ollama = Ollama::new(&format!("http://{address}"), None);

        let mut stream = ollama
            .generate(
                GenerateRequest {
                    prompt: "hello".to_owned(),
                    model: "test".to_owned(),
                    max_tokens: 8,
                },
                CancellationToken::new(),
            )
            .await
            .expect("Ollama stream");
        let mut chunks = Vec::new();
        while let Some(chunk) = stream.next().await {
            chunks.push(chunk.expect("valid Ollama chunk"));
        }

        assert_eq!(chunks.len(), 3);
        assert_eq!(chunks[0].text, "hello ");
        assert_eq!(chunks[1].text, "world");
        assert!(chunks[2].done);

        server.abort();
        let _ = server.await;
    }
}
