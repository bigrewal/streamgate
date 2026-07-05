use std::{convert::Infallible, sync::Arc};

use axum::{
    Json, Router,
    extract::State,
    http::StatusCode,
    response::sse::{Event, KeepAlive, Sse},
    routing::{get, post},
};
use futures::{Stream, StreamExt};
use metrics_exporter_prometheus::PrometheusHandle;
use proto::streamgate::v1::GenerateRequest;
use serde::Deserialize;
use tower_http::cors::CorsLayer;
use tracing::Instrument;
use uuid::Uuid;

use crate::admission::Gateway;

#[derive(Deserialize)]
pub struct ChatBody {
    pub prompt: String,
    #[serde(default)]
    pub model: String,
    pub max_tokens: u32,
}

async fn generate_handler(
    State(gateway): State<Arc<Gateway>>,
    Json(body): Json<ChatBody>,
) -> Result<Sse<impl Stream<Item = Result<Event, Infallible>>>, (StatusCode, String)> {
    let span = tracing::info_span!(
        "request",
        request_id = %Uuid::new_v4(),
        transport = "rest",
        model = %body.model
    );

    let request = GenerateRequest {
        prompt: body.prompt,
        model: body.model,
        max_tokens: body.max_tokens,
    };

    let tokens = gateway
        .generate(request, span.clone())
        .instrument(span)
        .await
        .map_err(|error| {
            let status = if error.code() == tonic::Code::ResourceExhausted {
                StatusCode::TOO_MANY_REQUESTS
            } else {
                StatusCode::BAD_GATEWAY
            };
            (status, error.message().to_owned())
        })?;

    let events = tokens.map(|result| {
        let event = match result {
            Ok(chunk) => {
                let data = serde_json::json!({
                    "text": chunk.text,
                    "done": chunk.done,
                });

                Event::default().data(data.to_string())
            }
            Err(error) => Event::default().event("error").data(error.message()),
        };

        Ok(event)
    });

    Ok(Sse::new(events).keep_alive(KeepAlive::default()))
}

pub fn create_router(gateway: Arc<Gateway>, metrics_handle: PrometheusHandle) -> Router {
    Router::new()
        .route("/v1/generate", post(generate_handler))
        .route(
            "/metrics",
            get(move || async move {
                let metrics = metrics_handle.render();
                (StatusCode::OK, metrics)
            }),
        )
        .with_state(gateway)
        .layer(CorsLayer::permissive())
}
