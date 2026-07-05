# Streamgate Design

## Boundary

Streamgate is a control-plane gateway in front of an LLM worker. It owns admission, request lifetime, cancellation propagation, protocol translation, and gateway metrics. It does not own token batching, model scheduling, KV-cache allocation, paged attention, or inference kernels.

The gateway supports two upstream implementations:

- A standalone tonic mock worker with configurable token count and delay.
- Ollama's streaming `POST /api/generate` HTTP endpoint.

## Shared Request Path

Both tonic and Axum handlers create a request ID span and call the same `Gateway::generate` method. That method performs these steps:

1. Start the request outcome timer.
2. Attempt a nonblocking semaphore acquire.
3. If capacity is full, claim one bounded queue slot and wait up to the admission deadline.
4. Create a root `CancellationToken` and a cancel-on-drop guard.
5. Call the configured upstream with a child token.
6. Move the permit, cancellation guard, timer, and upstream stream into one response stream.
7. Mark success before yielding a terminal `done` chunk, or mark error when yielding an upstream error.

There is no transport-specific admission or cancellation implementation.

## Permit Invariant

One `Semaphore` represents upstream concurrency. Each accepted request owns exactly one `OwnedSemaphorePermit`. A `PermitGuard` owns that permit and a nested inflight metric guard.

The permit guard is moved into the generated response stream. It is therefore dropped on all stream termination paths:

- Normal completion.
- Upstream error.
- REST client disconnect.
- tonic client stream drop.
- Server task cancellation.

No code calls `Semaphore::add_permits` or otherwise releases a permit manually. The permit's own `Drop` implementation releases capacity exactly once. Struct field order drops the metric guard before the permit, preventing a replacement acquire from transiently increasing the gauge above `MAX_INFLIGHT`.

The chaos harness samples the gauge while requests run and asserts that it never exceeds `MAX_INFLIGHT` and returns to zero after a drain window.

## Cancellation

`CancelOnDrop` starts incomplete. If the stream reaches `done`, clean end-of-stream, or an upstream error, the guard is marked complete before the stream terminates. If the response stream is dropped first, the guard cancels the root token and increments `streamgate_upstream_cancellations_total`.

The mock gRPC client and Ollama HTTP client both select between the child token and the next upstream operation. Cancellation wins ties because those selects are biased toward the cancellation branch. Exiting the branch drops the active tonic or HTTP response, propagating cancellation across that protocol connection.

The standalone mock worker places its own RAII slot guard inside its response generator. When tonic observes the downstream reset and drops that generator, the worker logs `mock upstream slot freed: cancelled`.

## Tokio Hazards

### Permit held across an await

The permit is not kept in the handler stack or manually released after a success path. It is moved into the response generator and remains owned while token reads await. Dropping the response future drops the guard and permit.

### `select!` dropping a branch mid-poll

The upstream adapters select between `CancellationToken::cancelled()` and an upstream operation. If cancellation wins, the adapter exits immediately and drops the entire tonic or HTTP stream; it never polls the interrupted operation again. This means no partially polled read is reused. Permit accounting is outside the select branches and is handled only by RAII.

### Detached tasks

No request-scoped upstream work is launched with `tokio::spawn`. The only spawned task in the gateway is the top-level REST server. Request processing remains inside the response stream's ownership tree. Upstream adapters receive a child cancellation token rather than relying on task inheritance.

### Observing tonic client disconnect

A tonic server-streaming response is represented by the stream returned from `Generate`. When the client drops its stream, tonic drops the server response stream. The test `dropping_grpc_client_stream_cancels_upstream_and_releases_permit` starts a real tonic server and client on an ephemeral port, drops the client stream, and asserts that the backend token is cancelled and inflight permits return to zero.

### Exactly-once release

Only `OwnedSemaphorePermit::drop` releases semaphore capacity. There is no success-only release and no second manual release path. Tests acquire a replacement permit after dropping a guard and verify the inflight count returns to zero.

## Admission And Shedding

Admission has two bounded resources:

- `MAX_INFLIGHT` semaphore permits, default 64.
- `MAX_QUEUE` waiting slots, default 128.

The initial operation is `try_acquire_owned`. If it fails because capacity is busy, the request must claim a queue slot without waiting. A full queue is rejected immediately. A queued request waits for capacity only until `ACQUIRE_TIMEOUT_MS`, default 250 ms. Queue-full and deadline failures increment `streamgate_shed_total` and map to gRPC `ResourceExhausted` or REST 429.

The queue permit is held only while waiting. No upstream stream is allocated and no upstream request is sent for a shed request.

## Observability

The gateway installs one Prometheus recorder and exposes it at `GET /metrics`:

- `streamgate_inflight_permits` gauge.
- `streamgate_request_duration_seconds` histogram with `ok`, `cancelled`, `shed`, and `error` outcomes.
- `streamgate_shed_total` counter.
- `streamgate_upstream_cancellations_total` counter.

Every REST and gRPC request gets a UUID in a tracing span. JSON logs record the transport, selected model, final outcome, and duration. The timer is retained in the response stream, so cancellation duration is measured until actual stream drop rather than handler return.

## Evidence

`crates/chaos` uses real generated tonic clients. It starts a configured number of concurrent streams, drops a deterministic random fraction at early token indices, samples Prometheus concurrently, and checks cancellation counts after a drain period. It exits nonzero on any invariant failure.

`scripts/load_curve.sh` drives the gRPC endpoint with ghz at fixed offered-load steps. It computes accepted-only p50, p99, and p999 from per-request reports and calculates rejection rate from all status codes. `scripts/plot.py` renders the committed graph.

## Limitations

- Admission state is process-local; this project does not coordinate limits across gateway replicas.
- The Ollama adapter forwards one request to one configured endpoint and does not implement worker discovery or balancing.
- Graceful process shutdown orchestration is not part of the evidence claims.
- OpenTelemetry export is optional and not enabled in the default build.
