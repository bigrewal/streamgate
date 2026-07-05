# streamgate

> A from-scratch Rust LLM gateway that never leaks a backend slot under client-cancellation chaos and degrades gracefully under overload — built to demonstrate async-Rust cancellation correctness and reliability-under-load, with a chaos test and load-curve benchmark as evidence.

## Evidence

The default chaos run sends 2,000 concurrent gRPC requests, deliberately drops approximately 60% of accepted streams mid-response, and samples the permit gauge throughout. The acceptance run observed no value above `MAX_INFLIGHT=64`, drained to zero, and matched propagated upstream cancellations to deliberate drops within the configured 5% tolerance.

```text
chaos requests: 2000
mid-stream drops: 143
max inflight observed: 64
final inflight: 0
upstream cancellation delta: 143
PASS: cancellation and permit invariants held
```

![Offered load versus accepted latency and rejection rate](results/load_curve.png)

The committed load curve used a mock worker with 32 chunks at 5 ms per chunk. Rejection began around 500 offered requests/second. From 500 through 2,000 offered requests/second, accepted-request p99 remained approximately 457–462 ms while rejection increased from 34% to 84%. Raw values are in [`results/load_curve.csv`](results/load_curve.csv).

## Scope

Streamgate is a control-plane gateway. It handles protocol translation, bounded admission, cancellation propagation, observability, and upstream selection. It does not implement inference-engine mechanisms such as continuous batching, KV-cache scheduling, paged attention, model execution, or GPU kernels.

Those inference-engine responsibilities belong to systems such as [vLLM](https://docs.vllm.ai/en/stable/) and [SGLang](https://docs.sglang.io/).


## Architecture

```text
gRPC :50051 ─┐
             ├─> shared Gateway ─> admission/cancellation ─> Upstream
REST :8080 ──┘                                           ├─ mock gRPC worker :50052
                                                        └─ Ollama HTTP API :11434

GET :8080/metrics ─> Prometheus exposition
```

REST and gRPC call the same `Gateway::generate` path. An accepted request owns one `OwnedSemaphorePermit` until its response stream completes or is dropped. The cancellation guard and permit guard are retained inside that stream.

See [`DESIGN.md`](DESIGN.md) for the cancellation argument and Tokio hazard analysis.

## Run With Mock

Start the controllable worker:

```bash
MOCK_TOKEN_DELAY_MS=100 MOCK_TOTAL_TOKENS=32 cargo run -p mock-upstream
```

Start the gateway:

```bash
RUST_LOG=info cargo run -p gateway
```

Stream over REST:

```bash
curl -N -X POST http://127.0.0.1:8080/v1/generate \
  -H 'content-type: application/json' \
  -d '{"prompt":"hello","model":"mock","max_tokens":8}'
```

Stream over gRPC:

```bash
grpcurl -plaintext \
  -import-path proto \
  -proto completion.proto \
  -d '{"prompt":"hello","model":"mock","maxTokens":8}' \
  127.0.0.1:50051 streamgate.v1.Completion/Generate
```

Inspect metrics:

```bash
curl http://127.0.0.1:8080/metrics
```

## Run With Ollama

Ollama serves its local API at `http://127.0.0.1:11434` by default. Start the gateway without the mock worker:

```bash
UPSTREAM=ollama OLLAMA_MODEL=gemma3 cargo run -p gateway
```

The adapter calls `POST /api/generate`, requests streaming output, and parses Ollama's newline-delimited JSON responses. `OLLAMA_URL` overrides the base URL. See the official [Ollama generate API](https://docs.ollama.com/api/generate).

## Reproduce Chaos

For a fast but cancellation-observable worker:

```bash
MOCK_TOKEN_DELAY_MS=5 MOCK_TOTAL_TOKENS=32 cargo run -p mock-upstream
MAX_INFLIGHT=64 MAX_QUEUE=128 cargo run -p gateway
cargo run -p chaos
```

Useful harness settings are `CHAOS_REQUESTS`, `CHAOS_DROP_PERCENT`, `CHAOS_MAX_TOKENS`, `CHAOS_DRAIN_MS`, `CHAOS_GRPC_URL`, and `CHAOS_METRICS_URL`.

## Reproduce Load Curve

Install [ghz](https://ghz.sh/) and the plotting dependency, then run the same mock and gateway configuration used above:

```bash
python3 -m pip install -r scripts/requirements.txt
scripts/load_curve.sh
```

Override `RPS_STEPS`, `DURATION`, `CONCURRENCY`, `CONNECTIONS`, `TARGET`, or `MAX_TOKENS` to change the sweep. The script writes CSV, PNG, and ignored per-step JSON reports under `results/`.

## Configuration

| Variable | Default | Purpose |
| --- | ---: | --- |
| `UPSTREAM` | `mock` | `mock` or `ollama` |
| `MAX_INFLIGHT` | `64` | Concurrent upstream streams |
| `MAX_QUEUE` | `128` | Requests allowed to wait for a permit |
| `ACQUIRE_TIMEOUT_MS` | `250` | Maximum permit wait |
| `MOCK_UPSTREAM_URL` | `http://127.0.0.1:50052` | Mock worker endpoint |
| `OLLAMA_URL` | `http://127.0.0.1:11434` | Ollama base URL |
| `OLLAMA_MODEL` | unset | Fallback when request model is empty |
| `RUST_LOG` | `info` | Structured log filter |

## Verification

```bash
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo build --release --workspace
```

CI runs these checks and a live cancellation chaos run.
