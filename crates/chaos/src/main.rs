use std::{env, error::Error, time::Duration};

use proto::streamgate::v1::{GenerateRequest, completion_client::CompletionClient};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tonic::{Code, transport::Channel};

const INFLIGHT_METRIC: &str = "streamgate_inflight_permits";
const CANCELLATION_METRIC: &str = "streamgate_upstream_cancellations_total";

#[derive(Clone)]
struct Config {
    grpc_url: String,
    metrics_url: String,
    requests: usize,
    drop_percent: usize,
    max_tokens: u32,
    max_inflight: usize,
    sample_interval: Duration,
    drain_window: Duration,
}

impl Config {
    fn from_env() -> Self {
        Self {
            grpc_url: env::var("CHAOS_GRPC_URL")
                .unwrap_or_else(|_| "http://127.0.0.1:50051".to_owned()),
            metrics_url: env::var("CHAOS_METRICS_URL")
                .unwrap_or_else(|_| "http://127.0.0.1:8080/metrics".to_owned()),
            requests: env_usize("CHAOS_REQUESTS", 2_000),
            drop_percent: env_usize("CHAOS_DROP_PERCENT", 60).min(100),
            max_tokens: env_u32("CHAOS_MAX_TOKENS", 32).max(2),
            max_inflight: env_usize("MAX_INFLIGHT", 64),
            sample_interval: Duration::from_millis(env_u64("CHAOS_SAMPLE_INTERVAL_MS", 10)),
            drain_window: Duration::from_millis(env_u64("CHAOS_DRAIN_MS", 2_000)),
        }
    }
}

#[derive(Debug)]
enum RequestOutcome {
    Completed,
    Dropped,
    Shed,
    Failed(String),
}

#[derive(Default)]
struct Summary {
    completed: usize,
    dropped: usize,
    shed: usize,
    failed: Vec<String>,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let config = Config::from_env();
    let http = reqwest::Client::new();
    wait_until_ready(&http, &config.metrics_url).await?;

    let baseline = read_metric(&http, &config.metrics_url, CANCELLATION_METRIC)
        .await?
        .unwrap_or(0.0);
    let client = CompletionClient::connect(config.grpc_url.clone()).await?;

    let stop_sampler = CancellationToken::new();
    let sampler = tokio::spawn(sample_inflight(
        http.clone(),
        config.metrics_url.clone(),
        config.sample_interval,
        stop_sampler.child_token(),
    ));

    let mut requests = JoinSet::new();
    for id in 0..config.requests {
        requests.spawn(run_request(client.clone(), id, config.clone()));
    }

    let mut summary = Summary::default();
    while let Some(result) = requests.join_next().await {
        match result? {
            RequestOutcome::Completed => summary.completed += 1,
            RequestOutcome::Dropped => summary.dropped += 1,
            RequestOutcome::Shed => summary.shed += 1,
            RequestOutcome::Failed(error) => summary.failed.push(error),
        }
    }

    tokio::time::sleep(config.drain_window).await;
    stop_sampler.cancel();
    let max_observed = sampler.await??;
    let final_inflight = read_required_metric(&http, &config.metrics_url, INFLIGHT_METRIC).await?;
    let cancellations = read_metric(&http, &config.metrics_url, CANCELLATION_METRIC)
        .await?
        .unwrap_or(0.0);
    let cancellation_delta = (cancellations - baseline).max(0.0) as usize;
    let tolerance = (summary.dropped / 20).max(2);

    println!("chaos requests: {}", config.requests);
    println!("completed: {}", summary.completed);
    println!("mid-stream drops: {}", summary.dropped);
    println!("shed: {}", summary.shed);
    println!("failed: {}", summary.failed.len());
    println!("max inflight observed: {max_observed}");
    println!("final inflight: {final_inflight}");
    println!("upstream cancellation delta: {cancellation_delta}");

    let mut violations = Vec::new();
    if max_observed > config.max_inflight as f64 {
        violations.push(format!(
            "inflight gauge exceeded limit: {max_observed} > {}",
            config.max_inflight
        ));
    }
    if final_inflight != 0.0 {
        violations.push(format!(
            "inflight gauge did not drain to zero: {final_inflight}"
        ));
    }
    if cancellation_delta.abs_diff(summary.dropped) > tolerance {
        violations.push(format!(
            "cancellation count mismatch: metric={cancellation_delta}, drops={}, tolerance={tolerance}",
            summary.dropped
        ));
    }
    if !summary.failed.is_empty() {
        violations.push(format!(
            "{} requests failed unexpectedly; first error: {}",
            summary.failed.len(),
            summary.failed[0]
        ));
    }
    if summary.dropped == 0 {
        violations.push("no accepted stream was dropped mid-stream".to_owned());
    }

    if violations.is_empty() {
        println!("PASS: cancellation and permit invariants held");
        return Ok(());
    }

    for violation in &violations {
        eprintln!("VIOLATION: {violation}");
    }
    Err("chaos invariant violation".into())
}

async fn run_request(
    mut client: CompletionClient<Channel>,
    id: usize,
    config: Config,
) -> RequestOutcome {
    let should_drop = deterministic(id, 0x9e37_79b9) % 100 < config.drop_percent;
    let drop_window = (config.max_tokens as usize / 4)
        .max(1)
        .min(config.max_tokens as usize - 1);
    let drop_at = 1 + deterministic(id, 0x85eb_ca6b) % drop_window;
    let request = GenerateRequest {
        prompt: format!("chaos request {id}"),
        model: "mock".to_owned(),
        max_tokens: config.max_tokens,
    };

    let response = match client.generate(request).await {
        Ok(response) => response,
        Err(status) if status.code() == Code::ResourceExhausted => return RequestOutcome::Shed,
        Err(status) => return RequestOutcome::Failed(status.to_string()),
    };
    let mut stream = response.into_inner();
    let mut received = 0;

    loop {
        match stream.message().await {
            Ok(Some(chunk)) => {
                if chunk.done {
                    return RequestOutcome::Completed;
                }
                received += 1;
                if should_drop && received >= drop_at {
                    drop(stream);
                    return RequestOutcome::Dropped;
                }
            }
            Ok(None) => return RequestOutcome::Completed,
            Err(status) => return RequestOutcome::Failed(status.to_string()),
        }
    }
}

async fn sample_inflight(
    http: reqwest::Client,
    metrics_url: String,
    interval: Duration,
    stop: CancellationToken,
) -> Result<f64, String> {
    let mut max_observed: f64 = 0.0;

    loop {
        tokio::select! {
            biased;
            _ = stop.cancelled() => return Ok(max_observed),
            _ = tokio::time::sleep(interval) => {
                let value = read_required_metric(&http, &metrics_url, INFLIGHT_METRIC)
                    .await
                    .map_err(|error| error.to_string())?;
                max_observed = max_observed.max(value);
            }
        }
    }
}

async fn wait_until_ready(http: &reqwest::Client, metrics_url: &str) -> Result<(), Box<dyn Error>> {
    for _ in 0..50 {
        if http
            .get(metrics_url)
            .send()
            .await
            .is_ok_and(|response| response.status().is_success())
        {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    Err(format!("gateway metrics endpoint did not become ready: {metrics_url}").into())
}

async fn read_required_metric(
    http: &reqwest::Client,
    metrics_url: &str,
    name: &str,
) -> Result<f64, Box<dyn Error>> {
    read_metric(http, metrics_url, name)
        .await?
        .ok_or_else(|| format!("metric not found: {name}").into())
}

async fn read_metric(
    http: &reqwest::Client,
    metrics_url: &str,
    name: &str,
) -> Result<Option<f64>, Box<dyn Error>> {
    let body = http
        .get(metrics_url)
        .send()
        .await?
        .error_for_status()?
        .text()
        .await?;

    Ok(body.lines().find_map(|line| {
        let mut fields = line.split_whitespace();
        if fields.next()? != name {
            return None;
        }
        fields.next()?.parse().ok()
    }))
}

fn deterministic(id: usize, salt: usize) -> usize {
    let mut value = id.wrapping_add(salt);
    value ^= value >> 16;
    value = value.wrapping_mul(0x7feb_352d);
    value ^= value >> 15;
    value = value.wrapping_mul(0x846c_a68b);
    value ^ (value >> 16)
}

fn env_usize(name: &str, default: usize) -> usize {
    env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

fn env_u32(name: &str, default: u32) -> u32 {
    env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

fn env_u64(name: &str, default: u64) -> u64 {
    env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}
