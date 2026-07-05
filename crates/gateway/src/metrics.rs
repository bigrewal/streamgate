use std::time::Instant;

use metrics_exporter_prometheus::{BuildError, Matcher, PrometheusBuilder, PrometheusHandle};
use tracing::Span;

pub(crate) const INFLIGHT_PERMITS: &str = "streamgate_inflight_permits";
pub(crate) const REQUEST_DURATION: &str = "streamgate_request_duration_seconds";
pub(crate) const SHED_TOTAL: &str = "streamgate_shed_total";
pub(crate) const UPSTREAM_CANCELLATIONS_TOTAL: &str = "streamgate_upstream_cancellations_total";

pub(crate) const OUTCOME_OK: &str = "ok";
pub(crate) const OUTCOME_CANCELLED: &str = "cancelled";
pub(crate) const OUTCOME_SHED: &str = "shed";
pub(crate) const OUTCOME_ERROR: &str = "error";

pub(crate) struct RequestTimer {
    started: Instant,
    outcome: &'static str,
    span: Span,
}

impl RequestTimer {
    pub(crate) fn new(span: Span) -> Self {
        Self {
            started: Instant::now(),
            outcome: OUTCOME_CANCELLED,
            span,
        }
    }

    pub(crate) fn finish(&mut self, outcome: &'static str) {
        self.outcome = outcome;
    }
}

impl Drop for RequestTimer {
    fn drop(&mut self) {
        let duration_seconds = self.started.elapsed().as_secs_f64();
        ::metrics::histogram!(REQUEST_DURATION, "outcome" => self.outcome).record(duration_seconds);
        tracing::info!(
            parent: &self.span,
            outcome = self.outcome,
            duration_seconds,
            "request finished"
        );
    }
}

pub(crate) fn install() -> Result<PrometheusHandle, BuildError> {
    let handle = PrometheusBuilder::new()
        .set_buckets_for_metric(
            Matcher::Full(REQUEST_DURATION.to_owned()),
            &[
                0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0,
            ],
        )?
        .install_recorder()?;

    ::metrics::describe_gauge!(
        INFLIGHT_PERMITS,
        "Number of gateway concurrency permits currently held"
    );
    ::metrics::describe_histogram!(REQUEST_DURATION, "Gateway request duration in seconds");
    ::metrics::describe_counter!(SHED_TOTAL, "Requests rejected by admission control");
    ::metrics::describe_counter!(
        UPSTREAM_CANCELLATIONS_TOTAL,
        "Cancellations propagated to an upstream"
    );

    ::metrics::gauge!(INFLIGHT_PERMITS).set(0.0);
    ::metrics::counter!(SHED_TOTAL).absolute(0);
    ::metrics::counter!(UPSTREAM_CANCELLATIONS_TOTAL).absolute(0);

    Ok(handle)
}
