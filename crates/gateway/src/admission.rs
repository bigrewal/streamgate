use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;

use async_stream::stream;
use futures::StreamExt;
use proto::streamgate::v1::GenerateRequest;
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError},
    time::timeout,
};
use tokio_util::sync::CancellationToken;
use tonic::Status;
use tracing::Span;

use crate::{
    cancel::CancelOnDrop,
    metrics::{OUTCOME_ERROR, OUTCOME_OK, OUTCOME_SHED, RequestTimer},
    upstream::{TokenStream, Upstream},
};

#[derive(Debug)]
enum AdmissionError {
    QueueFull,
    TimedOut,
    Closed,
}

struct InflightGuard {
    inflight: Arc<AtomicUsize>,
}

impl Drop for InflightGuard {
    fn drop(&mut self) {
        let previous = self.inflight.fetch_sub(1, Ordering::Relaxed);
        debug_assert!(previous > 0, "inflight permit count underflowed");
        ::metrics::gauge!(crate::metrics::INFLIGHT_PERMITS).decrement(1.0);
    }
}

struct PermitGuard {
    // Fields drop in declaration order. Decrementing before releasing capacity
    // prevents a replacement request from transiently pushing the gauge above
    // MAX_INFLIGHT.
    _inflight: InflightGuard,
    _permit: OwnedSemaphorePermit,
}

struct Admission {
    semaphore: Arc<Semaphore>,
    queue: Arc<Semaphore>,
    acquire_timeout: Duration,
    inflight: Arc<AtomicUsize>,
}

impl Admission {
    fn new(max_inflight: usize, max_queue: usize, acquire_timeout: Duration) -> Self {
        Self {
            semaphore: Arc::new(Semaphore::new(max_inflight)),
            queue: Arc::new(Semaphore::new(max_queue)),
            acquire_timeout,
            inflight: Arc::new(AtomicUsize::new(0)),
        }
    }

    async fn acquire(&self) -> Result<PermitGuard, AdmissionError> {
        let permit = self.acquire_permit().await;
        let permit = match permit {
            Ok(permit) => permit,
            Err(error) => {
                ::metrics::counter!(crate::metrics::SHED_TOTAL).increment(1);
                return Err(error);
            }
        };

        self.inflight.fetch_add(1, Ordering::Relaxed);
        ::metrics::gauge!(crate::metrics::INFLIGHT_PERMITS).increment(1.0);

        Ok(PermitGuard {
            _inflight: InflightGuard {
                inflight: Arc::clone(&self.inflight),
            },
            _permit: permit,
        })
    }

    async fn acquire_permit(&self) -> Result<OwnedSemaphorePermit, AdmissionError> {
        match Arc::clone(&self.semaphore).try_acquire_owned() {
            Ok(permit) => return Ok(permit),
            Err(TryAcquireError::Closed) => return Err(AdmissionError::Closed),
            Err(TryAcquireError::NoPermits) => {}
        }

        let _queue_permit =
            Arc::clone(&self.queue)
                .try_acquire_owned()
                .map_err(|error| match error {
                    TryAcquireError::NoPermits => AdmissionError::QueueFull,
                    TryAcquireError::Closed => AdmissionError::Closed,
                })?;

        match timeout(
            self.acquire_timeout,
            Arc::clone(&self.semaphore).acquire_owned(),
        )
        .await
        {
            Ok(Ok(permit)) => Ok(permit),
            Ok(Err(_)) => Err(AdmissionError::Closed),
            Err(_) => Err(AdmissionError::TimedOut),
        }
    }

    #[cfg(test)]
    fn inflight(&self) -> usize {
        self.inflight.load(Ordering::Relaxed)
    }
}

pub(crate) struct Gateway {
    inner: Arc<dyn Upstream>,
    admission: Admission,
}

impl Gateway {
    pub(crate) fn new(
        inner: Arc<dyn Upstream>,
        max_inflight: usize,
        max_queue: usize,
        acquire_timeout: Duration,
    ) -> Self {
        Self {
            inner,
            admission: Admission::new(max_inflight, max_queue, acquire_timeout),
        }
    }
    pub(crate) async fn generate(
        &self,
        request: GenerateRequest,
        span: Span,
    ) -> Result<TokenStream, Status> {
        let mut request_timer = RequestTimer::new(span);
        let permit = match self.admission.acquire().await {
            Ok(permit) => permit,
            Err(error) => {
                request_timer.finish(OUTCOME_SHED);
                let message = match error {
                    AdmissionError::QueueFull => "admission queue is full",
                    AdmissionError::TimedOut => "admission deadline exceeded",
                    AdmissionError::Closed => "admission controller is closed",
                };
                return Err(Status::resource_exhausted(message));
            }
        };
        let cancellation = CancellationToken::new();
        let mut cancel_on_drop = CancelOnDrop::new(cancellation.clone());
        let upstream = self
            .inner
            .generate(request, cancellation.child_token())
            .await;
        let mut upstream = match upstream {
            Ok(upstream) => upstream,
            Err(error) => {
                cancel_on_drop.complete();
                request_timer.finish(OUTCOME_ERROR);
                return Err(error);
            }
        };

        let output = stream! {
            let _permit = permit;

            loop {
                match upstream.next().await {
                    Some(Ok(chunk)) if chunk.done => {
                        cancel_on_drop.complete();
                        request_timer.finish(OUTCOME_OK);
                        yield Ok(chunk);
                        break;
                    }
                    Some(Ok(chunk)) => yield Ok(chunk),
                    Some(Err(error)) => {
                        cancel_on_drop.complete();
                        request_timer.finish(OUTCOME_ERROR);
                        yield Err(error);
                        break;
                    }
                    None => {
                        cancel_on_drop.complete();
                        request_timer.finish(OUTCOME_OK);
                        break;
                    }
                }
            }
        };

        Ok(Box::pin(output))
    }

    #[cfg(test)]
    pub(crate) fn inflight(&self) -> usize {
        self.admission.inflight()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use futures::stream;
    use proto::streamgate::v1::GenerateRequest;
    use tokio_util::sync::CancellationToken;
    use tonic::Status;

    use super::{Admission, AdmissionError, Gateway};
    use crate::upstream::{TokenStream, Upstream};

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
    async fn rejects_when_queue_is_full() {
        let admission = Admission::new(1, 0, Duration::from_secs(1));
        let _permit = admission.acquire().await.expect("first permit");

        assert!(matches!(
            admission.acquire().await,
            Err(AdmissionError::QueueFull)
        ));
        assert_eq!(admission.inflight(), 1);
    }

    #[tokio::test]
    async fn dropping_guard_releases_permit_and_decrements_inflight() {
        let admission = Admission::new(1, 1, Duration::from_secs(1));

        let permit = admission.acquire().await.expect("first permit");
        assert_eq!(admission.inflight(), 1);

        drop(permit);
        assert_eq!(admission.inflight(), 0);

        let _replacement = admission.acquire().await.expect("released permit");
    }

    #[tokio::test]
    async fn queued_request_acquires_released_permit() {
        let admission = Arc::new(Admission::new(1, 1, Duration::from_secs(1)));
        let permit = admission.acquire().await.expect("first permit");
        let queued_admission = Arc::clone(&admission);
        let queued = tokio::spawn(async move { queued_admission.acquire().await });

        tokio::time::sleep(Duration::from_millis(10)).await;
        drop(permit);

        let queued_permit = queued.await.expect("queue task").expect("queued permit");
        assert_eq!(admission.inflight(), 1);
        drop(queued_permit);
        assert_eq!(admission.inflight(), 0);
    }

    #[tokio::test]
    async fn queued_request_is_shed_after_deadline() {
        let admission = Admission::new(1, 1, Duration::from_millis(10));
        let _permit = admission.acquire().await.expect("first permit");

        assert!(matches!(
            admission.acquire().await,
            Err(AdmissionError::TimedOut)
        ));
    }

    #[tokio::test]
    async fn dropping_response_stream_cancels_upstream_and_releases_permit() {
        let cancellation = Arc::new(Mutex::new(None));
        let upstream: Arc<dyn Upstream> = Arc::new(PendingUpstream {
            cancellation: Arc::clone(&cancellation),
        });
        let gateway = Gateway::new(upstream, 1, 1, Duration::from_secs(1));

        let response = gateway
            .generate(GenerateRequest::default(), tracing::Span::none())
            .await
            .expect("response stream");
        assert_eq!(gateway.inflight(), 1);

        drop(response);

        assert_eq!(gateway.inflight(), 0);
        assert!(
            cancellation
                .lock()
                .expect("cancellation lock")
                .as_ref()
                .expect("upstream cancellation token")
                .is_cancelled()
        );
    }
}
