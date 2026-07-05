use tokio_util::sync::CancellationToken;

pub(crate) struct CancelOnDrop {
    token: CancellationToken,
    completed: bool,
}

impl CancelOnDrop {
    pub(crate) fn new(token: CancellationToken) -> Self {
        Self {
            token,
            completed: false,
        }
    }

    pub(crate) fn complete(&mut self) {
        self.completed = true;
    }
}

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        if self.completed {
            return;
        }

        self.token.cancel();
        ::metrics::counter!(crate::metrics::UPSTREAM_CANCELLATIONS_TOTAL).increment(1);
    }
}

#[cfg(test)]
mod tests {
    use tokio_util::sync::CancellationToken;

    use super::CancelOnDrop;

    #[test]
    fn dropping_incomplete_guard_cancels_token() {
        let token = CancellationToken::new();
        let observed = token.clone();

        drop(CancelOnDrop::new(token));

        assert!(observed.is_cancelled());
    }

    #[test]
    fn completed_guard_does_not_cancel_token() {
        let token = CancellationToken::new();
        let observed = token.clone();
        let mut guard = CancelOnDrop::new(token);

        guard.complete();
        drop(guard);

        assert!(!observed.is_cancelled());
    }
}
