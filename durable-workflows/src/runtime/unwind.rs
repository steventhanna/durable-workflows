//! The unwind boundary around user code the runtime polls: a workflow
//! `step` (G3) and an activity handler. A panic inside user code is an
//! outcome of that activation or attempt, never a failure of the runtime
//! task that polled it.

use std::{
    any::Any,
    future::Future,
    panic::AssertUnwindSafe,
    pin::Pin,
    task::{Context, Poll},
};

/// Resolves to `Err(payload)` when polling the inner future panics. The
/// inner future must not be polled again after that.
pub(super) struct CatchUnwind<F>(Pin<Box<F>>);

impl<F> CatchUnwind<F> {
    pub(super) fn new(future: F) -> Self {
        Self(Box::pin(future))
    }
}

impl<F: Future> Future for CatchUnwind<F> {
    type Output = Result<F::Output, Box<dyn Any + Send>>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let inner = self.0.as_mut();
        match std::panic::catch_unwind(AssertUnwindSafe(|| inner.poll(cx))) {
            Ok(Poll::Pending) => Poll::Pending,
            Ok(Poll::Ready(output)) => Poll::Ready(Ok(output)),
            Err(payload) => Poll::Ready(Err(payload)),
        }
    }
}

pub(super) fn panic_message(payload: &(dyn Any + Send)) -> &str {
    payload
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("non-string panic payload")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_panicking_future_resolves_to_its_payload() {
        let caught = CatchUnwind::new(async { panic!("boom") }).await;
        let payload = caught.expect_err("panic is caught");
        assert_eq!(panic_message(&*payload), "boom");

        let caught = CatchUnwind::new(async { panic!("{} {}", "formatted", 1) }).await;
        let payload = caught.expect_err("panic is caught");
        assert_eq!(panic_message(&*payload), "formatted 1");
    }

    #[tokio::test]
    async fn a_returning_future_resolves_to_its_output() {
        let caught = CatchUnwind::new(async { 7 }).await;
        assert_eq!(caught.ok(), Some(7));
    }
}
