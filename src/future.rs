use std::{
    error::Error,
    fmt,
    pin::Pin,
    task::{Context, Poll},
};

use crate::Tenant;

#[derive(Debug)]
#[must_use = "futures do nothing unless polled"]
pub struct TenantFuture<F> {
    tenant: Tenant,
    // Emptied when done, to free the task's memory before the future itself is dropped.
    future: Option<F>,
}

impl<F> TenantFuture<F> {
    pub(crate) fn new(tenant: Tenant, future: F) -> Self {
        Self {
            tenant,
            future: Some(future),
        }
    }
}

impl<F: Future> Future for TenantFuture<F> {
    type Output = Result<F::Output, Evicted>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: `future` is only polled or dropped in place, never moved.
        let (tenant, mut slot) = unsafe {
            let this = self.get_unchecked_mut();
            (&this.tenant, Pin::new_unchecked(&mut this.future))
        };
        let future = slot
            .as_mut()
            .as_pin_mut()
            .expect("future polled after it finished");

        let poll = {
            let _scope = tenant.enter();
            future.poll(cx)
        };

        // Evicting finished work would free nothing more.
        if let Poll::Ready(output) = poll {
            slot.set(None);
            return Poll::Ready(Ok(output));
        }
        if over_limit(tenant).is_none() {
            return Poll::Pending;
        }
        let Some(_eviction) = tenant.start_eviction() else {
            // Otherwise an idle task would never check again.
            cx.waker().wake_by_ref();
            return Poll::Pending;
        };
        // The previous eviction may have freed enough.
        let Some(evicted) = over_limit(tenant) else {
            return Poll::Pending;
        };
        slot.set(None);
        Poll::Ready(Err(evicted))
    }
}

fn over_limit(tenant: &Tenant) -> Option<Evicted> {
    let (used, limit) = (tenant.memory_used(), tenant.memory_limit());
    (used > limit).then_some(Evicted { used, limit })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Evicted {
    /// Bytes the whole tenant was using, not only this task.
    pub used: usize,
    pub limit: usize,
}

impl fmt::Display for Evicted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "evicted: tenant used {} of {} bytes",
            self.used, self.limit
        )
    }
}

impl Error for Evicted {}
