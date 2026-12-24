use std::{
    error::Error,
    fmt,
    pin::Pin,
    task::{Context, Poll},
};

use crate::{
    Tenant,
    eviction::RunningTask,
    memory::{Overrun, Scope},
};

#[derive(Debug)]
#[must_use = "futures do nothing unless polled"]
pub struct TenantFuture<F> {
    tenant: Tenant,
    // Emptied when done, to free the task's memory before the future itself is dropped.
    future: Option<F>,
    // Set once the task starts. Comes after `future` so that its memory is freed first.
    running: Option<RunningTask>,
}

impl<F> TenantFuture<F> {
    pub(crate) fn new(tenant: Tenant, future: F) -> Self {
        Self {
            tenant,
            future: Some(future),
            running: None,
        }
    }
}

impl<F: Future> Future for TenantFuture<F> {
    type Output = Result<F::Output, LimitExceeded>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: `future` is only polled or dropped in place, never moved.
        let (tenant, mut slot, running) = unsafe {
            let this = self.get_unchecked_mut();
            (
                &this.tenant,
                Pin::new_unchecked(&mut this.future),
                &mut this.running,
            )
        };
        let task = if let Some(task) = running {
            task.set_waker(cx.waker());
            task
        } else {
            if let Some(Overrun { used, limit }) = tenant.overrun() {
                slot.set(None);
                return Poll::Ready(Err(LimitExceeded::Refused { used, limit }));
            }
            running.insert(tenant.start_task(cx.waker()))
        };

        // It may have been chosen while idle.
        let mut eviction = task.pending_eviction();
        if eviction.is_none() {
            let future = slot
                .as_mut()
                .as_pin_mut()
                .expect("future polled after it finished");
            let poll = {
                let _scope = Scope::enter(task.memory());
                future.poll(cx)
            };
            if let Poll::Ready(output) = poll {
                slot.set(None);
                *running = None;
                return Poll::Ready(Ok(output));
            }
            task.evict_if_needed();
            eviction = task.pending_eviction();
        }

        let Some(Overrun { used, limit }) = eviction else {
            return Poll::Pending;
        };
        slot.set(None);
        *running = None;
        Poll::Ready(Err(LimitExceeded::Evicted { used, limit }))
    }
}

/// Why a task was stopped. `used` counts the whole tenant, not only this task.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum LimitExceeded {
    /// The task was dropped while running.
    #[non_exhaustive]
    Evicted { used: usize, limit: usize },
    /// The task never ran.
    #[non_exhaustive]
    Refused { used: usize, limit: usize },
}

impl fmt::Display for LimitExceeded {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (action, used, limit) = match self {
            Self::Evicted { used, limit } => ("evicted", used, limit),
            Self::Refused { used, limit } => ("refused", used, limit),
        };
        write!(f, "{action}: tenant used {used} of {limit} bytes")
    }
}

impl Error for LimitExceeded {}
