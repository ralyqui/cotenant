use std::{
    error::Error,
    fmt,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use crate::{
    Tenant,
    memory::{Scope, TaskMemory},
};

#[derive(Debug)]
#[must_use = "futures do nothing unless polled"]
pub struct TenantFuture<F> {
    tenant: Tenant,
    memory: Arc<TaskMemory>,
    started: bool,
    // Emptied when done, to free the task's memory before the future itself is dropped.
    future: Option<F>,
}

impl<F> TenantFuture<F> {
    pub(crate) fn new(tenant: Tenant, future: F) -> Self {
        Self {
            memory: tenant.new_task(),
            tenant,
            started: false,
            future: Some(future),
        }
    }
}

impl<F: Future> Future for TenantFuture<F> {
    type Output = Result<F::Output, LimitExceeded>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: `future` is only polled or dropped in place, never moved.
        let (tenant, memory, started, mut slot) = unsafe {
            let this = self.get_unchecked_mut();
            (
                &this.tenant,
                &this.memory,
                &mut this.started,
                Pin::new_unchecked(&mut this.future),
            )
        };
        if !*started && let Some((used, limit)) = over_limit(tenant) {
            slot.set(None);
            return Poll::Ready(Err(LimitExceeded::Refused { used, limit }));
        }
        *started = true;

        let future = slot
            .as_mut()
            .as_pin_mut()
            .expect("future polled after it finished");

        let poll = {
            let _scope = Scope::enter(memory);
            future.poll(cx)
        };

        // Evicting finished work would free nothing more.
        if let Poll::Ready(output) = poll {
            slot.set(None);
            memory.report();
            return Poll::Ready(Ok(output));
        }
        if !tenant.evicts_running_tasks() || over_limit(tenant).is_none() {
            return Poll::Pending;
        }
        let Some(_eviction) = tenant.start_eviction() else {
            // Otherwise an idle task would never check again.
            cx.waker().wake_by_ref();
            return Poll::Pending;
        };
        // The previous eviction may have freed enough.
        let Some((used, limit)) = over_limit(tenant) else {
            return Poll::Pending;
        };
        slot.set(None);
        memory.report();
        Poll::Ready(Err(LimitExceeded::Evicted { used, limit }))
    }
}

/// Returns the used bytes and the limit.
fn over_limit(tenant: &Tenant) -> Option<(usize, usize)> {
    let (used, limit) = (tenant.memory_used(), tenant.memory_limit());
    (used > limit).then_some((used, limit))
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
