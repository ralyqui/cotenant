use std::{
    error::Error,
    fmt,
    pin::Pin,
    task::{Context, Poll},
};

use crate::{Tenant, budget::Overrun, eviction::RunningTask, memory::Scope};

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
            match tenant.start_task(cx.waker()) {
                Ok(task) => running.insert(task),
                Err(error) => {
                    slot.set(None);
                    return Poll::Ready(Err(error));
                }
            }
        };
        let future = slot
            .as_mut()
            .as_pin_mut()
            .expect("future polled after it finished");

        let poll = poll_running(task, future, cx);
        if poll.is_ready() {
            slot.set(None);
            *running = None;
        }
        poll
    }
}

fn poll_running<F: Future>(
    task: &RunningTask,
    future: Pin<&mut F>,
    cx: &mut Context<'_>,
) -> Poll<Result<F::Output, LimitExceeded>> {
    if let Some(Overrun { used, limit }) = task.pending_eviction() {
        return Poll::Ready(Err(LimitExceeded::Evicted { used, limit }));
    }
    let poll = {
        let _scope = Scope::enter(task.memory());
        future.poll(cx)
    };
    if let Poll::Ready(output) = poll {
        return Poll::Ready(Ok(output));
    }
    task.memory().budget().evict_if_needed();
    match task.pending_eviction() {
        Some(Overrun { used, limit }) => Poll::Ready(Err(LimitExceeded::Evicted { used, limit })),
        None => Poll::Pending,
    }
}

/// Why a task was stopped. `used` counts the whole tenant, not only this task.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum LimitExceeded {
    /// The task was dropped while running.
    #[non_exhaustive]
    Evicted { used: usize, limit: usize },
    /// The task never ran, because too much memory was in use.
    #[non_exhaustive]
    Refused { used: usize, limit: usize },
    /// The task never ran, because too many others were running.
    #[non_exhaustive]
    TooManyTasks { limit: usize },
}

impl fmt::Display for LimitExceeded {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Evicted { used, limit } => {
                write!(f, "evicted: tenant used {used} of {limit} bytes")
            }
            Self::Refused { used, limit } => {
                write!(f, "refused: tenant used {used} of {limit} bytes")
            }
            Self::TooManyTasks { limit } => {
                write!(f, "refused: tenant already runs {limit} tasks")
            }
        }
    }
}

impl Error for LimitExceeded {}
