use std::{
    error::Error,
    fmt,
    pin::Pin,
    task::{Context, Poll},
};

use crate::{
    Tenant,
    eviction::{RunningTask, pending_eviction},
    memory::Scope,
};

#[derive(Debug)]
#[must_use = "futures do nothing unless polled"]
pub struct TenantFuture<F> {
    tenant: Tenant,
    // Emptied when done, to free the task's memory before the future itself is dropped.
    future: Option<F>,
    // Comes after `future` so that its memory is freed first.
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
    let memory = task.memory();
    if let Some(evicted) = pending_eviction(memory) {
        return Poll::Ready(Err(evicted));
    }

    let poll = {
        let _scope = Scope::enter(memory);
        future.poll(cx)
    };
    if let Poll::Ready(output) = poll {
        return Poll::Ready(match memory.eviction().error() {
            Some(evicted) => Err(evicted),
            None => Ok(output),
        });
    }

    memory.budget().evict_if_needed();
    match pending_eviction(memory) {
        Some(evicted) => Poll::Ready(Err(evicted)),
        None => Poll::Pending,
    }
}

/// `used` counts the whole tenant, not only this task.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum LimitExceeded {
    #[non_exhaustive]
    Evicted { used: usize, limit: usize },
    #[non_exhaustive]
    Refused { used: usize, limit: usize },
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
