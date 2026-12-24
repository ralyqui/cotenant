use std::{
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use crate::memory::{Scope, TaskMemory};

#[derive(Debug)]
struct Child {
    parent: Arc<TaskMemory>,
}

impl Child {
    fn of_current_task() -> Option<Self> {
        let parent = TaskMemory::current()?;
        parent.add_child();
        Some(Self { parent })
    }
}

impl Drop for Child {
    fn drop(&mut self) {
        self.parent.report();
        let was_last = self.parent.remove_child();
        if !was_last {
            return;
        }

        let budget = self.parent.budget();
        budget.tasks().remove_stopping(&self.parent);
        budget.evict_if_needed();
    }
}

/// Evicting the task only stops the future if the task owns it, for example in a `JoinSet`.
pub fn in_current_task<F: Future>(future: F) -> InCurrentTask<F> {
    InCurrentTask {
        future,
        child: Child::of_current_task(),
    }
}

/// Evicting the task doesn't stop the closure, unless it calls
/// [`check_evicted`](crate::check_evicted).
pub fn bind_to_task<T>(work: impl FnOnce() -> T) -> impl FnOnce() -> T {
    let child = Child::of_current_task();
    move || {
        let _scope = child.as_ref().map(|child| Scope::enter(&child.parent));
        work()
    }
}

/// The child keeps running if the current task is evicted.
#[cfg(feature = "tokio")]
#[track_caller]
pub fn spawn<F>(future: F) -> tokio::task::JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    tokio::spawn(in_current_task(future))
}

#[derive(Debug)]
#[must_use = "futures do nothing unless polled"]
pub struct InCurrentTask<F> {
    future: F,
    // Comes after `future` so that its memory is freed first.
    child: Option<Child>,
}

impl<F: Future> Future for InCurrentTask<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: `future` is never moved.
        let (future, child) = unsafe {
            let this = self.get_unchecked_mut();
            (Pin::new_unchecked(&mut this.future), &this.child)
        };
        let Some(Child { parent }) = child else {
            return future.poll(cx);
        };

        let poll = {
            let _scope = Scope::enter(parent);
            future.poll(cx)
        };
        parent.budget().evict_if_needed();
        poll
    }
}
