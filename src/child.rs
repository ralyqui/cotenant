use std::{
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use crate::{
    memory::{Scope, TaskMemory},
    release::release_freed_memory,
};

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

        if self.parent.eviction().error().is_some() {
            release_freed_memory();
        }
        let budget = self.parent.budget();
        budget.tasks().remove_stopping(&self.parent);
        budget.evict_if_needed();
    }
}

/// Counts a future's memory towards the current task.
///
/// Evicting the task only stops the future if the task owns it, for example in a `JoinSet`:
///
/// ```no_run
/// # async fn download() {}
/// # async fn example() {
/// let mut downloads = tokio::task::JoinSet::new();
/// downloads.spawn(cotenant::in_current_task(download()));
/// downloads.join_all().await;
/// # }
/// ```
pub fn in_current_task<F: Future>(future: F) -> impl Future<Output = F::Output> {
    InCurrentTask {
        future,
        child: Child::of_current_task(),
    }
}

/// Counts a closure's memory towards the current task, even on another thread.
///
/// Evicting the task doesn't stop the closure, unless it calls
/// [`check_evicted`](crate::check_evicted).
pub fn bind_to_task<T>(work: impl FnOnce() -> T) -> impl FnOnce() -> T {
    let child = Child::of_current_task();
    move || {
        let _scope = child.as_ref().map(|child| Scope::enter(&child.parent));
        work()
    }
}

/// Spawns a Tokio task whose memory counts towards the current task.
///
/// It keeps running if the current task is evicted.
#[cfg(feature = "tokio")]
#[track_caller]
pub fn spawn<F>(future: F) -> tokio::task::JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    tokio::spawn(in_current_task(future))
}

struct InCurrentTask<F> {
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
