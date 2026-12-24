use std::{sync::Arc, task::Waker};

#[cfg(feature = "tokio")]
use crate::LimitExceeded;
use crate::{
    EvictionPolicy, TenantFuture,
    eviction::RunningTask,
    memory::{Budget, Overrun},
};

/// A group of tasks that share one memory limit.
#[derive(Clone, Debug)]
pub struct Tenant {
    budget: Arc<Budget>,
    protected: bool,
}

impl Tenant {
    /// Panics if [`TenantAlloc`](crate::TenantAlloc) is not the `#[global_allocator]`.
    pub fn with_memory_limit(bytes: usize) -> Self {
        let budget = Arc::new(Budget::new(bytes));
        assert!(
            budget.is_charged_for_allocations(),
            "TenantAlloc must be the #[global_allocator] for memory limits to work"
        );
        Self {
            budget,
            protected: false,
        }
    }

    /// Applies to the whole tenant, including its other handles.
    #[must_use]
    pub fn with_eviction_policy(self, policy: EvictionPolicy) -> Self {
        self.budget.tasks().set_policy(policy);
        self
    }

    /// Returns a handle to the same tenant whose tasks are never evicted, only refused.
    #[must_use]
    pub fn protected(&self) -> Self {
        Self {
            budget: Arc::clone(&self.budget),
            protected: true,
        }
    }

    pub fn run<F: Future>(&self, future: F) -> TenantFuture<F> {
        TenantFuture::new(self.clone(), future)
    }

    #[cfg(feature = "tokio")]
    #[track_caller]
    pub fn spawn<F>(&self, future: F) -> tokio::task::JoinHandle<Result<F::Output, LimitExceeded>>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        tokio::spawn(self.run(future))
    }

    /// Can be up to 64 KB per task behind, because tasks report small changes in batches.
    ///
    /// Includes what the runtime allocates while polling, so it may not return to zero.
    pub fn memory_used(&self) -> usize {
        self.budget.mem_used()
    }

    pub fn memory_limit(&self) -> usize {
        self.budget.mem_limit()
    }

    pub(crate) fn overrun(&self) -> Option<Overrun> {
        self.budget.overrun()
    }

    pub(crate) fn start_task(&self, waker: &Waker) -> RunningTask {
        RunningTask::start(&self.budget, self.protected, waker)
    }
}
