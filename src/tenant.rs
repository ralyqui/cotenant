use std::{sync::Arc, task::Waker};

use crate::{
    EvictionPolicy, LimitExceeded, budget::Budget, eviction::RunningTask, future::TenantFuture,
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

    /// Further tasks are refused, not queued.
    #[must_use]
    pub fn with_task_limit(self, tasks: usize) -> Self {
        self.budget.tasks().set_limit(tasks);
        self
    }

    /// Tasks started through this handle are never evicted, but can still be refused.
    #[must_use]
    pub fn protected(&self) -> Self {
        Self {
            budget: Arc::clone(&self.budget),
            protected: true,
        }
    }

    pub fn run<F: Future>(
        &self,
        future: F,
    ) -> impl Future<Output = Result<F::Output, LimitExceeded>> + use<F> {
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

    /// Can be up to 64 KB per task behind, and includes what the runtime allocates while polling.
    pub fn memory_used(&self) -> usize {
        self.budget.mem_used()
    }

    pub fn memory_limit(&self) -> usize {
        self.budget.mem_limit()
    }

    pub(crate) fn start_task(&self, waker: &Waker) -> Result<RunningTask, LimitExceeded> {
        RunningTask::start(&self.budget, self.protected, waker)
    }
}
