use std::sync::Arc;

#[cfg(feature = "tokio")]
use crate::LimitExceeded;
use crate::{
    TenantFuture,
    memory::{Budget, Eviction, TaskMemory},
};

/// A group of tasks that share one memory limit.
#[derive(Clone, Debug)]
pub struct Tenant {
    budget: Arc<Budget>,
    policy: EvictionPolicy,
}

/// What happens while a tenant is over its limit.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum EvictionPolicy {
    /// Refuses new tasks and evicts running ones until the tenant is back under its limit.
    #[default]
    Strict,
    /// Only refuses new tasks. Running ones can still go further over the limit.
    Weak,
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
            policy: EvictionPolicy::default(),
        }
    }

    #[must_use]
    pub fn with_eviction_policy(mut self, policy: EvictionPolicy) -> Self {
        self.policy = policy;
        self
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

    pub(crate) fn evicts_running_tasks(&self) -> bool {
        self.policy == EvictionPolicy::Strict
    }

    pub(crate) fn new_task(&self) -> Arc<TaskMemory> {
        Arc::new(TaskMemory::new(Arc::clone(&self.budget)))
    }

    pub(crate) fn start_eviction(&self) -> Option<Eviction<'_>> {
        self.budget.start_eviction()
    }
}
