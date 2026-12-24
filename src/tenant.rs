use std::{sync::Arc, task::Waker};

use crate::{
    EvictionPolicy, LimitExceeded, Slot,
    budget::{Budget, Overrun},
    eviction::RunningTask,
    future::TenantFuture,
    ready::Ready,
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

    /// Above this, [`ready`](Self::ready) waits. The default is 80% of the memory limit.
    #[must_use]
    pub fn with_soft_limit(self, bytes: usize) -> Self {
        self.budget.set_soft_limit(bytes);
        self
    }

    /// Further tasks are refused, not queued.
    #[must_use]
    pub fn with_task_limit(self, tasks: usize) -> Self {
        self.budget.set_task_limit(tasks);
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

    /// Waits until the tenant has room for another task.
    ///
    /// Whoever waits longest goes first. There is no time limit, so add one if you need it:
    ///
    /// ```no_run
    /// # use std::time::Duration;
    /// # async fn example(tenant: cotenant::Tenant) {
    /// match tokio::time::timeout(Duration::from_secs(5), tenant.ready()).await {
    ///     Ok(slot) => println!("{:?}", slot.run(async { "done" }).await),
    ///     Err(_) => println!("still no room"),
    /// }
    /// # }
    /// ```
    pub async fn ready(&self) -> Slot {
        Ready::new(self.clone()).await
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
        // Taken now, so that `ready` counts the task before its first poll.
        let slot = Slot::take(self);
        tokio::spawn(TenantFuture::with_slot(self.clone(), slot, future))
    }

    /// Can be up to 64 KB per task behind, and includes what the runtime allocates while polling.
    pub fn memory_used(&self) -> usize {
        self.budget.mem_used()
    }

    pub fn memory_limit(&self) -> usize {
        self.budget.mem_limit()
    }

    /// How many calls to [`ready`](Self::ready) are waiting for room.
    pub fn waiting(&self) -> usize {
        self.budget.waiters()
    }

    pub(crate) fn budget(&self) -> &Arc<Budget> {
        &self.budget
    }

    pub(crate) fn is_protected(&self) -> bool {
        self.protected
    }

    pub(crate) fn start_task(
        &self,
        slot: Option<Result<Slot, LimitExceeded>>,
        waker: &Waker,
    ) -> Result<RunningTask, LimitExceeded> {
        if let Some(Overrun { used, limit }) = self.budget.overrun() {
            return Err(LimitExceeded::Refused { used, limit });
        }

        let slot = slot.unwrap_or_else(|| Slot::take(self))?;
        Ok(RunningTask::start(slot, waker))
    }
}
