use std::{
    cell::Cell,
    hint::black_box,
    sync::{
        Arc,
        atomic::{
            AtomicBool, AtomicUsize,
            Ordering::{Acquire, Relaxed, Release},
        },
    },
};

#[cfg(feature = "tokio")]
use crate::OverLimit;
use crate::TenantFuture;

/// A group of tasks that share one memory limit.
#[derive(Clone, Debug)]
pub struct Tenant {
    account: Arc<Account>,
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
    pub fn with_memory_limit(bytes: usize) -> Self {
        let account = Arc::new(Account {
            used: AtomicUsize::new(0),
            limit: bytes,
            evicting: AtomicBool::new(false),
        });
        assert!(
            account.is_charged_for_allocations(),
            "TenantAlloc must be the #[global_allocator] for memory limits to work"
        );
        Self {
            account,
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
    pub fn spawn<F>(&self, future: F) -> tokio::task::JoinHandle<Result<F::Output, OverLimit>>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        tokio::spawn(self.run(future))
    }

    /// Includes what the runtime allocates while polling, so it may not return to zero.
    pub fn memory_used(&self) -> usize {
        self.account.used.load(Relaxed)
    }

    pub fn memory_limit(&self) -> usize {
        self.account.limit
    }

    pub(crate) fn evicts_running_tasks(&self) -> bool {
        self.policy == EvictionPolicy::Strict
    }

    pub(crate) fn enter(&self) -> Scope {
        Scope::enter(&self.account)
    }

    pub(crate) fn start_eviction(&self) -> Option<Eviction<'_>> {
        let evicting = &self.account.evicting;
        if evicting.swap(true, Acquire) {
            return None;
        }
        Some(Eviction { evicting })
    }
}

#[derive(Debug)]
#[repr(align(128))] // Keeps busy tenants off each other's cache lines.
pub(crate) struct Account {
    used: AtomicUsize,
    limit: usize,
    evicting: AtomicBool,
}

thread_local! {
    static CURRENT: Cell<Option<Arc<Account>>> = const { Cell::new(None) };
}

impl Account {
    pub(crate) fn current() -> Option<Arc<Self>> {
        // Fails while the thread is shutting down, when no task can be running.
        CURRENT
            .try_with(|current| {
                let account = current.take();
                current.set(account.clone());
                account
            })
            .ok()
            .flatten()
    }

    pub(crate) fn charge(&self, bytes: usize) {
        self.used.fetch_add(bytes, Relaxed);
    }

    pub(crate) fn credit(&self, bytes: usize) {
        self.used.fetch_sub(bytes, Relaxed);
    }

    fn is_charged_for_allocations(self: &Arc<Self>) -> bool {
        let _scope = Scope::enter(self);
        let _probe = black_box(Box::new(0u8));
        self.used.load(Relaxed) > 0
    }
}

pub(crate) struct Scope {
    previous: Option<Arc<Account>>,
}

impl Scope {
    fn enter(account: &Arc<Account>) -> Self {
        Self {
            previous: CURRENT.replace(Some(Arc::clone(account))),
        }
    }
}

impl Drop for Scope {
    fn drop(&mut self) {
        CURRENT.set(self.previous.take());
    }
}

/// Keeps tasks that notice the same overrun at once from all being evicted.
pub(crate) struct Eviction<'a> {
    evicting: &'a AtomicBool,
}

impl Drop for Eviction<'_> {
    fn drop(&mut self) {
        self.evicting.store(false, Release);
    }
}
