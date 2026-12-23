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

#[derive(Debug)]
#[repr(align(128))] // Keeps busy tenants off each other's cache lines.
pub(crate) struct Budget {
    mem_used: AtomicUsize,
    mem_limit: usize,
    evicting: AtomicBool,
}

thread_local! {
    static CURRENT: Cell<Option<Arc<Budget>>> = const { Cell::new(None) };
}

impl Budget {
    pub(crate) fn new(mem_limit: usize) -> Self {
        Self {
            mem_used: AtomicUsize::new(0),
            mem_limit,
            evicting: AtomicBool::new(false),
        }
    }

    pub(crate) fn current() -> Option<Arc<Self>> {
        // Fails while the thread is shutting down, when no task can be running.
        CURRENT
            .try_with(|current| {
                let budget = current.take();
                current.set(budget.clone());
                budget
            })
            .ok()
            .flatten()
    }

    pub(crate) fn charge(&self, bytes: usize) {
        self.mem_used.fetch_add(bytes, Relaxed);
    }

    pub(crate) fn credit(&self, bytes: usize) {
        self.mem_used.fetch_sub(bytes, Relaxed);
    }

    pub(crate) fn mem_used(&self) -> usize {
        self.mem_used.load(Relaxed)
    }

    pub(crate) fn mem_limit(&self) -> usize {
        self.mem_limit
    }

    pub(crate) fn start_eviction(&self) -> Option<Eviction<'_>> {
        if self.evicting.swap(true, Acquire) {
            return None;
        }
        Some(Eviction {
            evicting: &self.evicting,
        })
    }

    pub(crate) fn is_charged_for_allocations(self: &Arc<Self>) -> bool {
        let _scope = Scope::enter(self);
        let _probe = black_box(Box::new(0u8));
        self.mem_used() > 0
    }
}

pub(crate) struct Scope {
    previous: Option<Arc<Budget>>,
}

impl Scope {
    pub(crate) fn enter(budget: &Arc<Budget>) -> Self {
        Self {
            previous: CURRENT.replace(Some(Arc::clone(budget))),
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
