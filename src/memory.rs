use std::{
    cell::Cell,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
};

use crate::{budget::Budget, eviction::Eviction};

/// Telling the tenant about every allocation is slow when many threads share it.
const REPORT_STEP: usize = 64 * 1024;

#[derive(Debug)]
pub(crate) struct TaskMemory {
    budget: Arc<Budget>,
    mem_used: AtomicUsize,
    reported: AtomicUsize,
    children: AtomicUsize,
    eviction: Eviction,
}

thread_local! {
    static CURRENT: Cell<Option<Arc<TaskMemory>>> = const { Cell::new(None) };
}

impl TaskMemory {
    pub(crate) fn new(budget: Arc<Budget>) -> Self {
        Self {
            budget,
            mem_used: AtomicUsize::new(0),
            reported: AtomicUsize::new(0),
            children: AtomicUsize::new(0),
            eviction: Eviction::default(),
        }
    }

    pub(crate) fn budget(&self) -> &Arc<Budget> {
        &self.budget
    }

    pub(crate) fn eviction(&self) -> &Eviction {
        &self.eviction
    }

    pub(crate) fn mem_used(&self) -> usize {
        self.mem_used.load(Relaxed)
    }

    pub(crate) fn has_children(&self) -> bool {
        self.children.load(Relaxed) > 0
    }

    pub(crate) fn add_child(&self) {
        self.children.fetch_add(1, Relaxed);
    }

    pub(crate) fn remove_child(&self) -> bool {
        self.children.fetch_sub(1, Relaxed) == 1
    }

    #[inline]
    pub(crate) fn current() -> Option<Arc<Self>> {
        CURRENT
            .try_with(|current| {
                let task = current.take();
                current.set(task.clone());
                task
            })
            .ok()
            .flatten()
    }

    #[inline]
    pub(crate) fn charge(&self, bytes: usize) {
        self.resize(0, bytes);
    }

    #[inline]
    pub(crate) fn credit(&self, bytes: usize) {
        self.resize(bytes, 0);
    }

    #[inline]
    pub(crate) fn resize(&self, old: usize, new: usize) {
        let change = new.wrapping_sub(old);
        let used = self
            .mem_used
            .fetch_add(change, Relaxed)
            .wrapping_add(change);
        if used.abs_diff(self.reported.load(Relaxed)) >= REPORT_STEP {
            self.report();
        }
    }

    pub(crate) fn report(&self) {
        let used = self.mem_used.load(Relaxed);
        let change = used.wrapping_sub(self.reported.swap(used, Relaxed));
        if change != 0 {
            self.budget.change_mem_used(change.cast_signed());
        }
    }
}

impl Drop for TaskMemory {
    fn drop(&mut self) {
        self.report();
    }
}

pub(crate) struct Scope {
    previous: Option<Arc<TaskMemory>>,
}

impl Scope {
    pub(crate) fn enter(task: &Arc<TaskMemory>) -> Self {
        Self {
            previous: CURRENT.replace(Some(Arc::clone(task))),
        }
    }
}

impl Drop for Scope {
    fn drop(&mut self) {
        if let Some(task) = CURRENT.replace(self.previous.take()) {
            task.report();
        }
    }
}
