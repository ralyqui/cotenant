use std::{
    cell::Cell,
    hint::black_box,
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicIsize, AtomicUsize, Ordering::Relaxed},
    },
};

use crate::eviction::Tasks;

pub(crate) struct Overrun {
    pub(crate) used: usize,
    pub(crate) limit: usize,
}

#[derive(Debug)]
#[repr(align(128))] // Keeps busy tenants off each other's cache lines.
pub(crate) struct Budget {
    mem_used: AtomicIsize,
    mem_limit: usize,
    tasks: Mutex<Tasks>,
}

impl Budget {
    pub(crate) fn new(mem_limit: usize) -> Self {
        Self {
            mem_used: AtomicIsize::new(0),
            mem_limit,
            tasks: Mutex::default(),
        }
    }

    pub(crate) fn mem_used(&self) -> usize {
        // Tasks can report a decrease before the increase it belongs to.
        self.mem_used.load(Relaxed).max(0).cast_unsigned()
    }

    pub(crate) fn mem_limit(&self) -> usize {
        self.mem_limit
    }

    pub(crate) fn overrun(&self) -> Option<Overrun> {
        let (used, limit) = (self.mem_used(), self.mem_limit);
        (used > limit).then_some(Overrun { used, limit })
    }

    pub(crate) fn tasks(&self) -> MutexGuard<'_, Tasks> {
        self.tasks.lock().unwrap()
    }

    pub(crate) fn is_charged_for_allocations(self: &Arc<Self>) -> bool {
        let scope = Scope::enter(&Arc::new(TaskMemory::new(Arc::clone(self))));
        let _probe = black_box(Box::new(0u8));
        drop(scope);
        self.mem_used() > 0
    }
}

/// How far a task's count may drift from what its tenant knows. Telling the tenant about every
/// allocation is slow when many threads share it.
const REPORT_STEP: usize = 64 * 1024;

#[derive(Debug)]
pub(crate) struct TaskMemory {
    budget: Arc<Budget>,
    mem_used: AtomicUsize,
    reported: AtomicUsize,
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
        }
    }

    pub(crate) fn budget(&self) -> &Arc<Budget> {
        &self.budget
    }

    pub(crate) fn mem_used(&self) -> usize {
        self.mem_used.load(Relaxed)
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
            self.budget
                .mem_used
                .fetch_add(change.cast_signed(), Relaxed);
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
