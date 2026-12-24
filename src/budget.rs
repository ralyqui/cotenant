use std::{
    hint::black_box,
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicIsize, AtomicUsize, Ordering::SeqCst},
    },
};

use crate::{
    LimitExceeded,
    eviction::Tasks,
    memory::{Scope, TaskMemory},
    ready::{self, Queue},
};

pub(crate) struct Overrun {
    pub(crate) used: usize,
    pub(crate) limit: usize,
}

#[derive(Debug)]
#[repr(align(128))] // Keeps busy tenants off each other's cache lines.
pub(crate) struct Budget {
    mem_used: AtomicIsize,
    mem_limit: usize,
    soft_limit: AtomicUsize,
    task_limit: AtomicUsize,
    slots_taken: AtomicUsize,
    waiters: AtomicUsize,
    queue: Mutex<Queue>,
    tasks: Mutex<Tasks>,
}

impl Budget {
    pub(crate) fn new(mem_limit: usize) -> Self {
        Self {
            mem_used: AtomicIsize::new(0),
            mem_limit,
            soft_limit: AtomicUsize::new(mem_limit - mem_limit / 5),
            task_limit: AtomicUsize::new(usize::MAX),
            slots_taken: AtomicUsize::new(0),
            waiters: AtomicUsize::new(0),
            queue: Mutex::default(),
            tasks: Mutex::default(),
        }
    }

    pub(crate) fn mem_used(&self) -> usize {
        // Tasks can report a decrease before the increase it belongs to.
        self.mem_used.load(SeqCst).max(0).cast_unsigned()
    }

    pub(crate) fn change_mem_used(&self, change: isize) {
        // `SeqCst`, so that this can't miss a waiter that hasn't seen the change.
        self.mem_used.fetch_add(change, SeqCst);
        if change < 0 && self.is_below_soft_limit() {
            self.notify_waiters();
        }
    }

    pub(crate) fn set_soft_limit(&self, bytes: usize) {
        assert!(
            bytes <= self.mem_limit,
            "the soft limit must not be higher than the memory limit"
        );
        self.soft_limit.store(bytes, SeqCst);
        self.notify_waiters();
    }

    pub(crate) fn set_task_limit(&self, tasks: usize) {
        self.task_limit.store(tasks, SeqCst);
        self.notify_waiters();
    }

    #[allow(deprecated, reason = "the new name, `try_update`, needs Rust 1.95")]
    pub(crate) fn take_slot(&self) -> Result<(), LimitExceeded> {
        let limit = self.task_limit.load(SeqCst);
        self.slots_taken
            .fetch_update(SeqCst, SeqCst, |taken| (taken < limit).then_some(taken + 1))
            .map(drop)
            .map_err(|_| LimitExceeded::TooManyTasks { limit })
    }

    pub(crate) fn free_slot(&self) {
        self.slots_taken.fetch_sub(1, SeqCst);
        self.notify_waiters();
    }

    pub(crate) fn is_below_soft_limit(&self) -> bool {
        self.mem_used() <= self.soft_limit.load(SeqCst)
    }

    pub(crate) fn has_room(&self) -> bool {
        let has_slot = self.slots_taken.load(SeqCst) < self.task_limit.load(SeqCst);
        has_slot && self.is_below_soft_limit()
    }

    pub(crate) fn add_waiter(&self) {
        self.waiters.fetch_add(1, SeqCst);
    }

    pub(crate) fn remove_waiter(&self) {
        self.waiters.fetch_sub(1, SeqCst);
    }

    pub(crate) fn has_waiters(&self) -> bool {
        self.waiters.load(SeqCst) > 0
    }

    fn notify_waiters(&self) {
        if self.has_waiters() {
            ready::notify();
        }
    }

    pub(crate) fn mem_limit(&self) -> usize {
        self.mem_limit
    }

    pub(crate) fn overrun(&self) -> Option<Overrun> {
        let (used, limit) = (self.mem_used(), self.mem_limit);
        (used > limit).then_some(Overrun { used, limit })
    }

    pub(crate) fn must_evict(&self, tasks: &Tasks) -> bool {
        self.mem_used().saturating_sub(tasks.stopping_memory()) > self.mem_limit
    }

    pub(crate) fn queue(&self) -> MutexGuard<'_, Queue> {
        self.queue.lock().unwrap()
    }

    pub(crate) fn tasks(&self) -> MutexGuard<'_, Tasks> {
        self.tasks.lock().unwrap()
    }

    pub(crate) fn evict_if_needed(&self) {
        if self.overrun().is_none() {
            return;
        }

        let mut tasks = self.tasks();
        if !self.must_evict(&tasks) {
            return;
        }
        let victim = tasks.choose_victim();
        drop(tasks);

        if let Some(task) = victim {
            task.wake();
        }
    }

    pub(crate) fn is_charged_for_allocations(self: &Arc<Self>) -> bool {
        let scope = Scope::enter(&Arc::new(TaskMemory::new(Arc::clone(self))));
        let _probe = black_box(Box::new(0u8));
        drop(scope);
        self.mem_used() > 0
    }
}
