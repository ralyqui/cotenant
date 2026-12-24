use std::{
    hint::black_box,
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicIsize, Ordering::Relaxed},
    },
};

use crate::{
    eviction::Tasks,
    memory::{Scope, TaskMemory},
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

    pub(crate) fn change_mem_used(&self, change: isize) {
        self.mem_used.fetch_add(change, Relaxed);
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

    pub(crate) fn tasks(&self) -> MutexGuard<'_, Tasks> {
        self.tasks.lock().unwrap()
    }

    pub(crate) fn evict_if_needed(&self) {
        if self.overrun().is_none() {
            return;
        }
        let victim = {
            let mut tasks = self.tasks();
            if !self.must_evict(&tasks) {
                return;
            }
            tasks.choose_victim()
        };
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
