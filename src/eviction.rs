use std::{
    collections::BTreeMap,
    mem,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering::Relaxed},
    },
    task::Waker,
};

use crate::{
    LimitExceeded,
    budget::{Budget, Overrun},
    memory::TaskMemory,
};

/// New tasks are refused with every policy.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum EvictionPolicy {
    #[default]
    Largest,
    Newest,
    Oldest,
    /// Running tasks can go further over the limit.
    NoEviction,
}

#[derive(Debug)]
pub(crate) struct Task {
    memory: Arc<TaskMemory>,
    protected: bool,
    chosen: AtomicBool,
    waker: Mutex<Waker>,
}

impl Task {
    pub(crate) fn wake(&self) {
        // Waking can poll the task right away, which needs the lock.
        let waker = self.waker.lock().unwrap().clone();
        waker.wake();
    }
}

#[derive(Debug, Default)]
pub(crate) struct Tasks {
    policy: EvictionPolicy,
    limit: Option<usize>,
    running: BTreeMap<u64, Arc<Task>>,
    next_id: u64,
    victim: Option<u64>,
    stopping: Vec<Arc<TaskMemory>>,
}

impl Tasks {
    pub(crate) fn set_policy(&mut self, policy: EvictionPolicy) {
        self.policy = policy;
    }

    pub(crate) fn set_limit(&mut self, limit: usize) {
        self.limit = Some(limit);
    }

    fn remove(&mut self, id: u64) -> bool {
        let task = self.running.remove(&id);
        if self.victim != Some(id) {
            return false;
        }

        self.victim = None;
        if let Some(task) = task
            && task.memory.has_children()
        {
            self.stopping.push(Arc::clone(&task.memory));
        }
        true
    }

    pub(crate) fn stopping_memory(&self) -> usize {
        self.stopping.iter().map(|memory| memory.mem_used()).sum()
    }

    pub(crate) fn remove_stopping(&mut self, ended: &Arc<TaskMemory>) {
        self.stopping.retain(|memory| !Arc::ptr_eq(memory, ended));
    }

    pub(crate) fn choose_victim(&mut self) -> Option<Arc<Task>> {
        if self.victim.is_some() {
            return None;
        }

        let mut tasks = self.running.iter().filter(|(_, task)| !task.protected);
        let (&id, task) = match self.policy {
            EvictionPolicy::Largest => tasks.max_by_key(|(_, task)| task.memory.mem_used()),
            EvictionPolicy::Newest => tasks.next_back(),
            EvictionPolicy::Oldest => tasks.next(),
            EvictionPolicy::NoEviction => None,
        }?;

        task.chosen.store(true, Relaxed);
        self.victim = Some(id);
        Some(Arc::clone(task))
    }
}

#[derive(Debug)]
pub(crate) struct RunningTask {
    id: u64,
    task: Arc<Task>,
}

impl RunningTask {
    pub(crate) fn start(
        budget: &Arc<Budget>,
        protected: bool,
        waker: &Waker,
    ) -> Result<Self, LimitExceeded> {
        if let Some(Overrun { used, limit }) = budget.overrun() {
            return Err(LimitExceeded::Refused { used, limit });
        }

        let task = Arc::new(Task {
            memory: Arc::new(TaskMemory::new(Arc::clone(budget))),
            protected,
            chosen: AtomicBool::new(false),
            waker: Mutex::new(waker.clone()),
        });

        let mut tasks = budget.tasks();
        if let Some(limit) = tasks.limit
            && tasks.running.len() >= limit
        {
            return Err(LimitExceeded::TooManyTasks { limit });
        }

        let id = tasks.next_id;
        tasks.next_id += 1;
        tasks.running.insert(id, Arc::clone(&task));
        Ok(Self { id, task })
    }

    pub(crate) fn memory(&self) -> &Arc<TaskMemory> {
        &self.task.memory
    }

    /// Must come before `pending_eviction`, or an eviction in between could wake the old waker.
    pub(crate) fn set_waker(&self, waker: &Waker) {
        let mut current = self.task.waker.lock().unwrap();
        if current.will_wake(waker) {
            return;
        }

        let old = mem::replace(&mut *current, waker.clone());
        drop(current);
        drop(old);
    }

    pub(crate) fn pending_eviction(&self) -> Option<LimitExceeded> {
        if !self.task.chosen.load(Relaxed) {
            return None;
        }

        let budget = self.memory().budget();
        let mut tasks = budget.tasks();
        if let Some(Overrun { used, limit }) = budget.overrun()
            && budget.must_evict(&tasks)
        {
            return Some(LimitExceeded::Evicted { used, limit });
        }

        self.task.chosen.store(false, Relaxed);
        tasks.victim = None;
        None
    }
}

impl Drop for RunningTask {
    fn drop(&mut self) {
        self.memory().report();
        let budget = self.memory().budget();
        let was_victim = budget.tasks().remove(self.id);
        if was_victim {
            budget.evict_if_needed();
        }
    }
}
