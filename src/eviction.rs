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

/// Which running task is evicted first while a tenant is over its limit.
///
/// New tasks are refused with every policy.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum EvictionPolicy {
    /// The task using the most memory.
    #[default]
    Largest,
    /// The task that started last.
    Newest,
    /// The task that started first.
    Oldest,
    /// Running tasks are never evicted, and can go further over the limit.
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
    /// Ordered by when they started.
    running: BTreeMap<u64, Arc<Task>>,
    next_id: u64,
    victim: Option<u64>,
}

impl Tasks {
    pub(crate) fn set_policy(&mut self, policy: EvictionPolicy) {
        self.policy = policy;
    }

    pub(crate) fn set_limit(&mut self, limit: usize) {
        self.limit = Some(limit);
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
        if !current.will_wake(waker) {
            let old = mem::replace(&mut *current, waker.clone());
            drop(current);
            drop(old);
        }
    }

    pub(crate) fn pending_eviction(&self) -> Option<Overrun> {
        if !self.task.chosen.load(Relaxed) {
            return None;
        }
        let budget = self.memory().budget();
        let mut tasks = budget.tasks();
        let overrun = budget.overrun();
        if overrun.is_none() {
            self.task.chosen.store(false, Relaxed);
            tasks.victim = None;
        }
        overrun
    }
}

impl Drop for RunningTask {
    fn drop(&mut self) {
        self.memory().report();
        let budget = self.memory().budget();
        let was_victim = {
            let mut tasks = budget.tasks();
            tasks.running.remove(&self.id);
            tasks.victim.take_if(|victim| *victim == self.id).is_some()
        };
        if was_victim {
            budget.evict_if_needed();
        }
    }
}
