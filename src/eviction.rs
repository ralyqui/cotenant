use std::{
    collections::BTreeMap,
    mem,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, Ordering::Relaxed},
    },
    task::Waker,
};

use crate::{
    LimitExceeded, Slot, budget::Overrun, memory::TaskMemory, release::release_freed_memory,
};

/// Which task is evicted first when a tenant is over its limit.
///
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

#[derive(Debug, Default)]
pub(crate) struct Eviction {
    chosen: AtomicBool,
    error: OnceLock<LimitExceeded>,
}

impl Eviction {
    pub(crate) fn error(&self) -> Option<LimitExceeded> {
        self.error.get().copied()
    }
}

#[derive(Debug)]
pub(crate) struct Task {
    memory: Arc<TaskMemory>,
    protected: bool,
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
    running: BTreeMap<u64, Arc<Task>>,
    next_id: u64,
    victim: Option<Arc<TaskMemory>>,
    stopping: Vec<Arc<TaskMemory>>,
}

impl Tasks {
    pub(crate) fn set_policy(&mut self, policy: EvictionPolicy) {
        self.policy = policy;
    }

    fn remove(&mut self, id: u64) -> bool {
        let Some(task) = self.running.remove(&id) else {
            return false;
        };
        if !self.is_victim(&task.memory) {
            return false;
        }

        self.victim = None;
        if task.memory.has_children() {
            self.stopping.push(Arc::clone(&task.memory));
        }
        true
    }

    fn is_victim(&self, task: &Arc<TaskMemory>) -> bool {
        self.victim
            .as_ref()
            .is_some_and(|victim| Arc::ptr_eq(victim, task))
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

        let mut tasks = self.running.values().filter(|task| !task.protected);
        let task = match self.policy {
            EvictionPolicy::Largest => tasks.max_by_key(|task| task.memory.mem_used()),
            EvictionPolicy::Newest => tasks.next_back(),
            EvictionPolicy::Oldest => tasks.next(),
            EvictionPolicy::NoEviction => None,
        }?;

        task.memory.eviction().chosen.store(true, Relaxed);
        self.victim = Some(Arc::clone(&task.memory));
        Some(Arc::clone(task))
    }
}

pub(crate) struct RunningTask {
    id: u64,
    task: Arc<Task>,
    slot: Slot,
}

impl RunningTask {
    pub(crate) fn start(slot: Slot, waker: &Waker) -> Self {
        let tenant = slot.tenant();
        let budget = tenant.budget();
        let task = Arc::new(Task {
            memory: Arc::new(TaskMemory::new(Arc::clone(budget))),
            protected: tenant.is_protected(),
            waker: Mutex::new(waker.clone()),
        });

        let mut tasks = budget.tasks();
        let id = tasks.next_id;
        tasks.next_id += 1;
        tasks.running.insert(id, Arc::clone(&task));
        drop(tasks);

        Self { id, task, slot }
    }

    pub(crate) fn memory(&self) -> &Arc<TaskMemory> {
        &self.task.memory
    }

    /// Must come before [`pending_eviction`], or an eviction in between could wake the old waker.
    pub(crate) fn set_waker(&self, waker: &Waker) {
        let mut current = self.task.waker.lock().unwrap();
        if current.will_wake(waker) {
            return;
        }

        let old = mem::replace(&mut *current, waker.clone());
        drop(current);
        drop(old);
    }
}

impl Drop for RunningTask {
    fn drop(&mut self) {
        self.memory().report();
        let budget = self.slot.tenant().budget();
        let was_victim = budget.tasks().remove(self.id);
        if was_victim {
            release_freed_memory();
            budget.evict_if_needed();
        }
    }
}

pub(crate) fn pending_eviction(task: &Arc<TaskMemory>) -> Option<LimitExceeded> {
    let eviction = task.eviction();
    if !eviction.chosen.load(Relaxed) {
        return None;
    }

    let budget = task.budget();
    let mut tasks = budget.tasks();
    if let Some(evicted) = eviction.error() {
        return Some(evicted);
    }
    if !tasks.is_victim(task) {
        return None;
    }

    if let Some(Overrun { used, limit }) = budget.overrun()
        && budget.must_evict(&tasks)
    {
        let evicted = LimitExceeded::Evicted { used, limit };
        return Some(*eviction.error.get_or_init(|| evicted));
    }

    eviction.chosen.store(false, Relaxed);
    tasks.victim = None;
    None
}

/// Returns an error if the current task was evicted.
///
/// Always succeeds on other threads, unless [`bind_to_task`](crate::bind_to_task) was used:
///
/// ```no_run
/// # fn resize(image: Vec<u8>) {}
/// # async fn example(images: Vec<Vec<u8>>) {
/// let work = cotenant::bind_to_task(move || {
///     for image in images {
///         cotenant::check_evicted()?;
///         resize(image);
///     }
///     Ok::<_, cotenant::LimitExceeded>(())
/// });
/// tokio::task::spawn_blocking(work).await;
/// # }
/// ```
pub fn check_evicted() -> Result<(), LimitExceeded> {
    let Some(task) = TaskMemory::current() else {
        return Ok(());
    };

    task.budget().evict_if_needed();
    match pending_eviction(&task) {
        Some(evicted) => Err(evicted),
        None => Ok(()),
    }
}
