use std::{
    collections::BTreeMap,
    pin::Pin,
    sync::{Arc, Mutex, OnceLock},
    task::{Context, Poll, Waker},
    thread::{self, Thread},
};

use crate::{Slot, Tenant, budget::Budget};

/// The tenants that tasks are waiting for, by address.
static WAITED_FOR: Mutex<BTreeMap<usize, Arc<Budget>>> = Mutex::new(BTreeMap::new());
static NOTIFIER: OnceLock<Thread> = OnceLock::new();

/// Memory can be freed while a runtime holds its own locks, where waking a task could deadlock.
/// So the allocator only unparks a thread that does the waking.
pub(crate) fn notify() {
    if let Some(notifier) = NOTIFIER.get() {
        notifier.unpark();
    }
}

fn start_notifier() {
    NOTIFIER.get_or_init(|| {
        thread::Builder::new()
            .name("cotenant".into())
            .spawn(wake_waiters)
            .expect("failed to start the thread that wakes waiting tasks")
            .thread()
            .clone()
    });
}

fn wake_waiters() {
    loop {
        for waker in next_wakers() {
            waker.wake();
        }
        thread::park();
    }
}

fn next_wakers() -> Vec<Waker> {
    let mut waited_for = WAITED_FOR.lock().unwrap();
    waited_for.retain(|_, budget| budget.waiters() > 0);

    waited_for
        .values()
        .filter(|budget| budget.has_room())
        .filter_map(|budget| budget.queue().first_waker())
        .collect()
}

#[derive(Debug, Default)]
pub(crate) struct Queue {
    waiting: BTreeMap<u64, Waker>,
    next_id: u64,
}

impl Queue {
    fn first_id(&self) -> Option<u64> {
        self.waiting.keys().next().copied()
    }

    fn first_waker(&self) -> Option<Waker> {
        self.waiting.values().next().cloned()
    }

    fn new_id(&mut self) -> u64 {
        self.next_id += 1;
        self.next_id
    }
}

pub(crate) struct Ready {
    tenant: Tenant,
    id: Option<u64>,
}

impl Ready {
    pub(crate) fn new(tenant: Tenant) -> Self {
        Self { tenant, id: None }
    }

    fn try_take_slot(&mut self) -> Option<Slot> {
        let budget = self.tenant.budget();
        let queue = budget.queue();
        let is_next = queue.first_id() == self.id;
        if !is_next || !budget.is_below_soft_limit() {
            return None;
        }

        let slot = Slot::take(&self.tenant).ok()?;
        drop(queue);
        self.leave_queue();
        Some(slot)
    }

    fn wait_in_queue(&mut self, waker: Waker) {
        let budget = self.tenant.budget();
        let mut queue = budget.queue();
        let id = *self.id.get_or_insert_with(|| {
            budget.add_waiter();
            queue.new_id()
        });
        let replaced = queue.waiting.insert(id, waker);
        drop(queue);
        drop(replaced);

        let address = Arc::as_ptr(budget).addr();
        WAITED_FOR
            .lock()
            .unwrap()
            .insert(address, Arc::clone(budget));
    }

    fn leave_queue(&mut self) {
        let Some(id) = self.id.take() else {
            return;
        };

        let budget = self.tenant.budget();
        let waker = budget.queue().waiting.remove(&id);
        drop(waker);
        budget.remove_waiter();
        // There could be room for the next one too.
        notify();
    }
}

impl Future for Ready {
    type Output = Slot;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Slot> {
        if let Some(slot) = self.try_take_slot() {
            return Poll::Ready(slot);
        }

        start_notifier();
        self.wait_in_queue(cx.waker().clone());
        // Room could have appeared just before joining the queue.
        match self.try_take_slot() {
            Some(slot) => Poll::Ready(slot),
            None => Poll::Pending,
        }
    }
}

impl Drop for Ready {
    fn drop(&mut self) {
        self.leave_queue();
    }
}
