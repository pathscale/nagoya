use alloc::boxed::Box;
use alloc::collections::VecDeque;
use alloc::sync::{Arc, Weak};
use alloc::task::Wake;
use alloc::vec::Vec;
use core::future::Future;
use core::pin::Pin;
use core::sync::atomic::{AtomicBool, Ordering};
use core::task::{Context, Poll, Waker};

use spin::Mutex;

use super::{Builder, EkoHost};
use crate::sync::Notify;

type LocalFuture = Pin<Box<dyn Future<Output = ()>>>;
type Factory = Box<dyn FnOnce() -> LocalFuture + Send>;

/// A runtime whose lanes each own and drive their local futures.
pub struct LocalRuntime {
    lanes: Vec<Arc<Lane>>,
}

/// Why a local task factory was rejected.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LocalAdmissionError {
    /// The lane index is outside this runtime.
    InvalidLane,
    /// The lane has used all its queued and live task slots.
    Full,
    /// The runtime is shutting down.
    Closed,
}

/// The reason for rejection and the uncalled factory.
pub struct LocalRejected<F> {
    /// Why admission failed.
    pub reason: LocalAdmissionError,
    /// The original factory, available for retry or disposal.
    pub factory: F,
}

/// A cancellation handle for an admitted local task. Dropping it requests cancellation.
#[must_use]
pub struct LocalTask {
    ticket: Arc<Ticket>,
}

impl LocalTask {
    /// Request cancellation. A factory or poll already starting may finish its turn.
    pub fn cancel(&self) {
        self.ticket.cancelled.store(true, Ordering::Release);
        self.ticket.wake_by_ref();
    }

    /// Whether the owner has disposed of the factory or future and released its slot.
    pub fn is_finished(&self) -> bool {
        self.ticket.done.load(Ordering::Acquire)
    }

    /// Wait for completion or cancellation, including owner-side destruction.
    pub async fn finished(&self) {
        let notified = self.ticket.finished.notified();
        if !self.is_finished() {
            notified.await;
        }
    }
}

impl Drop for LocalTask {
    fn drop(&mut self) {
        self.cancel();
    }
}

impl LocalRuntime {
    pub(super) fn start(builder: &Builder, capacity: usize) -> Self {
        assert!(capacity > 0, "local lane capacity must be positive");
        let count = builder.workers.max(1);
        let host = Arc::new(EkoHost::new(count));
        let runtime = Self {
            lanes: (0..count)
                .map(|id| Arc::new(Lane::new(id, host.clone(), capacity)))
                .collect(),
        };
        for lane in &runtime.lanes {
            let lane = lane.clone();
            builder.start_thread(move || lane.run(capacity));
        }
        runtime
    }

    /// Admit a factory to a zero-based lane without waiting for space.
    ///
    /// Only the factory crosses threads. The selected lane calls it, pins
    /// the resulting future and owns every poll and its destruction.
    pub fn try_spawn_on<F, Fut>(&self, lane: usize, factory: F) -> Result<LocalTask, LocalRejected<F>>
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = ()> + 'static,
    {
        let Some(lane) = self.lanes.get(lane) else {
            return Err(LocalRejected {
                reason: LocalAdmissionError::InvalidLane,
                factory,
            });
        };
        let mut state = lane.state.lock();
        if state.closed {
            return Err(LocalRejected {
                reason: LocalAdmissionError::Closed,
                factory,
            });
        }
        let Some(index) = state.free.pop() else {
            return Err(LocalRejected {
                reason: LocalAdmissionError::Full,
                factory,
            });
        };
        let ticket = Arc::new(Ticket {
            lane: Arc::downgrade(lane),
            index,
            cancelled: AtomicBool::new(false),
            done: AtomicBool::new(false),
            finished: Notify::new(),
        });
        state.slots[index] = Some(Entry {
            ticket: ticket.clone(),
            factory: Some(Box::new(move || -> LocalFuture { Box::pin(factory()) })),
            queued: false,
        });
        state.enqueue(index);
        drop(state);
        lane.host.unpark_slot(lane.id);
        Ok(LocalTask { ticket })
    }

    /// Close admission and request cancellation of every admitted task.
    ///
    /// Returns immediately. Retained task handles can await owner-side cleanup.
    pub fn shutdown(&self) {
        for lane in &self.lanes {
            lane.close();
        }
    }
}

impl Drop for LocalRuntime {
    fn drop(&mut self) {
        self.shutdown();
    }
}

struct Ticket {
    lane: Weak<Lane>,
    index: usize,
    cancelled: AtomicBool,
    done: AtomicBool,
    finished: Notify,
}

impl Wake for Ticket {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let Some(lane) = self.lane.upgrade() else {
            return;
        };
        let mut state = lane.state.lock();
        // A late wake may address a recycled index. Only its original
        // admission can enqueue it. The ticket carries no future.
        if state.slots[self.index]
            .as_ref()
            .is_some_and(|entry| Arc::ptr_eq(&entry.ticket, self))
            && state.enqueue(self.index)
        {
            drop(state);
            lane.host.unpark_slot(lane.id);
        }
    }
}

struct Entry {
    ticket: Arc<Ticket>,
    factory: Option<Factory>,
    queued: bool,
}

struct State {
    closed: bool,
    slots: Vec<Option<Entry>>,
    free: Vec<usize>,
    ready: VecDeque<usize>,
}

impl State {
    fn enqueue(&mut self, index: usize) -> bool {
        let entry = self.slots[index].as_mut().expect("admitted local task");
        if entry.queued {
            return false;
        }
        entry.queued = true;
        self.ready.push_back(index);
        true
    }
}

struct Lane {
    id: usize,
    host: Arc<EkoHost>,
    state: Mutex<State>,
}

impl Lane {
    fn new(id: usize, host: Arc<EkoHost>, capacity: usize) -> Self {
        Self {
            id,
            host,
            state: Mutex::new(State {
                closed: false,
                slots: (0..capacity).map(|_| None).collect(),
                free: (0..capacity).rev().collect(),
                ready: VecDeque::with_capacity(capacity),
            }),
        }
    }

    fn close(&self) {
        let mut state = self.state.lock();
        if state.closed {
            return;
        }
        state.closed = true;
        for index in 0..state.slots.len() {
            if let Some(entry) = &state.slots[index] {
                entry.ticket.cancelled.store(true, Ordering::Release);
                state.enqueue(index);
            }
        }
        drop(state);
        self.host.unpark_slot(self.id);
    }

    fn run(&self, capacity: usize) {
        // This storage is created inside one runtime thread and stays there.
        let mut futures: Vec<Option<LocalFuture>> = (0..capacity).map(|_| None).collect();
        loop {
            let (index, ticket, factory) = {
                let mut state = self.state.lock();
                match state.ready.pop_front() {
                    Some(index) => {
                        let entry = state.slots[index].as_mut().expect("queued local task");
                        entry.queued = false;
                        (index, entry.ticket.clone(), entry.factory.take())
                    }
                    None if state.closed => return,
                    None => {
                        drop(state);
                        // EkoHost retains an unpark delivered before park.
                        self.host.park_slot(self.id);
                        continue;
                    }
                }
            };

            let future = &mut futures[index];
            if ticket.cancelled.load(Ordering::Acquire) {
                drop(factory);
            } else {
                if let Some(factory) = factory {
                    *future = Some(factory());
                }
                let waker = Waker::from(ticket.clone());
                if let Poll::Pending = future
                    .as_mut()
                    .expect("started local task")
                    .as_mut()
                    .poll(&mut Context::from_waker(&waker))
                {
                    continue;
                }
            }

            drop(future.take());
            let mut state = self.state.lock();
            let entry = state.slots[index].take().expect("retiring local task");
            // A wake during the final poll or destructor may have enqueued it.
            if entry.queued {
                state.ready.retain(|&queued| queued != index);
            }
            state.free.push(index);
            drop(state);
            ticket.done.store(true, Ordering::Release);
            ticket.finished.notify_waiters();
        }
    }
}
