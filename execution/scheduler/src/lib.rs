//! Bounded FIFO per object and round-robin scheduling between runnable objects.
//! Admission is synchronous so callers can serialize it with generation changes.
use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::oneshot;

#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub slots: usize,
    pub per_object: usize,
    pub total: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            slots: 4,
            per_object: 100,
            total: 1000,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error {
    InvalidLimits,
    Overloaded,
    Deadline,
    Draining,
    TaskFailed,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Stats {
    pub running: usize,
    pub waiting: usize,
    pub objects: usize,
    /// Integral of the occupied slots over time, including unfinished tasks.
    pub busy: Duration,
}

type Signal = Result<(), Error>;

struct Waiter {
    number: u64,
    deadline: Instant,
    start: oneshot::Sender<Signal>,
}

#[derive(Default)]
struct Lane {
    active: Option<u64>,
    queue: VecDeque<Waiter>,
}

struct State {
    limits: Limits,
    next: u64,
    lanes: HashMap<Arc<str>, Lane>,
    // Exactly one entry for each idle lane that has waiters.
    ready: VecDeque<Arc<str>>,
    waiting: usize,
    running: usize,
    changed: Instant,
    busy: Duration,
}

impl State {
    fn busy_at(&self, now: Instant) -> Duration {
        self.busy + now.duration_since(self.changed) * self.running as u32
    }

    fn account(&mut self, now: Instant) {
        self.busy = self.busy_at(now);
        self.changed = now;
    }

    fn dispatch(&mut self, now: Instant) {
        while self.running < self.limits.slots {
            let Some(key) = self.ready.pop_front() else {
                return;
            };
            let lane = self.lanes.get_mut(&key).expect("ready lane");
            debug_assert!(lane.active.is_none());
            while let Some(w) = lane.queue.pop_front() {
                self.waiting -= 1;
                if w.deadline <= now {
                    let _ = w.start.send(Err(Error::Deadline));
                } else if w.start.send(Ok(())).is_ok() {
                    lane.active = Some(w.number);
                    self.running += 1;
                    break;
                }
            }
            if lane.active.is_none() {
                self.lanes.remove(&key);
            }
        }
    }

    fn release(&mut self, key: &Arc<str>, number: u64) {
        let now = Instant::now();
        self.account(now);
        let Some(lane) = self.lanes.get_mut(key) else {
            return;
        };
        if lane.active == Some(number) {
            lane.active = None;
            self.running -= 1;
            if lane.queue.is_empty() {
                self.lanes.remove(key);
            } else {
                self.ready.push_back(key.clone());
            }
        } else if let Some(position) = lane.queue.iter().position(|w| w.number == number) {
            lane.queue.remove(position);
            self.waiting -= 1;
            if lane.active.is_none() && lane.queue.is_empty() {
                self.lanes.remove(key);
                self.ready.retain(|candidate| candidate != key);
            }
        }
        self.dispatch(now);
    }
}

#[derive(Clone)]
pub struct Scheduler(Arc<Mutex<State>>);

impl Scheduler {
    pub fn new(limits: Limits) -> Result<Self, Error> {
        if limits.slots == 0
            || limits.slots > u32::MAX as usize
            || limits.per_object == 0
            || limits.per_object >= limits.total
        {
            return Err(Error::InvalidLimits);
        }
        Ok(Self(Arc::new(Mutex::new(State {
            limits,
            next: 0,
            lanes: HashMap::new(),
            ready: VecDeque::new(),
            waiting: 0,
            running: 0,
            changed: Instant::now(),
            busy: Duration::ZERO,
        }))))
    }

    /// Reject excess work without allocating an async task for it.
    pub fn admit(&self, id: &str, deadline: Instant) -> Result<Ticket, Error> {
        let mut state = self.0.lock().unwrap();
        let now = Instant::now();
        if now >= deadline {
            return Err(Error::Deadline);
        }
        let existing = state.lanes.get_key_value(id);
        let immediate = state.running < state.limits.slots && existing.is_none();
        if !immediate
            && (state.waiting == state.limits.total
                || existing.is_some_and(|(_, lane)| lane.queue.len() == state.limits.per_object))
        {
            return Err(Error::Overloaded);
        }
        let key = existing.map_or_else(|| Arc::from(id), |(key, _)| key.clone());
        state.account(now);
        let number = state.next;
        state.next = state.next.wrapping_add(1);
        let lane = state.lanes.entry(key.clone()).or_default();
        let signal = if immediate {
            lane.active = Some(number);
            state.running += 1;
            None
        } else {
            let (start, signal) = oneshot::channel();
            let ready = lane.active.is_none() && lane.queue.is_empty();
            lane.queue.push_back(Waiter {
                number,
                deadline,
                start,
            });
            if ready {
                state.ready.push_back(key.clone());
            }
            state.waiting += 1;
            Some(signal)
        };
        Ok(Ticket {
            scheduler: self.clone(),
            key,
            number,
            deadline,
            admitted: now,
            signal,
        })
    }

    /// Caller first closes admission for the generation under its own lock.
    /// Queued callers receive an explicit error. Returns true if an already
    /// dispatched task still owns this ID, including any commit in flight.
    pub fn drain_waiters(&self, id: &str) -> bool {
        let mut state = self.0.lock().unwrap();
        let Some(lane) = state.lanes.get_mut(id) else {
            return false;
        };
        let active = lane.active.is_some();
        let queue = std::mem::take(&mut lane.queue);
        state.waiting -= queue.len();
        if !active {
            state.ready.retain(|candidate| &**candidate != id);
            state.lanes.remove(id);
        }
        drop(state);
        for w in queue {
            let _ = w.start.send(Err(Error::Draining));
        }
        active
    }

    pub fn stats(&self) -> Stats {
        let state = self.0.lock().unwrap();
        Stats {
            waiting: state.waiting,
            running: state.running,
            objects: state.lanes.len(),
            busy: state.busy_at(Instant::now()),
        }
    }
}

#[must_use = "dropping an unstarted ticket cancels admission"]
pub struct Ticket {
    scheduler: Scheduler,
    key: Arc<str>,
    number: u64,
    deadline: Instant,
    admitted: Instant,
    signal: Option<oneshot::Receiver<Signal>>,
}

impl Ticket {
    /// An RPC may disappear while its write is on the wire. Waiters are
    /// cancellable. Once started, only completion of the job releases the ID.
    /// The job enforces its own execution and RPC deadlines.
    pub async fn run<F, T>(mut self, job: F) -> Result<T, Error>
    where
        F: Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        if let Some(signal) = self.signal.take() {
            tokio::time::timeout_at(self.deadline.into(), signal)
                .await
                .map_err(|_| Error::Deadline)?
                .map_err(|_| Error::TaskFailed)??;
        }
        tokio::spawn(async move {
            let guard = self;
            if Instant::now() >= guard.deadline {
                return Err(Error::Deadline);
            }
            let result = job.await;
            drop(guard);
            Ok(result)
        })
        .await
        .map_err(|_| Error::TaskFailed)?
    }

    pub fn admitted(&self) -> Instant {
        self.admitted
    }
}

impl Drop for Ticket {
    fn drop(&mut self) {
        self.scheduler
            .0
            .lock()
            .unwrap()
            .release(&self.key, self.number);
    }
}
