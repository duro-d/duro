//! One clock thread per execution runtime, independent of Tokio scheduling.
//! A stalled network executor or a cancelled caller cannot disarm a running
//! isolate. No timer owns the runtime or accesses the isolate directly.
use std::collections::BTreeMap;
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::Instant;

use deno_core::v8::IsolateHandle;

use crate::{Error, Result};

type Key = (Instant, u64);

#[derive(Default)]
struct Timers {
    next: u64,
    armed: BTreeMap<Key, IsolateHandle>,
    stopped: bool,
}

#[derive(Default)]
struct Clock {
    timers: Mutex<Timers>,
    wake: Condvar,
}

impl Clock {
    fn run(&self) {
        let mut timers = self.timers.lock().unwrap();
        while !timers.stopped {
            let Some((&(end, _), _)) = timers.armed.first_key_value() else {
                timers = self.wake.wait(timers).unwrap();
                continue;
            };
            let remaining = end.saturating_duration_since(Instant::now());
            if !remaining.is_zero() {
                timers = self.wake.wait_timeout(timers, remaining).unwrap().0;
                continue;
            }
            let (_, handle) = timers.armed.pop_first().unwrap();
            drop(timers);
            handle.terminate_execution();
            timers = self.timers.lock().unwrap();
        }
    }
}

pub(super) struct Watchdog {
    clock: Arc<Clock>,
    thread: Option<thread::JoinHandle<()>>,
}

impl Watchdog {
    pub fn new() -> Result<Self> {
        let clock = Arc::<Clock>::default();
        let observer = clock.clone();
        let thread = thread::Builder::new()
            .name("duro-watchdog".into())
            .spawn(move || observer.run())
            .map_err(|_| Error::Internal)?;
        Ok(Self {
            clock,
            thread: Some(thread),
        })
    }

    pub fn arm(&self, end: Instant, handle: IsolateHandle) -> Guard<'_> {
        let mut timers = self.clock.timers.lock().unwrap();
        let key = (end, timers.next);
        timers.next = timers.next.wrapping_add(1);
        timers.armed.insert(key, handle);
        self.clock.wake.notify_one();
        Guard {
            clock: &self.clock,
            key,
        }
    }
}

impl Drop for Watchdog {
    fn drop(&mut self) {
        self.clock.timers.lock().unwrap().stopped = true;
        self.clock.wake.notify_one();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

pub(super) struct Guard<'a> {
    clock: &'a Clock,
    key: Key,
}

impl Drop for Guard<'_> {
    fn drop(&mut self) {
        self.clock.timers.lock().unwrap().armed.remove(&self.key);
        // No need to wake up early when a deadline disappears. Insertion
        // and shutdown will wake the clock if necessary.
    }
}
