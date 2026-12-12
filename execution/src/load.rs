use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use duro_scheduler::Limits;
use duro_state_client::pb::{HotObject, Owner, WorkerLoadSample};
use prost::Message;

const WINDOW: Duration = Duration::from_secs(1);
const TRACKED_BYTES: usize = 8 << 20;

#[derive(Default)]
struct Activity {
    count: u64,
    busy: Duration,
}

struct Window {
    start: Instant,
    active: HashMap<Owner, (Instant, bool)>,
    calls: HashMap<Owner, Activity>,
    tracked: usize,
    busy: Duration,
    previous: Option<WorkerLoadSample>,
}

/// Count execution slot time, including storage waits. Split long jobs at
/// each boundary. An activation uses capacity but is not a method call.
pub(crate) struct Load {
    limits: Limits,
    inner: Mutex<Window>,
}

impl Load {
    pub fn new(limits: Limits) -> Self {
        Self {
            limits,
            inner: Mutex::new(Window {
                start: Instant::now(),
                active: HashMap::new(),
                calls: HashMap::new(),
                tracked: 0,
                busy: Duration::ZERO,
                previous: None,
            }),
        }
    }

    pub fn start(&self, owner: &Owner, call: bool, waiting: usize) {
        let mut w = self.inner.lock().unwrap();
        let now = Instant::now();
        w.close(now, waiting, self.limits);
        if call && (w.tracked < TRACKED_BYTES || w.calls.contains_key(owner)) {
            if !w.calls.contains_key(owner) {
                w.tracked += owner.encoded_len() + 192;
            }
            w.calls.entry(owner.clone()).or_default().count += 1;
        }
        w.active.insert(owner.clone(), (now, call));
    }

    pub fn finish(&self, owner: &Owner) {
        let mut w = self.inner.lock().unwrap();
        let (start, call) = w.active.remove(owner).expect("running job");
        let duration = start.elapsed();
        w.busy += duration;
        if call && let Some(data) = w.calls.get_mut(owner) {
            data.busy += duration;
        }
    }

    pub fn sample(&self, waiting: usize) -> Option<WorkerLoadSample> {
        let mut w = self.inner.lock().unwrap();
        let now = Instant::now();
        w.close(now, waiting, self.limits);
        let mut result = w.previous.clone()?;
        result.age_ms = now.duration_since(w.start).as_millis() as u64;
        Some(result)
    }
}

impl Window {
    fn close(&mut self, now: Instant, waiting: usize, limits: Limits) {
        let elapsed = now.duration_since(self.start);
        if elapsed < WINDOW {
            return;
        }
        for (owner, (start, call)) in &mut self.active {
            let duration = now.duration_since(*start);
            self.busy += duration;
            if *call && let Some(data) = self.calls.get_mut(owner) {
                data.busy += duration;
            }
            *start = now;
        }
        let capacity = elapsed.as_secs_f64() * limits.slots as f64;
        let fraction = |busy: Duration| (busy.as_secs_f64() / capacity).min(1.0);
        let mut hot: Vec<_> = self.calls.drain().collect();
        let order = |a: &(Owner, Activity), b: &(Owner, Activity)| {
            b.1.count
                .cmp(&a.1.count)
                .then_with(|| b.1.busy.cmp(&a.1.busy))
                .then_with(|| a.0.object_id.cmp(&b.0.object_id))
                .then_with(|| a.0.epoch.cmp(&b.0.epoch))
        };
        if hot.len() > 16 {
            hot.select_nth_unstable_by(16, order);
            hot.truncate(16);
        }
        hot.sort_unstable_by(order);
        self.previous = Some(WorkerLoadSample {
            window_ms: elapsed.as_millis().min(u32::MAX as u128) as u32,
            age_ms: 0,
            queue_depth: waiting as u32,
            queue_limit: limits.total as u32,
            busy_fraction: fraction(self.busy),
            hot_objects: hot
                .into_iter()
                .map(|(owner, data)| HotObject {
                    owner: Some(owner),
                    call_count: data.count,
                    busy_fraction: fraction(data.busy),
                })
                .collect(),
        });
        self.tracked = 0;
        self.busy = Duration::ZERO;
        self.start = now;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sample_clips_ongoing_slots_and_only_keeps_the_hottest_sixteen() {
        let load = Load::new(Limits::default());
        let owner = |id: usize| Owner {
            object_id: id.to_string(),
            ..Default::default()
        };
        assert!(load.sample(0).is_none());
        for i in 1..=24 {
            for _ in 0..i {
                load.start(&owner(i), true, 1);
                load.finish(&owner(i));
            }
        }
        let mut w = load.inner.lock().unwrap();
        let start = w.start;
        w.active.insert(owner(0), (start, false));
        w.close(start + WINDOW, 10, load.limits);
        let s = w.previous.as_ref().unwrap();
        assert_eq!(s.queue_depth, 10);
        assert_eq!(s.hot_objects.len(), 16);
        assert!(
            s.hot_objects
                .iter()
                .zip((9..=24).rev())
                .all(|(item, i)| item.call_count == i)
        );
        assert!(s.busy_fraction >= 0.25 && s.busy_fraction <= 1.0);
        w.close(start + 2 * WINDOW, 0, load.limits);
        assert_eq!(w.previous.as_ref().unwrap().busy_fraction, 0.25);
        assert!(w.previous.as_ref().unwrap().hot_objects.is_empty());
    }
}
