use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use duro_scheduler::{Error, Limits, Scheduler, Ticket};
use tokio::sync::{Barrier, oneshot};
use tokio::time::timeout;

fn scheduler(slots: usize) -> Scheduler {
    Scheduler::new(Limits {
        slots,
        ..Limits::default()
    })
    .unwrap()
}

fn end() -> Instant {
    Instant::now() + Duration::from_secs(10)
}

fn ticket(s: &Scheduler, id: &str) -> Ticket {
    s.admit(id, end()).unwrap()
}

fn idle(s: &Scheduler) {
    let count = s.stats();
    assert_eq!((count.objects, count.running, count.waiting), (0, 0, 0));
}

#[test]
fn full_limits_and_admission_recovery() {
    let s = scheduler(2);
    let active = ticket(&s, "popular");
    let popular: Vec<_> = (0..100).map(|_| ticket(&s, "popular")).collect();
    assert!(matches!(s.admit("popular", end()), Err(Error::Overloaded)));
    let independent = ticket(&s, "independent");
    let rest: Vec<_> = (0..900).map(|id| ticket(&s, &id.to_string())).collect();
    assert_eq!(s.stats().waiting, 1000);
    assert_eq!(s.stats().running, 2);
    assert!(matches!(s.admit("another", end()), Err(Error::Overloaded)));
    drop(rest);
    drop(popular);
    drop((active, independent));
    idle(&s);
    drop(ticket(&s, "popular"));
    idle(&s);
}

#[test]
fn invalid_limits_and_expired_admission() {
    let limits = Limits::default();
    for config in [
        Limits { slots: 0, ..limits },
        Limits {
            per_object: 0,
            ..limits
        },
        Limits {
            total: limits.per_object,
            ..limits
        },
    ] {
        assert!(matches!(Scheduler::new(config), Err(Error::InvalidLimits)));
    }
    let s = scheduler(1);
    assert!(matches!(
        s.admit("expired", Instant::now()),
        Err(Error::Deadline)
    ));
    idle(&s);
}

#[tokio::test]
async fn rotation_and_fifo_are_independent_of_poll_order() {
    let s = scheduler(1);
    let first = ticket(&s, "A");
    let entries =
        [("A", 1), ("A", 2), ("B", 3), ("B", 4), ("C", 5)].map(|(key, n)| (ticket(&s, key), n));
    let order = Arc::new(Mutex::new(Vec::new()));
    let handles: Vec<_> = entries
        .into_iter()
        .rev()
        .map(|(entry, n)| {
            let order = order.clone();
            tokio::spawn(entry.run(async move { order.lock().unwrap().push(n) }))
        })
        .collect();
    drop(first);
    for handle in handles {
        handle.await.unwrap().unwrap();
    }
    assert_eq!(*order.lock().unwrap(), [3, 5, 1, 4, 2]);
    idle(&s);
}

#[tokio::test]
async fn distinct_ids_make_progress_in_parallel() {
    let s = scheduler(2);
    let barrier = Arc::new(Barrier::new(3));
    let mut tasks = Vec::new();
    for id in ["one", "two"] {
        let barrier = barrier.clone();
        tasks.push(tokio::spawn(
            ticket(&s, id).run(async move { barrier.wait().await }),
        ));
    }
    timeout(Duration::from_secs(1), barrier.wait())
        .await
        .unwrap();
    for task in tasks {
        task.await.unwrap().unwrap();
    }
    assert!(s.stats().busy > Duration::ZERO);
    idle(&s);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn saturated_lanes_never_overlap_or_lose_an_entry() {
    let s = scheduler(4);
    let mut tasks = Vec::new();
    let counters: Vec<_> = (0..10)
        .map(|_| Arc::new((AtomicUsize::new(0), AtomicUsize::new(0))))
        .collect();
    for n in 0..100 {
        for (i, pair) in counters.iter().enumerate() {
            let pair = pair.clone();
            tasks.push(tokio::spawn(ticket(&s, &i.to_string()).run(async move {
                assert_eq!(pair.0.fetch_add(1, Ordering::SeqCst), 0);
                assert_eq!(pair.1.fetch_add(1, Ordering::SeqCst), n);
                tokio::task::yield_now().await;
                assert_eq!(pair.0.fetch_sub(1, Ordering::SeqCst), 1);
            })));
        }
    }
    for task in tasks {
        task.await.unwrap().unwrap();
    }
    assert!(counters.iter().all(|p| p.1.load(Ordering::SeqCst) == 100));
    idle(&s);
}

#[tokio::test]
async fn cancellation_of_caller_keeps_inflight_commit_serialized() {
    let s = scheduler(2);
    let (active, started) = oneshot::channel();
    let (finish, release) = oneshot::channel::<()>();
    let original = tokio::spawn(ticket(&s, "x").run(async move {
        active.send(()).unwrap();
        release.await.unwrap();
    }));
    started.await.unwrap();
    original.abort();
    assert!(original.await.unwrap_err().is_cancelled());
    let next = tokio::spawn(ticket(&s, "x").run(async { 42 }));
    tokio::task::yield_now().await;
    assert!(!next.is_finished());
    assert_eq!(s.stats().waiting, 1);
    assert_eq!(ticket(&s, "y").run(async { 7 }).await, Ok(7));
    finish.send(()).unwrap();
    assert_eq!(next.await.unwrap(), Ok(42));
    idle(&s);
}

#[tokio::test]
async fn admission_cancellation_deadline_and_drain_are_distinct() {
    let s = scheduler(1);
    let active = ticket(&s, "A");
    let removed = ticket(&s, "A");
    let waiting = ticket(&s, "A");
    let idle_lane = ticket(&s, "B");
    let to_expire = s
        .admit("C", Instant::now() + Duration::from_millis(20))
        .unwrap();
    drop(removed);
    assert_eq!(s.stats().waiting, 3);
    assert_eq!(
        to_expire.run(async { unreachable!() }).await,
        Err(Error::Deadline)
    );
    assert_eq!(s.stats().waiting, 2);
    assert!(s.drain_waiters("A"));
    assert!(!s.drain_waiters("B"));
    assert_eq!(s.stats().waiting, 0);
    assert_eq!(waiting.run(async { 1 }).await, Err(Error::Draining));
    assert_eq!(idle_lane.run(async { 1 }).await, Err(Error::Draining));
    assert!(s.drain_waiters("A"));
    drop(active);
    assert!(!s.drain_waiters("A"));
    idle(&s);
}

#[tokio::test]
async fn failed_job_releases_slot_and_old_ticket_does_not_remove_new_lane() {
    let s = scheduler(1);
    let active = ticket(&s, "A");
    let removed = ticket(&s, "B");
    assert!(!s.drain_waiters("B"));
    let next = ticket(&s, "B");
    drop(removed);
    assert_eq!(s.stats().waiting, 1);
    assert_eq!(
        active.run(async { panic!("failed job") }).await,
        Err(Error::TaskFailed)
    );
    assert_eq!(next.run(async { 9 }).await, Ok(9));
    idle(&s);
}
