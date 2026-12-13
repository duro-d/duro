use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};

use duro_scheduler::Scheduler;
use duro_state_client::{Error, Operation, Result, pb::*};
use prost::Message;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

const RETRY: Duration = Duration::from_secs(2);
const IDLE: Duration = Duration::from_secs(90);
const RESOLVERS: usize = 16;
const SWEEP: usize = 4096;

/// An entry outlives both caches and the FIFO. Expiry is only for local
/// metadata. It grants no rights and never clears an ambiguous commit.
struct Entry {
    epoch: u64,
    code: CodeRef,
    created: bool,
    closed: bool,
    seen: Instant,
    due: Instant,
    pending: Option<Pending>,
    _memory: OwnedSemaphorePermit,
}

struct Pending {
    request: Arc<ResolveCommitRequest>,
    in_flight: bool,
    _memory: OwnedSemaphorePermit,
}

// Includes activation, which may not have an Entry yet.
struct Running {
    epoch: u64,
    closed: bool,
}

pub(crate) struct Registry {
    entries: HashMap<String, Entry>,
    running: HashMap<String, Running>,
    assignments: Arc<Semaphore>,
    commits: Arc<Semaphore>,
    // One timer per entry. Move it only on a failed commit or when it fires,
    // keeping requests and renewal polls independent of the assignment count.
    timers: BTreeSet<(Instant, String)>,
    pub outstanding: usize,
    pub ambiguous: usize,
}

fn reserve(budget: &Arc<Semaphore>, bytes: usize) -> Result<OwnedSemaphorePermit> {
    budget
        .clone()
        .try_acquire_many_owned(bytes.try_into().map_err(|_| Error::Overloaded)?)
        .map_err(|_| Error::Overloaded)
}

impl Registry {
    pub fn new(assignment_bytes: usize, commit_bytes: usize) -> Self {
        Self {
            entries: HashMap::new(),
            running: HashMap::new(),
            assignments: Arc::new(Semaphore::new(assignment_bytes)),
            commits: Arc::new(Semaphore::new(commit_bytes)),
            timers: BTreeSet::new(),
            outstanding: 0,
            ambiguous: 0,
        }
    }

    pub fn capacity(&self) -> bool {
        self.assignments.available_permits() >= 512 && self.commits.available_permits() >= 512
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    // Check once with admission and again when the lane actually starts.
    pub fn check(&self, owner: &Owner, activate: bool) -> Result<()> {
        match self.entries.get(&owner.object_id) {
            Some(e) if e.epoch == owner.epoch && !e.closed => Ok(()),
            Some(e) if activate && e.epoch < owner.epoch => Ok(()),
            None if activate => Ok(()),
            _ => Err(Error::StaleOwner),
        }
    }

    pub fn start(&mut self, owner: &Owner, activate: bool) -> Result<()> {
        self.check(owner, activate)?;
        let previous = self.running.insert(
            owner.object_id.clone(),
            Running {
                epoch: owner.epoch,
                closed: false,
            },
        );
        debug_assert!(previous.is_none());
        Ok(())
    }

    pub fn finish(&mut self, owner: &Owner) {
        let id = &owner.object_id;
        self.running.remove(id);
        if let Some(e) = self.entries.get_mut(id)
            && e.epoch == owner.epoch
            && let Some(p) = e.pending.as_mut()
            && p.in_flight
        {
            // The lane exited without settling its own write. This includes
            // transport errors, invalid replies and dropped job futures.
            p.in_flight = false;
            self.ambiguous += 1;
            self.timers.remove(&(e.due, id.clone()));
            e.due = Instant::now() + RETRY;
            self.timers.insert((e.due, id.clone()));
        }
    }

    pub fn activate(&mut self, owner: &Owner, code: CodeRef, reserved: bool) -> Result<()> {
        let id = &owner.object_id;
        let running = self.running.get(id).expect("activation in progress");
        if running.closed || running.epoch != owner.epoch {
            return Err(Error::StaleOwner);
        }
        self.check(owner, true)?;
        if let Some(e) = self.entries.get_mut(id)
            && e.epoch == owner.epoch
        {
            if e.code != code || (e.created && reserved) || e.pending.is_some() {
                return Err(Error::Unavailable);
            }
            e.created = !reserved;
            e.seen = Instant::now();
            return Ok(());
        }
        // Only a confirmed load for a newer epoch proves the old generation
        // has been fenced. An untrusted activation request cannot evict it.
        self.remove(id);
        let memory = reserve(
            &self.assignments,
            448 + owner.encoded_len() + id.len() + code.encoded_len(),
        )?;
        let seen = Instant::now();
        let due = seen + IDLE;
        self.timers.insert((due, id.clone()));
        self.entries.insert(
            id.clone(),
            Entry {
                epoch: owner.epoch,
                code,
                created: !reserved,
                closed: false,
                seen,
                due,
                pending: None,
                _memory: memory,
            },
        );
        Ok(())
    }

    pub fn code(&mut self, owner: &Owner, create: bool) -> Result<CodeRef> {
        let e = self.entry(owner)?;
        if !create && !e.created {
            return Err(Error::NotFound);
        }
        e.seen = Instant::now();
        Ok(e.code.clone())
    }

    pub fn confirm(&mut self, owner: &Owner) -> bool {
        let Ok(e) = self.entry(owner) else {
            return false;
        };
        if !e.created || e.closed || e.pending.as_ref().is_some_and(|p| !p.in_flight) {
            return false;
        }
        e.seen = Instant::now();
        true
    }

    fn entry(&mut self, owner: &Owner) -> Result<&mut Entry> {
        self.entries
            .get_mut(&owner.object_id)
            .filter(|e| e.epoch == owner.epoch)
            .ok_or(Error::StaleOwner)
    }

    pub fn pending(&self, owner: &Owner) -> Option<Arc<ResolveCommitRequest>> {
        self.entries
            .get(&owner.object_id)
            .filter(|e| e.epoch == owner.epoch)?
            .pending
            .as_ref()
            .map(|p| p.request.clone())
    }

    pub fn begin_commit(
        &mut self,
        owner: &Owner,
        op: &Operation,
        revision: u64,
    ) -> Result<Arc<ResolveCommitRequest>> {
        let request = Arc::new(ResolveCommitRequest {
            owner: Some(owner.clone()),
            operation: Some(op.clone().into()),
            expected_revision: revision,
        });
        let memory = reserve(&self.commits, 384 + request.encoded_len())?;
        let e = self.entry(owner)?;
        if e.pending.is_some() {
            return Err(Error::Unavailable);
        }
        e.pending = Some(Pending {
            request: request.clone(),
            in_flight: true,
            _memory: memory,
        });
        self.outstanding += 1;
        Ok(request)
    }

    /// A delayed resolver must never unblock a different attempt at the same
    /// request ID, or alter the status of a more recent generation.
    pub fn settle(
        &mut self,
        request: &Arc<ResolveCommitRequest>,
        outcome: Option<&OperationResult>,
    ) {
        let owner = request.owner.as_ref().expect("local request");
        let Ok(e) = self.entry(owner) else {
            return;
        };
        if e.pending
            .as_ref()
            .is_none_or(|p| !Arc::ptr_eq(&p.request, request))
        {
            return;
        }
        if matches!(
            request
                .operation
                .as_ref()
                .and_then(|op| op.operation.as_ref()),
            Some(Operation::Create(_))
        ) && matches!(
            outcome.and_then(|out| out.outcome.as_ref()),
            Some(operation_result::Outcome::Result(_))
        ) {
            e.created = true;
        }
        e.seen = Instant::now();
        let p = e.pending.take().expect("matched pending request");
        self.ambiguous -= usize::from(!p.in_flight);
        self.outstanding -= 1;
    }

    /// Called only after storage matched a persisted drain. Admission and
    /// closure both take the registry lock before entering the scheduler.
    pub fn close(&mut self, owner: &Owner, scheduler: &Scheduler) -> bool {
        let id = &owner.object_id;
        if self.entries.get(id).is_some_and(|e| e.epoch > owner.epoch) {
            return false;
        }
        if let Ok(e) = self.entry(owner) {
            e.closed = true;
        }
        if let Some(job) = self.running.get_mut(id) {
            if job.epoch > owner.epoch {
                return false;
            }
            job.closed = true;
        }
        scheduler.drain_waiters(id)
    }

    pub fn drained(&mut self, owner: &Owner) {
        if let Ok(e) = self.entry(owner)
            && e.closed
            && e.pending.is_none()
        {
            self.remove(&owner.object_id);
        }
    }

    fn remove(&mut self, id: &str) {
        if let Some(e) = self.entries.remove(id) {
            self.timers.remove(&(e.due, id.to_owned()));
            if let Some(p) = e.pending {
                self.ambiguous -= usize::from(!p.in_flight);
                self.outstanding -= 1;
            }
        }
    }

    /// The controller refreshes assigned entries via ConfirmAssignments.
    /// Forget abandoned reservations, fenced owners and idle metadata.
    pub fn maintain(&mut self, now: Instant) -> Vec<Arc<ResolveCommitRequest>> {
        let mut work = Vec::new();
        for _ in 0..SWEEP {
            if work.len() == RESOLVERS || self.timers.first().is_none_or(|(due, _)| *due > now) {
                break;
            }
            let (_, id) = self.timers.pop_first().expect("due entry");
            let e = self.entries.get_mut(&id).expect("timer has an entry");
            e.due = if self.running.contains_key(&id) {
                now + RETRY
            } else if let Some(p) = &e.pending {
                debug_assert!(!p.in_flight);
                work.push(p.request.clone());
                now + RETRY
            } else if e.seen + IDLE > now {
                e.seen + IDLE
            } else {
                self.entries.remove(&id);
                continue;
            };
            self.timers.insert((e.due, id));
        }
        work
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use duro_scheduler::Limits;

    fn owner(epoch: u64) -> Owner {
        Owner {
            object_id: "one".into(),
            worker_id: "node".into(),
            epoch,
        }
    }

    fn bind(r: &mut Registry, o: &Owner) {
        r.start(o, true).unwrap();
        r.activate(o, CodeRef::default(), false).unwrap();
        r.finish(o);
    }

    #[test]
    fn closing_during_first_load_prevents_late_activation() {
        let q = Scheduler::new(Limits::default()).unwrap();
        let mut r = Registry::new(2048, 2048);
        let o = owner(1);
        let ticket = q
            .admit(&o.object_id, Instant::now() + Duration::from_secs(3))
            .unwrap();
        r.start(&o, true).unwrap();
        assert!(r.close(&o, &q));
        assert_eq!(
            r.activate(&o, CodeRef::default(), false),
            Err(Error::StaleOwner)
        );
        r.finish(&o);
        drop(ticket);
        assert!(!r.close(&o, &q));
        assert!(!r.confirm(&o));
        bind(&mut r, &owner(2));
        assert!(!r.close(&o, &q));
        assert!(r.confirm(&owner(2)));
    }

    #[test]
    fn an_unknown_commit_survives_sweeps_and_cannot_clear_a_later_attempt() {
        let mut r = Registry::new(4096, 4096);
        let o = owner(1);
        let op = Operation::Invoke(InvokeOperation::default());
        bind(&mut r, &o);
        let later = Instant::now() + Duration::from_secs(100);
        r.start(&o, false).unwrap();
        let first = r.begin_commit(&o, &op, 1).unwrap();
        assert!(r.maintain(later).is_empty());
        r.finish(&o);
        assert_eq!(r.maintain(later), vec![first.clone()]);
        r.settle(&first, None);
        r.start(&o, false).unwrap();
        let second = r.begin_commit(&o, &op, 2).unwrap();
        assert!(r.confirm(&o));
        r.finish(&o);
        assert!(!r.confirm(&o));
        r.settle(&first, None);
        assert_eq!(r.pending(&o).as_ref(), Some(&second));
        assert_eq!(r.ambiguous, 1);
        r.settle(&second, None);
        assert_eq!(r.ambiguous, 0);
        r.maintain(later);
        assert_eq!(r.len(), 0);
        assert_eq!(r.outstanding, 0);
        assert!(r.timers.is_empty());
        assert_eq!(r.commits.available_permits(), 4096);
        assert_eq!(r.assignments.available_permits(), 4096);
    }

    #[test]
    fn slow_resolutions_cannot_starve_the_next_batch() {
        let mut r = Registry::new(1 << 20, 1 << 20);
        for id in 0..3 * RESOLVERS {
            let o = Owner {
                object_id: id.to_string(),
                ..owner(1)
            };
            bind(&mut r, &o);
            r.start(&o, false).unwrap();
            let op = Operation::Invoke(InvokeOperation::default());
            r.begin_commit(&o, &op, 1).unwrap();
            r.finish(&o);
        }
        let mut unique = BTreeSet::new();
        let now = Instant::now() + IDLE;
        for batch in 0..3 {
            let attempts = r.maintain(now + batch * RETRY);
            assert_eq!(attempts.len(), RESOLVERS);
            for attempt in attempts {
                assert!(unique.insert(attempt.owner.as_ref().unwrap().object_id.clone()));
            }
        }
        assert_eq!(r.len(), r.timers.len());
        assert_eq!(r.ambiguous, 3 * RESOLVERS);
        assert_eq!(r.outstanding, r.ambiguous);
    }

    #[test]
    fn renewal_defers_expiry_and_replacement_removes_old_timers() {
        let mut r = Registry::new(4096, 4096);
        for i in 1..=100 {
            bind(&mut r, &owner(i));
            assert_eq!(r.timers.len(), 1);
        }
        let due = r.timers.first().unwrap().0;
        r.entries.get_mut("one").unwrap().seen = due;
        r.maintain(due);
        assert_eq!(r.len(), 1);
        assert_eq!(r.timers.first().unwrap().0, due + IDLE);
        r.maintain(due + IDLE);
        assert!(r.timers.is_empty());
        assert_eq!(r.len(), 0);
    }

    #[test]
    fn metadata_pressure_rejects_work_before_the_write() {
        let mut r = Registry::new(512, 32);
        let o = owner(1);
        bind(&mut r, &o);
        let mut other = owner(1);
        other.object_id = "two".into();
        r.start(&other, true).unwrap();
        assert_eq!(
            r.activate(&other, CodeRef::default(), false),
            Err(Error::Overloaded)
        );
        let op = Operation::Invoke(InvokeOperation::default());
        assert_eq!(r.begin_commit(&o, &op, 1), Err(Error::Overloaded));
        assert!(r.confirm(&o));
        assert!(!r.capacity());
    }
}
