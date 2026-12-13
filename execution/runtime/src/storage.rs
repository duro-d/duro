use std::collections::BTreeMap;
use std::sync::Arc;

use serde_json::value::RawValue;

use crate::{Error, MAX_JSON, MAX_KEY, MIB, Prepared, Result};

/// Raw UTF-8 JSON. Missing keys, deletions and the literal null are distinct.
pub type Changes = BTreeMap<String, Option<String>>;

#[derive(Default, Debug)]
pub struct Snapshot {
    values: BTreeMap<String, String>,
    bytes: usize,
    allocation: usize,
}

impl Snapshot {
    pub fn new(values: BTreeMap<String, String>) -> Result<Self> {
        let mut bytes = 0;
        let mut allocation = 0;
        for (key, value) in &values {
            bytes += key.len() + value.len();
            allocation +=
                key.capacity() + value.capacity() + 2 * size_of::<(String, String)>() + 32;
            if key.len() > MAX_KEY || bytes > MIB {
                return Err(Error::LimitExceeded);
            }
            serde_json::from_str::<&RawValue>(value).map_err(|_| Error::InvalidArgument)?;
        }
        Ok(Self {
            values,
            bytes,
            allocation,
        })
    }

    pub fn values(&self) -> &BTreeMap<String, String> {
        &self.values
    }

    pub fn bytes(&self) -> usize {
        self.bytes
    }

    /// Include capacity and an allowance for tree nodes in the cache budget.
    pub fn resident_bytes(&self) -> usize {
        size_of::<Self>() + self.allocation
    }

    /// Recheck both totals independently of incremental accounting. The
    /// caller may cache the new snapshot only after confirmed application.
    pub fn apply(&self, changes: &Changes) -> Result<Self> {
        let mut values = self.values.clone();
        let mut buffer = 0;
        for (key, value) in changes {
            buffer += key.len() + value.as_ref().map_or(0, String::len);
            if key.len() > MAX_KEY || buffer > MIB {
                return Err(Error::LimitExceeded);
            }
            if let Some(value) = value {
                values.insert(key.clone(), value.clone());
            } else {
                values.remove(key);
            }
        }
        Self::new(values)
    }
}

pub(super) struct Transaction {
    base: Arc<Snapshot>,
    writes: Changes,
    buffered: usize,
    projected: usize,
    // Latch the first failure even if user code catches the JS exception.
    exit: Option<Result<Prepared>>,
}

impl Transaction {
    pub fn new(base: Arc<Snapshot>) -> Self {
        Self {
            projected: base.bytes,
            base,
            writes: Changes::new(),
            buffered: 0,
            exit: None,
        }
    }

    fn current(&self, key: &str) -> Option<&String> {
        match self.writes.get(key) {
            Some(change) => change.as_ref(),
            None => self.base.values.get(key),
        }
    }

    pub fn get(&mut self, key: &str) -> Option<String> {
        if key.len() > MAX_KEY {
            self.abort(Error::LimitExceeded);
            return None;
        }
        self.current(key).cloned()
    }

    pub fn change(&mut self, key: &str, value: Option<&str>) -> bool {
        if self.exit.is_some() {
            return false;
        }
        let old_write = self
            .writes
            .get(key)
            .map_or(0, |v| key.len() + v.as_ref().map_or(0, String::len));
        let old_value = self.current(key).map_or(0, |v| key.len() + v.len());
        let next = key.len() + value.map_or(0, str::len);
        let buffered = self.buffered - old_write + next;
        let projected = self.projected - old_value + if value.is_some() { next } else { 0 };
        if key.len() > MAX_KEY || buffered > MIB || projected > MIB {
            self.abort(Error::LimitExceeded);
            return false;
        }
        self.writes.insert(key.to_owned(), value.map(str::to_owned));
        self.buffered = buffered;
        self.projected = projected;
        true
    }

    pub fn abort(&mut self, error: Error) {
        self.exit.get_or_insert(Err(error));
    }

    pub fn reject(&mut self, message: &str) {
        if message.len() > MAX_JSON {
            self.abort(Error::LimitExceeded);
        } else {
            self.exit
                .get_or_insert_with(|| Ok(Prepared::Rejected(message.to_owned())));
        }
    }

    pub fn finish(self, result: Result<String>) -> Result<Prepared> {
        if let Some(exit) = self.exit {
            return exit;
        }
        let json = result?;
        if json.len() > MAX_JSON {
            return Err(Error::LimitExceeded);
        }
        serde_json::from_str::<&RawValue>(&json).map_err(|_| Error::Internal)?;
        Ok(Prepared::Success {
            json,
            changes: self.writes,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resident_budget_tracks_allocations_after_overwrite_and_delete() {
        let mut large = String::with_capacity(MIB);
        large.push('0');
        let state = Snapshot::new([("a".into(), large)].into()).unwrap();
        assert_eq!(state.bytes(), 2);
        assert!(state.resident_bytes() > MIB);
        let small = state
            .apply(&[("a".into(), Some("0".into()))].into())
            .unwrap();
        assert!(small.resident_bytes() < MIB);
        let empty = small.apply(&[("a".into(), None)].into()).unwrap();
        assert_eq!(empty.resident_bytes(), Snapshot::default().resident_bytes());
    }

    #[test]
    fn current_state_and_write_budget_are_independent() {
        let value = format!("\"{}\"", "a".repeat(MIB - 3));
        let base = Arc::new(Snapshot::new(BTreeMap::from([("a".into(), value.clone())])).unwrap());
        assert_eq!(base.bytes(), MIB);
        let mut transaction = Transaction::new(base.clone());
        assert!(!transaction.change("b", Some("0"))); // projected KV exceeds 1 MiB
        assert_eq!(
            transaction.finish(Ok("1".into())),
            Err(Error::LimitExceeded)
        );
        let mut transaction = Transaction::new(base);
        assert!(transaction.change("a", None));
        assert_eq!(transaction.get("a"), None);
        assert!(!transaction.change("b", Some(&value))); // exact KV, plus deleted key in buffer
        assert_eq!(
            transaction.finish(Ok("1".into())),
            Err(Error::LimitExceeded)
        );
        let changes = BTreeMap::from([("x".into(), None), ("y".into(), Some(value))]);
        assert_eq!(
            Snapshot::default().apply(&changes).unwrap_err(),
            Error::LimitExceeded
        );
    }

    #[test]
    fn validate_cold_snapshot_before_entering_v8() {
        for (k, v, error) in [
            ("я".repeat(129), "0".into(), Error::LimitExceeded),
            ("x".into(), "not-json".into(), Error::InvalidArgument),
            ("a".into(), "1".repeat(MIB), Error::LimitExceeded),
        ] {
            assert_eq!(Snapshot::new(BTreeMap::from([(k, v)])).unwrap_err(), error);
        }
    }
}
