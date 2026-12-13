use std::hash::Hash;
use std::sync::Arc;

use duro_runtime::{Program, Snapshot};
use duro_state_client::pb::{CodeRef, Owner};
use lru::LruCache;
use prost::Message;

#[derive(Clone)]
pub(crate) struct Confirmed {
    pub revision: u64,
    pub data: Arc<Snapshot>,
}

pub(crate) trait Resident {
    fn weight(&self) -> usize;
}

impl Resident for Confirmed {
    fn weight(&self) -> usize {
        self.data.resident_bytes()
    }
}

impl Resident for Arc<Program> {
    fn weight(&self) -> usize {
        self.resident_bytes()
    }
}

pub(crate) type States = Cache<Owner, Confirmed>;
pub(crate) type Programs = Cache<CodeRef, Arc<Program>>;

pub(crate) struct Cache<K, V> {
    items: LruCache<K, (V, usize)>,
    limit: usize,
    used: usize,
    evictions: u64,
}

impl<K: Hash + Eq + Message, V: Resident + Clone> Cache<K, V> {
    pub fn new(limit: usize) -> Self {
        Self {
            items: LruCache::unbounded(),
            limit,
            used: 0,
            evictions: 0,
        }
    }

    pub fn get(&mut self, key: &K) -> Option<V> {
        self.items.get(key).map(|(value, _)| value.clone())
    }

    pub fn remove(&mut self, key: &K) {
        if let Some((_, size)) = self.items.pop(key) {
            self.used -= size;
        }
    }

    pub fn put(&mut self, key: K, value: V) {
        self.remove(&key);
        // Charge even empty values for the key, Arc, list and hash table.
        let size = size_of::<(K, V)>() + 128 + key.encoded_len() + value.weight();
        if size > self.limit {
            return;
        }
        while self.limit - self.used < size {
            let (_, (_, removed)) = self.items.pop_lru().expect("nonempty cache");
            self.used -= removed;
            self.evictions += 1;
        }
        self.items.put(key, (value, size));
        self.used += size;
    }

    pub fn stats(&self) -> (usize, usize, u64) {
        (self.items.len(), self.used, self.evictions)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_entries_have_cost_and_reads_affect_eviction() {
        let key = |n| Owner {
            epoch: n,
            ..Default::default()
        };
        let empty = Confirmed {
            revision: 1,
            data: Arc::default(),
        };
        let mut cache = States::new(2048);
        cache.put(key(1), empty.clone());
        let size = cache.used;
        assert!(size > 0);
        cache.limit = size * 2;
        cache.put(key(2), empty.clone());
        assert!(cache.get(&key(1)).is_some());
        cache.put(key(3), empty.clone());
        assert_eq!(cache.stats(), (2, 2 * size, 1));
        assert!(cache.get(&key(2)).is_none());
        let large = Snapshot::new([("a".into(), "0".into())].into()).unwrap();
        cache.limit = 2 * size;
        cache.put(
            key(1),
            Confirmed {
                revision: 2,
                data: Arc::new(large),
            },
        );
        assert!(cache.used <= cache.limit);
        let mut off = States::new(0);
        off.put(key(1), empty);
        assert_eq!(off.stats(), (0, 0, 0));
    }
}
