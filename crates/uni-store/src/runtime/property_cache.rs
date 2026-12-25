// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A byte-bounded LRU cache of property values read from storage.
//!
//! The budget is `UniConfig::cache_size` bytes, shared by vertex and edge
//! properties. It used to be an entry count (`cache_size / 1024` per cache, two
//! caches), which bounded memory only for small values: a 1024-dimension
//! vector is about 4 KiB, so the "1 GiB" default could retain about 8 GiB.
//! Each entry is now charged an estimate of its heap footprint
//! ([`entry_bytes`]), and entries are evicted, least recently used first,
//! until the total fits. A value larger than the whole budget is not cached.

use lru::LruCache;
use uni_common::Value;
use uni_common::core::id::{Eid, Vid};

/// A cached property: an entity and a property name.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) enum PropKey {
    /// A vertex property.
    Vertex(Vid, String),
    /// An edge property.
    Edge(Eid, String),
}

/// Fixed per-entry overhead: the LRU node (two links), the key's and value's
/// inline parts and the hash table slot.
const ENTRY_OVERHEAD: usize = 64 + std::mem::size_of::<PropKey>() + std::mem::size_of::<Value>();

/// Estimated heap bytes of `value` beyond its inline `size_of::<Value>()`.
fn value_heap_bytes(value: &Value) -> usize {
    match value {
        Value::Null | Value::Bool(_) | Value::Int(_) | Value::Float(_) => 0,
        Value::String(s) => s.capacity(),
        Value::Bytes(b) | Value::BinaryVector(b) => b.capacity(),
        Value::Vector(v) => v.capacity() * std::mem::size_of::<f32>(),
        Value::SparseVector { indices, values } => {
            indices.capacity() * std::mem::size_of::<u32>()
                + values.capacity() * std::mem::size_of::<f32>()
        }
        Value::List(items) => {
            items.capacity() * std::mem::size_of::<Value>()
                + items.iter().map(value_heap_bytes).sum::<usize>()
        }
        Value::Map(map) => map_heap_bytes(map),
        Value::Node(node) => {
            node.labels.iter().map(|l| l.capacity() + 24).sum::<usize>()
                + map_heap_bytes(&node.properties)
        }
        Value::Edge(edge) => edge.edge_type.capacity() + map_heap_bytes(&edge.properties),
        Value::Path(path) => {
            path.nodes
                .iter()
                .map(|n| std::mem::size_of_val(n) + value_heap_bytes(&Value::Node(n.clone())))
                .sum::<usize>()
                + path
                    .edges
                    .iter()
                    .map(|e| std::mem::size_of_val(e) + value_heap_bytes(&Value::Edge(e.clone())))
                    .sum::<usize>()
        }
        Value::Temporal(_) => 0,
        // `Value` is `#[non_exhaustive]` outside its crate; a variant added
        // later is charged its inline size only until it is listed here.
        #[allow(unreachable_patterns)]
        _ => 0,
    }
}

fn map_heap_bytes(map: &std::collections::HashMap<String, Value>) -> usize {
    map.capacity() * (std::mem::size_of::<String>() + std::mem::size_of::<Value>() + 8)
        + map
            .iter()
            .map(|(k, v)| k.capacity() + value_heap_bytes(v))
            .sum::<usize>()
}

/// Estimated bytes one cache entry for `key` holding `value` occupies.
pub(crate) fn entry_bytes(key: &PropKey, value: &Value) -> usize {
    let name = match key {
        PropKey::Vertex(_, name) | PropKey::Edge(_, name) => name.capacity(),
    };
    ENTRY_OVERHEAD + name + value_heap_bytes(value)
}

/// A byte-bounded LRU of property values.
pub(crate) struct PropertyCache {
    entries: LruCache<PropKey, (Value, usize)>,
    bytes: usize,
    max_bytes: usize,
    /// What the entries were read from (`StoreStates::cache_name`).
    source: (u64, u64),
}

impl PropertyCache {
    /// An empty cache holding at most `max_bytes` (estimated) bytes.
    pub(crate) fn new(max_bytes: usize) -> Self {
        Self {
            entries: LruCache::unbounded(),
            bytes: 0,
            max_bytes,
            source: (0, 0),
        }
    }

    /// Goes on with values read from `source`, forgetting those of another.
    pub(crate) fn read_from(&mut self, source: (u64, u64)) {
        if self.source != source {
            self.clear();
            self.source = source;
        }
    }

    /// The cached value for `key`, marking it most recently used.
    pub(crate) fn get(&mut self, key: &PropKey) -> Option<&Value> {
        self.entries.get(key).map(|(value, _)| value)
    }

    /// Caches `value` for `key`, evicting least recently used entries until
    /// the total fits. A value larger than the whole budget is not cached.
    pub(crate) fn put(&mut self, key: PropKey, value: Value) {
        let size = entry_bytes(&key, &value);
        if let Some((_, old)) = self.entries.pop(&key) {
            self.bytes -= old;
        }
        if size > self.max_bytes {
            return;
        }
        while self.bytes + size > self.max_bytes {
            match self.entries.pop_lru() {
                Some((_, (_, evicted))) => self.bytes -= evicted,
                None => break,
            }
        }
        self.bytes += size;
        self.entries.put(key, (value, size));
    }

    /// Drops every entry.
    pub(crate) fn clear(&mut self) {
        self.entries.clear();
        self.bytes = 0;
    }

    /// Estimated bytes held.
    pub(crate) fn bytes(&self) -> usize {
        self.bytes
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn large_values_stay_within_the_byte_budget() {
        let budget = 256 * 1024;
        let mut cache = PropertyCache::new(budget);
        for i in 0..1_000u64 {
            cache.put(
                PropKey::Vertex(Vid::new(i), "embedding".to_string()),
                Value::Vector(vec![0.5; 1024]),
            );
            assert!(cache.bytes() <= budget, "{} > {budget}", cache.bytes());
        }
        // About 4 KiB per vector: the budget holds tens of them, not 1000.
        assert!(cache.entries.len() < 70, "{}", cache.entries.len());
        assert!(cache.entries.len() > 40, "{}", cache.entries.len());
    }

    #[test]
    fn values_of_another_source_are_forgotten() {
        let mut cache = PropertyCache::new(1024);
        let key = PropKey::Vertex(Vid::new(1), "p".to_string());
        cache.read_from((2, 1));
        cache.put(key.clone(), Value::Int(1));
        cache.read_from((2, 1));
        assert_eq!(cache.get(&key), Some(&Value::Int(1)));
        cache.read_from((4, 1));
        assert_eq!(cache.get(&key), None);
        assert_eq!(cache.bytes(), 0);
    }

    #[test]
    fn least_recently_used_entry_goes_first() {
        let one = entry_bytes(&PropKey::Vertex(Vid::new(0), "p".into()), &Value::Int(1));
        let mut cache = PropertyCache::new(one * 2);
        cache.put(PropKey::Vertex(Vid::new(0), "p".into()), Value::Int(0));
        cache.put(PropKey::Vertex(Vid::new(1), "p".into()), Value::Int(1));
        assert!(
            cache
                .get(&PropKey::Vertex(Vid::new(0), "p".into()))
                .is_some()
        );
        cache.put(PropKey::Vertex(Vid::new(2), "p".into()), Value::Int(2));
        assert!(
            cache
                .get(&PropKey::Vertex(Vid::new(1), "p".into()))
                .is_none()
        );
        assert!(
            cache
                .get(&PropKey::Vertex(Vid::new(0), "p".into()))
                .is_some()
        );
        assert!(
            cache
                .get(&PropKey::Vertex(Vid::new(2), "p".into()))
                .is_some()
        );
    }

    #[test]
    fn value_larger_than_budget_is_not_cached() {
        let mut cache = PropertyCache::new(1024);
        cache.put(
            PropKey::Edge(Eid::new(1), "v".into()),
            Value::Vector(vec![0.0; 4096]),
        );
        assert_eq!(cache.bytes(), 0);
        assert!(cache.get(&PropKey::Edge(Eid::new(1), "v".into())).is_none());
    }

    #[test]
    fn replacing_an_entry_does_not_double_count() {
        let mut cache = PropertyCache::new(1 << 20);
        let key = PropKey::Vertex(Vid::new(7), "name".into());
        cache.put(key.clone(), Value::String("a".repeat(100)));
        let once = cache.bytes();
        cache.put(key, Value::String("a".repeat(100)));
        assert_eq!(cache.bytes(), once);
    }
}
