// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Which entities of a buffer hold a unique key.

// Rust guideline compliant

use std::borrow::Borrow;
use std::collections::HashMap;
use std::hash::Hash;

/// The holders of each key in one buffer.
///
/// A key has one holder once a statement has ended, and that is all the common
/// case stores. Within a statement two entities may share a key for a while
/// (`SET a.k = b.k, b.k = 2`), and none of them may be forgotten: the one
/// overwritten would hold its key unseen as soon as the other gave it up.
#[derive(Clone, Debug)]
pub struct KeyIndex<K, Id> {
    /// The latest holder of each key.
    latest: HashMap<K, Id>,
    /// The other holders of the keys that have several, oldest first.
    others: HashMap<K, Vec<Id>>,
}

impl<K, Id> Default for KeyIndex<K, Id> {
    fn default() -> Self {
        Self {
            latest: HashMap::new(),
            others: HashMap::new(),
        }
    }
}

impl<K: Eq + Hash + Clone, Id: Copy + Eq> KeyIndex<K, Id> {
    /// Adds `id` to the holders of `key`, as its latest.
    pub fn insert(&mut self, key: K, id: Id) {
        let Some(previous) = self.latest.insert(key.clone(), id) else {
            return;
        };
        if previous != id {
            let others = self.others.entry(key).or_default();
            others.retain(|other| *other != id);
            others.push(previous);
        }
    }

    /// Takes `id` from the holders of `key`; nothing when it is none of them.
    pub fn remove<Q>(&mut self, key: &Q, id: Id)
    where
        K: Borrow<Q>,
        Q: Eq + Hash + ?Sized,
    {
        let is_latest = self.latest.get(key) == Some(&id);
        let mut next = None;
        if let Some(others) = self.others.get_mut(key) {
            if is_latest {
                next = others.pop();
            } else {
                others.retain(|other| *other != id);
            }
            if others.is_empty() {
                self.others.remove(key);
            }
        }
        if !is_latest {
            return;
        }
        match (next, self.latest.get_mut(key)) {
            (Some(next), Some(latest)) => *latest = next,
            _ => {
                self.latest.remove(key);
            }
        }
    }

    /// The latest holder of `key`. A check for a duplicate asks for
    /// [`Self::holders`].
    pub fn get<Q>(&self, key: &Q) -> Option<&Id>
    where
        K: Borrow<Q>,
        Q: Eq + Hash + ?Sized,
    {
        self.latest.get(key)
    }

    /// Every holder of `key`, the latest first.
    pub fn holders<Q>(&self, key: &Q) -> impl Iterator<Item = Id> + '_
    where
        K: Borrow<Q>,
        Q: Eq + Hash + ?Sized,
    {
        // Almost always empty, and then not worth hashing the key again.
        let others = (!self.others.is_empty())
            .then(|| self.others.get(key))
            .flatten();
        self.latest
            .get(key)
            .copied()
            .into_iter()
            .chain(others.into_iter().flatten().rev().copied())
    }

    /// Whether anything holds `key`.
    pub fn contains_key<Q>(&self, key: &Q) -> bool
    where
        K: Borrow<Q>,
        Q: Eq + Hash + ?Sized,
    {
        self.latest.contains_key(key)
    }

    /// The keys held, each once.
    pub fn keys(&self) -> impl Iterator<Item = &K> {
        self.latest.keys()
    }

    /// Every key with each of its holders.
    pub fn iter(&self) -> impl Iterator<Item = (&K, &Id)> {
        self.latest.iter().chain(
            self.others
                .iter()
                .flat_map(|(key, ids)| ids.iter().map(move |id| (key, id))),
        )
    }

    /// How many keys are held.
    #[must_use]
    pub fn len(&self) -> usize {
        self.latest.len()
    }

    /// Whether no key is held.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.latest.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn holders(index: &KeyIndex<String, u64>, key: &str) -> Vec<u64> {
        index.holders(key).collect()
    }

    #[test]
    fn a_holder_overwritten_is_the_holder_again_once_the_other_leaves() {
        let mut index = KeyIndex::default();
        index.insert("k".to_string(), 1);
        index.insert("k".to_string(), 2);
        assert_eq!(holders(&index, "k"), [2, 1]);
        index.remove("k", 2);
        assert_eq!(holders(&index, "k"), [1]);
        index.remove("k", 1);
        assert!(index.is_empty() && !index.contains_key("k"));
    }

    #[test]
    fn a_holder_that_is_not_the_latest_leaves_too() {
        let mut index = KeyIndex::default();
        for id in [1, 2, 3, 1] {
            index.insert("k".to_string(), id);
        }
        assert_eq!(holders(&index, "k"), [1, 3, 2], "1 is held once");
        index.remove("k", 3);
        index.remove("k", 7);
        assert_eq!(holders(&index, "k"), [1, 2]);
        assert_eq!((index.len(), index.iter().count()), (1, 2));
    }
}
