// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

use crate::validate::{CrdtInvariant, Validate};
use crate::{CrdtError, CrdtMerge};
use rustc_hash::FxHashMap;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// A node in the Replicated Growable Array (RGA).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RgaNode<T: Clone> {
    pub id: Uuid,
    pub elem: T,
    /// The ID of the node to the left of this node when it was inserted.
    pub origin_left: Option<Uuid>,
    pub tombstone: bool,
    pub timestamp: i64,
}

/// A Replicated Growable Array (RGA).
///
/// An ordered sequence supporting insertion and deletion at any position.
/// Used for collaborative text editing and other ordered collections.
///
/// # Invariants ([`Validate`])
///
/// - Every node is keyed under its own `id`.
/// - Every `origin_left` names a node in the array.
/// - Following `origin_left` from any node reaches the head (no cycles), so
///   every node is rendered by [`to_vec`](Self::to_vec) and counted by
///   [`len`](Self::len) alike.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(
    try_from = "RgaWire<T>",
    bound(deserialize = "T: Deserialize<'de> + Clone")
)]
pub struct Rga<T: Clone> {
    nodes: FxHashMap<Uuid, RgaNode<T>>,
}

impl<T: Clone> Default for Rga<T> {
    fn default() -> Self {
        Self {
            nodes: FxHashMap::default(),
        }
    }
}

impl<T: Clone> Rga<T> {
    /// Create a new, empty RGA.
    pub fn new() -> Self {
        Self::default()
    }

    /// Insert an element after the node with `prev_id`.
    /// If `prev_id` is None, insert at the beginning.
    ///
    /// # Errors
    ///
    /// Returns [`CrdtError::UnknownNode`] if `prev_id` names a node this
    /// array does not hold. Such a node would be counted by
    /// [`len`](Self::len) but never rendered by [`to_vec`](Self::to_vec).
    pub fn insert(
        &mut self,
        prev_id: Option<Uuid>,
        elem: T,
        timestamp: i64,
    ) -> Result<Uuid, CrdtError> {
        if let Some(prev) = prev_id
            && !self.nodes.contains_key(&prev)
        {
            return Err(CrdtError::UnknownNode(prev));
        }
        let id = Uuid::new_v4();
        let node = RgaNode {
            id,
            elem,
            origin_left: prev_id,
            tombstone: false,
            timestamp,
        };
        self.nodes.insert(id, node);
        Ok(id)
    }

    /// Applies a replicated insert whose node id was chosen by the origin.
    ///
    /// Op-based replicas use this so every replica stores the same id for
    /// the same insert. Re-applying the same insert is a no-op.
    ///
    /// # Errors
    ///
    /// - [`CrdtError::UnknownNode`] if `prev_id` names a node this array does
    ///   not hold (deliver the insert of `prev_id` first).
    /// - [`CrdtError::Invalid`] if `id` already names a different node, or
    ///   names `prev_id` itself (either would break the origin forest).
    pub fn apply_insert(
        &mut self,
        id: Uuid,
        prev_id: Option<Uuid>,
        elem: T,
        timestamp: i64,
    ) -> Result<(), CrdtError> {
        if prev_id == Some(id) {
            return Err(CrdtError::Invalid(format!(
                "Rga: node {id} cannot follow itself"
            )));
        }
        if let Some(prev) = prev_id
            && !self.nodes.contains_key(&prev)
        {
            return Err(CrdtError::UnknownNode(prev));
        }
        if let Some(existing) = self.nodes.get(&id) {
            if existing.origin_left == prev_id && existing.timestamp == timestamp {
                return Ok(());
            }
            return Err(CrdtError::Invalid(format!(
                "Rga: node {id} already exists with a different origin or timestamp"
            )));
        }
        self.nodes.insert(
            id,
            RgaNode {
                id,
                elem,
                origin_left: prev_id,
                tombstone: false,
                timestamp,
            },
        );
        Ok(())
    }

    /// Delete the node with the given ID (marks as tombstone).
    pub fn delete(&mut self, id: Uuid) {
        if let Some(node) = self.nodes.get_mut(&id) {
            node.tombstone = true;
        }
    }

    /// Convert the RGA to a vector of elements in their logical order.
    pub fn to_vec(&self) -> Vec<T> {
        let mut result = Vec::with_capacity(self.nodes.len());
        let mut children: FxHashMap<Option<Uuid>, Vec<&RgaNode<T>>> = FxHashMap::default();

        for node in self.nodes.values() {
            children.entry(node.origin_left).or_default().push(node);
        }

        // Sort children by (timestamp DESC, id DESC) to ensure deterministic order
        for list in children.values_mut() {
            list.sort_by(|a, b| b.timestamp.cmp(&a.timestamp).then_with(|| b.id.cmp(&a.id)));
        }

        // Iterative traversal with explicit stack to prevent stack overflow
        // Stack holds: (node_id_option, child_index)
        let mut stack: Vec<(Option<Uuid>, usize)> = vec![(None, 0)];

        while let Some((current, idx)) = stack.pop() {
            if let Some(child_list) = children.get(&current).filter(|list| idx < list.len()) {
                // Re-push current with next index to process siblings later
                stack.push((current, idx + 1));

                let child = child_list[idx];
                if !child.tombstone {
                    result.push(child.elem.clone());
                }

                // Push child to process its subtree (start at index 0)
                stack.push((Some(child.id), 0));
            }
        }

        result
    }

    /// Returns the number of visible elements.
    pub fn len(&self) -> usize {
        self.nodes.values().filter(|n| !n.tombstone).count()
    }

    /// Returns true if the RGA has no visible elements.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl<T: Clone> Validate for Rga<T> {
    fn validate(&self) -> Result<(), CrdtInvariant> {
        const NAME: &str = "Rga";
        for (key, node) in &self.nodes {
            if *key != node.id {
                return Err(CrdtInvariant::new(
                    NAME,
                    format!("node {} is keyed under {key}", node.id),
                ));
            }
            if let Some(origin) = node.origin_left
                && !self.nodes.contains_key(&origin)
            {
                return Err(CrdtInvariant::new(
                    NAME,
                    format!("node {key} has an unknown origin_left {origin}"),
                ));
            }
        }
        // Every origin resolves, so the origin graph is a forest exactly when
        // walking origins from every node terminates. Memoize nodes known to
        // reach the head so the check stays linear.
        let mut reaches_head: rustc_hash::FxHashSet<Uuid> = rustc_hash::FxHashSet::default();
        for start in self.nodes.keys() {
            let mut path: Vec<Uuid> = Vec::new();
            let mut on_path: rustc_hash::FxHashSet<Uuid> = rustc_hash::FxHashSet::default();
            let mut cur = Some(*start);
            while let Some(id) = cur {
                if reaches_head.contains(&id) {
                    break;
                }
                if !on_path.insert(id) {
                    return Err(CrdtInvariant::new(
                        NAME,
                        format!("origin_left chain from {start} cycles at {id}"),
                    ));
                }
                path.push(id);
                cur = self.nodes[&id].origin_left;
            }
            reaches_head.extend(path);
        }
        Ok(())
    }
}

/// Wire shape, validated on decode.
#[derive(Deserialize)]
#[serde(bound(deserialize = "T: Deserialize<'de> + Clone"))]
struct RgaWire<T: Clone> {
    nodes: FxHashMap<Uuid, RgaNode<T>>,
}

impl<T: Clone> TryFrom<RgaWire<T>> for Rga<T> {
    type Error = CrdtInvariant;

    fn try_from(wire: RgaWire<T>) -> Result<Self, CrdtInvariant> {
        let rga = Rga { nodes: wire.nodes };
        rga.validate()?;
        Ok(rga)
    }
}

impl<T: Clone> CrdtMerge for Rga<T> {
    fn merge(&mut self, other: &Self) {
        for (id, other_node) in &other.nodes {
            match self.nodes.get_mut(id) {
                Some(node) => {
                    // Only tombstone status can change for an existing node in RGA
                    if other_node.tombstone {
                        node.tombstone = true;
                    }
                }
                None => {
                    self.nodes.insert(*id, other_node.clone());
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_insert_order() {
        let mut rga = Rga::new();
        let id1 = rga.insert(None, 'H', 1).unwrap();
        let id2 = rga.insert(Some(id1), 'e', 2).unwrap();
        let id3 = rga.insert(Some(id2), 'l', 3).unwrap();
        let id4 = rga.insert(Some(id3), 'l', 4).unwrap();
        rga.insert(Some(id4), 'o', 5).unwrap();

        let s: String = rga.to_vec().into_iter().collect();
        assert_eq!(s, "Hello");
    }

    #[test]
    fn test_delete() {
        let mut rga = Rga::new();
        let id1 = rga.insert(None, 'H', 1).unwrap();
        let id2 = rga.insert(Some(id1), 'i', 2).unwrap();
        assert_eq!(rga.to_vec(), vec!['H', 'i']);

        rga.delete(id2);
        assert_eq!(rga.to_vec(), vec!['H']);
    }

    #[test]
    fn test_merge_concurrent_insert() {
        let mut a = Rga::new();
        let id0 = a.insert(None, 'A', 1).unwrap();

        let mut b = a.clone();

        // Concurrent inserts after id0
        a.insert(Some(id0), 'B', 2).unwrap();
        b.insert(Some(id0), 'C', 3).unwrap();

        a.merge(&b);
        let res: String = a.to_vec().into_iter().collect();
        // C should come before B because timestamp 3 > 2
        assert_eq!(res, "ACB");
    }

    #[test]
    fn test_stack_overflow_prevention() {
        let mut rga = Rga::new();
        let mut prev = None;
        // 20k elements would cause stack overflow with recursive implementation
        for i in 0..20000 {
            prev = Some(rga.insert(prev, i, i as i64).unwrap());
        }

        let vec = rga.to_vec();
        assert_eq!(vec.len(), 20000);
        assert_eq!(vec[0], 0);
        assert_eq!(vec[19999], 19999);
    }
}
