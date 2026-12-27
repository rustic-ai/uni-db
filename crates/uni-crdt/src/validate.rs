// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! State invariants every CRDT value satisfies.
//!
//! Every value the public API produces satisfies its type's invariants, and
//! every wire decode checks them (each type deserializes through a private
//! wire struct and `#[serde(try_from = ...)]`). [`Validate`] is the shared
//! check: decoders call it, and the law tests call it on every reachable state.

use serde::Serialize;

/// Marker that prefixes an invariant violation inside a serde error message.
///
/// Serde flattens a `try_from` error into a string; [`crate::decode`] uses
/// this marker to tell a well-formed payload that breaks an invariant
/// ([`crate::CrdtError::Invalid`]) from one that does not parse at all
/// ([`crate::CrdtError::Serialization`]).
pub(crate) const INVARIANT_MARKER: &str = "crdt invariant violated: ";

/// A violated CRDT state invariant.
///
/// Returned by [`Validate::validate`] and by every CRDT decoder when a payload
/// parses but describes a state no sequence of valid operations can reach.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("crdt invariant violated: {crdt}: {reason}")]
pub struct CrdtInvariant {
    /// The CRDT type whose invariant failed (for example `"ORSet"`).
    pub crdt: &'static str,
    /// What is wrong with the state.
    pub reason: String,
}

impl CrdtInvariant {
    /// Builds an invariant violation for `crdt`.
    pub(crate) fn new(crdt: &'static str, reason: impl Into<String>) -> Self {
        Self {
            crdt,
            reason: reason.into(),
        }
    }
}

/// Checks the state invariants of a CRDT value.
///
/// Implemented by every CRDT type and by [`crate::Crdt`]. The invariants are
/// listed on each type; `validate` holds for every state the type's public
/// operations and its `merge` can produce.
pub trait Validate {
    /// Returns `Ok(())` when every invariant holds.
    ///
    /// # Errors
    ///
    /// Returns the first violated [`CrdtInvariant`].
    fn validate(&self) -> Result<(), CrdtInvariant>;
}

/// Canonical JSON bytes of `value`: object keys sorted at every level.
///
/// Used wherever a CRDT needs a total order on values that every replica
/// computes identically (VCRegister reads and entry order). `serde_json`'s map
/// type may preserve insertion order when a dependency enables its
/// `preserve_order` feature, so keys are sorted here explicitly. Returns
/// `None` when the value cannot be serialized; `None` sorts below every
/// `Some`, so the order stays total and identical on every replica.
pub(crate) fn canonical_bytes<T: Serialize>(value: &T) -> Option<Vec<u8>> {
    fn canonicalize(v: serde_json::Value) -> serde_json::Value {
        match v {
            serde_json::Value::Object(map) => {
                let mut entries: Vec<(String, serde_json::Value)> =
                    map.into_iter().map(|(k, v)| (k, canonicalize(v))).collect();
                entries.sort_by(|a, b| a.0.cmp(&b.0));
                serde_json::Value::Object(entries.into_iter().collect())
            }
            serde_json::Value::Array(items) => {
                serde_json::Value::Array(items.into_iter().map(canonicalize).collect())
            }
            other => other,
        }
    }
    let value = serde_json::to_value(value).ok()?;
    serde_json::to_vec(&canonicalize(value)).ok()
}
