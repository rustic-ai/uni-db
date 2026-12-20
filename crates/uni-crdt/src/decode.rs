// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! The single CRDT decoder.
//!
//! Every place that turns stored or client-supplied bytes into a [`Crdt`]
//! calls [`decode`] (or [`decode_with_mode`]). A source-pattern guard
//! (`scripts/ci/check_source_patterns.py`) refuses any other
//! `serde_json::from_*::<Crdt>`, `Crdt::from_msgpack` or
//! `rmp_serde::from_slice::<Crdt>` outside this module.
//!
//! Decoding validates: each CRDT type deserializes through a private wire
//! struct whose `try_from` checks the type's invariants ([`Validate`]). A
//! payload that parses but breaks an invariant is a
//! [`CrdtError::Invalid`]; one that does not parse is a
//! [`CrdtError::Serialization`].

use std::ops::Deref;

use crate::validate::INVARIANT_MARKER;
use crate::{Crdt, CrdtError, Validate};

/// How a read path treats a stored CRDT that fails to decode.
///
/// Defined in `uni-common` so `UniConfig::crdt_decode_mode` can carry it.
pub use uni_common::CrdtDecodeMode;

thread_local! {
    /// The read mode installed by [`with_read_mode`] on this thread, if any.
    static READ_MODE: std::cell::Cell<Option<CrdtDecodeMode>> = const { std::cell::Cell::new(None) };
}

/// The decode mode for stored CRDTs read on this thread right now.
///
/// [`CrdtDecodeMode::Strict`] unless a caller holding the database's
/// configuration installed another with [`with_read_mode`]. Read paths that
/// convert a stored CRDT without a configuration in reach (the Arrow-to-value
/// conversion, the UDF argument decoders) use this, so a read outside every
/// scope fails closed: an invalid CRDT is an error, never a quarantined value
/// the configuration did not ask for.
#[must_use]
pub fn read_mode() -> CrdtDecodeMode {
    READ_MODE.with(std::cell::Cell::get).unwrap_or_default()
}

/// Runs `f` with [`read_mode`] returning `mode` on this thread.
///
/// The scope is synchronous: it covers what `f` does on this thread and
/// ends when `f` returns, restoring the previous mode even if `f` panics.
/// Work handed to another task or thread does not inherit it; wrap each poll
/// of such work in its own scope.
pub fn with_read_mode<R>(mode: CrdtDecodeMode, f: impl FnOnce() -> R) -> R {
    struct Restore(Option<CrdtDecodeMode>);
    impl Drop for Restore {
        fn drop(&mut self) {
            READ_MODE.with(|m| m.set(self.0));
        }
    }
    let _restore = Restore(READ_MODE.with(|m| m.replace(Some(mode))));
    f()
}

/// [`decode_with_mode`] under the current [`read_mode`].
///
/// # Errors
///
/// As [`decode_with_mode`].
pub fn decode_stored<'a>(input: impl Into<CrdtInput<'a>>) -> Result<Decoded, CrdtError> {
    decode_with_mode(input, read_mode())
}

/// A CRDT value that passed [`decode`]'s validation.
///
/// Only [`decode`], [`decode_with_mode`] and [`Validated::new`] (which
/// validates) construct one.
#[derive(Debug, Clone, PartialEq)]
pub struct Validated<T>(T);

impl<T: Validate> Validated<T> {
    /// Validates `value` and wraps it.
    ///
    /// # Errors
    ///
    /// Returns [`CrdtError::Invalid`] when an invariant does not hold.
    pub fn new(value: T) -> Result<Self, CrdtError> {
        value
            .validate()
            .map_err(|e| CrdtError::Invalid(e.to_string()))?;
        Ok(Self(value))
    }
}

impl<T> Validated<T> {
    /// Unwraps the validated value.
    #[must_use]
    pub fn into_inner(self) -> T {
        self.0
    }
}

impl<T> Deref for Validated<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.0
    }
}

impl Validated<Crdt> {
    /// Merges `other` into `self` natively.
    ///
    /// # Errors
    ///
    /// See [`Crdt::try_merge`]; `self` is unchanged on error.
    pub fn merge(&mut self, other: &Validated<Crdt>) -> Result<(), CrdtError> {
        self.0.try_merge(&other.0)
    }

    /// Merges `other` into `self` through the plugin registry.
    ///
    /// # Errors
    ///
    /// See [`Crdt::merge_via_registry`]; `self` is unchanged on error.
    pub fn merge_via_registry(
        &mut self,
        other: &Validated<Crdt>,
        registry: &uni_plugin::PluginRegistry,
    ) -> Result<(), CrdtError> {
        self.0.merge_via_registry(&other.0, registry)
    }
}

/// The encodings a CRDT arrives in.
#[derive(Debug, Clone, Copy)]
pub enum CrdtInput<'a> {
    /// A parsed JSON value (the property-map form).
    Json(&'a serde_json::Value),
    /// JSON text (the form a Cypher string literal carries).
    Text(&'a str),
    /// MessagePack bytes (the storage column form).
    MessagePack(&'a [u8]),
}

impl<'a> From<&'a serde_json::Value> for CrdtInput<'a> {
    fn from(v: &'a serde_json::Value) -> Self {
        CrdtInput::Json(v)
    }
}

impl<'a> From<&'a str> for CrdtInput<'a> {
    fn from(s: &'a str) -> Self {
        CrdtInput::Text(s)
    }
}

impl<'a> From<&'a [u8]> for CrdtInput<'a> {
    fn from(b: &'a [u8]) -> Self {
        CrdtInput::MessagePack(b)
    }
}

impl<'a> From<&'a Vec<u8>> for CrdtInput<'a> {
    fn from(b: &'a Vec<u8>) -> Self {
        CrdtInput::MessagePack(b.as_slice())
    }
}

/// Outcome of [`decode_with_mode`].
#[derive(Debug, Clone)]
pub enum Decoded {
    /// The payload decoded and validated.
    Valid(Validated<Crdt>),
    /// [`CrdtDecodeMode::Lenient`] only: the payload failed to decode.
    Quarantined {
        /// The stored value as generic JSON, unchanged, or `None` when the
        /// bytes do not parse as a JSON / MessagePack object at all.
        raw: Option<serde_json::Value>,
        /// Why it failed.
        error: CrdtError,
    },
}

/// Maps a serde error to the typed CRDT error.
fn classify(message: String) -> CrdtError {
    if message.contains(INVARIANT_MARKER) {
        CrdtError::Invalid(message)
    } else {
        CrdtError::Serialization(message)
    }
}

/// Decodes and validates a CRDT.
///
/// This is the one decoder: every read and write path goes through it.
///
/// # Errors
///
/// - [`CrdtError::Invalid`] when the payload parses but breaks an invariant.
/// - [`CrdtError::Serialization`] when it does not parse as a CRDT.
pub fn decode<'a>(input: impl Into<CrdtInput<'a>>) -> Result<Validated<Crdt>, CrdtError> {
    let crdt = match input.into() {
        // A `Crdt` is `#[serde(tag = "t", content = "d")]`: only an object can
        // be one. Refusing other shapes up front avoids walking large
        // non-CRDT values.
        CrdtInput::Json(v) if !v.is_object() => {
            return Err(CrdtError::Serialization(
                "a CRDT payload must be a JSON object".to_owned(),
            ));
        }
        CrdtInput::Json(v) => Crdt::deserialize_value(v).map_err(|e| classify(e.to_string()))?,
        CrdtInput::Text(s) => {
            serde_json::from_str::<Crdt>(s).map_err(|e| classify(e.to_string()))?
        }
        CrdtInput::MessagePack(b) => {
            rmp_serde::from_slice::<Crdt>(b).map_err(|e| classify(e.to_string()))?
        }
    };
    // The per-type wire decoders already validated; this re-check is cheap
    // and keeps `Validated` honest if a wire decoder is ever loosened.
    Validated::new(crdt)
}

/// Decodes a CRDT, quarantining failures under [`CrdtDecodeMode::Lenient`].
///
/// # Errors
///
/// Under [`CrdtDecodeMode::Strict`], the errors of [`decode`]. Under
/// [`CrdtDecodeMode::Lenient`] it never fails: a failure is logged and
/// returned as [`Decoded::Quarantined`].
pub fn decode_with_mode<'a>(
    input: impl Into<CrdtInput<'a>>,
    mode: CrdtDecodeMode,
) -> Result<Decoded, CrdtError> {
    let input = input.into();
    match decode(input) {
        Ok(v) => Ok(Decoded::Valid(v)),
        Err(e) if mode == CrdtDecodeMode::Strict => Err(e),
        Err(error) => {
            // Only a CRDT-shaped value (an object) is returned unchanged: a
            // stray scalar that happens to parse (one MessagePack byte is a
            // number) is not the stored CRDT, so it reads as `None` (#233:
            // never fabricate a value).
            // The generic re-parse can fail too (the bytes are not JSON /
            // MessagePack at all); that failure is reported below with the
            // decode error, and the value reads as `None`.
            let generic: Result<serde_json::Value, String> = match input {
                CrdtInput::Json(v) => Ok(v.clone()),
                CrdtInput::Text(s) => {
                    serde_json::from_str::<serde_json::Value>(s).map_err(|e| e.to_string())
                }
                CrdtInput::MessagePack(b) => {
                    rmp_serde::from_slice::<serde_json::Value>(b).map_err(|e| e.to_string())
                }
            };
            let (raw, unreadable) = match generic {
                Ok(v) if v.is_object() => (Some(v), None),
                Ok(_) => (None, Some("not an object".to_owned())),
                Err(e) => (None, Some(e)),
            };
            tracing::warn!(
                error = %error,
                unreadable = ?unreadable,
                "quarantined a stored CRDT that failed to decode; returning the stored value \
                 unchanged (CrdtDecodeMode::Lenient)"
            );
            Ok(Decoded::Quarantined { raw, error })
        }
    }
}

impl Crdt {
    /// Decodes and validates a CRDT from MessagePack bytes.
    ///
    /// Shorthand for [`decode`] on bytes, unwrapped.
    ///
    /// # Errors
    ///
    /// See [`decode`].
    pub fn from_msgpack(bytes: &[u8]) -> Result<Self, CrdtError> {
        decode(bytes).map(Validated::into_inner)
    }

    /// Deserializes from a borrowed JSON value without cloning the tree.
    fn deserialize_value(v: &serde_json::Value) -> Result<Crdt, serde_json::Error> {
        use serde::Deserialize;
        Crdt::deserialize(v)
    }
}

#[cfg(test)]
mod read_mode_tests {
    use super::*;

    #[test]
    fn read_mode_defaults_to_strict_and_scopes_nest() {
        assert_eq!(read_mode(), CrdtDecodeMode::Strict);
        with_read_mode(CrdtDecodeMode::Lenient, || {
            assert_eq!(read_mode(), CrdtDecodeMode::Lenient);
            with_read_mode(CrdtDecodeMode::Strict, || {
                assert_eq!(read_mode(), CrdtDecodeMode::Strict);
            });
            assert_eq!(read_mode(), CrdtDecodeMode::Lenient);
        });
        assert_eq!(read_mode(), CrdtDecodeMode::Strict);
    }

    #[test]
    fn a_panicking_scope_restores_the_previous_mode() {
        let caught = std::panic::catch_unwind(|| {
            with_read_mode(CrdtDecodeMode::Lenient, || panic!("inside the scope"));
        });
        assert!(caught.is_err());
        assert_eq!(read_mode(), CrdtDecodeMode::Strict);
    }

    #[test]
    fn decode_stored_follows_the_scope() {
        // An ORSet whose live dot lies beyond its version vector.
        let invalid = r#"{"t":"os","d":{"dots":{"x":[["a",2]]},"vv":{"a":1}}}"#;
        assert!(decode_stored(invalid).is_err());
        let quarantined = with_read_mode(CrdtDecodeMode::Lenient, || decode_stored(invalid));
        assert!(matches!(
            quarantined,
            Ok(Decoded::Quarantined { raw: Some(_), .. })
        ));
    }
}
