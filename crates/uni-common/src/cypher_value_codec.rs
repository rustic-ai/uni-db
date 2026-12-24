// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! MessagePack-based binary encoding for CypherValue (uni_common::Value).
//!
//! # Design
//!
//! All property values are stored as self-describing binary blobs in Arrow
//! `LargeBinary` columns. Each blob has the format:
//!
//! ```text
//! [tag_byte: u8][msgpack_payload: bytes]
//! ```
//!
//! The tag byte provides O(1) type identification without deserialization.
//! MessagePack preserves int/float distinction natively (unlike JSON).
//!
//! # Tag Constants
//!
//! | Tag | Type | Payload |
//! |-----|------|---------|
//! | 0 | Null | empty |
//! | 1 | Bool | msgpack bool |
//! | 2 | Int | msgpack i64 |
//! | 3 | Float | msgpack f64 |
//! | 4 | String | msgpack string |
//! | 5 | List | msgpack array of recursively-encoded blobs |
//! | 6 | Map | msgpack map of string → recursively-encoded blobs |
//! | 7 | Bytes | msgpack binary |
//! | 8 | Node | msgpack {vid, label, props} |
//! | 9 | Edge | msgpack {eid, type, src, dst, props} |
//! | 10 | Path | msgpack {nodes, rels} |
//! | 11 | Date | msgpack i32 (days since epoch) |
//! | 12 | Time | msgpack i64 (nanoseconds since midnight) |
//! | 13 | DateTime | msgpack i64 (nanoseconds since epoch) |
//! | 14 | Duration | msgpack {months, days, nanos} |
//! | 15 | Handle | process nonce and id of an interned value (see [`handle`]); never stored |
//! | 16 | Vector | msgpack array of f32 |
//! | 17 | LocalTime | msgpack i64 (nanoseconds since midnight) |
//! | 18 | LocalDateTime | msgpack i64 (nanoseconds since epoch) |
//! | 19 | Btic | 24-byte packed BTIC (lo, hi, meta) |
//! | 20 | SparseVector | packed sparse-vector encoding (indices + weights) |
//! | 21 | BinaryVector | msgpack binary (packed `u8` lanes) |
//!
//! Nested values (List elements, Map values, Node/Edge properties) are
//! recursively encoded as `[tag][payload]` blobs.
//!
//! # How a nested blob is written
//!
//! A child that holds at most two further levels is a msgpack *array* of its
//! bytes, one integer a byte. A deeper child is a msgpack *binary*. Before
//! 7.0.0 every child was an array, and because an integer of 128 or more takes
//! two bytes, each level could double the one below it: a list nested 40 deep
//! took 2^40 bytes and never finished.
//!
//! Keeping the array for shallow children keeps the encoding of every value of
//! three levels or fewer what it was, byte for byte, at a bounded cost. A
//! deeper value written by an earlier release still decodes, but its bytes are
//! not the ones [`encode`] gives: [`recanonicalize`] rewrites them, and a key
//! built from bytes must go through it.
//!
//! No value nests more than [`MAX_VALUE_DEPTH`] levels:
//! see [`Value::check_depth`].

use crate::api::error::UniError;
use crate::core::id::{Eid, Vid};
use crate::value::{Edge, MAX_VALUE_DEPTH, Node, Path, Value, value_too_deep};
use serde::{Deserialize, Serialize};
use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};

// Tag constants
pub const TAG_NULL: u8 = 0;
pub const TAG_BOOL: u8 = 1;
pub const TAG_INT: u8 = 2;
pub const TAG_FLOAT: u8 = 3;
pub const TAG_STRING: u8 = 4;
pub const TAG_LIST: u8 = 5;
pub const TAG_MAP: u8 = 6;
pub const TAG_BYTES: u8 = 7;
pub const TAG_NODE: u8 = 8;
pub const TAG_EDGE: u8 = 9;
pub const TAG_PATH: u8 = 10;
pub const TAG_DATE: u8 = 11;
pub const TAG_TIME: u8 = 12;
pub const TAG_DATETIME: u8 = 13;
pub const TAG_DURATION: u8 = 14;
/// An interned value: an id naming an entry in [`handle`]'s registry.
///
/// A `collect()` of *n* entities is one opaque blob, and every operator above
/// copies its input columns forward once per output row — so a traversal
/// re-materialises the whole list per fan-out row, `rows × list_size` bytes,
/// which is what OOM-kills LDBC IC3 and IC12 at SF1. A handle makes the copy
/// 17 bytes regardless of the list's size. See the module docs on [`handle`].
pub const TAG_HANDLE: u8 = 15;
pub const TAG_VECTOR: u8 = 16;
pub const TAG_LOCALTIME: u8 = 17;
pub const TAG_LOCALDATETIME: u8 = 18;
pub const TAG_BTIC: u8 = 19;
pub const TAG_SPARSE_VECTOR: u8 = 20;
pub const TAG_BINARY_VECTOR: u8 = 21;

pub mod handle {
    //! Interning for values whose encoded form is large and copied per row.
    //!
    //! [`super::TAG_HANDLE`] blobs carry an id into the registry here instead
    //! of the value's own bytes, so `arrow::compute::take` and
    //! `ScalarValue::to_array_of_size` copy 17 bytes per row rather than the
    //! whole encoding. [`super::decode`] resolves a handle transparently, which
    //! is why none of its ~45 call sites had to change.
    //!
    //! # Why the registry is global
    //!
    //! Resolution has to be ambient: `decode(&[u8])` cannot grow a registry
    //! argument without touching every call site. A thread-local will not do
    //! either — DataFusion encodes on the worker thread that ran the aggregate
    //! and decodes on whichever thread later evaluates a predicate, so a
    //! thread-local would strand the value and fail an otherwise sound query.
    //!
    //! Lifetime is bounded by [`HandleScope`], not by the process: the scope
    //! owns every id registered through it and removes them on drop. One scope
    //! lives for one plan's execution, a sub-plan's (`CALL { }`, `EXISTS { }`, a
    //! Locy rule body) included: a body that runs once per outer row releases
    //! what it interned with the row, instead of holding it to the end of the
    //! statement.
    //!
    //! # A handle must never escape
    //!
    //! It is meaningless in another process and dangling after its scope ends,
    //! so it must not reach durable storage, a plugin, a returned result or the
    //! plan around a sub-plan. Use [`super::materialize`] at those boundaries.
    //! Resolution fails loudly rather than yielding `Null`, so an escape is a
    //! visible error and never a silently wrong answer.
    //!
    //! # A handle is not a key
    //!
    //! Two equal values interned apart have different handles, and an interned
    //! value and an equal inline one always differ. So nothing may group,
    //! deduplicate, join or look up by the bytes of a `LargeBinary` value: key
    //! it by `uni_query_functions`' `canonical_cypher_value_key` (what
    //! `DISTINCT`, grouping, `UNION` and `PARTITION BY` do) or decode it. Bytes
    //! are no key without handles either: `1` and `1.0` are equal and encode
    //! apart. The canonical key of a long value is a digest, computed once per
    //! interned value.
    //!
    //! # Process nonce
    //!
    //! A blob carries a random number drawn once per process next to the id.
    //! Ids restart at 1 in every process, so with the id alone a handle that
    //! had been stored resolved, in a later process, to whatever unrelated value
    //! was live under the same id.

    use std::collections::HashMap;
    use std::hash::{BuildHasher, Hasher};
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Arc, OnceLock, RwLock};

    use crate::api::error::UniError;
    use crate::value::Value;

    /// Encoded length from which a value is worth interning.
    ///
    /// Bytes, because bytes are what a carried value costs per row.
    pub const INTERN_MIN_BYTES: usize = 1024;

    static NEXT_ID: AtomicU64 = AtomicU64::new(1);

    fn registry() -> &'static RwLock<HashMap<u64, Arc<Interned>>> {
        static REGISTRY: OnceLock<RwLock<HashMap<u64, Arc<Interned>>>> = OnceLock::new();
        REGISTRY.get_or_init(|| RwLock::new(HashMap::new()))
    }

    /// The number that marks this process's handles.
    pub(super) fn nonce() -> u64 {
        static NONCE: OnceLock<u64> = OnceLock::new();
        *NONCE.get_or_init(|| {
            // `RandomState` is seeded by the operating system.
            let mut hasher = std::collections::hash_map::RandomState::new().build_hasher();
            hasher.write_u32(std::process::id());
            hasher.finish()
        })
    }

    /// A value held by the registry.
    #[derive(Debug)]
    pub struct Interned {
        repr: Repr,
        group_key: OnceLock<Vec<u8>>,
    }

    #[derive(Debug)]
    enum Repr {
        Value(Arc<Value>),
        /// Self-contained codec bytes. A decoded list of integers takes many
        /// times its encoding, which matters when many values are interned.
        Encoded(Box<[u8]>),
    }

    impl Interned {
        /// The value itself.
        ///
        /// # Errors
        ///
        /// If the value was interned as bytes that do not decode.
        pub fn value(&self) -> Result<Value, UniError> {
            match &self.repr {
                Repr::Value(v) => Ok(v.as_ref().clone()),
                Repr::Encoded(bytes) => super::decode(bytes),
            }
        }

        /// The value's grouping key, computed by `compute` on the first use.
        ///
        /// Kept beside the value because a carried value is grouped on once per
        /// row, and computing the key reads all of it.
        ///
        /// # Errors
        ///
        /// As [`Self::value`].
        pub fn group_key(&self, compute: impl FnOnce(Value) -> Vec<u8>) -> Result<&[u8], UniError> {
            if let Some(key) = self.group_key.get() {
                return Ok(key);
            }
            let key = compute(self.value()?);
            Ok(self.group_key.get_or_init(|| key))
        }
    }

    /// Owns the ids registered through it and releases them when dropped.
    ///
    /// Hold one for the duration of a query execution. Dropping it is what
    /// keeps the global registry from growing without bound.
    #[derive(Debug, Default)]
    pub struct HandleScope {
        ids: RwLock<Vec<u64>>,
    }

    impl HandleScope {
        /// A scope owning no ids yet.
        pub fn new() -> Self {
            Self::default()
        }

        /// Intern `value`, returning the id that names it.
        pub fn register(&self, value: Arc<Value>) -> u64 {
            self.insert(Repr::Value(value))
        }

        /// Intern `encoded` when it is long enough to be worth it.
        ///
        /// Returns the bytes a row should carry: a handle's, or `encoded`
        /// itself. `encoded` must be a self-contained encoding.
        #[must_use]
        pub fn intern_encoded(&self, encoded: Vec<u8>) -> Vec<u8> {
            if encoded.len() < INTERN_MIN_BYTES {
                return encoded;
            }
            super::encode_handle(self.insert(Repr::Encoded(encoded.into_boxed_slice())))
        }

        fn insert(&self, repr: Repr) -> u64 {
            let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
            let entry = Arc::new(Interned {
                repr,
                group_key: OnceLock::new(),
            });
            if let Ok(mut reg) = registry().write() {
                reg.insert(id, entry);
            }
            if let Ok(mut ids) = self.ids.write() {
                ids.push(id);
            }
            id
        }

        /// Ids this scope currently owns — for tests and diagnostics.
        pub fn len(&self) -> usize {
            self.ids.read().map(|i| i.len()).unwrap_or(0)
        }

        /// Whether this scope owns no ids.
        pub fn is_empty(&self) -> bool {
            self.len() == 0
        }
    }

    impl Drop for HandleScope {
        fn drop(&mut self) {
            let ids = match self.ids.get_mut() {
                Ok(ids) => std::mem::take(ids),
                Err(poisoned) => std::mem::take(poisoned.into_inner()),
            };
            if ids.is_empty() {
                return;
            }
            if let Ok(mut reg) = registry().write() {
                for id in ids {
                    reg.remove(&id);
                }
            }
        }
    }

    /// The interned value for `id`, or `None` if no live scope owns it.
    pub fn resolve(id: u64) -> Option<Arc<Interned>> {
        registry().read().ok()?.get(&id).cloned()
    }
}

// ---------------------------------------------------------------------------
// rmp_serde + UniError::Storage wrappers
// ---------------------------------------------------------------------------

/// Deserialize a MessagePack payload, wrapping any error in
/// `UniError::Storage` with a uniform `"failed to decode <type>: <e>"`
/// message. Used by every decode arm in this module.
fn decode_msgpack<'de, T: Deserialize<'de>>(
    payload: &'de [u8],
    type_name: &'static str,
) -> Result<T, UniError> {
    rmp_serde::from_slice(payload).map_err(|e| UniError::Storage {
        message: format!("failed to decode {type_name}: {e}"),
        source: None,
    })
}

/// Push `tag` onto `buf`, then append the MessagePack encoding of `value`.
/// Encoding into a `Vec<u8>` is infallible in practice; we keep the panic
/// path to match the historical contract.
fn encode_msgpack<T: Serialize>(buf: &mut Vec<u8>, tag: u8, value: &T, type_name: &'static str) {
    buf.push(tag);
    rmp_serde::encode::write(buf, value).unwrap_or_else(|_| panic!("{type_name} encode failed"));
}

/// Canonicalize a `(indices, values)` pair into a valid [`uni_sparse_vector::SparseVector`].
///
/// Defensive, infallible counterpart to ingest validation: sorts term ids, sums the
/// weights of duplicates, and drops non-finite weights (mirroring the auto-embed
/// canonicalizer) so the durable [`encode`] path can never panic on a value that
/// bypassed the executor's `coerce_and_validate_property_value` (issue #95). Mismatched
/// array lengths collapse to the shorter side rather than aborting the write.
fn canonical_sparse_vector(indices: &[u32], values: &[f32]) -> uni_sparse_vector::SparseVector {
    let pairs: Vec<(u32, f32)> = indices
        .iter()
        .copied()
        .zip(values.iter().copied())
        .filter(|&(_, w)| w.is_finite())
        .collect();
    // `from_pairs` over finite weights only re-errors if a duplicate-term summation
    // overflows to ±inf; fall back to the empty vector so encoding never panics.
    uni_sparse_vector::SparseVector::from_pairs(pairs).unwrap_or_else(|_| {
        uni_sparse_vector::SparseVector::new(Vec::new(), Vec::new())
            .expect("empty sparse vector is always valid")
    })
}

// ---------------------------------------------------------------------------
// Public encode/decode API
// ---------------------------------------------------------------------------

/// Encode a Value to tagged MessagePack bytes.
pub fn encode(value: &Value) -> Vec<u8> {
    let mut buf = Vec::new();
    encode_to_buf(value, &mut buf);
    buf
}

/// Length of a handle blob: the tag, the process nonce and the id.
const HANDLE_LEN: usize = 17;

/// Length of the handle blobs of releases 4.0.0 to 6.0.0: the tag and the id.
const LEGACY_HANDLE_LEN: usize = 9;

/// Encode a reference to an interned value:
/// `[TAG_HANDLE][nonce as 8 LE bytes][id as 8 LE bytes]`.
///
/// Seventeen bytes regardless of how large the interned value is — that is the
/// entire point. See [`handle`] for the lifetime rules, and [`materialize`]
/// for the boundaries at which this must be turned back into real bytes.
pub fn encode_handle(id: u64) -> Vec<u8> {
    let mut buf = Vec::with_capacity(HANDLE_LEN);
    buf.push(TAG_HANDLE);
    buf.extend_from_slice(&handle::nonce().to_le_bytes());
    buf.extend_from_slice(&id.to_le_bytes());
    buf
}

/// The id in `bytes`, if they are a handle this process made.
fn own_handle_id(bytes: &[u8]) -> Option<u64> {
    let payload = bytes
        .strip_prefix(&[TAG_HANDLE])
        .filter(|p| p.len() == HANDLE_LEN - 1)?;
    let (nonce, id) = payload.split_at(8);
    (nonce == handle::nonce().to_le_bytes())
        .then(|| id.try_into().ok().map(u64::from_le_bytes))
        .flatten()
}

/// Whether `bytes` is a handle blob of this process, live or not.
///
/// The process nonce makes a false match on other bytes impossible in
/// practice, so this may be asked of raw bytes too.
pub fn is_handle(bytes: &[u8]) -> bool {
    own_handle_id(bytes).is_some()
}

/// The interned entry `bytes` names, or `None` if they are not a handle.
///
/// # Errors
///
/// For any other [`TAG_HANDLE`] blob: a handle whose scope has ended, one
/// another process made, or one that is malformed.
pub fn resolve_handle(bytes: &[u8]) -> Result<Option<std::sync::Arc<handle::Interned>>, UniError> {
    if bytes.first() != Some(&TAG_HANDLE) {
        return Ok(None);
    }
    let message = match own_handle_id(bytes) {
        Some(id) => match handle::resolve(id) {
            Some(entry) => return Ok(Some(entry)),
            None => format!(
                "interned value {id} is no longer live — a handle escaped the query scope \
                 that owned it"
            ),
        },
        None if bytes.len() == LEGACY_HANDLE_LEN => "a query-internal reference was stored \
             in place of a value by a release between 4.0.0 and 6.0.0; the value itself \
             was not stored and cannot be recovered"
            .to_string(),
        None => format!(
            "a query-internal reference of {} bytes was not made by this process",
            bytes.len()
        ),
    };
    Err(UniError::Storage {
        message,
        source: None,
    })
}

/// Refuse `value` if it holds a handle's bytes.
///
/// For the write paths. [`encode`] cannot emit a handle, but one that some
/// decoder mistook for opaque bytes reaches it as a [`Value::Bytes`], and was
/// stored that way.
///
/// # Errors
///
/// When a handle of this process is found, at any depth of lists and maps, and
/// for a value nested past [`MAX_VALUE_DEPTH`].
pub fn refuse_handle(value: &Value) -> Result<(), UniError> {
    value.check_depth()?;
    refuse_handle_inside(value)
}

fn refuse_handle_inside(value: &Value) -> Result<(), UniError> {
    match value {
        Value::Bytes(bytes) if is_handle(bytes) => Err(UniError::Storage {
            message: "a query-internal reference reached a write in place of its value".to_string(),
            source: None,
        }),
        Value::List(items) => items.iter().try_for_each(refuse_handle_inside),
        Value::Map(map) => map.values().try_for_each(refuse_handle_inside),
        _ => Ok(()),
    }
}

/// Resolve any handle in `bytes` into a self-contained encoding.
///
/// Call this at every boundary a handle must not cross — durable storage, the
/// plugin/IPC surface, a sub-plan's output and returned results. Bytes that are
/// not a handle are returned unchanged, so this is safe to apply broadly.
///
/// # Errors
///
/// If a handle's scope has already ended. That is a bug in scoping rather than
/// bad input, and failing here is deliberate: the alternative is persisting an
/// id that means nothing.
pub fn materialize(bytes: &[u8]) -> Result<std::borrow::Cow<'_, [u8]>, UniError> {
    if !is_handle(bytes) {
        return Ok(std::borrow::Cow::Borrowed(bytes));
    }
    Ok(std::borrow::Cow::Owned(encode(&decode(bytes)?)))
}

/// Decode `bytes`, or take them as opaque bytes if they are no codec value.
///
/// For a column nothing marks as holding one or the other. A blob of a
/// handle's shape is an error, not opaque bytes: read as such, a list that had
/// outlived its scope came back as the bytes of its handle, and a write stored
/// them.
///
/// # Errors
///
/// For a blob of the shape of a handle that does not resolve, and as
/// [`decode`] for a value nested past [`MAX_VALUE_DEPTH`].
pub fn decode_or_opaque(bytes: &[u8]) -> Result<Value, UniError> {
    match decode(bytes) {
        Ok(value) => Ok(value),
        Err(e) if is_too_deep(&e) => Err(e),
        Err(e)
            if bytes.first() == Some(&TAG_HANDLE)
                && matches!(bytes.len(), HANDLE_LEN | LEGACY_HANDLE_LEN) =>
        {
            Err(e)
        }
        Err(_) => Ok(Value::Bytes(bytes.to_vec())),
    }
}

/// Whether [`decode`] failed on a value that nests too deep, not on bytes that
/// are no encoding.
///
/// What tries another reading of undecodable bytes must not try it for these.
#[must_use]
pub fn is_too_deep(error: &UniError) -> bool {
    matches!(error, UniError::InvalidArgument { .. })
}

/// Decode tagged MessagePack bytes to a Value.
///
/// # Errors
///
/// [`UniError::Storage`] for bytes that are no encoding, and
/// [`UniError::InvalidArgument`] for a value nested past [`MAX_VALUE_DEPTH`].
pub fn decode(bytes: &[u8]) -> Result<Value, UniError> {
    decode_within(bytes, MAX_VALUE_DEPTH)
}

/// Decodes the value of `bytes`, which may hold `levels` containers in each
/// other.
fn decode_within(bytes: &[u8], levels: usize) -> Result<Value, UniError> {
    if bytes.is_empty() {
        return Err(UniError::Storage {
            message: "empty CypherValue bytes".to_string(),
            source: None,
        });
    }
    let tag = bytes[0];
    let payload = &bytes[1..];
    let inside = || levels.checked_sub(1).ok_or_else(value_too_deep);
    let decode_props = |props: Vec<(String, Blob<'_>)>| {
        let levels = inside()?;
        props
            .into_iter()
            .map(|(k, blob)| Ok((k, decode_within(&blob.0, levels)?)))
            .collect::<Result<HashMap<_, _>, UniError>>()
    };

    match tag {
        TAG_NULL => Ok(Value::Null),
        // Resolved through the registry rather than parsed. Fails loudly on a
        // dangling id: a handle that outlived its scope is a scoping bug, and
        // returning Null here would turn it into a wrong answer.
        TAG_HANDLE => match resolve_handle(bytes)? {
            Some(entry) => {
                let value = entry.value()?;
                if value.fits_depth(levels) {
                    Ok(value)
                } else {
                    Err(value_too_deep())
                }
            }
            None => unreachable!("the tag was just matched"),
        },
        TAG_BOOL => Ok(Value::Bool(decode_msgpack(payload, "bool")?)),
        TAG_INT => Ok(Value::Int(decode_msgpack(payload, "int")?)),
        TAG_FLOAT => Ok(Value::Float(decode_msgpack(payload, "float")?)),
        TAG_STRING => Ok(Value::String(decode_msgpack(payload, "string")?)),
        TAG_BYTES => Ok(Value::Bytes(decode_msgpack(payload, "bytes")?)),
        TAG_LIST => {
            let levels = inside()?;
            let blobs: Vec<Blob<'_>> = decode_msgpack(payload, "list")?;
            let items: Result<Vec<Value>, UniError> =
                blobs.iter().map(|b| decode_within(&b.0, levels)).collect();
            Ok(Value::List(items?))
        }
        TAG_MAP => {
            let levels = inside()?;
            let blob_map: HashMap<String, Blob<'_>> = decode_msgpack(payload, "map")?;
            let mut map = HashMap::with_capacity(blob_map.len());
            for (k, v_blob) in blob_map {
                map.insert(k, decode_within(&v_blob.0, levels)?);
            }
            Ok(Value::Map(map))
        }
        TAG_NODE => {
            let np: NodePayload<'_> = decode_msgpack(payload, "node")?;
            Ok(Value::Node(Node {
                vid: np.vid,
                labels: np.labels,
                properties: decode_props(np.properties)?,
            }))
        }
        TAG_EDGE => {
            let ep: EdgePayload<'_> = decode_msgpack(payload, "edge")?;
            Ok(Value::Edge(Edge {
                eid: ep.eid,
                edge_type: ep.edge_type,
                src: ep.src,
                dst: ep.dst,
                properties: decode_props(ep.properties)?,
            }))
        }
        TAG_PATH => {
            let levels = inside()?;
            let pp: PathPayload<'_> = decode_msgpack(payload, "path")?;
            let nodes: Result<Vec<Node>, UniError> = pp
                .nodes
                .iter()
                .map(|b| match decode_within(&b.0, levels)? {
                    Value::Node(n) => Ok(n),
                    _ => Err(UniError::Storage {
                        message: "path node blob is not a Node".to_string(),
                        source: None,
                    }),
                })
                .collect();
            let edges: Result<Vec<Edge>, UniError> = pp
                .edges
                .iter()
                .map(|b| match decode_within(&b.0, levels)? {
                    Value::Edge(e) => Ok(e),
                    _ => Err(UniError::Storage {
                        message: "path edge blob is not an Edge".to_string(),
                        source: None,
                    }),
                })
                .collect();
            Ok(Value::Path(Path {
                nodes: nodes?,
                edges: edges?,
            }))
        }
        TAG_VECTOR => Ok(Value::Vector(decode_msgpack(payload, "vector")?)),
        TAG_BINARY_VECTOR => Ok(Value::BinaryVector(decode_msgpack(
            payload,
            "binary vector",
        )?)),
        TAG_DATE => Ok(Value::Temporal(crate::value::TemporalValue::Date {
            days_since_epoch: decode_msgpack(payload, "date")?,
        })),
        TAG_LOCALTIME => Ok(Value::Temporal(crate::value::TemporalValue::LocalTime {
            nanos_since_midnight: decode_msgpack(payload, "localtime")?,
        })),
        TAG_TIME => {
            let tp: TimePayload = decode_msgpack(payload, "time")?;
            Ok(Value::Temporal(crate::value::TemporalValue::Time {
                nanos_since_midnight: tp.nanos,
                offset_seconds: tp.offset,
            }))
        }
        TAG_LOCALDATETIME => Ok(Value::Temporal(
            crate::value::TemporalValue::LocalDateTime {
                nanos_since_epoch: decode_msgpack(payload, "localdatetime")?,
            },
        )),
        TAG_DATETIME => {
            let dp: DateTimePayload = decode_msgpack(payload, "datetime")?;
            Ok(Value::Temporal(crate::value::TemporalValue::DateTime {
                nanos_since_epoch: dp.nanos,
                offset_seconds: dp.offset,
                timezone_name: dp.tz_name,
            }))
        }
        TAG_DURATION => {
            let dp: DurationPayload = decode_msgpack(payload, "duration")?;
            Ok(Value::Temporal(crate::value::TemporalValue::Duration {
                months: dp.months,
                days: dp.days,
                nanos: dp.nanos,
            }))
        }
        TAG_BTIC => {
            let btic = uni_btic::encode::decode_slice(payload).map_err(|e| UniError::Storage {
                message: format!("failed to decode BTIC: {e}"),
                source: None,
            })?;
            Ok(Value::Temporal(crate::value::TemporalValue::Btic {
                lo: btic.lo(),
                hi: btic.hi(),
                meta: btic.meta(),
            }))
        }
        TAG_SPARSE_VECTOR => {
            let sv = uni_sparse_vector::encode::decode_slice(payload).map_err(|e| {
                UniError::Storage {
                    message: format!("failed to decode SparseVector: {e}"),
                    source: None,
                }
            })?;
            let (indices, values) = sv.into_parts();
            Ok(Value::SparseVector { indices, values })
        }
        _ => Err(UniError::Storage {
            message: format!("unknown CypherValue tag: {tag}"),
            source: None,
        }),
    }
}

// ---------------------------------------------------------------------------
// O(1) introspection API (no deserialization)
// ---------------------------------------------------------------------------

/// Peek at the tag byte without deserializing.
pub fn peek_tag(bytes: &[u8]) -> Option<u8> {
    bytes.first().copied()
}

/// Fast null check.
pub fn is_null(bytes: &[u8]) -> bool {
    peek_tag(bytes) == Some(TAG_NULL)
}

// ---------------------------------------------------------------------------
// Fast typed decode (skip Value construction)
// ---------------------------------------------------------------------------

// The four fast decoders return `Result<Option<T>>`, not `Option<T>`.
//
// #233: they used to end in `rmp_serde::from_slice(..).ok()`, which collapsed
// two unrelated outcomes into one `None`:
//
// - the tag does not match — an ordinary type mismatch the caller handles, and
// - the tag DID match but the payload is truncated or malformed — corruption.
//
// Callers could not tell them apart, so they treated both as "not my type":
// `decode_bool(..).unwrap_or(false)` in the boolean-cast UDF turned a corrupt
// payload into `false`, silently making a `WHERE` predicate fail and dropping
// the row. `Ok(None)` now means the first and `Err` the second, matching the
// slow-path sibling `decode_msgpack`, which has always returned `Result`.

/// Decode an int directly without constructing a Value.
///
/// # Errors
///
/// [`UniError::Storage`] if the payload is tagged as an int but does not
/// decode. `Ok(None)` — not an error — means it carries some other tag.
pub fn decode_int(bytes: &[u8]) -> Result<Option<i64>, UniError> {
    if bytes.first().copied() != Some(TAG_INT) {
        return Ok(None);
    }
    decode_msgpack(&bytes[1..], "i64").map(Some)
}

/// Decode a float directly without constructing a Value.
///
/// # Errors
///
/// [`UniError::Storage`] if the payload is tagged as a float but does not
/// decode. `Ok(None)` means it carries some other tag.
pub fn decode_float(bytes: &[u8]) -> Result<Option<f64>, UniError> {
    if bytes.first().copied() != Some(TAG_FLOAT) {
        return Ok(None);
    }
    decode_msgpack(&bytes[1..], "f64").map(Some)
}

/// Decode a bool directly without constructing a Value.
///
/// # Errors
///
/// [`UniError::Storage`] if the payload is tagged as a bool but does not
/// decode. `Ok(None)` means it carries some other tag.
pub fn decode_bool(bytes: &[u8]) -> Result<Option<bool>, UniError> {
    if bytes.first().copied() != Some(TAG_BOOL) {
        return Ok(None);
    }
    decode_msgpack(&bytes[1..], "bool").map(Some)
}

/// Decode a string directly without constructing a Value.
///
/// # Errors
///
/// [`UniError::Storage`] if the payload is tagged as a string but does not
/// decode. `Ok(None)` means it carries some other tag.
pub fn decode_string(bytes: &[u8]) -> Result<Option<String>, UniError> {
    if bytes.first().copied() != Some(TAG_STRING) {
        return Ok(None);
    }
    decode_msgpack(&bytes[1..], "String").map(Some)
}

// ---------------------------------------------------------------------------
// Fast typed encode (skip Value construction)
// ---------------------------------------------------------------------------

/// Encode an int directly without constructing a Value.
pub fn encode_int(value: i64) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.push(TAG_INT);
    rmp_serde::encode::write(&mut buf, &value).expect("int encode failed");
    buf
}

/// Encode a float directly without constructing a Value.
pub fn encode_float(value: f64) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.push(TAG_FLOAT);
    rmp_serde::encode::write(&mut buf, &value).expect("float encode failed");
    buf
}

/// Encode a bool directly without constructing a Value.
pub fn encode_bool(value: bool) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.push(TAG_BOOL);
    rmp_serde::encode::write(&mut buf, &value).expect("bool encode failed");
    buf
}

/// Encode a string directly without constructing a Value.
pub fn encode_string(value: &str) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.push(TAG_STRING);
    rmp_serde::encode::write(&mut buf, value).expect("string encode failed");
    buf
}

/// Encode null directly.
pub fn encode_null() -> Vec<u8> {
    vec![TAG_NULL]
}

/// Extract a map entry as raw bytes without decoding the entire map.
///
/// This is useful for extracting a single property from overflow JSON
/// without paying the cost of decoding all other properties.
///
/// `Ok(None)` means the entry is not there; `Err` means the blob is corrupt.
///
/// This returned a bare `Option` and documented that `None` covered all three
/// of "not a map", "key absent" and "deserialization failed" — so a caller
/// reading a property out of a corrupt overflow blob was told the property was
/// absent, which is a legal answer and a wrong one (#233 class). Splitting the
/// two is the same shape D2 gave the fast-decode quartet: `Ok(None)` for a
/// case the caller handles, `Err` for a payload that will not parse.
///
/// A blob that is not `TAG_MAP` stays `Ok(None)`: overflow columns hold a map
/// or nothing, and a non-map blob is the caller's "nothing" rather than damage.
///
/// # Errors
///
/// Returns [`UniError::Storage`] when the payload is tagged as a map but does
/// not deserialize as one.
pub fn extract_map_entry_raw(blob: &[u8], key: &str) -> Result<Option<Vec<u8>>, UniError> {
    if blob.first().copied() != Some(TAG_MAP) {
        return Ok(None);
    }
    let payload = &blob[1..];
    let mut blob_map: HashMap<String, Blob<'_>> =
        rmp_serde::from_slice(payload).map_err(|e| UniError::Storage {
            message: format!("overflow map payload failed to deserialize: {e}"),
            source: None,
        })?;
    Ok(blob_map.remove(key).map(|blob| blob.0.into_owned()))
}

// ---------------------------------------------------------------------------
// Internal helpers
// ---------------------------------------------------------------------------

/// Levels a child may hold and still be written as an array of integers.
///
/// Each level at most doubles its bytes, so this bounds the encoding at a small
/// multiple of the value. Changing it changes the bytes of stored values.
const ARRAY_CHILD_LEVELS: usize = 2;

/// Whether `value` holds more than `levels` containers in each other.
///
/// Looks no deeper than that, so it costs what those levels hold.
fn nests_past(value: &Value, levels: usize) -> bool {
    let any = |mut children: std::collections::hash_map::Values<'_, String, Value>| match levels {
        0 => true,
        _ => children.any(|v| nests_past(v, levels - 1)),
    };
    match value {
        Value::List(items) => levels == 0 || items.iter().any(|v| nests_past(v, levels - 1)),
        Value::Map(map) => any(map.values()),
        Value::Node(node) => any(node.properties.values()),
        Value::Edge(edge) => any(edge.properties.values()),
        Value::Path(path) => {
            levels < 2
                || path
                    .nodes
                    .iter()
                    .map(|n| &n.properties)
                    .chain(path.edges.iter().map(|e| &e.properties))
                    .any(|p| p.values().any(|v| nests_past(v, levels - 2)))
        }
        _ => false,
    }
}

/// Appends `value` as the element of a container: see the module
/// documentation for the two forms.
fn encode_child(value: &Value, buf: &mut Vec<u8>) {
    if nests_past(value, ARRAY_CHILD_LEVELS) {
        // Written in place behind a header of fixed width, so a level costs its
        // own bytes and not a copy of all it holds.
        const BIN_32: u8 = 0xc6;
        buf.push(BIN_32);
        let header = buf.len();
        buf.extend_from_slice(&[0; 4]);
        encode_to_buf(value, buf);
        let len = u32::try_from(buf.len() - header - 4).expect("a nested value is under 4 GiB");
        buf[header..header + 4].copy_from_slice(&len.to_be_bytes());
    } else {
        let blob = encode(value);
        write_len(buf, blob.len(), "nested value");
        for byte in blob {
            rmp::encode::write_uint8(buf, byte).expect("writing to memory cannot fail");
        }
    }
}

fn encode_properties(properties: &HashMap<String, Value>, buf: &mut Vec<u8>) {
    write_len(buf, properties.len(), "properties");
    for (k, v) in properties.iter().collect::<BTreeMap<_, _>>() {
        write_len(buf, 2, "property");
        write_field(buf, k);
        encode_child(v, buf);
    }
}

fn write_len(buf: &mut Vec<u8>, len: usize, what: &str) {
    let len = u32::try_from(len).unwrap_or_else(|_| panic!("{what} has 2^32 elements or more"));
    rmp::encode::write_array_len(buf, len).expect("writing to memory cannot fail");
}

fn write_field<T: Serialize>(buf: &mut Vec<u8>, field: &T) {
    rmp_serde::encode::write(buf, field).expect("writing to memory cannot fail");
}

/// A nested blob in either form: binary bytes, or an array of integers.
struct Blob<'a>(Cow<'a, [u8]>);

impl<'de: 'a, 'a> Deserialize<'de> for Blob<'a> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Bytes;

        impl<'de> serde::de::Visitor<'de> for Bytes {
            type Value = Cow<'de, [u8]>;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a nested value: binary, or an array of bytes")
            }

            fn visit_borrowed_bytes<E>(self, v: &'de [u8]) -> Result<Self::Value, E> {
                Ok(Cow::Borrowed(v))
            }

            fn visit_bytes<E>(self, v: &[u8]) -> Result<Self::Value, E> {
                Ok(Cow::Owned(v.to_vec()))
            }

            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> Result<Self::Value, A::Error> {
                // The length is the input's claim: grow to it, do not trust it.
                let mut bytes = Vec::with_capacity(seq.size_hint().unwrap_or(0).min(4096));
                while let Some(byte) = seq.next_element::<u8>()? {
                    bytes.push(byte);
                }
                Ok(Cow::Owned(bytes))
            }
        }

        deserializer.deserialize_any(Bytes).map(Blob)
    }
}

/// `bytes` as [`encode`] writes the value they hold, or `None` if they are.
///
/// Only a value nested four levels or more and written before 7.0.0 differs.
/// The vertex scans apply it to what they read, so the statement above them has
/// one encoding per value.
///
/// # Errors
///
/// As [`decode`], for bytes that look like such a value.
///
/// # Examples
///
/// ```
/// use uni_common::Value;
/// use uni_common::cypher_value_codec::{encode, recanonicalize};
///
/// let bytes = encode(&Value::List(vec![Value::Int(300)]));
/// assert!(recanonicalize(&bytes)?.is_none());
/// # Ok::<(), uni_common::UniError>(())
/// ```
pub fn recanonicalize(bytes: &[u8]) -> Result<Option<Vec<u8>>, UniError> {
    if !matches!(
        bytes.first(),
        Some(&(TAG_LIST | TAG_MAP | TAG_NODE | TAG_EDGE | TAG_PATH))
    ) || !may_be_old_nesting(bytes)
    {
        return Ok(None);
    }
    let canonical = encode(&decode(bytes)?);
    Ok((canonical != bytes).then_some(canonical))
}

/// Whether `bytes` may hold a child of three levels in the array form.
///
/// Whatever the values are, the header of the third container down is a byte of
/// 128 or more, and each level writes such a byte as two, `cc` first: three
/// levels turn it into seven `cc` and the byte.
///
/// Takes several values end to end too: a buffer without one holds no value
/// that [`recanonicalize`] changes.
#[must_use]
pub fn may_be_old_nesting(bytes: &[u8]) -> bool {
    // A run of seven covers one byte in seven, so the others need no look.
    (6..bytes.len())
        .step_by(7)
        .filter(|&i| bytes[i] == 0xcc)
        .any(|i| {
            let around = &bytes[i - 6..bytes.len().min(i + 7)];
            around.windows(7).any(|w| w == [0xcc; 7])
        })
}

fn encode_to_buf(value: &Value, buf: &mut Vec<u8>) {
    match value {
        Value::Null => buf.push(TAG_NULL),
        Value::Bool(b) => encode_msgpack(buf, TAG_BOOL, b, "bool"),
        Value::Int(i) => encode_msgpack(buf, TAG_INT, i, "int"),
        Value::Float(f) => encode_msgpack(buf, TAG_FLOAT, f, "float"),
        Value::String(s) => encode_msgpack(buf, TAG_STRING, s, "string"),
        Value::Bytes(b) => encode_msgpack(buf, TAG_BYTES, b, "bytes"),
        Value::List(items) => {
            buf.push(TAG_LIST);
            write_len(buf, items.len(), "list");
            for item in items {
                encode_child(item, buf);
            }
        }
        Value::Map(map) => {
            buf.push(TAG_MAP);
            let len = u32::try_from(map.len()).expect("a map has under 2^32 entries");
            rmp::encode::write_map_len(buf, len).expect("writing to memory cannot fail");
            for (k, v) in map.iter().collect::<BTreeMap<_, _>>() {
                rmp::encode::write_str(buf, k).expect("writing to memory cannot fail");
                encode_child(v, buf);
            }
        }
        // An entity is what serde makes of its payload struct: an array of the
        // fields in order, the properties sorted by name.
        Value::Node(node) => {
            buf.push(TAG_NODE);
            write_len(buf, 3, "node");
            write_field(buf, &node.vid);
            write_field(buf, &node.labels);
            encode_properties(&node.properties, buf);
        }
        Value::Edge(edge) => {
            buf.push(TAG_EDGE);
            write_len(buf, 5, "edge");
            write_field(buf, &edge.eid);
            write_field(buf, &edge.edge_type);
            write_field(buf, &edge.src);
            write_field(buf, &edge.dst);
            encode_properties(&edge.properties, buf);
        }
        Value::Path(path) => {
            buf.push(TAG_PATH);
            write_len(buf, 2, "path");
            write_len(buf, path.nodes.len(), "path");
            for node in &path.nodes {
                encode_child(&Value::Node(node.clone()), buf);
            }
            write_len(buf, path.edges.len(), "path");
            for edge in &path.edges {
                encode_child(&Value::Edge(edge.clone()), buf);
            }
        }
        Value::Vector(v) => encode_msgpack(buf, TAG_VECTOR, v, "vector"),
        Value::BinaryVector(b) => encode_msgpack(buf, TAG_BINARY_VECTOR, b, "binary vector"),
        Value::SparseVector { indices, values } => {
            buf.push(TAG_SPARSE_VECTOR);
            // `encode` is infallible and runs on the durable WAL path, so it must never
            // panic (M-PANIC-IS-STOP). User writes are canonicalized + validated at ingest
            // (`coerce_and_validate_property_value`), so on every normal path this is a
            // no-op re-canonicalization. A value that somehow arrives non-canonical here
            // (e.g. a direct Rust-API construction bypassing the executor) is sorted, its
            // duplicate term ids summed, and any non-finite weight dropped — matching the
            // auto-embed canonicalizer — instead of aborting the write.
            let sv = canonical_sparse_vector(indices, values);
            buf.extend_from_slice(&uni_sparse_vector::encode::encode(&sv));
        }
        Value::Temporal(t) => match t {
            crate::value::TemporalValue::Date { days_since_epoch } => {
                encode_msgpack(buf, TAG_DATE, days_since_epoch, "date");
            }
            crate::value::TemporalValue::LocalTime {
                nanos_since_midnight,
            } => encode_msgpack(buf, TAG_LOCALTIME, nanos_since_midnight, "localtime"),
            crate::value::TemporalValue::Time {
                nanos_since_midnight,
                offset_seconds,
            } => {
                let payload = TimePayload {
                    nanos: *nanos_since_midnight,
                    offset: *offset_seconds,
                };
                encode_msgpack(buf, TAG_TIME, &payload, "time");
            }
            crate::value::TemporalValue::LocalDateTime { nanos_since_epoch } => {
                encode_msgpack(buf, TAG_LOCALDATETIME, nanos_since_epoch, "localdatetime");
            }
            crate::value::TemporalValue::DateTime {
                nanos_since_epoch,
                offset_seconds,
                timezone_name,
            } => {
                let payload = DateTimePayload {
                    nanos: *nanos_since_epoch,
                    offset: *offset_seconds,
                    tz_name: timezone_name.clone(),
                };
                encode_msgpack(buf, TAG_DATETIME, &payload, "datetime");
            }
            crate::value::TemporalValue::Duration {
                months,
                days,
                nanos,
            } => {
                let payload = DurationPayload {
                    months: *months,
                    days: *days,
                    nanos: *nanos,
                };
                encode_msgpack(buf, TAG_DURATION, &payload, "duration");
            }
            crate::value::TemporalValue::Btic { lo, hi, meta } => {
                buf.push(TAG_BTIC);
                let btic = uni_btic::Btic::new(*lo, *hi, *meta).expect("invalid BTIC value");
                buf.extend_from_slice(&uni_btic::encode::encode(&btic));
            }
        },
    }
}

// ---------------------------------------------------------------------------
// Serde-compatible payload structs for complex types
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
struct NodePayload<'a> {
    vid: Vid,
    labels: Vec<String>,
    #[serde(borrow)]
    properties: Vec<(String, Blob<'a>)>,
}

#[derive(Deserialize)]
struct EdgePayload<'a> {
    eid: Eid,
    edge_type: String,
    src: Vid,
    dst: Vid,
    #[serde(borrow)]
    properties: Vec<(String, Blob<'a>)>,
}

#[derive(Deserialize)]
struct PathPayload<'a> {
    #[serde(borrow)]
    nodes: Vec<Blob<'a>>,
    #[serde(borrow)]
    edges: Vec<Blob<'a>>,
}

#[derive(Serialize, Deserialize)]
struct TimePayload {
    nanos: i64,
    offset: i32,
}

#[derive(Serialize, Deserialize)]
struct DateTimePayload {
    nanos: i64,
    offset: i32,
    tz_name: Option<String>,
}

#[derive(Serialize, Deserialize)]
struct DurationPayload {
    months: i64,
    days: i64,
    nanos: i64,
}

// ---------------------------------------------------------------------------
// Unit tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    /// The encoding of releases before 7.0.0: every child an array of integers.
    fn encode_before_7(value: &Value) -> Vec<u8> {
        let props = |p: &HashMap<String, Value>| -> Vec<(String, Vec<u8>)> {
            p.iter()
                .collect::<BTreeMap<_, _>>()
                .into_iter()
                .map(|(k, v)| (k.clone(), encode_before_7(v)))
                .collect()
        };
        let mut buf = Vec::new();
        match value {
            Value::List(items) => {
                let blobs: Vec<Vec<u8>> = items.iter().map(encode_before_7).collect();
                encode_msgpack(&mut buf, TAG_LIST, &blobs, "list");
            }
            Value::Map(map) => {
                let blobs: BTreeMap<String, Vec<u8>> = props(map).into_iter().collect();
                encode_msgpack(&mut buf, TAG_MAP, &blobs, "map");
            }
            Value::Node(n) => {
                let payload = (n.vid, &n.labels, props(&n.properties));
                encode_msgpack(&mut buf, TAG_NODE, &payload, "node");
            }
            Value::Edge(e) => {
                let payload = (e.eid, &e.edge_type, e.src, e.dst, props(&e.properties));
                encode_msgpack(&mut buf, TAG_EDGE, &payload, "edge");
            }
            Value::Path(p) => {
                let nodes: Vec<Vec<u8>> = p
                    .nodes
                    .iter()
                    .map(|n| encode_before_7(&Value::Node(n.clone())))
                    .collect();
                let edges: Vec<Vec<u8>> = p
                    .edges
                    .iter()
                    .map(|e| encode_before_7(&Value::Edge(e.clone())))
                    .collect();
                encode_msgpack(&mut buf, TAG_PATH, &(nodes, edges), "path");
            }
            scalar => return encode(scalar),
        }
        buf
    }

    fn wrap(value: Value, depth: usize) -> Value {
        (0..depth).fold(value, |v, i| {
            if i % 2 == 0 {
                Value::List(vec![Value::Int(300), v])
            } else {
                Value::Map(HashMap::from([
                    ("ключ".to_string(), v),
                    ("a".to_string(), Value::Float(-0.5)),
                ]))
            }
        })
    }

    fn samples() -> Vec<Value> {
        let properties = HashMap::from([
            ("z".to_string(), wrap(Value::Bool(true), 1)),
            ("é".to_string(), Value::String("ünï".to_string())),
            ("bytes".to_string(), Value::Bytes(vec![0, 127, 128, 255])),
        ]);
        let node = |vid: u64| Node {
            vid: Vid::from(vid),
            labels: vec!["Å".to_string(), "B".to_string()],
            properties: properties.clone(),
        };
        let edge = Edge {
            eid: Eid::from(u64::MAX),
            edge_type: "KNOWS".to_string(),
            src: Vid::from(1),
            dst: Vid::from(200),
            properties: properties.clone(),
        };
        vec![
            Value::List(vec![]),
            Value::Map(HashMap::new()),
            Value::List((0..300).map(Value::Int).collect()),
            Value::Vector(vec![1.0, -2.5]),
            Value::Node(node(1)),
            Value::Edge(edge.clone()),
            Value::Path(Path {
                nodes: vec![node(1), node(200)],
                edges: vec![edge],
            }),
        ]
    }

    /// Stored keys and pushed-down literals compare these bytes with ones an
    /// earlier release wrote.
    #[test]
    fn a_value_of_three_levels_is_encoded_as_before_7() {
        for sample in samples() {
            for depth in 0..3 {
                let v = wrap(sample.clone(), depth);
                if nests_past(&v, ARRAY_CHILD_LEVELS + 1) {
                    continue;
                }
                assert_eq!(encode(&v), encode_before_7(&v), "{v:?}");
                assert_eq!(recanonicalize(&encode(&v)).unwrap(), None);
            }
        }
    }

    #[test]
    fn an_older_encoding_decodes_and_recanonicalizes() {
        for sample in samples() {
            for depth in 0..8 {
                let v = wrap(sample.clone(), depth);
                let (old, new) = (encode_before_7(&v), encode(&v));
                assert_eq!(decode(&old).unwrap(), v);
                assert_eq!(decode(&new).unwrap(), v);
                assert_eq!(recanonicalize(&new).unwrap(), None, "{v:?}");
                assert_eq!(
                    recanonicalize(&old).unwrap().unwrap_or(old),
                    new,
                    "depth {depth}: {v:?}"
                );
            }
        }
    }

    #[test]
    fn a_nested_value_encodes_in_linear_size() {
        let size = |depth| encode(&wrap(Value::Null, depth)).len();
        assert!(size(200) < 200 * 64, "{}", size(200));
        assert!(size(200) - size(100) <= size(100) + 64);
    }

    #[test]
    fn a_value_past_the_depth_limit_is_refused() {
        let at = |depth| wrap(Value::Null, depth);
        assert_eq!(
            decode(&encode(&at(MAX_VALUE_DEPTH))).unwrap(),
            at(MAX_VALUE_DEPTH)
        );
        for e in [
            decode(&encode(&at(MAX_VALUE_DEPTH + 1))).unwrap_err(),
            at(MAX_VALUE_DEPTH + 1).check_depth().unwrap_err(),
            refuse_handle(&at(MAX_VALUE_DEPTH + 1)).unwrap_err(),
        ] {
            assert!(e.to_string().contains("ValueTooDeep"), "{e}");
        }
        at(MAX_VALUE_DEPTH).check_depth().unwrap();
    }

    /// A length in the input is a claim, not a size to allocate.
    #[test]
    fn a_false_length_is_an_error() {
        for tail in [
            &[0xdd, 0xff, 0xff, 0xff, 0xff][..],
            &[0xc6, 0xff, 0xff, 0xff, 0xff],
        ] {
            let mut bytes = vec![TAG_LIST, 0x91];
            bytes.extend_from_slice(tail);
            assert!(decode(&bytes).is_err());
            assert!(decode(&[&[TAG_LIST], tail].concat()).is_err());
        }
    }

    #[test]
    fn test_round_trip_null() {
        let v = Value::Null;
        let bytes = encode(&v);
        assert_eq!(bytes[0], TAG_NULL);
        assert_eq!(bytes.len(), 1);
        let decoded = decode(&bytes).unwrap();
        assert_eq!(decoded, v);
    }

    #[test]
    fn test_round_trip_bool() {
        for b in [true, false] {
            let v = Value::Bool(b);
            let bytes = encode(&v);
            assert_eq!(bytes[0], TAG_BOOL);
            let decoded = decode(&bytes).unwrap();
            assert_eq!(decoded, v);
        }
    }

    #[test]
    fn test_round_trip_int() {
        for i in [-100, 0, 42, i64::MAX, i64::MIN] {
            let v = Value::Int(i);
            let bytes = encode(&v);
            assert_eq!(bytes[0], TAG_INT);
            let decoded = decode(&bytes).unwrap();
            assert_eq!(decoded, v);
        }
    }

    #[test]
    fn test_round_trip_float() {
        for f in [-3.15, 0.0, 42.5, f64::MAX, f64::MIN] {
            let v = Value::Float(f);
            let bytes = encode(&v);
            assert_eq!(bytes[0], TAG_FLOAT);
            let decoded = decode(&bytes).unwrap();
            assert_eq!(decoded, v);
        }
    }

    #[test]
    fn test_round_trip_string() {
        for s in ["", "hello", "unicode: 🦀"] {
            let v = Value::String(s.to_string());
            let bytes = encode(&v);
            assert_eq!(bytes[0], TAG_STRING);
            let decoded = decode(&bytes).unwrap();
            assert_eq!(decoded, v);
        }
    }

    #[test]
    fn test_round_trip_bytes() {
        let v = Value::Bytes(vec![1, 2, 3, 255]);
        let bytes = encode(&v);
        assert_eq!(bytes[0], TAG_BYTES);
        let decoded = decode(&bytes).unwrap();
        assert_eq!(decoded, v);
    }

    #[test]
    fn test_round_trip_list() {
        let v = Value::List(vec![
            Value::Int(1),
            Value::String("two".to_string()),
            Value::Float(3.0),
            Value::Null,
        ]);
        let bytes = encode(&v);
        assert_eq!(bytes[0], TAG_LIST);
        let decoded = decode(&bytes).unwrap();
        assert_eq!(decoded, v);
    }

    #[test]
    fn test_round_trip_nested_list() {
        let v = Value::List(vec![
            Value::Int(1),
            Value::List(vec![
                Value::String("nested".to_string()),
                Value::List(vec![Value::Bool(true)]),
            ]),
        ]);
        let bytes = encode(&v);
        let decoded = decode(&bytes).unwrap();
        assert_eq!(decoded, v);
    }

    #[test]
    fn test_round_trip_map() {
        let mut map = HashMap::new();
        map.insert("a".to_string(), Value::Int(1));
        map.insert("b".to_string(), Value::String("two".to_string()));
        map.insert("c".to_string(), Value::Null);
        let v = Value::Map(map);
        let bytes = encode(&v);
        assert_eq!(bytes[0], TAG_MAP);
        let decoded = decode(&bytes).unwrap();
        assert_eq!(decoded, v);
    }

    #[test]
    fn test_round_trip_node() {
        let mut props = HashMap::new();
        props.insert("name".to_string(), Value::String("Alice".to_string()));
        props.insert("age".to_string(), Value::Int(30));
        let v = Value::Node(Node {
            vid: Vid::from(123),
            labels: vec!["Person".to_string()],
            properties: props,
        });
        let bytes = encode(&v);
        assert_eq!(bytes[0], TAG_NODE);
        let decoded = decode(&bytes).unwrap();
        assert_eq!(decoded, v);
    }

    #[test]
    fn test_round_trip_edge() {
        let mut props = HashMap::new();
        props.insert("since".to_string(), Value::Int(2020));
        let v = Value::Edge(Edge {
            eid: Eid::from(456),
            edge_type: "KNOWS".to_string(),
            src: Vid::from(1),
            dst: Vid::from(2),
            properties: props,
        });
        let bytes = encode(&v);
        assert_eq!(bytes[0], TAG_EDGE);
        let decoded = decode(&bytes).unwrap();
        assert_eq!(decoded, v);
    }

    #[test]
    fn test_round_trip_path() {
        let v = Value::Path(Path {
            nodes: vec![Node {
                vid: Vid::from(1),
                labels: vec!["A".to_string()],
                properties: HashMap::new(),
            }],
            edges: vec![Edge {
                eid: Eid::from(1),
                edge_type: "REL".to_string(),
                src: Vid::from(1),
                dst: Vid::from(2),
                properties: HashMap::new(),
            }],
        });
        let bytes = encode(&v);
        assert_eq!(bytes[0], TAG_PATH);
        let decoded = decode(&bytes).unwrap();
        assert_eq!(decoded, v);
    }

    #[test]
    fn test_round_trip_vector() {
        let v = Value::Vector(vec![0.1, 0.2, 0.3]);
        let bytes = encode(&v);
        assert_eq!(bytes[0], TAG_VECTOR);
        let decoded = decode(&bytes).unwrap();
        assert_eq!(decoded, v);
    }

    #[test]
    fn test_round_trip_binary_vector() {
        let v = Value::BinaryVector(vec![0x00, 0xFF, 0xA5, 0x3C]);
        let bytes = encode(&v);
        assert_eq!(bytes[0], TAG_BINARY_VECTOR);
        let decoded = decode(&bytes).unwrap();
        assert_eq!(decoded, v);
    }

    #[test]
    fn test_round_trip_sparse_vector() {
        let v = Value::SparseVector {
            indices: vec![1, 7, 42],
            values: vec![0.25, -1.5, 3.0],
        };
        let bytes = encode(&v);
        assert_eq!(bytes[0], TAG_SPARSE_VECTOR);
        let decoded = decode(&bytes).unwrap();
        assert_eq!(decoded, v);
    }

    #[test]
    fn encode_canonicalizes_non_canonical_sparse_without_panicking() {
        // Regression for issue #95: a `Value::SparseVector` with unsorted/duplicate
        // term ids or a non-finite weight previously `.expect()`-panicked here on the
        // durable WAL path. Encoding must now canonicalize defensively and never panic.
        // Unsorted + duplicate term ids are sorted and summed.
        let v = Value::SparseVector {
            indices: vec![9, 1, 9],
            values: vec![1.0, 2.0, 0.5],
        };
        let bytes = encode(&v);
        assert_eq!(bytes[0], TAG_SPARSE_VECTOR);
        let decoded = decode(&bytes).unwrap();
        assert_eq!(
            decoded,
            Value::SparseVector {
                indices: vec![1, 9],
                values: vec![2.0, 1.5],
            }
        );

        // A NaN / ±inf weight is dropped rather than panicking.
        let v = Value::SparseVector {
            indices: vec![1, 5],
            values: vec![f32::NAN, 2.0],
        };
        let bytes = encode(&v);
        let decoded = decode(&bytes).unwrap();
        assert_eq!(
            decoded,
            Value::SparseVector {
                indices: vec![5],
                values: vec![2.0],
            }
        );

        // A length mismatch collapses to the shorter side instead of aborting.
        let v = Value::SparseVector {
            indices: vec![1, 2, 3],
            values: vec![1.0],
        };
        let _ = encode(&v); // must not panic
    }

    #[test]
    fn test_round_trip_sparse_vector_empty() {
        let v = Value::SparseVector {
            indices: vec![],
            values: vec![],
        };
        let bytes = encode(&v);
        assert_eq!(bytes[0], TAG_SPARSE_VECTOR);
        assert_eq!(decode(&bytes).unwrap(), v);
    }

    #[test]
    fn test_round_trip_sparse_vector_nested_in_map() {
        // Nested-in-Map exercises the CV path used for non-declared/nested
        // sparse values (the tag framing must survive map recursion).
        let mut m = std::collections::HashMap::new();
        m.insert(
            "emb".to_string(),
            Value::SparseVector {
                indices: vec![3, 9],
                values: vec![1.0, 2.0],
            },
        );
        let v = Value::Map(m);
        let bytes = encode(&v);
        let decoded = decode(&bytes).unwrap();
        assert_eq!(decoded, v);
    }

    #[test]
    fn test_peek_tag() {
        assert_eq!(peek_tag(&encode(&Value::Null)), Some(TAG_NULL));
        assert_eq!(peek_tag(&encode(&Value::Bool(true))), Some(TAG_BOOL));
        assert_eq!(peek_tag(&encode(&Value::Int(42))), Some(TAG_INT));
        assert_eq!(peek_tag(&encode(&Value::Float(3.15))), Some(TAG_FLOAT));
        assert_eq!(
            peek_tag(&encode(&Value::String("x".to_string()))),
            Some(TAG_STRING)
        );
        assert_eq!(peek_tag(&[]), None);
    }

    #[test]
    fn test_is_null() {
        assert!(is_null(&encode(&Value::Null)));
        assert!(!is_null(&encode(&Value::Int(0))));
        assert!(!is_null(&[]));
    }

    /// The four fast decoders used to end in `.ok()`, so a payload whose tag
    /// matched but whose bytes were truncated returned the same `None` as a
    /// payload of some other type. Callers read that `None` as "not my type"
    /// and substituted a default — `decode_bool(..).unwrap_or(false)` turned
    /// corruption into a `false` that silently dropped rows from a `WHERE`.
    /// A wrong tag must stay `Ok(None)`; a corrupt payload must be `Err`.
    #[test]
    fn fast_decode_separates_a_wrong_tag_from_a_corrupt_payload() {
        for (tag_of, corrupt, wrong_tag) in [
            ("int", encode(&Value::Int(42)), encode(&Value::Bool(true))),
            ("float", encode(&Value::Float(3.15)), encode(&Value::Int(1))),
            ("bool", encode(&Value::Bool(true)), encode(&Value::Int(1))),
            (
                "string",
                encode(&Value::String("hello".to_string())),
                encode(&Value::Int(42)),
            ),
        ] {
            // Keep the tag byte, throw the payload away.
            let truncated = &corrupt[..1];
            let (corrupt_res, wrong_res) = match tag_of {
                "int" => (
                    decode_int(truncated).map(|v| v.map(|_| ())),
                    decode_int(&wrong_tag).map(|v| v.map(|_| ())),
                ),
                "float" => (
                    decode_float(truncated).map(|v| v.map(|_| ())),
                    decode_float(&wrong_tag).map(|v| v.map(|_| ())),
                ),
                "bool" => (
                    decode_bool(truncated).map(|v| v.map(|_| ())),
                    decode_bool(&wrong_tag).map(|v| v.map(|_| ())),
                ),
                _ => (
                    decode_string(truncated).map(|v| v.map(|_| ())),
                    decode_string(&wrong_tag).map(|v| v.map(|_| ())),
                ),
            };
            assert!(
                corrupt_res.is_err(),
                "{tag_of}: a truncated payload under a matching tag must be an \
                 error, not an absent value"
            );
            assert_eq!(
                wrong_res.unwrap(),
                None,
                "{tag_of}: a different tag must stay Ok(None)"
            );
        }
    }

    #[test]
    fn test_fast_decode_int() {
        let bytes = encode(&Value::Int(42));
        assert_eq!(decode_int(&bytes).unwrap(), Some(42));
        assert_eq!(decode_int(&encode(&Value::Float(42.0))).unwrap(), None);
        assert_eq!(
            decode_int(&encode(&Value::String("42".to_string()))).unwrap(),
            None
        );
    }

    #[test]
    fn test_fast_decode_float() {
        let bytes = encode(&Value::Float(3.15));
        assert_eq!(decode_float(&bytes).unwrap(), Some(3.15));
        assert_eq!(decode_float(&encode(&Value::Int(3))).unwrap(), None);
    }

    #[test]
    fn test_fast_decode_bool() {
        let bytes = encode(&Value::Bool(true));
        assert_eq!(decode_bool(&bytes).unwrap(), Some(true));
        assert_eq!(decode_bool(&encode(&Value::Int(1))).unwrap(), None);
    }

    #[test]
    fn test_fast_decode_string() {
        let bytes = encode(&Value::String("hello".to_string()));
        assert_eq!(decode_string(&bytes).unwrap(), Some("hello".to_string()));
        assert_eq!(decode_string(&encode(&Value::Int(42))).unwrap(), None);
    }

    #[test]
    fn test_int_float_distinction() {
        // This is the key win: JSON loses the int/float distinction
        let int_val = Value::Int(42);
        let float_val = Value::Float(42.0);

        let int_bytes = encode(&int_val);
        let float_bytes = encode(&float_val);

        // Different tags
        assert_eq!(int_bytes[0], TAG_INT);
        assert_eq!(float_bytes[0], TAG_FLOAT);

        // Different payloads
        assert_ne!(int_bytes, float_bytes);

        // Decode preserves distinction
        assert_eq!(decode(&int_bytes).unwrap(), Value::Int(42));
        assert_eq!(decode(&float_bytes).unwrap(), Value::Float(42.0));
    }

    #[test]
    fn test_round_trip_btic_epoch_instant() {
        let v = Value::Temporal(crate::value::TemporalValue::Btic {
            lo: 0,
            hi: 1,
            meta: 0x0000_0000_0000_0000,
        });
        let bytes = encode(&v);
        assert_eq!(bytes[0], TAG_BTIC);
        assert_eq!(bytes.len(), 25); // 1 tag + 24 packed
        let decoded = decode(&bytes).unwrap();
        assert_eq!(decoded, v);
    }

    #[test]
    fn test_round_trip_btic_year_1985() {
        let meta = 0x7700_0000_0000_0000u64; // year/year, definite/definite
        let v = Value::Temporal(crate::value::TemporalValue::Btic {
            lo: 473_385_600_000,
            hi: 504_921_600_000,
            meta,
        });
        let bytes = encode(&v);
        assert_eq!(bytes[0], TAG_BTIC);
        let decoded = decode(&bytes).unwrap();
        assert_eq!(decoded, v);
    }

    #[test]
    fn test_round_trip_btic_unbounded() {
        let v = Value::Temporal(crate::value::TemporalValue::Btic {
            lo: i64::MIN,
            hi: i64::MAX,
            meta: 0,
        });
        let bytes = encode(&v);
        assert_eq!(bytes[0], TAG_BTIC);
        let decoded = decode(&bytes).unwrap();
        assert_eq!(decoded, v);
    }

    #[test]
    fn test_round_trip_btic_with_certainty() {
        // approximate certainty on both bounds
        let meta = 0x7750_0000_0000_0000u64; // year/year, approximate/approximate
        let v = Value::Temporal(crate::value::TemporalValue::Btic {
            lo: -77_914_137_600_000, // 500 BCE
            hi: -77_882_601_600_000,
            meta,
        });
        let bytes = encode(&v);
        let decoded = decode(&bytes).unwrap();
        assert_eq!(decoded, v);
    }
}

#[cfg(test)]
mod handle_tests {
    use super::handle::{HandleScope, resolve};
    use super::*;
    use std::sync::Arc;

    fn list_of(n: usize) -> Value {
        Value::List((0..n).map(|i| Value::Int(i as i64)).collect())
    }

    #[test]
    fn a_handle_round_trips_to_the_interned_value() {
        let scope = HandleScope::new();
        let v = list_of(64);
        let id = scope.register(Arc::new(v.clone()));
        assert_eq!(decode(&encode_handle(id)).unwrap(), v);
    }

    /// The reason for the whole design: the blob a row carries is 17 bytes
    /// however large the value is, so replicating it costs nothing.
    #[test]
    fn a_handle_blob_does_not_grow_with_the_value() {
        let scope = HandleScope::new();
        let small = scope.register(Arc::new(list_of(1)));
        let large = scope.register(Arc::new(list_of(10_000)));
        assert_eq!(encode_handle(small).len(), HANDLE_LEN);
        assert_eq!(encode_handle(large).len(), HANDLE_LEN);
        assert!(
            encode(&list_of(10_000)).len() > 10_000,
            "the inline encoding is what we are avoiding"
        );
    }

    #[test]
    fn a_handle_nested_in_a_list_or_map_resolves() {
        let scope = HandleScope::new();
        let inner = Value::String("interned".to_string());
        let id = scope.register(Arc::new(inner.clone()));

        // Hand-build the nesting the way encode_to_buf would, with the handle
        // blob in place of a self-contained element encoding.
        let nested_list: Vec<Vec<u8>> = vec![encode(&Value::Int(1)), encode_handle(id)];
        let mut buf = vec![TAG_LIST];
        buf.extend_from_slice(&rmp_serde::to_vec(&nested_list).unwrap());
        assert_eq!(
            decode(&buf).unwrap(),
            Value::List(vec![Value::Int(1), inner])
        );
    }

    /// A dangling handle must be a loud error. Returning Null would convert a
    /// scoping bug into a silently wrong answer.
    #[test]
    fn a_handle_whose_scope_ended_fails_loudly() {
        let id = {
            let scope = HandleScope::new();
            scope.register(Arc::new(list_of(8)))
        };
        assert!(resolve(id).is_none(), "drop must release the id");
        let err = decode(&encode_handle(id)).expect_err("must not resolve");
        assert!(
            err.to_string().contains("no longer live"),
            "unhelpful error: {err}"
        );
    }

    #[test]
    fn scopes_do_not_release_each_others_ids() {
        let outer = HandleScope::new();
        let kept = outer.register(Arc::new(Value::Int(7)));
        {
            let inner = HandleScope::new();
            inner.register(Arc::new(Value::Int(8)));
            assert_eq!(inner.len(), 1);
        }
        assert!(resolve(kept).is_some(), "the outer scope still owns its id");
    }

    /// DataFusion encodes on the worker thread that ran the aggregate and
    /// decodes on whichever thread evaluates the predicate later. A
    /// thread-local registry would strand the value; this test is what pins
    /// that choice.
    #[test]
    fn a_handle_registered_on_one_thread_resolves_on_another() {
        let scope = HandleScope::new();
        let v = list_of(32);
        let id = scope.register(Arc::new(v.clone()));
        let decoded = std::thread::spawn(move || decode(&encode_handle(id)).unwrap())
            .join()
            .expect("decoder thread panicked");
        assert_eq!(decoded, v);
    }

    #[test]
    fn materialize_replaces_a_handle_and_leaves_other_bytes_alone() {
        let scope = HandleScope::new();
        let v = list_of(16);
        let id = scope.register(Arc::new(v.clone()));

        let blob = encode_handle(id);
        let materialized = materialize(&blob).unwrap();
        assert!(!is_handle(&materialized));
        assert_eq!(decode(&materialized).unwrap(), v);

        // Self-contained bytes are returned untouched, so applying this
        // broadly at a boundary costs nothing.
        let plain = encode(&Value::Int(3));
        assert!(matches!(
            materialize(&plain).unwrap(),
            std::borrow::Cow::Borrowed(_)
        ));
    }

    /// A stored handle from an earlier process names an id that may be live
    /// here under another value. It resolved to that value; now neither the
    /// 9-byte form of releases 4.0.0 to 6.0.0 nor a foreign nonce does.
    #[test]
    fn a_handle_of_another_process_never_resolves() {
        let scope = HandleScope::new();
        let id = scope.register(Arc::new(list_of(8)));

        let mut legacy = vec![TAG_HANDLE];
        legacy.extend_from_slice(&id.to_le_bytes());
        let mut foreign = encode_handle(id);
        foreign[1] ^= 0xFF;
        for (blob, says) in [
            (legacy, "cannot be recovered"),
            (foreign, "not made by this process"),
            (vec![TAG_HANDLE], "not made by this process"),
        ] {
            assert!(!is_handle(&blob));
            let err = decode(&blob).expect_err("must not resolve");
            assert!(err.to_string().contains(says), "{blob:?}: {err}");
        }
    }

    /// Opaque bytes stay readable, a handle's shape does not pass for them.
    #[test]
    fn a_dead_handle_is_not_opaque_bytes() {
        let dead = {
            let scope = HandleScope::new();
            encode_handle(scope.register(Arc::new(list_of(8))))
        };
        assert!(decode_or_opaque(&dead).is_err());
        let mut legacy = vec![TAG_HANDLE];
        legacy.extend_from_slice(&3u64.to_le_bytes());
        assert!(decode_or_opaque(&legacy).is_err());

        for raw in [vec![0xFF, 0xFE], vec![TAG_HANDLE, 1, 2, 3]] {
            assert_eq!(decode_or_opaque(&raw).unwrap(), Value::Bytes(raw));
        }
        assert_eq!(
            decode_or_opaque(&encode(&Value::Int(3))).unwrap(),
            Value::Int(3)
        );
    }

    #[test]
    fn a_write_refuses_a_handle_at_any_depth() {
        let scope = HandleScope::new();
        let blob = Value::Bytes(encode_handle(scope.register(Arc::new(list_of(8)))));
        let nested = Value::Map(HashMap::from([(
            "k".to_string(),
            Value::List(vec![blob.clone()]),
        )]));
        assert!(refuse_handle(&blob).is_err());
        assert!(refuse_handle(&nested).is_err());
        assert!(refuse_handle(&Value::Bytes(vec![TAG_HANDLE; 17])).is_ok());
        assert!(refuse_handle(&list_of(8)).is_ok());
    }

    #[test]
    fn encoded_bytes_are_interned_from_the_threshold() {
        let scope = HandleScope::new();
        let small = encode(&list_of(2));
        assert_eq!(scope.intern_encoded(small.clone()), small);
        assert!(scope.is_empty());

        let v = list_of(1000);
        let blob = scope.intern_encoded(encode(&v));
        assert!(is_handle(&blob));
        assert_eq!(decode(&blob).unwrap(), v);
    }

    /// Materialized bytes must survive their scope — that is what makes them
    /// safe to persist.
    #[test]
    fn materialized_bytes_outlive_the_scope() {
        let v = list_of(24);
        let bytes = {
            let scope = HandleScope::new();
            let id = scope.register(Arc::new(v.clone()));
            materialize(&encode_handle(id)).unwrap().into_owned()
        };
        assert_eq!(decode(&bytes).unwrap(), v);
    }
}

#[cfg(test)]
mod extract_map_entry_raw_tells_absent_from_corrupt {
    //! `Ok(None)` is "not there"; `Err` is "will not parse".
    //!
    //! This returned a bare `Option` whose rustdoc listed "deserialization
    //! fails" alongside "key doesn't exist", so a caller reading a property out
    //! of a corrupt overflow blob was told the property was absent — a legal
    //! answer, and the wrong one (#233 class). Being documented did not make it
    //! correct; it made the defect easy to read past.

    use super::*;

    fn map_blob(entries: &[(&str, Value)]) -> Vec<u8> {
        let map: std::collections::HashMap<String, Value> = entries
            .iter()
            .map(|(k, v)| ((*k).to_string(), v.clone()))
            .collect();
        encode(&Value::Map(map))
    }

    #[test]
    fn a_present_key_returns_its_bytes() {
        let blob = map_blob(&[("a", Value::Int(1))]);
        let got = extract_map_entry_raw(&blob, "a").expect("well-formed map");
        let bytes = got.expect("key `a` is present");
        assert_eq!(decode(&bytes).unwrap(), Value::Int(1));
    }

    #[test]
    fn an_absent_key_is_ok_none() {
        let blob = map_blob(&[("a", Value::Int(1))]);
        assert_eq!(
            extract_map_entry_raw(&blob, "missing").expect("well-formed map"),
            None,
            "a key that is not in the map is absent, not an error"
        );
    }

    #[test]
    fn a_non_map_blob_is_ok_none() {
        // An overflow column holds a map or nothing; a non-map blob is the
        // caller's "nothing" rather than damage.
        let blob = encode(&Value::Int(7));
        assert_eq!(extract_map_entry_raw(&blob, "a").expect("not a map"), None);
    }

    /// The case this change exists for.
    #[test]
    fn a_corrupt_map_payload_is_an_error() {
        // Tagged as a map, but the payload is not a msgpack map.
        let mut blob = vec![TAG_MAP];
        blob.extend_from_slice(&[0xC1, 0xC1, 0xC1, 0xC1]);
        let err = extract_map_entry_raw(&blob, "a")
            .expect_err("a corrupt map payload must not read as an absent key");
        assert!(
            err.to_string().contains("failed to deserialize"),
            "unexpected error: {err}"
        );
    }
}
