// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Constraints: which key a row has, what a row must satisfy by itself, and
//! whether another live entity already holds its key.
//!
//! Every path a row can take asks here: a single write, a batch, a bulk load,
//! a relabel, a WAL replay, and a constraint declared over existing rows.
//!
//! # Equality
//!
//! Two keys collide exactly when openCypher's `=` holds between them, member
//! by member ([`semantics::equality_key`]). `null` and NaN equal nothing,
//! themselves included, so a value that is or contains one never collides.
//!
//! UNIQUE does not apply to a row with an absent or null member. NODE KEY
//! refuses such a row.
//!
//! # Two steps
//!
//! A buffer's key index, a storage filter and a [`KeyCandidates`] map only name
//! *candidates*: entities that may hold a key. Each is then read as it is now,
//! and only an equal key on a live entity counts. A candidate source may name
//! too many entities and must never leave one out.

// Rust guideline compliant

use std::collections::{BTreeSet, HashMap, HashSet};
use std::hash::BuildHasher as _;
use std::sync::Arc;

use anyhow::{Result, anyhow};
use arrow_array::{Array as _, LargeBinaryArray, RecordBatch, UInt64Array};
use futures::StreamExt as _;
use parking_lot::{Mutex, RwLock};
use uni_common::core::id::{Eid, Vid};
use uni_common::core::names::{self, NameKind};
use uni_common::core::schema::{ConstraintTarget, ConstraintType, DataType, PropertyMeta, Schema};
use uni_common::{Properties, Value, semantics};

use crate::backend::table_names;
use crate::backend::types::{CmpOp, FilterExpr, Scalar, ScanRequest};
use crate::runtime::context::QueryContext;
use crate::runtime::l0::L0Buffer;
use crate::runtime::l0_manager::L0Chain;
use crate::runtime::load_keys::LoadKeys;
use crate::runtime::property_manager::PropertyManager;
use crate::storage::arrow_convert::PropertyExtractor;
use crate::storage::main_vertex::MainVertexDataset;
use crate::storage::manager::StorageManager;
use crate::storage::value_codec::{CrdtDecodeMode, decode_column_value};

/// What a constraint is declared on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Owner<'a> {
    /// A vertex label.
    Label(&'a str),
    /// An edge type.
    EdgeType(&'a str),
}

impl<'a> Owner<'a> {
    /// The label or edge type.
    #[must_use]
    pub fn name(&self) -> &'a str {
        match self {
            Owner::Label(name) | Owner::EdgeType(name) => name,
        }
    }

    /// `label` or `edge type`, for messages.
    #[must_use]
    pub fn kind(&self) -> &'static str {
        match self {
            Owner::Label(_) => "label",
            Owner::EdgeType(_) => "edge type",
        }
    }

    /// What a message calls a label or edge type the caller may not be shown;
    /// `None` if it may ([`names::may_show`]).
    ///
    /// Whoever writes a vertex by one of its labels meets the constraints of
    /// the others, which the policies may bar from reading. The refusal then
    /// says no more of the constraint than its kind: the constraint's name, its
    /// properties and the holder of a key tell of the label too.
    #[must_use]
    pub fn hidden(&self) -> Option<&'static str> {
        let (kind, hidden) = match self {
            Owner::Label(_) => (NameKind::Label, "a label that is not shown"),
            Owner::EdgeType(_) => (NameKind::EdgeType, "an edge type that is not shown"),
        };
        (!names::may_show(kind, self.name())).then_some(hidden)
    }

    fn is_edge(&self) -> bool {
        matches!(self, Owner::EdgeType(_))
    }

    fn is_target_of(&self, target: &ConstraintTarget) -> bool {
        match (self, target) {
            (Owner::Label(name), ConstraintTarget::Label(l)) => name == l,
            (Owner::EdgeType(name), ConstraintTarget::EdgeType(t)) => name == t,
            _ => false,
        }
    }

    /// The owner a constraint's `target` names; `None` for a kind this version
    /// does not know.
    #[must_use]
    pub fn of(target: &'a ConstraintTarget) -> Option<Self> {
        match target {
            ConstraintTarget::Label(l) => Some(Owner::Label(l)),
            ConstraintTarget::EdgeType(t) => Some(Owner::EdgeType(t)),
            _ => None,
        }
    }
}

// ---------------------------------------------------------------------------
// Stored form
// ---------------------------------------------------------------------------

/// Whether a column of `declared` returns every value it accepts unchanged, so
/// that [`stored_form`] has nothing to do.
fn stores_exactly(declared: &DataType) -> bool {
    matches!(
        declared,
        DataType::String
            | DataType::Int64
            | DataType::Int32
            | DataType::Float64
            | DataType::Bool
            | DataType::Date
            | DataType::Bytes
            | DataType::CypherValue
            | DataType::Duration
            | DataType::Vector { .. }
    )
}

/// `value` as a column of type `declared` gives it back.
///
/// A key is compared across a flush: `0.1` in a `Float32` column reads back as
/// the nearest `f32`, a list of floats written with integers as floats. The key
/// is built from the stored form on both sides, so it does not change when the
/// row is flushed.
///
/// A value the column cannot hold is returned as it is; refusing it is the type
/// check's job.
fn stored_form(declared: &DataType, value: &Value) -> Value {
    if value.is_null() || stores_exactly(declared) {
        return value.clone();
    }
    PropertyExtractor::new("key", declared)
        .build_column(1, &[false], |_| Some(value))
        .and_then(|column| decode_column_value(&column, declared, 0, CrdtDecodeMode::Lenient))
        .ok()
        .filter(|stored| !stored.is_null())
        .unwrap_or_else(|| value.clone())
}

// ---------------------------------------------------------------------------
// Constraint keys
// ---------------------------------------------------------------------------

/// Serializes a composite key: `u32` length of the shape, the shape (owner and
/// sorted property names), then each value's [`semantics::push_key`] bytes.
///
/// The order of `key_values` does not matter. A key holding a value that does
/// not equal itself is serialized too; such a key must not be compared, and
/// [`row_keys`] never returns one.
#[must_use]
pub fn serialize_constraint_key(owner: &str, key_values: &[(String, Value)]) -> Vec<u8> {
    let mut sorted: Vec<&(String, Value)> = key_values.iter().collect();
    sorted.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    let mut buf = shape_prefix(owner, sorted.iter().map(|(name, _)| name.as_str()));
    for (_, value) in sorted {
        semantics::push_key(value, &mut buf);
    }
    buf
}

/// The length-prefixed shape of keys over `names`, which must be sorted.
fn shape_prefix<'a>(owner: &str, names: impl Iterator<Item = &'a str>) -> Vec<u8> {
    let mut buf = vec![0; SHAPE_LEN_BYTES];
    let mut push = |name: &str| {
        buf.extend_from_slice(&(name.len() as u64).to_le_bytes());
        buf.extend_from_slice(name.as_bytes());
    };
    push(owner);
    names.for_each(&mut push);
    let len = u32::try_from(buf.len()).unwrap_or(u32::MAX);
    buf[..SHAPE_LEN_BYTES].copy_from_slice(&len.to_le_bytes());
    buf
}

/// Bytes of the shape length at the start of a key.
const SHAPE_LEN_BYTES: usize = 4;

/// The constraint `key` belongs to, without its values: a prefix of the key
/// that only keys of the same constraint share.
pub(crate) fn constraint_key_shape(key: &[u8]) -> &[u8] {
    let len = key
        .get(..SHAPE_LEN_BYTES)
        .and_then(|b| b.try_into().ok())
        .map_or(0, |b| u32::from_le_bytes(b) as usize);
    key.get(..len).unwrap_or(key)
}

/// What a row says about one UNIQUE or NODE KEY constraint of its owner.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KeySlot {
    /// The entity holds this key.
    Held(Vec<u8>),
    /// The entity holds no key of this shape: a member is absent, or its value
    /// equals nothing, or the entity left the label.
    Vacant(Vec<u8>),
}

impl KeySlot {
    /// The constraint the slot belongs to.
    pub(crate) fn shape(&self) -> &[u8] {
        match self {
            KeySlot::Held(key) => constraint_key_shape(key),
            KeySlot::Vacant(shape) => shape,
        }
    }
}

/// One UNIQUE or NODE KEY tuple of a row.
#[derive(Debug, Clone)]
pub struct RowKey {
    /// Position of the constraint in `Schema::constraints`.
    pub constraint: usize,
    /// The serialized key.
    pub bytes: Vec<u8>,
    values: Vec<(String, Value)>,
}

/// The enabled constraints of `owner`, with their positions.
fn constraints_of<'s>(
    schema: &'s Schema,
    owner: Owner<'s>,
) -> impl Iterator<Item = (usize, &'s uni_common::core::schema::Constraint)> {
    schema
        .constraints
        .iter()
        .enumerate()
        .filter(move |(_, c)| c.enabled && owner.is_target_of(&c.target))
}

/// The key a row has under the constraint at `position` over `names`; `None`
/// when it has none.
fn key_over(
    schema: &Schema,
    owner: Owner<'_>,
    position: usize,
    names: &[String],
    props: &Properties,
) -> Option<RowKey> {
    let declared = schema.properties.get(owner.name());
    let values = names
        .iter()
        .map(|name| {
            let value = props.get(name)?;
            let value = match declared.and_then(|d| d.get(name)) {
                Some(meta) => stored_form(&meta.r#type, value),
                None => value.clone(),
            };
            // Absent, null and NaN alike: nothing equals it.
            semantics::equality_key(&value).map(|_| (name.clone(), value))
        })
        .collect::<Option<Vec<_>>>()?;
    (!values.is_empty()).then(|| RowKey {
        constraint: position,
        bytes: serialize_constraint_key(owner.name(), &values),
        values,
    })
}

/// The key a row of `owner` with `props` has over `names`, for a constraint
/// that is not recorded yet; `None` when it has none.
#[must_use]
pub fn key_of(
    schema: &Schema,
    owner: Owner<'_>,
    names: &[String],
    props: &Properties,
) -> Option<Vec<u8>> {
    key_over(schema, owner, 0, names, props).map(|key| key.bytes)
}

/// The UNIQUE and NODE KEY tuples a row of `owner` with `props` holds.
#[must_use]
pub fn row_keys(schema: &Schema, owner: Owner<'_>, props: &Properties) -> Vec<RowKey> {
    constraints_of(schema, owner)
        .filter_map(|(i, c)| {
            key_over(
                schema,
                owner,
                i,
                c.constraint_type.unique_properties()?,
                props,
            )
        })
        .collect()
}

/// The key slots of every UNIQUE and NODE KEY constraint of `owner`: what a
/// buffer records for a row it takes, `None` standing for an entity that does
/// not carry the label.
#[must_use]
pub fn key_slots(schema: &Schema, owner: Owner<'_>, props: Option<&Properties>) -> Vec<KeySlot> {
    constraints_of(schema, owner)
        .filter_map(|(i, c)| {
            let names = c.constraint_type.unique_properties()?;
            Some(
                match props.and_then(|p| key_over(schema, owner, i, names, p)) {
                    Some(key) => KeySlot::Held(key.bytes),
                    None => {
                        let mut names: Vec<&str> = names.iter().map(String::as_str).collect();
                        names.sort_unstable();
                        KeySlot::Vacant(shape_prefix(owner.name(), names.into_iter()))
                    }
                },
            )
        })
        .collect()
}

// ---------------------------------------------------------------------------
// What a row must satisfy by itself
// ---------------------------------------------------------------------------

/// Checks one row against everything it can break alone: declared vector
/// widths, NOT NULL, EXISTS, CHECK, and the presence half of NODE KEY.
///
/// `filled_later` names a NOT NULL property an embedding will fill before the
/// row is stored. A relationship that is only proposed is checked with
/// [`check_proposed_row`] instead. Returns the row's keys, for [`HorizonProbe::first_held_key`].
///
/// # Errors
///
/// The reason the row is refused, as `UniError::Constraint`, or a plain error
/// for a vector of the wrong width and for a CHECK that cannot compare.
pub fn check_row(
    schema: &Schema,
    owner: Owner<'_>,
    props: &Properties,
    filled_later: &dyn Fn(&str) -> bool,
) -> Result<Vec<RowKey>> {
    check_row_with(schema, owner, props, filled_later, false)
}

/// [`check_row`], and [`check_proposed_row`] when `proposed`.
fn check_row_with(
    schema: &Schema,
    owner: Owner<'_>,
    props: &Properties,
    filled_later: &dyn Fn(&str) -> bool,
    proposed: bool,
) -> Result<Vec<RowKey>> {
    let (kind, name) = (owner.kind(), owner.name());
    let absent = |p: &str| props.get(p).is_none_or(Value::is_null);
    if let Some(declared) = schema.properties.get(name) {
        let refusal = |prop: &String, meta: &PropertyMeta| {
            // A wrong-length vector would be stored as null (issue #137).
            if let Some(value) = props.get(prop)
                && let Err(e) = meta.r#type.check_vector_dims(value)
            {
                return Some(match owner.hidden() {
                    Some(hidden) => anyhow!("vector dimension mismatch: a property of {hidden}"),
                    None => anyhow!("vector dimension mismatch: property '{name}.{prop}': {e}"),
                });
            }
            (meta.required_on_write() && absent(prop) && !filled_later(prop)).then(|| {
                refusal(owner, "NOT NULL", || {
                    format!(
                        "NOT NULL constraint violation: Property '{prop}' cannot be null for \
                         {kind} '{name}'"
                    )
                })
            })
        };
        // The first by name, so that a row breaking two always reports the same.
        if let Some((_, error)) = declared
            .iter()
            .filter_map(|(prop, meta)| Some((prop, refusal(prop, meta)?)))
            .min_by_key(|(prop, _)| *prop)
        {
            return Err(error);
        }
    }
    let mut keys = Vec::new();
    for (i, constraint) in constraints_of(schema, owner) {
        let rule = &constraint.constraint_type;
        let unknown = proposed
            && match rule {
                ConstraintType::Exists { property } => absent(property),
                ConstraintType::NodeKey { properties } => properties.iter().any(|p| absent(p)),
                _ => false,
            };
        if !unknown {
            check_presence(&constraint.name, rule, owner, props)?;
        }
        if let Some(names) = constraint.constraint_type.unique_properties() {
            keys.extend(key_over(schema, owner, i, names, props));
        }
    }
    Ok(keys)
}

/// [`check_row`] for a row that is only proposed: a required property without
/// a value is unknown rather than missing, so it breaks none of NOT NULL,
/// EXISTS and NODE KEY. A value that is there is held to every rule.
///
/// # Errors
///
/// As [`check_row`].
pub fn check_proposed_row(
    schema: &Schema,
    owner: Owner<'_>,
    props: &Properties,
) -> Result<Vec<RowKey>> {
    check_row_with(schema, owner, props, &|_| true, true)
}

/// The part of one constraint a single row can break: EXISTS, CHECK, and the
/// presence of a NODE KEY's members.
///
/// # Errors
///
/// `UniError::Constraint` when it does, or when the constraint is of a kind
/// this version cannot enforce; a CHECK that cannot compare its operands.
pub fn check_presence(
    constraint: &str,
    rule: &ConstraintType,
    owner: Owner<'_>,
    props: &Properties,
) -> Result<()> {
    let (kind, name) = (owner.kind(), owner.name());
    let absent = |p: &str| props.get(p).is_none_or(Value::is_null);
    match rule {
        ConstraintType::Unique { .. } => Ok(()),
        ConstraintType::NodeKey { properties } => match properties.iter().find(|p| absent(p)) {
            Some(prop) => Err(refusal(owner, "NODE KEY", || {
                format!(
                    "NODE KEY constraint '{constraint}' violated: property '{prop}' must exist \
                     and be non-null for {kind} '{name}'"
                )
            })),
            None => Ok(()),
        },
        ConstraintType::Exists { property } if absent(property) => {
            Err(refusal(owner, "EXISTS", || {
                format!(
                    "EXISTS constraint '{constraint}' violated: property '{property}' must exist \
                     for {kind} '{name}'"
                )
            }))
        }
        ConstraintType::Exists { .. } => Ok(()),
        ConstraintType::Check { expression } => {
            let holds =
                uni_common::core::check_constraint::evaluate(expression, props).map_err(|e| {
                    match owner.hidden() {
                        Some(hidden) => {
                            anyhow!("a CHECK constraint on {hidden} cannot compare the values")
                        }
                        None => e,
                    }
                })?;
            if holds {
                Ok(())
            } else {
                Err(refusal(owner, "CHECK", || {
                    format!(
                        "CHECK constraint '{constraint}' violated: expression '{expression}' \
                         evaluated to false for {kind} '{name}'"
                    )
                }))
            }
        }
        // It cannot be enforced, so the row is refused rather than stored in
        // possible violation of it.
        _ => Err(refusal(owner, "unknown", || {
            format!(
                "constraint '{constraint}' on {kind} '{name}' has a kind this version cannot \
                 enforce"
            )
        })),
    }
}

/// Prefixes a refusal with the position of the row in its batch, keeping its
/// type.
#[must_use]
pub fn at_row(place: &str, error: anyhow::Error) -> anyhow::Error {
    match error.downcast::<uni_common::UniError>() {
        Ok(uni_common::UniError::Constraint { message }) => {
            violation(format!("{place}: {message}"))
        }
        Ok(other) => other.into(),
        Err(error) => anyhow!("{place}: {error}"),
    }
}

/// The error for `key` when another entity of `owner` holds it already;
/// `place` locates the row in its batch and is empty for a single row.
#[must_use]
pub fn duplicate_key(
    schema: &Schema,
    owner: Owner<'_>,
    key: &RowKey,
    holder: &str,
    place: &str,
) -> anyhow::Error {
    let (constraint, rule) = schema
        .constraints
        .get(key.constraint)
        .map_or(("?", "UNIQUE"), |c| {
            let rule = match c.constraint_type {
                ConstraintType::NodeKey { .. } => "NODE KEY",
                _ => "UNIQUE",
            };
            (c.name.as_str(), rule)
        });
    let shown = key
        .values
        .iter()
        .map(|(name, value)| {
            let mut text = format!("{name} = {value}");
            if let Some((cut, _)) = text.char_indices().nth(MAX_SHOWN_VALUE) {
                text.truncate(cut);
                text.push_str("...");
            }
            text
        })
        .collect::<Vec<_>>()
        .join(", ");
    let place = if place.is_empty() {
        String::new()
    } else {
        format!("{place}: ")
    };
    violation(match owner.hidden() {
        Some(hidden) => format!("{place}{}", broken(rule, hidden)),
        None => format!(
            "{place}Duplicate composite key for {} '{}' ({rule} constraint '{constraint}' \
             violated): {shown} is held by {holder}",
            owner.kind(),
            owner.name(),
        ),
    })
}

/// The refusal of a row by a constraint of the kind `rule` on `owner`:
/// `message`, or only the kind if the caller may not be shown the owner
/// ([`Owner::hidden`]).
fn refusal(owner: Owner<'_>, rule: &str, message: impl FnOnce() -> String) -> anyhow::Error {
    violation(match owner.hidden() {
        Some(hidden) => broken(rule, hidden),
        None => message(),
    })
}

fn broken(rule: &str, hidden: &str) -> String {
    format!("the row breaks a constraint ({rule}) on {hidden}")
}

/// Characters of a key member shown in an error: enough to recognize a value,
/// not a whole embedding.
const MAX_SHOWN_VALUE: usize = 80;

fn violation(message: String) -> anyhow::Error {
    log::warn!("Constraint violation: {message}");
    crate::runtime::writer::constraint_violation(message)
}

// ---------------------------------------------------------------------------
// Batches
// ---------------------------------------------------------------------------

/// Keys and `ext_id`s of rows accepted but not visible to a probe yet, and the
/// stored vertices its edges join: a bulk load's, which reach storage only when
/// it is published.
#[derive(Debug, Default)]
pub struct SeenKeys {
    pub(crate) vertices: HashSet<Vec<u8>>,
    pub(crate) edges: HashSet<Vec<u8>>,
    pub(crate) ext_ids: HashSet<String>,
    pub(crate) endpoints: HashSet<Vid>,
}

impl SeenKeys {
    /// Adds the vertices outside the load that the batch's edges join.
    #[must_use]
    pub fn with_endpoints(mut self, endpoints: HashSet<Vid>) -> Self {
        self.endpoints = endpoints;
        self
    }

    /// Adds the keys of a batch once its rows are accepted.
    pub fn extend(&mut self, batch: SeenKeys) {
        self.vertices.extend(batch.vertices);
        self.edges.extend(batch.edges);
        self.ext_ids.extend(batch.ext_ids);
        self.endpoints.extend(batch.endpoints);
    }

    pub(crate) fn of(&self, owner: Owner<'_>) -> &HashSet<Vec<u8>> {
        if owner.is_edge() {
            &self.edges
        } else {
            &self.vertices
        }
    }
}

/// Checks a batch of rows: each by itself, against each other, against the
/// rows of the load they belong to, and, in one probe per constraint, against
/// what is stored.
#[derive(Debug)]
pub struct BatchCheck<'s> {
    /// How a row is located in a message: `at index` or `at row`.
    place: &'static str,
    load: Option<&'s LoadKeys>,
    batch: SeenKeys,
}

impl<'s> BatchCheck<'s> {
    /// A check of one batch, whose messages locate a row by `place` and its
    /// position.
    #[must_use]
    pub fn new(place: &'static str) -> Self {
        Self {
            place,
            load: None,
            batch: SeenKeys::default(),
        }
    }

    /// Checks against the earlier rows of a load too.
    #[must_use]
    pub fn beside(mut self, load: &'s LoadKeys) -> Self {
        self.load = Some(load);
        self
    }

    /// The keys of the batch, to add to the load's once its rows are accepted.
    #[must_use]
    pub fn into_seen(self) -> SeenKeys {
        self.batch
    }

    /// Checks `rows` under the constraints of `owner`. `exclude` holds the ids
    /// of the rows themselves, when they have any.
    ///
    /// # Errors
    ///
    /// `UniError::Constraint` naming the first row found to violate one; a
    /// failed read.
    pub async fn check_rows<'a>(
        &mut self,
        schema: &Schema,
        owner: Owner<'_>,
        rows: impl Iterator<Item = &'a Properties>,
        probe: &HorizonProbe,
        exclude: &HashSet<u64>,
    ) -> Result<()> {
        let mut keys: Vec<(usize, RowKey)> = Vec::new();
        let mut first_at: HashMap<Vec<u8>, usize> = HashMap::new();
        for (row, props) in rows.enumerate() {
            let place = format!("{} {row}", self.place);
            let row_keys =
                check_row(schema, owner, props, &|_| false).map_err(|e| at_row(&place, e))?;
            for key in row_keys {
                // Two constraints over the same properties give a row one key twice.
                let first = first_at.insert(key.bytes.clone(), row);
                let holder = if let Some(first) = first.filter(|first| *first != row) {
                    Some(format!("the row {} {first} of the same batch", self.place))
                } else if self
                    .load
                    .is_some_and(|load| load.holds_key(owner, &key.bytes))
                {
                    Some("a row loaded earlier".to_string())
                } else {
                    None
                };
                if let Some(holder) = holder {
                    return Err(duplicate_key(schema, owner, &key, &holder, &place));
                }
                keys.push((row, key));
            }
        }
        if keys.is_empty() {
            return Ok(());
        }
        let wanted: Vec<&RowKey> = keys.iter().map(|(_, key)| key).collect();
        if let Some((at, holder)) = probe.first_held_key(owner, &wanted, exclude).await? {
            let (row, key) = &keys[at];
            let kind = if owner.is_edge() { "edge" } else { "vertex" };
            return Err(duplicate_key(
                schema,
                owner,
                key,
                &format!("{kind} {holder}"),
                &format!("{} {row}", self.place),
            ));
        }
        let seen = if owner.is_edge() {
            &mut self.batch.edges
        } else {
            &mut self.batch.vertices
        };
        seen.extend(first_at.into_keys());
        Ok(())
    }

    /// Checks the global uniqueness of the rows' `ext_id`s.
    ///
    /// # Errors
    ///
    /// `UniError::Constraint` naming the first row whose `ext_id` is taken; a
    /// failed read.
    pub async fn check_ext_ids<'a>(
        &mut self,
        rows: impl Iterator<Item = &'a Properties>,
        probe: &HorizonProbe,
        exclude: &HashSet<u64>,
    ) -> Result<()> {
        let mut first_at: HashMap<&str, usize> = HashMap::new();
        let mut wanted: Vec<(usize, &str)> = Vec::new();
        for (row, props) in rows.enumerate() {
            let Some(ext_id) = props.get("ext_id").and_then(|v| v.as_str()) else {
                continue;
            };
            let place = self.place;
            if let Some(first) = first_at.insert(ext_id, row) {
                return Err(violation(format!(
                    "{place} {row}: ext_id '{ext_id}' duplicated in batch, first {place} {first}"
                )));
            }
            if self.load.is_some_and(|load| load.holds_ext_id(ext_id)) {
                return Err(violation(format!(
                    "{place} {row}: ext_id '{ext_id}' already exists in this load"
                )));
            }
            wanted.push((row, ext_id));
        }
        let ids: Vec<&str> = wanted.iter().map(|(_, id)| *id).collect();
        if let Some((at, holder)) = probe.first_held_ext_id(&ids, exclude).await? {
            let (row, ext_id) = wanted[at];
            return Err(violation(format!(
                "{} {row}: ext_id '{ext_id}' already exists (vertex {holder:?})",
                self.place
            )));
        }
        self.batch
            .ext_ids
            .extend(ids.into_iter().map(str::to_string));
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// The rows of a statement
// ---------------------------------------------------------------------------

/// Rows of a statement as they stand at its end, held to the constraints
/// together: each by itself first ([`Self::add`]), then the keys of all
/// ([`Self::check_keys`]).
///
/// Its messages are those of a single write: the rows are entities the caller
/// knows, not positions in a batch.
#[derive(Debug, Default)]
pub(crate) struct WrittenRows<'a> {
    owners: Vec<OwnedKeys<'a>>,
    position: HashMap<(bool, &'a str), usize>,
}

/// The rows of one label or edge type, and the keys they hold under it.
#[derive(Debug)]
struct OwnedKeys<'a> {
    owner: Owner<'a>,
    ids: HashSet<u64>,
    keys: Vec<(u64, RowKey)>,
}

impl<'a> WrittenRows<'a> {
    /// Checks what the row `id` can break alone under `owner`, and keeps its
    /// keys. A row only `proposed` may leave required properties open.
    ///
    /// # Errors
    ///
    /// As [`check_row`].
    pub(crate) fn add(
        &mut self,
        schema: &Schema,
        owner: Owner<'a>,
        id: u64,
        props: &Properties,
        filled_later: &dyn Fn(&str) -> bool,
        proposed: bool,
    ) -> Result<()> {
        let keys = check_row_with(schema, owner, props, filled_later, proposed)?;
        if keys.is_empty() {
            return Ok(());
        }
        let at = *self
            .position
            .entry((owner.is_edge(), owner.name()))
            .or_insert_with(|| {
                self.owners.push(OwnedKeys {
                    owner,
                    ids: HashSet::new(),
                    keys: Vec::new(),
                });
                self.owners.len() - 1
            });
        let rows = &mut self.owners[at];
        rows.ids.insert(id);
        rows.keys.extend(keys.into_iter().map(|key| (id, key)));
        Ok(())
    }

    /// Checks the keys of the rows against each other and against every other
    /// entity `probe` sees.
    ///
    /// # Errors
    ///
    /// `UniError::Constraint` for the first key held twice; a failed read.
    pub(crate) async fn check_keys(self, schema: &Schema, probe: &HorizonProbe) -> Result<()> {
        for OwnedKeys { owner, ids, keys } in self.owners {
            let kind = if owner.is_edge() { "edge" } else { "vertex" };
            let mut held: HashMap<&[u8], u64> = HashMap::with_capacity(keys.len());
            for (id, key) in &keys {
                if let Some(first) = held.insert(&key.bytes, *id)
                    && first != *id
                {
                    let holder = format!("{kind} {first}");
                    return Err(duplicate_key(schema, owner, key, &holder, ""));
                }
            }
            let wanted: Vec<&RowKey> = keys.iter().map(|(_, key)| key).collect();
            // Only the rows checked here are left out: one of the statement's
            // that kept its key under this owner still holds it.
            if let Some((at, holder)) = probe.first_held_key(owner, &wanted, &ids).await? {
                let holder = format!("{kind} {holder}");
                return Err(duplicate_key(schema, owner, wanted[at], &holder, ""));
            }
        }
        Ok(())
    }
}

/// Checks the global uniqueness of the `ext_id`s vertices hold at the end of a
/// statement.
///
/// # Errors
///
/// `UniError::Constraint` for the first one held twice; a failed read.
pub(crate) async fn check_written_ext_ids(
    rows: &[(u64, String)],
    probe: &HorizonProbe,
) -> Result<()> {
    let taken = |ext_id: &str, holder: Vid| {
        violation(format!(
            "ext_id '{ext_id}' already exists (vertex {holder:?})"
        ))
    };
    let mut held: HashMap<&str, u64> = HashMap::with_capacity(rows.len());
    for (vid, ext_id) in rows {
        if let Some(first) = held.insert(ext_id, *vid) {
            return Err(taken(ext_id, Vid::new(first)));
        }
    }
    let ids: Vec<&str> = rows.iter().map(|(_, ext_id)| ext_id.as_str()).collect();
    let exclude = rows.iter().map(|(vid, _)| *vid).collect();
    match probe.first_held_ext_id(&ids, &exclude).await? {
        Some((at, holder)) => Err(taken(ids[at], holder)),
        None => Ok(()),
    }
}

// ---------------------------------------------------------------------------
// In-memory candidates
// ---------------------------------------------------------------------------

/// Unmerged entries a map collects before they are sorted into its base. Large
/// enough that small maps never pay for the merge twice.
const MIN_DELTA: usize = 1 << 16;

/// Entries beyond the last scan's after which a map is dropped and rebuilt on
/// its next use. Entries of keys that were changed or deleted are never removed
/// one by one; this bounds them.
const STALE_ALLOWANCE: usize = 1 << 20;

/// Which flushed entities may hold a key, for keys storage cannot be asked for.
///
/// A compacted edge keeps its properties only as one encoded blob, and a date
/// or a list has no literal in the storage filter dialect. Both are answered
/// from memory: 16 bytes per entity (a hash of the key, and the id), built by
/// one scan of the owner and extended as buffers finish flushing and bulk loads
/// are published. An entry is only a candidate, so a hash collision or a key
/// the entity gave up costs one read and cannot refuse a row.
///
/// One set belongs to one [`L0Manager`](crate::runtime::L0Manager), so a fork
/// has its own.
#[derive(Default)]
pub struct KeyCandidates {
    maps: RwLock<HashMap<MapId, Arc<CandidateMap>>>,
    hasher: std::hash::RandomState,
}

/// Whether the owner is an edge type, and the key shape.
type MapId = (bool, Vec<u8>);

/// Keys of rows a bulk load is about to publish, with their holders.
///
/// Handed to [`KeyCandidates::add_held`] before the rows become visible, so no
/// probe misses them, and again after, for a map that was built in between.
#[derive(Debug, Default)]
pub struct HeldKeys {
    by_constraint: HashMap<MapId, Vec<(u64, u64)>>,
}

impl HeldKeys {
    /// Records the keys that `id`, a row of `owner` with `props`, holds.
    pub fn add_row(
        &mut self,
        candidates: &KeyCandidates,
        schema: &Schema,
        owner: Owner<'_>,
        id: u64,
        props: &Properties,
    ) {
        for key in row_keys(schema, owner, props) {
            let map = (owner.is_edge(), constraint_key_shape(&key.bytes).to_vec());
            let hash = candidates.hasher.hash_one(key.bytes.as_slice());
            self.by_constraint.entry(map).or_default().push((hash, id));
        }
    }
}

#[derive(Default)]
struct CandidateMap {
    /// Held while the owner is scanned, so concurrent writers share one scan.
    build: tokio::sync::Mutex<()>,
    entries: Mutex<Entries>,
}

/// `(key hash, entity id)` pairs.
#[derive(Default)]
struct Entries {
    built: bool,
    sorted: Vec<(u64, u64)>,
    delta: BTreeSet<(u64, u64)>,
    rebuild_at: usize,
}

impl Entries {
    fn insert(&mut self, entry: (u64, u64)) {
        if self.sorted.binary_search(&entry).is_ok() {
            return;
        }
        self.delta.insert(entry);
        if self.built && self.delta.len() > MIN_DELTA.max(self.sorted.len() / 8) {
            self.sorted.extend(std::mem::take(&mut self.delta));
            // Two sorted runs: the stable sort merges them in linear time.
            self.sorted.sort();
            self.sorted.shrink_to_fit();
        }
    }

    fn ids(&self, hash: u64) -> impl Iterator<Item = u64> + '_ {
        let from = self.sorted.partition_point(|(h, _)| *h < hash);
        self.sorted[from..]
            .iter()
            .take_while(move |(h, _)| *h == hash)
            .chain(self.delta.range((hash, 0)..=(hash, u64::MAX)))
            .map(|(_, id)| *id)
    }

    fn len(&self) -> usize {
        self.sorted.len() + self.delta.len()
    }
}

impl std::fmt::Debug for KeyCandidates {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KeyCandidates")
            .field("maps", &self.maps.read().len())
            .field("entries", &self.len())
            .finish()
    }
}

impl KeyCandidates {
    /// Entries of all maps.
    #[must_use]
    pub fn len(&self) -> usize {
        self.maps
            .read()
            .values()
            .map(|m| m.entries.lock().len())
            .sum()
    }

    /// Whether no map holds an entry.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Records that `id` holds `key`, if a map covers its constraint.
    pub fn add(&self, is_edge: bool, key: &[u8], id: u64) {
        let map = self
            .maps
            .read()
            .get(&(is_edge, constraint_key_shape(key).to_vec()) as &MapId)
            .cloned();
        if let Some(map) = map {
            map.entries.lock().insert((self.hasher.hash_one(key), id));
        }
    }

    /// Records the keys of a bulk load, for every constraint a map covers.
    pub fn add_held(&self, held: &HeldKeys) {
        for (map, keys) in &held.by_constraint {
            let Some(map) = self.maps.read().get(map).cloned() else {
                continue;
            };
            let mut entries = map.entries.lock();
            for entry in keys {
                entries.insert(*entry);
            }
        }
    }

    /// Records every key a buffer holds, before the buffer leaves the pending
    /// list: from then on only storage has them.
    pub(crate) fn absorb(&self, l0: &L0Buffer) {
        if self.maps.read().is_empty() {
            return;
        }
        for (key, vid) in l0.constraint_index.iter() {
            self.add(false, key, vid.as_u64());
        }
        for (key, eid) in l0.edge_constraint_index.iter() {
            self.add(true, key, eid.as_u64());
        }
    }

    /// Forgets every map; the next use scans again. For a change that replaces
    /// stored rows wholesale (a restore, a recovered bulk load).
    pub fn invalidate(&self) {
        self.maps.write().clear();
    }

    /// The map for the constraint of `owner` over `names`, built if needed.
    async fn map_for(
        &self,
        storage: &StorageManager,
        schema: &Schema,
        owner: Owner<'_>,
        names: &[String],
    ) -> Result<Arc<CandidateMap>> {
        let mut sorted: Vec<&str> = names.iter().map(String::as_str).collect();
        sorted.sort_unstable();
        let id = (
            owner.is_edge(),
            shape_prefix(owner.name(), sorted.into_iter()),
        );
        // Registered before the scan: a buffer that finishes flushing while the
        // scan runs adds its keys, and one that finished before is in storage.
        let map = {
            let mut maps = self.maps.write();
            if maps.get(&id).is_some_and(|m| {
                let entries = m.entries.lock();
                entries.built && entries.len() > entries.rebuild_at
            }) {
                maps.remove(&id);
            }
            Arc::clone(maps.entry(id).or_default())
        };
        if map.entries.lock().built {
            return Ok(map);
        }
        let _building = map.build.lock().await;
        if map.entries.lock().built {
            return Ok(Arc::clone(&map));
        }
        let started = std::time::Instant::now();
        let mut found = self.scan(storage, schema, owner, names).await?;
        found.sort_unstable();
        found.dedup();
        found.shrink_to_fit();
        tracing::debug!(
            owner = owner.name(),
            entries = found.len(),
            elapsed_ms = started.elapsed().as_millis() as u64,
            "built the key candidates of a constraint"
        );
        let mut entries = map.entries.lock();
        entries.rebuild_at = 2 * found.len() + STALE_ALLOWANCE;
        entries.sorted = found;
        entries.built = true;
        drop(entries);
        Ok(Arc::clone(&map))
    }

    /// The `(key hash, id)` of every stored live row version of `owner`.
    async fn scan(
        &self,
        storage: &StorageManager,
        schema: &Schema,
        owner: Owner<'_>,
        names: &[String],
    ) -> Result<Vec<(u64, u64)>> {
        let backend = storage.backend();
        let (table, request) = match owner {
            Owner::EdgeType(name) => {
                let table = table_names::main_edge_table_name().to_string();
                let request = ScanRequest::all(&table)
                    .with_filter(FilterExpr::all([
                        FilterExpr::equals("type", Scalar::Str(name.to_string())),
                        FilterExpr::not_deleted(),
                    ]))
                    .with_columns(vec!["_eid".to_string(), "props_json".to_string()]);
                (table, request)
            }
            Owner::Label(name) => {
                let table = table_names::vertex_table_name(name);
                let columns = std::iter::once("_vid".to_string())
                    .chain(names.iter().cloned())
                    .collect();
                let request = ScanRequest::all(&table)
                    .with_filter(FilterExpr::not_deleted())
                    .with_columns(columns);
                (table, request)
            }
        };
        let mut found = Vec::new();
        if !backend.table_exists(&table).await? {
            return Ok(found);
        }
        let mut stream = backend.scan_stream(request).await?;
        while let Some(batch) = stream.next().await {
            let batch = batch?;
            for (id, props) in rows_of(&batch, schema, owner, names)? {
                if let Some(key) = key_over(schema, owner, 0, names, &props) {
                    found.push((self.hasher.hash_one(key.bytes.as_slice()), id));
                }
            }
        }
        Ok(found)
    }
}

/// `(id, the key members)` of each row of a scanned batch.
fn rows_of(
    batch: &RecordBatch,
    schema: &Schema,
    owner: Owner<'_>,
    names: &[String],
) -> Result<Vec<(u64, Properties)>> {
    let id_column = if owner.is_edge() { "_eid" } else { "_vid" };
    let ids = batch
        .column_by_name(id_column)
        .and_then(|c| c.as_any().downcast_ref::<UInt64Array>())
        .ok_or_else(|| anyhow!("constraint scan: column '{id_column}' missing"))?;
    let declared = schema.properties.get(owner.name());
    let blobs = if owner.is_edge() {
        let blobs = batch
            .column_by_name("props_json")
            .and_then(|c| c.as_any().downcast_ref::<LargeBinaryArray>())
            .ok_or_else(|| anyhow!("constraint scan: column 'props_json' missing"))?;
        Some(blobs)
    } else {
        None
    };
    let mut rows = Vec::with_capacity(batch.num_rows());
    for row in 0..batch.num_rows() {
        let props = match blobs {
            Some(blobs) if blobs.is_null(row) => Properties::new(),
            Some(blobs) => match uni_common::cypher_value_codec::decode(blobs.value(row))
                .map_err(|e| anyhow!("constraint scan: edge properties: {e}"))?
            {
                Value::Map(map) => map,
                _ => Properties::new(),
            },
            None => {
                let mut props = Properties::new();
                for name in names {
                    let (Some(column), Some(meta)) = (
                        batch.column_by_name(name),
                        declared.and_then(|d| d.get(name)),
                    ) else {
                        continue;
                    };
                    if !column.is_null(row) {
                        props.insert(
                            name.clone(),
                            decode_column_value(
                                column.as_ref(),
                                &meta.r#type,
                                row,
                                uni_crdt::read_mode(),
                            )?,
                        );
                    }
                }
                props
            }
        };
        rows.push((ids.value(row), props));
    }
    Ok(rows)
}

// ---------------------------------------------------------------------------
// Storage filter
// ---------------------------------------------------------------------------

/// Keys asked for in one storage scan. Bounds the filter text; a larger batch
/// takes several scans.
const KEYS_PER_SCAN: usize = 1024;

/// A filter on `prop` that every row equal to `value` passes, or `None` when
/// the dialect has no literal for it.
fn member_filter(prop: &str, declared: &DataType, value: &Value) -> Option<FilterExpr> {
    match (declared, value) {
        (DataType::String, Value::String(s)) => {
            Some(FilterExpr::equals(prop, Scalar::Str(s.clone())))
        }
        (DataType::Int64 | DataType::Int32, Value::Int(i)) => {
            Some(FilterExpr::equals(prop, Scalar::Int(*i)))
        }
        (DataType::Bool, Value::Bool(b)) => Some(FilterExpr::equals(prop, Scalar::Bool(*b))),
        // Storage tells 0.0 from -0.0; the language does not.
        (DataType::Float64, Value::Float(f)) if *f == 0.0 => Some(FilterExpr::all([
            FilterExpr::compare(prop, CmpOp::Gt, Scalar::Float(-f64::MIN_POSITIVE)),
            FilterExpr::compare(prop, CmpOp::Lt, Scalar::Float(f64::MIN_POSITIVE)),
        ])),
        (DataType::Float64, Value::Float(f)) if f.is_finite() => {
            Some(FilterExpr::equals(prop, Scalar::Float(*f)))
        }
        _ => None,
    }
}

/// Rows that may hold one of `keys`, all of one constraint of `label`; `None`
/// when some key has a member [`member_filter`] cannot express.
fn candidate_filter(schema: &Schema, label: &str, keys: &[&RowKey]) -> Option<FilterExpr> {
    let declared = schema.properties.get(label)?;
    let filters = keys
        .iter()
        .map(|key| {
            key.values
                .iter()
                .map(|(name, value)| member_filter(name, &declared.get(name)?.r#type, value))
                .collect::<Option<Vec<_>>>()
        })
        .collect::<Option<Vec<_>>>()?;
    // One `IN` list where every key is a single equality: a long `OR` nests.
    let single = filters
        .iter()
        .map(|members| match members.as_slice() {
            [
                FilterExpr::Compare {
                    column,
                    op: CmpOp::Eq,
                    value,
                },
            ] => Some((column.clone(), value.clone())),
            _ => None,
        })
        .collect::<Option<Vec<_>>>();
    let any = match single {
        Some(pairs) => {
            let column = pairs.first()?.0.clone();
            FilterExpr::one_of(column, pairs.into_iter().map(|(_, value)| value))
        }
        None => FilterExpr::any_of(filters.into_iter().map(FilterExpr::all)),
    };
    Some(FilterExpr::all([any, FilterExpr::not_deleted()]))
}

// ---------------------------------------------------------------------------
// The probe
// ---------------------------------------------------------------------------

/// Answers whether another live entity holds a key or an `ext_id`, over every
/// layer a write can see: its transaction, the committed buffers, storage.
///
/// Built by [`Writer::horizon_probe`](crate::runtime::Writer::horizon_probe).
pub struct HorizonProbe {
    pub(crate) storage: Arc<StorageManager>,
    pub(crate) properties: Arc<PropertyManager>,
    pub(crate) schema: Arc<Schema>,
    pub(crate) chain: L0Chain,
    pub(crate) candidates: Arc<KeyCandidates>,
}

impl std::fmt::Debug for HorizonProbe {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HorizonProbe")
            .field("chain", &self.chain)
            .field("candidates", &self.candidates)
            .finish_non_exhaustive()
    }
}

impl HorizonProbe {
    fn context(&self) -> QueryContext {
        self.chain.query_context()
    }

    /// The first of `keys` that a live entity of `owner` outside `exclude`
    /// holds, as `(position in keys, holder id)`.
    ///
    /// `keys` may mix the owner's constraints.
    ///
    /// # Errors
    ///
    /// Any failed read: an unreadable layer is not an absent key.
    pub async fn first_held_key(
        &self,
        owner: Owner<'_>,
        keys: &[&RowKey],
        exclude: &HashSet<u64>,
    ) -> Result<Option<(usize, u64)>> {
        let mut by_constraint: HashMap<usize, Vec<usize>> = HashMap::new();
        for (i, key) in keys.iter().enumerate() {
            by_constraint.entry(key.constraint).or_default().push(i);
        }
        let mut first: Option<(usize, u64)> = None;
        for (constraint, positions) in by_constraint {
            let Some(names) = self
                .schema
                .constraints
                .get(constraint)
                .and_then(|c| c.constraint_type.unique_properties())
            else {
                continue;
            };
            let group: Vec<&RowKey> = positions.iter().map(|i| keys[*i]).collect();
            let candidates = self
                .candidates_for(owner, constraint, names, &group, exclude)
                .await?;
            if candidates.is_empty() {
                continue;
            }
            let held = self
                .current_keys(owner, constraint, names, candidates)
                .await?;
            let hit = positions
                .iter()
                .find_map(|i| held.get(&keys[*i].bytes).map(|id| (*i, *id)));
            first = match (first, hit) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (a, b) => a.or(b),
            };
        }
        Ok(first)
    }

    /// Entities outside `exclude` that may hold one of `keys`.
    async fn candidates_for(
        &self,
        owner: Owner<'_>,
        constraint: usize,
        names: &[String],
        keys: &[&RowKey],
        exclude: &HashSet<u64>,
    ) -> Result<HashSet<u64>> {
        debug_assert!(keys.iter().all(|k| k.constraint == constraint));
        // The buffers before storage: a buffer that finishes flushing in
        // between was seen here, and one that finished earlier is there.
        let mut found: HashSet<u64> = HashSet::new();
        for layer in self.chain.newest_first() {
            let l0 = layer.read();
            for key in keys {
                found.extend(match owner {
                    Owner::Label(_) => {
                        let held = l0.constraint_index.holders(&key.bytes);
                        held.map(|v| v.as_u64()).collect::<Vec<_>>()
                    }
                    Owner::EdgeType(_) => {
                        let held = l0.edge_constraint_index.holders(&key.bytes);
                        held.map(|e| e.as_u64()).collect()
                    }
                });
            }
        }
        let filters = match owner {
            Owner::Label(label) => keys
                .chunks(KEYS_PER_SCAN)
                .map(|chunk| candidate_filter(&self.schema, label, chunk))
                .collect::<Option<Vec<_>>>(),
            Owner::EdgeType(_) => None,
        };
        match filters {
            Some(filters) => {
                let table = table_names::vertex_table_name(owner.name());
                let backend = self.storage.backend();
                if backend.table_exists(&table).await? {
                    for filter in filters {
                        let request = ScanRequest::all(&table)
                            .with_columns(vec!["_vid".to_string()])
                            .with_filter(filter);
                        for batch in backend.scan(request).await? {
                            let vids = batch
                                .column_by_name("_vid")
                                .and_then(|c| c.as_any().downcast_ref::<UInt64Array>())
                                .ok_or_else(|| {
                                    anyhow!("constraint probe: column '_vid' missing")
                                })?;
                            found.extend(vids.iter().flatten());
                        }
                    }
                }
            }
            None => {
                let map = self
                    .candidates
                    .map_for(&self.storage, &self.schema, owner, names)
                    .await?;
                let entries = map.entries.lock();
                for key in keys {
                    let hash = self.candidates.hasher.hash_one(key.bytes.as_slice());
                    found.extend(entries.ids(hash));
                }
            }
        }
        found.retain(|id| !exclude.contains(id));
        Ok(found)
    }

    /// The keys `ids` hold now under one constraint, with a holder of each.
    async fn current_keys(
        &self,
        owner: Owner<'_>,
        constraint: usize,
        names: &[String],
        ids: HashSet<u64>,
    ) -> Result<HashMap<Vec<u8>, u64>> {
        let ctx = self.context();
        let rows: Vec<(u64, Properties)> = match owner {
            Owner::Label(label) => {
                let vids: Vec<Vid> = ids.into_iter().map(Vid::new).collect();
                // A vertex that lost the label holds no key under it.
                let labels = self.properties.get_batch_labels(&vids, Some(&ctx)).await?;
                let vids: Vec<Vid> = vids
                    .into_iter()
                    .filter(|v| {
                        labels
                            .get(v)
                            .is_some_and(|have| have.iter().any(|l| l == label))
                    })
                    .collect();
                self.properties
                    .get_batch_vertex_props_for_label_projected(
                        &vids,
                        label,
                        Some(&ctx),
                        Some(names),
                    )
                    .await?
                    .into_iter()
                    .map(|(vid, props)| (vid.as_u64(), props))
                    .collect()
            }
            Owner::EdgeType(edge_type) => {
                let eids: Vec<Eid> = ids.into_iter().map(Eid::new).collect();
                self.properties
                    .get_batch_edge_props_for_type(&eids, edge_type, Some(&ctx))
                    .await?
                    .into_iter()
                    .map(|(eid, props)| (eid.as_u64(), props))
                    .collect()
            }
        };
        Ok(rows
            .into_iter()
            .filter_map(|(id, props)| {
                key_over(&self.schema, owner, constraint, names, &props).map(|k| (k.bytes, id))
            })
            .collect())
    }

    /// The current properties of `vid`; empty for a vertex nothing knows.
    pub(crate) async fn current_vertex_props(&self, vid: Vid) -> Result<Properties> {
        Ok(self
            .properties
            .get_all_vertex_props_with_ctx(vid, Some(&self.context()))
            .await?
            .unwrap_or_default())
    }

    /// Builds the candidates of every edge type with a UNIQUE or
    /// relationship-key constraint.
    pub(crate) async fn prepare_edge_keys(&self) -> Result<()> {
        for constraint in self.schema.constraints.iter().filter(|c| c.enabled) {
            if let Some(owner @ Owner::EdgeType(_)) = Owner::of(&constraint.target)
                && let Some(names) = constraint.constraint_type.unique_properties()
            {
                self.candidates
                    .map_for(&self.storage, &self.schema, owner, names)
                    .await?;
            }
        }
        Ok(())
    }

    /// The first of `ext_ids` that a live vertex outside `exclude` holds, as
    /// `(position, holder)`. An `ext_id` is unique across all labels.
    ///
    /// # Errors
    ///
    /// Any failed read.
    pub async fn first_held_ext_id(
        &self,
        ext_ids: &[&str],
        exclude: &HashSet<u64>,
    ) -> Result<Option<(usize, Vid)>> {
        if ext_ids.is_empty() {
            return Ok(None);
        }
        let mut candidates: Vec<(usize, Vid)> = Vec::new();
        for layer in self.chain.newest_first() {
            let l0 = layer.read();
            for (i, ext_id) in ext_ids.iter().enumerate() {
                candidates.extend(l0.extid_index.holders(*ext_id).map(|vid| (i, vid)));
            }
        }
        let wanted: Vec<String> = ext_ids.iter().map(|s| (*s).to_string()).collect();
        let stored =
            MainVertexDataset::find_by_ext_ids_counted(self.storage.backend(), &wanted, None, None)
                .await?;
        for (i, ext_id) in ext_ids.iter().enumerate() {
            candidates.extend(stored.get(*ext_id).map(|vid| (i, *vid)));
        }
        candidates.sort_unstable();
        Ok(candidates.into_iter().find(|(i, vid)| {
            // The newest buffer that knows the vertex decides; storage's answer
            // stands when none does.
            !exclude.contains(&vid.as_u64())
                && self.chain.ext_id_verdict(*vid, ext_ids[*i]) != Some(false)
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(values: &[(&str, Value)]) -> Vec<u8> {
        let values: Vec<_> = values
            .iter()
            .map(|(n, v)| ((*n).to_string(), v.clone()))
            .collect();
        serialize_constraint_key("L", &values)
    }

    /// Every refusal of a row by a constraint of `owner`, with its kind.
    fn refusals(owner: Owner<'_>) -> Vec<(&'static str, String)> {
        let target = match owner {
            Owner::Label(name) => ConstraintTarget::Label(name.to_owned()),
            Owner::EdgeType(name) => ConstraintTarget::EdgeType(name.to_owned()),
        };
        let field = "field_p".to_owned();
        let present = |value: Value| Properties::from([(field.clone(), value)]);
        let one = |rule: ConstraintType, props: &Properties| {
            check_presence("name_of_it", &rule, owner, props)
                .unwrap_err()
                .to_string()
        };
        let check = || ConstraintType::Check {
            expression: "n.field_p >= 7".to_owned(),
        };
        let key = |constraint_type: ConstraintType| {
            let mut schema = Schema::default();
            schema
                .constraints
                .push(uni_common::core::schema::Constraint {
                    name: "name_of_it".to_owned(),
                    constraint_type,
                    target: target.clone(),
                    enabled: true,
                });
            let props = present(Value::Int(3));
            let keys = check_row(&schema, owner, &props, &|_| false).unwrap();
            duplicate_key(&schema, owner, &keys[0], "vertex 12345", "at row 4").to_string()
        };
        let properties = vec![field.clone()];
        let absent = Properties::new();
        vec![
            (
                "NODE KEY",
                one(
                    ConstraintType::NodeKey {
                        properties: properties.clone(),
                    },
                    &absent,
                ),
            ),
            (
                "EXISTS",
                one(
                    ConstraintType::Exists {
                        property: field.clone(),
                    },
                    &absent,
                ),
            ),
            ("CHECK", one(check(), &present(Value::Int(3)))),
            (
                "UNIQUE",
                key(ConstraintType::Unique {
                    properties: properties.clone(),
                }),
            ),
            ("NODE KEY", key(ConstraintType::NodeKey { properties })),
        ]
    }

    #[test]
    fn a_refusal_tells_of_a_constraint_only_what_the_caller_may_read() {
        use uni_common::core::names::{MayShow, sync_scope};
        for owner in [Owner::Label("Secret"), Owner::EdgeType("Secret")] {
            for (rule, error) in sync_scope(MayShow::all(), || refusals(owner)) {
                for part in [rule, "Secret", "name_of_it", "field_p"] {
                    assert!(error.contains(part), "{part}: {error}");
                }
            }
            let barred = MayShow::only(|_, name| name != "Secret");
            // Outside a scope nobody knows who asks.
            let refused = sync_scope(barred, || refusals(owner))
                .into_iter()
                .chain(refusals(owner));
            for (rule, error) in refused {
                assert!(error.contains(rule), "{rule}: {error}");
                assert!(error.contains("that is not shown"), "{error}");
                for part in ["Secret", "name_of_it", "field_p", "12345"] {
                    assert!(!error.contains(part), "{part}: {error}");
                }
            }
        }
        let other = MayShow::only(|kind, _| kind == NameKind::Label);
        sync_scope(other, || {
            assert!(Owner::Label("X").hidden().is_none());
            assert!(Owner::EdgeType("X").hidden().is_some());
        });
    }

    #[test]
    fn a_shape_ignores_values_and_order() {
        let a = key(&[("a", Value::Int(1)), ("b", Value::Int(2))]);
        let b = key(&[("b", Value::Int(2)), ("a", Value::Int(1))]);
        assert_eq!(a, b);
        let other = key(&[("a", Value::Int(9)), ("b", Value::Null)]);
        assert_eq!(constraint_key_shape(&a), constraint_key_shape(&other));
        assert_ne!(
            constraint_key_shape(&a),
            constraint_key_shape(&key(&[("a", Value::Int(1))]))
        );
    }

    #[test]
    fn neighbouring_members_do_not_run_together() {
        let text = |s: &str| Value::String(s.to_string());
        assert_ne!(
            key(&[("a", text("x:y")), ("b", text("z"))]),
            key(&[("a", text("x")), ("b", text("y:z"))])
        );
        assert_ne!(
            semantics::equality_key(&Value::List(vec![text("a|b")])),
            semantics::equality_key(&Value::List(vec![text("a"), text("b")]))
        );
    }

    #[test]
    fn a_two_dimensional_point_equals_itself() {
        let point = |x: f64, z: Value| {
            Value::Map(HashMap::from([
                ("type".to_string(), Value::String("Point".into())),
                ("crs".to_string(), Value::String("Cartesian".into())),
                ("x".to_string(), Value::Float(x)),
                ("y".to_string(), Value::Float(2.0)),
                ("z".to_string(), z),
            ]))
        };
        let flat = semantics::equality_key(&point(1.0, Value::Null));
        assert!(flat.is_some());
        assert_ne!(flat, semantics::equality_key(&point(3.0, Value::Null)));
        assert_ne!(
            flat,
            semantics::equality_key(&point(1.0, Value::Float(0.0)))
        );
        // A null in any other map still equals nothing.
        let map = Value::Map(HashMap::from([("z".to_string(), Value::Null)]));
        assert_eq!(semantics::equality_key(&map), None);
    }

    #[test]
    fn a_f32_member_is_compared_as_stored() {
        let stored = Value::Float(f64::from(0.1f32));
        assert_eq!(stored_form(&DataType::Float32, &Value::Float(0.1)), stored);
        assert_eq!(stored_form(&DataType::Float32, &stored), stored);
    }

    #[test]
    fn entries_are_found_across_the_merge_and_deduplicated() {
        let mut entries = Entries {
            built: true,
            ..Entries::default()
        };
        let n = MIN_DELTA as u64 + 10;
        for i in 0..n {
            entries.insert((i / 2, i));
        }
        assert!(entries.sorted.len() > MIN_DELTA, "the delta was merged");
        for i in 0..n {
            entries.insert((i / 2, i));
        }
        assert_eq!(entries.len() as u64, n);
        for hash in [0, 7, n / 2 - 1] {
            let mut ids: Vec<u64> = entries.ids(hash).collect();
            ids.sort_unstable();
            assert_eq!(ids, [2 * hash, 2 * hash + 1]);
        }
        assert_eq!(entries.ids(n).count(), 0);
    }
}
