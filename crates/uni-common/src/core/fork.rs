// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Type definitions for the fork feature.
//!
//! `Fork` = a named, durable, isolated branch of the graph. Each fork is
//! backed by one Lance branch per dataset (vertex, edge-delta, adjacency).
//! These types are persisted to `catalog/fork_registry.json` and
//! `catalog/fork_schemas/{fork_id}.json`. Their lifecycle is governed by
//! 2PC state machines.
//!
//! `SchemaDelta` is wired through Phase 1 with all instances empty —
//! the merge infrastructure exists so Phase 2's on-the-fly label
//! creation has a populated path to land into.

// Rust guideline compliant

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use ulid::Ulid;

use crate::core::schema::{DataType, EdgeTypeMeta, LabelMeta};

/// Stable identifier for a fork. Display format is base32 ULID.
///
/// Newtype around [`ulid::Ulid`]; preserves time-ordering across
/// processes and avoids the random-distribution drawbacks of UUIDv4.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Ord, PartialOrd, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ForkId(pub Ulid);

impl ForkId {
    /// Allocate a fresh ForkId using the system clock.
    #[must_use]
    pub fn new() -> Self {
        Self(Ulid::new())
    }

    /// Parse a ForkId from its canonical string form.
    ///
    /// # Errors
    ///
    /// Returns an error if `s` is not a valid 26-character base32 ULID.
    pub fn parse(s: &str) -> Result<Self, ulid::DecodeError> {
        Ulid::from_string(s).map(Self)
    }
}

impl Default for ForkId {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Display for ForkId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

/// Lifecycle status of a fork in the registry.
///
/// State machine: `Pending` → `Active` (create commit point); `Active` →
/// `Tombstoned` → removed (drop commit point). Recovery resumes any
/// non-`Active` state.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
#[non_exhaustive]
pub enum ForkStatus {
    /// Registry entry persisted; some Lance branches not yet created.
    Pending,
    /// All Lance branches present; fork is reachable via `session.fork`.
    Active,
    /// Drop initiated; recovery will finish removing branches.
    Tombstoned,
}

/// Whether a fork finds the files it inherited.
///
/// A fork reads the files of the tables it was made from where they lay when
/// it was made. Told apart by where that is now, compared with the directory
/// of the table in the open store.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ForkState {
    /// Every file is there.
    Sound,
    /// Every file is there, but the fork was made under another spelling of
    /// the store's path and nothing keeps its files from being cleaned up.
    AtRisk,
    /// Files are missing from the store.
    Damaged,
    /// The place does not exist: the store was moved or renamed.
    Moved,
    /// The place is another store: this one is a copy, whose fork reads the
    /// files of the original.
    Copied,
}

impl ForkState {
    /// The state as a word: `sound`, `at_risk`, `damaged`, `moved`, `copied`.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Sound => "sound",
            Self::AtRisk => "at_risk",
            Self::Damaged => "damaged",
            Self::Moved => "moved",
            Self::Copied => "copied",
        }
    }

    /// How bad the state is; the worst table decides that of a fork.
    ///
    /// A moved store can be moved back and a copied one still reads; files
    /// that are missing are lost.
    #[must_use]
    pub fn severity(self) -> u8 {
        match self {
            Self::Sound => 0,
            Self::AtRisk => 1,
            Self::Copied => 2,
            Self::Moved => 3,
            Self::Damaged => 4,
        }
    }
}

impl std::fmt::Display for ForkState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// What a check found for one table of a fork.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ForkTableCheck {
    /// The table's name in the store.
    pub table: String,
    /// Whether the fork finds its files.
    pub state: ForkState,
    /// Where the fork looks for the files that decided `state`; the table's
    /// own address if the fork inherits none.
    pub base: String,
    /// Whether the files it inherited are kept from being cleaned up.
    pub pinned: bool,
    /// Missing files with rows.
    pub missing_data: usize,
    /// Missing files that say which rows are deleted.
    pub missing_deletions: usize,
    /// Indexes without files where the fork looks for them, by name. They
    /// hold no rows of their own and can be built again.
    pub missing_indexes: Vec<String>,
    /// The address of one missing file or index.
    pub example: Option<String>,
}

impl ForkTableCheck {
    /// Missing files that rows depend on; an index has none.
    #[must_use]
    pub fn missing_files(&self) -> usize {
        self.missing_data + self.missing_deletions
    }

    /// Whether some read of the table must fail.
    #[must_use]
    pub fn is_unreadable(&self) -> bool {
        match self.state {
            ForkState::Sound | ForkState::AtRisk => false,
            ForkState::Damaged | ForkState::Moved => true,
            ForkState::Copied => self.missing_files() > 0 || !self.missing_indexes.is_empty(),
        }
    }
}

/// What a check found for a fork.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ForkCheck {
    /// The fork's name.
    pub name: String,
    /// The worst state of its tables.
    pub state: ForkState,
    /// Every table the fork has a branch of, by name.
    pub tables: Vec<ForkTableCheck>,
}

impl ForkCheck {
    /// The check of the fork `name` over `tables`.
    #[must_use]
    pub fn new(name: impl Into<String>, mut tables: Vec<ForkTableCheck>) -> Self {
        tables.sort_by(|a, b| a.table.cmp(&b.table));
        Self {
            name: name.into(),
            state: worst(&tables),
            tables,
        }
    }

    /// The error a read that failed over missing files stands for.
    ///
    /// `None` if no read of the fork needs to fail: then the failure has
    /// another cause.
    #[must_use]
    pub fn damage(&self) -> Option<crate::UniError> {
        let unreadable = || self.tables.iter().filter(|table| table.is_unreadable());
        unreadable().next()?;
        Some(crate::UniError::ForkDamaged {
            name: self.name.clone(),
            state: worst(unreadable()),
            tables: unreadable().map(|table| table.table.clone()).collect(),
            missing: unreadable().map(ForkTableCheck::missing_files).sum(),
        })
    }
}

/// The worst state among `tables`; sound if there are none.
fn worst<'a>(tables: impl IntoIterator<Item = &'a ForkTableCheck>) -> ForkState {
    tables
        .into_iter()
        .map(|table| table.state)
        .max_by_key(|state| state.severity())
        .unwrap_or(ForkState::Sound)
}

/// Metadata for a single fork.
///
/// One [`ForkInfo`] per fork in `catalog/fork_registry.json`. The
/// `datasets` map is filled in step 4 of the create 2PC and is
/// authoritative for which Lance branches the fork owns.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ForkInfo {
    /// Stable identifier; persists across rename if rename ever lands.
    pub id: ForkId,

    /// Human-readable name (unique per database).
    pub name: String,

    /// Parent fork in a nested-fork chain. `None` ⇒ parent is primary.
    /// Phase 1 always sets `None`.
    #[serde(default)]
    pub parent_fork_id: Option<ForkId>,

    /// Snapshot id of primary at the moment the fork was created.
    pub parent_snapshot_id: String,

    /// Wall-clock UTC at fork creation.
    pub created_at: DateTime<Utc>,

    /// Wall-clock TTL expiry. `None` ⇒ never expires. Phase 1 always
    /// `None`; the sweeper lands in Phase 4.
    #[serde(default)]
    pub ttl_expires_at: Option<DateTime<Utc>>,

    /// Schema version (`Schema::schema_version`) at fork creation.
    /// Captured day-one even though only Phase 7's schema-evolution
    /// spike consumes it; backfilling later is impossible.
    pub schema_version_at_creation: u32,

    /// Map of `dataset_name` → `branch_name` for every Lance dataset
    /// this fork owns. Branch names live under the dataset's `tree/`
    /// directory in Lance's on-disk layout.
    pub datasets: BTreeMap<String, String>,

    /// Parent's MVCC version high-water-mark at the fork point. The fork
    /// bootstraps its own version counter to this floor so a fork
    /// transaction's `_version <= pin` read still sees inherited
    /// (base_paths) rows, while fork writes get versions above it. Read on
    /// every fork-session build; persisted so it is stable across re-opens
    /// (it must be the *fork-point* version, never the live parent's).
    /// `0` for legacy forks created before this field existed.
    #[serde(default)]
    pub fork_point_version_hwm: u64,

    /// Parent's next vertex id at the fork point: the fork's own vertices
    /// get ids at or above it, so a vid below it on the fork was inherited
    /// from the parent. The diff pairs such vids with the parent's (and its
    /// ancestors') rows. `0` for forks created before this field existed,
    /// which turns that pairing off.
    #[serde(default)]
    pub fork_point_vid_hwm: u64,

    /// Parent's next edge id at the fork point; the edge counterpart of
    /// [`Self::fork_point_vid_hwm`].
    #[serde(default)]
    pub fork_point_eid_hwm: u64,

    /// Lifecycle state. See [`ForkStatus`].
    pub status: ForkStatus,
}

impl ForkInfo {
    /// Convenience: build a `Pending` info ready for create 2PC step 2.
    #[must_use]
    pub fn new_pending(
        id: ForkId,
        name: impl Into<String>,
        parent_snapshot_id: impl Into<String>,
        schema_version: u32,
    ) -> Self {
        Self {
            id,
            name: name.into(),
            parent_fork_id: None,
            parent_snapshot_id: parent_snapshot_id.into(),
            created_at: Utc::now(),
            ttl_expires_at: None,
            schema_version_at_creation: schema_version,
            datasets: BTreeMap::new(),
            fork_point_version_hwm: 0,
            fork_point_vid_hwm: 0,
            fork_point_eid_hwm: 0,
            status: ForkStatus::Pending,
        }
    }
}

/// Adds a property to an existing label or edge type via the fork
/// schema overlay. Phase 1 has no producer; Phase 2 fills this when
/// `tx.execute("CREATE (n:Person {phone: ...})")` introduces a
/// previously-unknown property on a fork.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PropertyAddition {
    /// Owning label or edge-type name.
    pub owner: String,
    /// Whether `owner` is a label or an edge type.
    pub owner_kind: PropertyOwnerKind,
    /// New property name.
    pub property: String,
    /// Declared type.
    pub data_type: DataType,
    /// Whether the new property may be null.
    pub nullable: bool,
}

/// Discriminator for [`PropertyAddition::owner_kind`].
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PropertyOwnerKind {
    /// Property attaches to a vertex label.
    Label,
    /// Property attaches to an edge type.
    EdgeType,
}

/// Schema additions on top of primary, owned by a single fork.
///
/// Only *additions* — renames, drops, and type changes are spec
/// non-goals (§14). Always read together with primary's schema:
/// `merged = primary ⊕ delta`. The merge implementation lives in
/// [`crate::core::schema::SchemaManager::with_overlay`].
///
/// # Invariant: fork-origin ids are fork-local (L7)
///
/// A label/edge-type id minted in this delta can collide with a primary id
/// allocated after the fork point (both use `max(existing)+1` over their own
/// view). Promote and storage resolve by NAME, never by a fork-origin numeric
/// id, but the fork's merged view resolves ids too (`label_name_by_id`,
/// adjacency keyed by edge type id), so a collision restored verbatim made a
/// reopened fork's reads ambiguous. `with_overlay` therefore re-assigns a
/// colliding overlay id on every open; these ids are never trusted across the
/// fork↔primary boundary, nor across opens.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct SchemaDelta {
    /// Vertex labels new to this fork's schema.
    #[serde(default)]
    pub added_labels: Vec<(String, LabelMeta)>,

    /// Edge types new to this fork's schema.
    #[serde(default)]
    pub added_edge_types: Vec<(String, EdgeTypeMeta)>,

    /// Properties added to existing labels or edge types.
    #[serde(default)]
    pub added_properties: Vec<PropertyAddition>,

    /// Names of schemaless (undeclared) edge types the fork's writes interned.
    ///
    /// A schemaless edge type gets its numeric id from the in-memory
    /// `SchemalessEdgeTypeRegistry`; a fork's registry lives only in its
    /// merged schema, which is never saved to primary's catalog. Without this
    /// list a reopened fork rebuilds its registry from primary alone, so its
    /// flushed edges of a fork-only type are invisible to an untyped match.
    /// Only the NAME is recorded: ids are reassigned on reopen, because
    /// primary may have handed the fork's old id to a different name since.
    #[serde(default)]
    pub added_schemaless_edge_types: Vec<String>,
}

impl SchemaDelta {
    /// Convenience: empty delta (the only valid Phase 1 value).
    #[must_use]
    pub fn empty() -> Self {
        Self::default()
    }

    /// `true` if the delta contributes nothing on top of primary.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.added_labels.is_empty()
            && self.added_edge_types.is_empty()
            && self.added_properties.is_empty()
            && self.added_schemaless_edge_types.is_empty()
    }

    /// Compose `self` atop `base`: returns `base ⊕ self`.
    ///
    /// Phase 3 (nested forks): the effective schema for a child fork is
    /// `primary ⊕ parent_overlay ⊕ child_overlay`. This helper folds the
    /// chain bottom-up so the final result can be merged into primary
    /// in a single [`crate::core::schema::SchemaManager::with_overlay`]
    /// call.
    ///
    /// Collision policy: `self` wins. A child fork that re-declares the
    /// same label or edge type as its parent overrides the parent's
    /// entry. Property additions are deduplicated by `(owner, property)`,
    /// with `self`'s entry winning.
    #[must_use]
    pub fn merge_atop(&self, base: &SchemaDelta) -> SchemaDelta {
        use std::collections::BTreeMap;

        // Labels: base first, then self overrides.
        let mut labels: BTreeMap<String, LabelMeta> = BTreeMap::new();
        for (name, meta) in &base.added_labels {
            labels.insert(name.clone(), meta.clone());
        }
        for (name, meta) in &self.added_labels {
            labels.insert(name.clone(), meta.clone());
        }

        let mut edge_types: BTreeMap<String, EdgeTypeMeta> = BTreeMap::new();
        for (name, meta) in &base.added_edge_types {
            edge_types.insert(name.clone(), meta.clone());
        }
        for (name, meta) in &self.added_edge_types {
            edge_types.insert(name.clone(), meta.clone());
        }

        let mut properties: BTreeMap<(String, String), PropertyAddition> = BTreeMap::new();
        for add in &base.added_properties {
            properties.insert((add.owner.clone(), add.property.clone()), add.clone());
        }
        for add in &self.added_properties {
            properties.insert((add.owner.clone(), add.property.clone()), add.clone());
        }

        // Schemaless edge-type names: a set union, base order first.
        let mut schemaless = base.added_schemaless_edge_types.clone();
        for name in &self.added_schemaless_edge_types {
            if !schemaless.contains(name) {
                schemaless.push(name.clone());
            }
        }

        SchemaDelta {
            added_labels: labels.into_iter().collect(),
            added_edge_types: edge_types.into_iter().collect(),
            added_properties: properties.into_values().collect(),
            added_schemaless_edge_types: schemaless,
        }
    }
}

/// Top-level on-disk shape of `catalog/fork_registry.json`.
///
/// Concurrent updates are serialized at the registry-handle layer in
/// `uni-store`; this struct is just the wire format.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ForkRegistryFile {
    /// Fork name → metadata.
    #[serde(default)]
    pub forks: BTreeMap<String, ForkInfo>,
    /// Whether every branch of a fork has its pin, which version cleanup needs.
    ///
    /// Forks made by releases before 7.0.0 have none until a writable open made
    /// them. Those releases do not know this field and drop it whenever they
    /// write the registry, so the next open looks again after they made or
    /// dropped a fork.
    #[serde(default)]
    pub fork_points_pinned: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fork_id_roundtrip() {
        let id = ForkId::new();
        let s = id.to_string();
        let parsed = ForkId::parse(&s).unwrap();
        assert_eq!(id, parsed);
    }

    #[test]
    fn fork_info_serde_roundtrip() {
        let info = ForkInfo::new_pending(ForkId::new(), "scenario_1", "snap-abc", 17);
        let json = serde_json::to_string(&info).unwrap();
        let parsed: ForkInfo = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed.id, info.id);
        assert_eq!(parsed.name, "scenario_1");
        assert_eq!(parsed.parent_snapshot_id, "snap-abc");
        assert_eq!(parsed.schema_version_at_creation, 17);
        assert_eq!(parsed.status, ForkStatus::Pending);
        assert!(parsed.datasets.is_empty());
        assert!(parsed.parent_fork_id.is_none());
        assert!(parsed.ttl_expires_at.is_none());
    }

    #[test]
    fn registry_file_default_empty() {
        let file = ForkRegistryFile::default();
        let json = serde_json::to_string(&file).unwrap();
        let parsed: ForkRegistryFile = serde_json::from_str(&json).unwrap();
        assert!(parsed.forks.is_empty());
    }

    #[test]
    fn schema_delta_default_is_empty() {
        let d = SchemaDelta::default();
        assert!(d.is_empty());
    }

    fn label_meta(id: u16) -> LabelMeta {
        use crate::core::schema::SchemaElementState;
        LabelMeta {
            id,
            created_at: chrono::Utc::now(),
            state: SchemaElementState::Active,
            description: None,
        }
    }

    fn edge_type_meta(id: u32) -> EdgeTypeMeta {
        use crate::core::schema::SchemaElementState;
        EdgeTypeMeta {
            id,
            src_labels: vec!["A".into()],
            dst_labels: vec!["A".into()],
            state: SchemaElementState::Active,
            description: None,
            endpoint_conformance: Default::default(),
        }
    }

    #[test]
    fn merge_atop_unions_disjoint_labels_and_edge_types() {
        let base = SchemaDelta {
            added_labels: vec![("A".into(), label_meta(1))],
            added_edge_types: vec![("E1".into(), edge_type_meta(10))],
            ..Default::default()
        };
        let top = SchemaDelta {
            added_labels: vec![("B".into(), label_meta(2))],
            added_edge_types: vec![("E2".into(), edge_type_meta(20))],
            ..Default::default()
        };
        let merged = top.merge_atop(&base);
        let label_names: Vec<&str> = merged
            .added_labels
            .iter()
            .map(|(n, _)| n.as_str())
            .collect();
        assert!(label_names.contains(&"A") && label_names.contains(&"B"));
        let edge_names: Vec<&str> = merged
            .added_edge_types
            .iter()
            .map(|(n, _)| n.as_str())
            .collect();
        assert!(edge_names.contains(&"E1") && edge_names.contains(&"E2"));
    }

    #[test]
    fn merge_atop_self_wins_on_collision() {
        let base = SchemaDelta {
            added_labels: vec![("A".into(), label_meta(100))],
            ..Default::default()
        };
        let top = SchemaDelta {
            added_labels: vec![("A".into(), label_meta(200))],
            ..Default::default()
        };
        let merged = top.merge_atop(&base);
        assert_eq!(merged.added_labels.len(), 1);
        assert_eq!(merged.added_labels[0].1.id, 200, "self must win");
    }

    #[test]
    fn merge_atop_empty_base_is_self() {
        let top = SchemaDelta {
            added_labels: vec![("A".into(), label_meta(1))],
            ..Default::default()
        };
        let merged = top.merge_atop(&SchemaDelta::empty());
        assert_eq!(merged.added_labels.len(), 1);
        assert_eq!(merged.added_labels[0].0, "A");
    }

    #[test]
    fn merge_atop_empty_self_is_base() {
        let base = SchemaDelta {
            added_labels: vec![("A".into(), label_meta(1))],
            ..Default::default()
        };
        let merged = SchemaDelta::empty().merge_atop(&base);
        assert_eq!(merged.added_labels.len(), 1);
        assert_eq!(merged.added_labels[0].0, "A");
    }

    #[test]
    fn schemaless_edge_types_count_toward_is_empty_and_union_on_merge() {
        let base = SchemaDelta {
            added_schemaless_edge_types: vec!["A".into(), "B".into()],
            ..Default::default()
        };
        assert!(!base.is_empty());
        let top = SchemaDelta {
            added_schemaless_edge_types: vec!["B".into(), "C".into()],
            ..Default::default()
        };
        let merged = top.merge_atop(&base);
        assert_eq!(merged.added_schemaless_edge_types, vec!["A", "B", "C"]);
    }

    /// An overlay persisted before the field existed still loads.
    #[test]
    fn schema_delta_without_schemaless_field_deserializes() {
        let json = r#"{"added_labels":[],"added_edge_types":[],"added_properties":[]}"#;
        let d: SchemaDelta = serde_json::from_str(json).unwrap();
        assert!(d.added_schemaless_edge_types.is_empty());
    }

    #[test]
    fn merge_atop_dedupes_properties_by_owner_and_name() {
        let base_add = PropertyAddition {
            owner: "Person".into(),
            owner_kind: PropertyOwnerKind::Label,
            property: "age".into(),
            data_type: DataType::Int64,
            nullable: true,
        };
        let top_add = PropertyAddition {
            owner: "Person".into(),
            owner_kind: PropertyOwnerKind::Label,
            property: "age".into(),
            data_type: DataType::String, // self wins; type differs.
            nullable: false,
        };
        let base = SchemaDelta {
            added_properties: vec![base_add],
            ..Default::default()
        };
        let top = SchemaDelta {
            added_properties: vec![top_add],
            ..Default::default()
        };
        let merged = top.merge_atop(&base);
        assert_eq!(merged.added_properties.len(), 1);
        assert!(matches!(
            merged.added_properties[0].data_type,
            DataType::String
        ));
        assert!(!merged.added_properties[0].nullable);
    }

    fn table(name: &str, state: ForkState, missing_data: usize) -> ForkTableCheck {
        ForkTableCheck {
            table: name.to_string(),
            state,
            base: "/db/t.lance".to_string(),
            pinned: true,
            missing_data,
            missing_deletions: 0,
            missing_indexes: Vec::new(),
            example: None,
        }
    }

    #[test]
    fn the_worst_table_decides_the_state_of_a_fork() {
        use ForkState::{AtRisk, Copied, Damaged, Moved, Sound};

        assert_eq!(ForkCheck::new("f", Vec::new()).state, Sound);
        let check = ForkCheck::new(
            "f",
            vec![
                table("c", Copied, 0),
                table("d", Damaged, 2),
                table("a", AtRisk, 0),
                table("b", Moved, 3),
                table("e", Sound, 0),
            ],
        );
        assert_eq!(check.state, Damaged);
        let names: Vec<&str> = check.tables.iter().map(|t| t.table.as_str()).collect();
        assert_eq!(names, ["a", "b", "c", "d", "e"]);
        // Only the tables a read fails on are named; the copy still reads.
        match check.damage() {
            Some(crate::UniError::ForkDamaged {
                name,
                state,
                tables,
                missing,
            }) => {
                assert_eq!((name.as_str(), state, missing), ("f", Damaged, 5));
                assert_eq!(tables, ["b", "d"]);
            }
            other => panic!("expected ForkDamaged, got {other:?}"),
        }
    }

    #[test]
    fn a_fork_that_reads_is_not_damaged() {
        for state in [ForkState::Sound, ForkState::AtRisk, ForkState::Copied] {
            let check = ForkCheck::new("f", vec![table("t", state, 0)]);
            assert!(check.damage().is_none(), "{state}");
        }
        // A copy whose original lost files does not.
        let check = ForkCheck::new("f", vec![table("t", ForkState::Copied, 1)]);
        assert!(matches!(
            check.damage(),
            Some(crate::UniError::ForkDamaged {
                state: ForkState::Copied,
                missing: 1,
                ..
            })
        ));
    }
}
