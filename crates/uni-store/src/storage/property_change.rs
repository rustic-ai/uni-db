// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Renaming and dropping a declared property, in the rows as in the catalog.
//!
//! A property's values are stored under its name in several places, and each
//! must agree with the catalog, or a reader finds the wrong value, an old one,
//! or no column at all:
//!
//! - the typed column of the label's table and of both delta tables of the
//!   edge type: renamed or dropped without rewriting a row
//!   ([`StorageBackend::change_column`]);
//! - `props_json` in the main vertex or edge table, which holds every property
//!   of every row: rewritten in place;
//! - `overflow_json` of the tables of *other* labels, for a node with several:
//!   a property only one of them declares is overflow in the others' tables;
//! - buffers in memory, of which only the running transaction's is left once
//!   everything committed is flushed ([`crate::Writer::change_property`]).
//!
//! A label and an edge type of one name share one set of declared properties
//! (`Schema::properties` is keyed by the name), so a change covers the rows of
//! both, whichever the statement names. Relationships are covered even when
//! only the label is declared, for their tables have the columns of that set.
//! Nodes are not when only the edge type is: they have no table, and their
//! properties are undeclared.
//!
//! Every stored version of a row is rewritten, not only the newest, since a
//! transaction that began before the change, and a time-travel read, look at
//! older ones. A row keeps its id, its `_version` and its timestamps. An older
//! version of a node that then had another label which declares the property, or
//! the new name, stays as it is: the value is that label's as well. (A newest
//! version like that is in the way of the change.)
//!
//! # Crashes
//!
//! The table commits are one read-cut unit, named by the manifest that
//! publishes them, and the catalog is saved after it. A [`PropertyChangeIntent`]
//! is stored first. [`recover_interrupted_change`] compares it with the latest
//! manifest at the next open: published, it finishes the catalog; not
//! published, the open rolls the tables back, and the change never was.

// Rust guideline compliant

use std::collections::{BTreeMap, HashMap};

use anyhow::{Result, anyhow};
use arrow_array::builder::LargeBinaryBuilder;
use arrow_array::{Array, BooleanArray, LargeBinaryArray, ListArray, RecordBatch, UInt64Array};
use futures::TryStreamExt;
use serde::{Deserialize, Serialize};
use uni_common::core::names::{NameKind, may_show};
use uni_common::core::schema::{Schema, SchemaDraft, dry_run_draft};
use uni_common::core::snapshot::SnapshotManifest;
use uni_common::{Properties, UniError, Value, cypher_value_codec};

use crate::backend::StorageBackend;
use crate::backend::table_names;
use crate::backend::types::{FilterExpr, Scalar, ScanRequest};
use crate::storage::main_vertex::{MainVertexDataset, list_array_to_labels};
use crate::storage::manager::{StorageManager, merge_insert_batch_with_lance_conflict_retry};

/// Encoded properties held in memory before they are written.
const REWRITE_BYTES: usize = 32 << 20;

/// The rename or drop of one declared property.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PropertyChange {
    /// The name of the label, the edge type, or both, that declare the
    /// property.
    pub entity: String,
    /// The property's name before the change.
    pub property: String,
    /// Its name afterwards; `None` when it is dropped.
    pub renamed_to: Option<String>,
    /// Whether a live row that has a value for the property is in the way.
    ///
    /// Set for what a dropped label or edge type left behind, which nobody asked
    /// to take from the rows written under the name since. Not stored: once the
    /// change has begun, there is no such row.
    #[serde(skip)]
    pub only_unused: bool,
}

/// A [`PropertyChange`] that has started and not finished, stored before any
/// table changes.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PropertyChangeIntent {
    /// The change.
    pub change: PropertyChange,
    /// The manifest that publishes the changed tables. The change has happened
    /// once `latest` names it.
    pub manifest_id: String,
}

impl PropertyChange {
    /// `"rename"` or `"drop"`.
    #[must_use]
    pub fn verb(&self) -> &'static str {
        if self.renamed_to.is_some() {
            "rename"
        } else {
            "drop"
        }
    }

    /// The refusal of this change because of `blockers`.
    #[must_use]
    pub fn blocked(&self, blockers: Vec<String>) -> UniError {
        UniError::PropertyChangeBlocked {
            entity: self.entity.clone(),
            property: self.property.clone(),
            change: self.verb(),
            blockers,
        }
    }

    /// Records the change in a catalog draft.
    ///
    /// # Errors
    ///
    /// The property is not declared, or the new name is taken or not one a
    /// property can have.
    pub fn record(&self, draft: &mut SchemaDraft<'_>) -> Result<()> {
        match &self.renamed_to {
            Some(new) => draft.rename_property(&self.entity, &self.property, new),
            None => draft.drop_property(&self.entity, &self.property),
        }
    }

    /// Whether `schema` has the change already.
    fn is_recorded(&self, schema: &Schema) -> bool {
        let declared = schema.properties.get(&self.entity);
        let holds = |name: &str| declared.is_some_and(|props| props.contains_key(name));
        !holds(&self.property) && self.renamed_to.as_deref().is_none_or(holds)
    }

    /// Whether a row with `props` has a value under the new name already.
    fn finds_new_name(&self, props: &Properties) -> bool {
        let new = self.renamed_to.as_ref().and_then(|new| props.get(new));
        new.is_some_and(|value| !value.is_null())
    }

    /// Whether a row with `props` has a value this change must not take.
    fn finds_value(&self, props: &Properties) -> bool {
        self.only_unused && props.get(&self.property).is_some_and(|v| !v.is_null())
    }

    /// Makes the change in the properties of one row; tells whether it had
    /// anything to change.
    ///
    /// A null under the new name is a removal of a value that cannot be there,
    /// and would hide the renamed one from a reader.
    pub fn apply(&self, props: &mut Properties) -> bool {
        let value = props.remove(&self.property);
        let Some(new) = &self.renamed_to else {
            return value.is_some();
        };
        match value {
            Some(value) => {
                props.insert(new.clone(), value);
                true
            }
            None if props.get(new).is_some_and(Value::is_null) => props.remove(new).is_some(),
            None => false,
        }
    }

    /// Those of a node's `labels`, besides the changed one, that declare the
    /// property or its new name, too.
    pub(crate) fn sharers<'l>(
        &self,
        schema: &Schema,
        labels: &'l [String],
    ) -> impl Iterator<Item = &'l String> {
        labels.iter().filter(move |label| {
            let declared = schema.properties.get(*label);
            let declares = |name: &String| declared.is_some_and(|props| props.contains_key(name));
            **label != self.entity
                && (declares(&self.property) || self.renamed_to.as_ref().is_some_and(declares))
        })
    }

    /// Whether the change covers nodes: whether `schema` declares a label of
    /// this name. Relationships are always covered.
    #[must_use]
    pub fn covers_nodes(&self, schema: &Schema) -> bool {
        schema.resolve_label(&self.entity).is_some()
    }

    /// The stored tables with a typed column for the property.
    async fn own_tables(&self, storage: &StorageManager) -> Result<Vec<String>> {
        let mut stored = Vec::new();
        for table in storage.property_tables_for(&self.entity) {
            if storage.head_backend().table_exists(&table).await? {
                stored.push(table);
            }
        }
        Ok(stored)
    }
}

/// `n` rows, called `noun` one by one.
fn counted(n: usize, noun: &str) -> String {
    format!("{n} {noun}{}", if n == 1 { "" } else { "s" })
}

/// `schema` once it holds `change`.
///
/// # Errors
///
/// As [`PropertyChange::record`].
pub fn changed(schema: &Schema, change: &PropertyChange) -> Result<Schema> {
    dry_run_draft(schema, |draft| change.record(draft))
}

/// What in the catalog `schema` is in the way of `change`.
///
/// # Errors
///
/// As [`PropertyChange::record`].
pub fn blockers_in_catalog(schema: &Schema, change: &PropertyChange) -> Result<Vec<String>> {
    changed(schema, change)?;
    Ok(schema.users_of_property(&change.entity, &change.property))
}

/// Counts rows that are in the way of a change.
///
/// Fed with the live rows of the entity, wherever they are.
#[derive(Debug, Default)]
pub struct RowsInTheWay {
    /// Nodes that have a value under the new name already.
    nodes: usize,
    /// Relationships that do.
    relationships: usize,
    /// Nodes with a value that must stay.
    valued_nodes: usize,
    /// Relationships with one.
    valued_relationships: usize,
    /// Nodes by a second label of theirs that declares the property, too.
    shared: BTreeMap<String, usize>,
    /// Stored nodes of which a transaction changed the labels.
    relabeled: usize,
}

impl RowsInTheWay {
    /// Looks at one live relationship.
    pub fn look_at_relationship(&mut self, change: &PropertyChange, props: &Properties) {
        self.relationships += usize::from(change.finds_new_name(props));
        self.valued_relationships += usize::from(change.finds_value(props));
    }

    /// Counts one node that gained or lost a label in the transaction that
    /// makes the change.
    pub(crate) fn look_at_relabeled(&mut self) {
        self.relabeled += 1;
    }

    /// Looks at one live node.
    pub fn look_at_node(
        &mut self,
        schema: &Schema,
        change: &PropertyChange,
        labels: &[String],
        props: &Properties,
    ) {
        self.nodes += usize::from(change.finds_new_name(props));
        self.valued_nodes += usize::from(change.finds_value(props));
        for label in change.sharers(schema, labels) {
            *self.shared.entry(label.clone()).or_default() += 1;
        }
    }

    /// What was found, in words for a message.
    #[must_use]
    pub fn into_blockers(self, change: &PropertyChange) -> Vec<String> {
        let mut blockers = Vec::new();
        if self.relabeled > 0 {
            blockers.push(format!(
                "{} that gained or lost a label; commit that first",
                counted(self.relabeled, "node")
            ));
        }
        let named = [(self.nodes, "node"), (self.relationships, "relationship")];
        for (n, noun) in named {
            if let (Some(new), 1..) = (&change.renamed_to, n) {
                blockers.push(format!(
                    "{} with a value for '{new}' already; remove it there first",
                    counted(n, noun)
                ));
            }
        }
        let valued = [
            (self.valued_nodes, "node"),
            (self.valued_relationships, "relationship"),
        ];
        for (n, noun) in valued {
            if n > 0 {
                blockers.push(format!(
                    "{} written since '{}' was dropped, with a value for it; remove that value \
                     first, or declare the property again with the type it had",
                    counted(n, noun),
                    change.entity
                ));
            }
        }
        for (label, n) in self.shared {
            let nodes = counted(n, "node");
            let which = if may_show(NameKind::Label, &label) {
                format!("label '{label}'")
            } else {
                "another label".to_string()
            };
            blockers.push(format!(
                "{which}, which declares a property of that name too, on {nodes}"
            ));
        }
        blockers
    }
}

/// What in storage is in the way of `change`.
///
/// Reads the newest version of every row of the entity, so the caller must
/// have flushed what is committed and keep writers out.
///
/// # Errors
///
/// A table cannot be read, or a stored row is corrupt.
pub async fn blockers_in_storage(
    storage: &StorageManager,
    change: &PropertyChange,
) -> Result<Vec<String>> {
    let backend = storage.head_backend();
    let mut blockers = Vec::new();
    // A rename by a 6.x release changed the catalog only. The property's
    // column still has its first name, and renaming the property back to that
    // name is what repairs the store: the rows have it there already. That is
    // so for the nodes, the relationships or both.
    let of_nodes = table_names::vertex_table_name(&change.entity);
    let (mut nodes_repaired, mut relationships_repaired) = (false, false);
    for table in change.own_tables(storage).await? {
        let Some(stored) = backend.get_table_schema(&table).await? else {
            continue;
        };
        if let Some(new) = &change.renamed_to
            && stored.field_with_name(&change.property).is_err()
        {
            if stored.field_with_name(new).is_ok() {
                if table == of_nodes {
                    nodes_repaired = true;
                } else {
                    relationships_repaired = true;
                }
            } else {
                blockers.push(format!(
                    "table '{table}', which has no column '{}': an earlier release renamed the \
                     property without its rows; rename it back to its earlier name first",
                    change.property
                ));
            }
        }
    }
    if !blockers.is_empty() {
        return Ok(blockers);
    }

    let schema = storage.schema_manager().schema();
    let mut found = RowsInTheWay::default();
    if change.covers_nodes(&schema) && !nodes_repaired {
        let latest = MainVertexDataset::find_label_latest_rows(
            backend,
            &change.entity,
            crate::storage::bulk_gate::RowVisibility::at_most(None),
            None,
        )
        .await?;
        for row in latest.values().filter(|r| r.is_live_with(&change.entity)) {
            found.look_at_node(&schema, change, &row.labels, &row.props);
        }
    }
    if !relationships_repaired {
        for props in live_edges(backend, &change.entity).await?.values() {
            found.look_at_relationship(change, props);
        }
    }
    Ok(found.into_blockers(change))
}

/// The properties of every live relationship of `edge_type`.
async fn live_edges(
    backend: &dyn StorageBackend,
    edge_type: &str,
) -> Result<HashMap<u64, Properties>> {
    let table = table_names::main_edge_table_name();
    if !backend.table_exists(table).await? {
        return Ok(HashMap::new());
    }
    let columns = ["_eid", "_version", "_deleted", "props_json"];
    let request = ScanRequest::all(table)
        .with_filter(FilterExpr::equals(
            "type",
            Scalar::Str(edge_type.to_string()),
        ))
        .with_columns(columns.map(str::to_string).to_vec());
    let mut stream = backend.scan_stream(request).await?;
    let mut newest: HashMap<u64, (u64, Option<Properties>)> = HashMap::new();
    while let Some(batch) = stream.try_next().await? {
        let eids = column::<UInt64Array>(&batch, table, "_eid")?;
        let versions = column::<UInt64Array>(&batch, table, "_version")?;
        let deleted = column::<BooleanArray>(&batch, table, "_deleted")?;
        let blobs = column::<LargeBinaryArray>(&batch, table, "props_json")?;
        for row in 0..batch.num_rows() {
            let (eid, version) = (eids.value(row), versions.value(row));
            if newest.get(&eid).is_some_and(|(seen, _)| version < *seen) {
                continue;
            }
            let live = !(deleted.is_valid(row) && deleted.value(row));
            let props = live
                .then(|| decoded(blobs, row, table))
                .transpose()?
                .map(Option::unwrap_or_default);
            newest.insert(eid, (version, props));
        }
    }
    Ok(newest
        .into_iter()
        .filter_map(|(eid, (_, props))| Some((eid, props?)))
        .collect())
}

/// Makes `change` in every table.
///
/// The caller runs it in the read-cut unit of the manifest that publishes it,
/// after [`blockers_in_storage`] found nothing, and keeps writers, compaction
/// and index builds out. Repeatable: what is changed already stays as it is.
///
/// # Errors
///
/// A table cannot be read or written, or a stored row is corrupt.
pub async fn change_tables(storage: &StorageManager, change: &PropertyChange) -> Result<usize> {
    let backend = storage.head_backend();
    let schema = storage.schema_manager().schema();
    let own_tables = change.own_tables(storage).await?;
    for table in &own_tables {
        let new = change.renamed_to.as_deref();
        backend.change_column(table, &change.property, new).await?;
        // Test-only seam (no-op without the `failpoints` feature): some tables
        // are changed and others not, and nothing is published.
        fail::fail_point!("property-change::after-table");
    }
    let entity = || Scalar::Str(change.entity.clone());
    let of_relationships = Blobs {
        table: table_names::main_edge_table_name(),
        id: "_eid",
        blob: "props_json",
        labels: None,
        filter: Some(FilterExpr::equals("type", entity())),
    };
    let of_nodes = Blobs {
        table: table_names::main_vertex_table_name(),
        id: "_vid",
        blob: "props_json",
        labels: Some("labels"),
        filter: Some(FilterExpr::array_contains("labels", entity())),
    };
    // A value that another label declares as well is not this label's to change.
    let apply = |labels: &[String], props: &mut Properties| {
        change.sharers(&schema, labels).next().is_none() && change.apply(props)
    };
    let nodes = change.covers_nodes(&schema).then_some(of_nodes);
    let mut rewritten = 0;
    for blobs in nodes.into_iter().chain([of_relationships]) {
        rewritten += blobs.rewrite(backend, apply).await?;
    }

    // The entity's own overflow may hold a leftover of the declared name. The
    // column was read in its place, and would not be any more.
    let label_table = table_names::vertex_table_name(&change.entity);
    for table in &own_tables {
        let blobs = Blobs {
            table,
            id: if *table == label_table { "_vid" } else { "eid" },
            blob: "overflow_json",
            labels: None,
            filter: None,
        };
        blobs
            .rewrite(backend, |_, props| props.remove(&change.property).is_some())
            .await?;
    }
    if change.covers_nodes(&schema) {
        for label in schema.labels.keys().filter(|l| **l != change.entity) {
            let blobs = Blobs {
                table: &table_names::vertex_table_name(label),
                id: "_vid",
                blob: "overflow_json",
                labels: Some("_labels"),
                filter: Some(FilterExpr::array_contains("_labels", entity())),
            };
            blobs.rewrite(backend, apply).await?;
        }
    }
    Ok(rewritten)
}

/// The encoded property maps in one column of a table.
struct Blobs<'a> {
    table: &'a str,
    /// The column that, with `_version`, tells a row.
    id: &'a str,
    blob: &'a str,
    /// The column with the labels of a node.
    labels: Option<&'a str>,
    /// Which rows to look at; `None` for all.
    filter: Option<FilterExpr>,
}

impl Blobs<'_> {
    /// Lets `change` edit the map of every row, given its labels if it has any,
    /// and writes back those it says it changed; returns how many. A table that
    /// does not exist has none.
    async fn rewrite(
        &self,
        backend: &dyn StorageBackend,
        change: impl Fn(&[String], &mut Properties) -> bool,
    ) -> Result<usize> {
        if !backend.table_exists(self.table).await? {
            return Ok(0);
        }
        let columns = [self.id, "_version", self.blob].into_iter();
        let columns = columns.chain(self.labels).map(str::to_string).collect();
        let mut request = ScanRequest::all(self.table).with_columns(columns);
        if let Some(filter) = &self.filter {
            request = request.with_filter(filter.clone());
        }
        // Reads the version it was opened at, whatever is written meanwhile.
        let mut stream = backend.scan_stream(request).await?;
        let mut changed: BTreeMap<(u64, u64), Vec<u8>> = BTreeMap::new();
        let (mut held, mut written) = (0, 0);
        while let Some(batch) = stream.try_next().await? {
            let ids = column::<UInt64Array>(&batch, self.table, self.id)?;
            let versions = column::<UInt64Array>(&batch, self.table, "_version")?;
            let blobs = column::<LargeBinaryArray>(&batch, self.table, self.blob)?;
            let of_nodes = self.labels.map(|name| column(&batch, self.table, name));
            let of_nodes: Option<&ListArray> = of_nodes.transpose()?;
            for row in 0..batch.num_rows() {
                let Some(mut props) = decoded(blobs, row, self.table)? else {
                    continue;
                };
                let labels = match of_nodes {
                    Some(lists) => list_array_to_labels(lists, row).ok_or_else(|| {
                        anyhow!("table '{}' holds labels that are no text", self.table)
                    })?,
                    None => Vec::new(),
                };
                if !change(&labels, &mut props) {
                    continue;
                }
                let blob = cypher_value_codec::encode(&Value::Map(props));
                held += blob.len();
                let key = (ids.value(row), versions.value(row));
                if changed.insert(key, blob.clone()).is_some_and(|b| b != blob) {
                    // The write below could not tell the two rows apart.
                    anyhow::bail!(
                        "table '{}' holds two different rows of {} {} at version {}",
                        self.table,
                        self.id,
                        key.0,
                        key.1
                    );
                }
            }
            if held >= REWRITE_BYTES {
                written += self.write(backend, std::mem::take(&mut changed)).await?;
                held = 0;
            }
        }
        written += self.write(backend, changed).await?;
        Ok(written)
    }

    async fn write(
        &self,
        backend: &dyn StorageBackend,
        changed: BTreeMap<(u64, u64), Vec<u8>>,
    ) -> Result<usize> {
        use arrow_schema::{DataType, Field};

        if changed.is_empty() {
            return Ok(0);
        }
        let rows = changed.len();
        let (keys, blobs): (Vec<_>, Vec<_>) = changed.into_iter().unzip();
        let (ids, versions): (Vec<u64>, Vec<u64>) = keys.into_iter().unzip();
        let mut column = LargeBinaryBuilder::new();
        for blob in blobs {
            column.append_value(blob);
        }
        let schema = arrow_schema::Schema::new(vec![
            Field::new(self.id, DataType::UInt64, false),
            Field::new("_version", DataType::UInt64, false),
            Field::new(self.blob, DataType::LargeBinary, true),
        ]);
        let batch = RecordBatch::try_new(
            std::sync::Arc::new(schema),
            vec![
                std::sync::Arc::new(UInt64Array::from(ids)),
                std::sync::Arc::new(UInt64Array::from(versions)),
                std::sync::Arc::new(column.finish()),
            ],
        )?;
        let on = [self.id, "_version"];
        merge_insert_batch_with_lance_conflict_retry(backend, self.table, batch, &on).await?;
        Ok(rows)
    }
}

/// Column `name` of `batch`, read from `table`, as a `T`.
fn column<'b, T: 'static>(batch: &'b RecordBatch, table: &str, name: &str) -> Result<&'b T> {
    batch
        .column_by_name(name)
        .and_then(|c| c.as_any().downcast_ref::<T>())
        .ok_or_else(|| anyhow!("table '{table}' has no column '{name}' of the expected type"))
}

/// The property map in `row` of `blobs`; `None` for a null.
fn decoded(blobs: &LargeBinaryArray, row: usize, table: &str) -> Result<Option<Properties>> {
    if blobs.is_null(row) || blobs.value(row).is_empty() {
        return Ok(None);
    }
    match cypher_value_codec::decode(blobs.value(row)) {
        Ok(Value::Map(props)) => Ok(Some(props)),
        Ok(other) => Err(anyhow!(
            "table '{table}' holds {other:?} where the properties of a row belong"
        )),
        Err(e) => Err(anyhow!("corrupt properties in table '{table}': {e}")),
    }
}

/// Completes or forgets the change of a property that a crash interrupted.
///
/// Runs at an open once the read cut is that of the latest manifest, and
/// before anything reads rows with the catalog. Published by that manifest,
/// the change has happened, and the catalog gets it too. Otherwise its table
/// commits are above the read cut, and
/// [`StorageManager::reconcile_read_cut`] rolls them back.
///
/// A read-only handle (`writable` false) stores nothing: it changes its own
/// copy of the catalog. A writer may be at work meanwhile, so the handle may
/// have read the catalog of an earlier state than its manifest's, and then reads
/// it again; and it takes the read cut again if the state changed once more.
///
/// # Errors
///
/// The store cannot be read or, by a writable handle, written. The intent is
/// then kept, so the next open tries again.
pub async fn recover_interrupted_change(storage: &StorageManager, writable: bool) -> Result<()> {
    let snapshots = storage.snapshot_manager();
    let catalog = storage.schema_manager();
    let (latest, intent) = loop {
        let cut = match storage.read_cut().published_id() {
            Some(id) => Some(snapshots.load_snapshot(&id).await?),
            None => snapshots.load_latest_snapshot().await?,
        };
        // Before the catalog: a writer saves the catalog and then clears the
        // intent, so without one the catalog read next has the change.
        let intent = snapshots.load_property_change_intent().await?;
        // Test-only seam: a writer may finish its change here.
        fail::fail_point!("property-change::recover-has-intent");
        if writable {
            break (cut, intent);
        }
        let restores = |m: &Option<SnapshotManifest>| m.as_ref().map_or(0, |m| m.restores);
        if let Some(manifest) = cut.as_ref().filter(|m| m.restores > 0)
            && catalog.schema().schema_version < manifest.schema_version
        {
            catalog.replace_schema(catalog.stored_schema().await?);
        }
        // After the catalog: one that is of a later state than the cut was
        // saved after the manifest of that state.
        if restores(&snapshots.load_latest_snapshot().await?) == restores(&cut) {
            break (cut, intent);
        }
        storage.begin_read_cut(false).await?;
    };
    let Some(PropertyChangeIntent {
        change,
        manifest_id,
    }) = intent
    else {
        return Ok(());
    };
    let published = latest.is_some_and(|m| m.snapshot_id == manifest_id);
    if published && !change.is_recorded(&catalog.schema()) {
        tracing::warn!(
            entity = %change.entity,
            property = %change.property,
            renamed_to = ?change.renamed_to,
            "completing the change of a property that a crash interrupted"
        );
        if writable {
            catalog
                .transact(|draft| change.record(draft), |_| async { Ok(()) })
                .await?;
        } else {
            let recorded = changed(&catalog.schema(), &change)?;
            catalog.replace_schema(recorded);
        }
    }
    if writable {
        crate::snapshot::restore::sync_catalog_file(storage).await?;
        snapshots.clear_property_change_intent().await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn change(renamed_to: Option<&str>) -> PropertyChange {
        PropertyChange {
            entity: "Doc".to_string(),
            property: "a".to_string(),
            renamed_to: renamed_to.map(str::to_string),
            only_unused: false,
        }
    }

    fn props(of: &[(&str, Value)]) -> Properties {
        of.iter()
            .map(|(k, v)| ((*k).to_string(), v.clone()))
            .collect()
    }

    #[test]
    fn a_rename_moves_the_value_and_a_drop_removes_it() {
        let before = props(&[("k", Value::Int(1)), ("a", Value::Int(2))]);
        let mut renamed = before.clone();
        assert!(change(Some("c")).apply(&mut renamed));
        assert_eq!(
            renamed,
            props(&[("k", Value::Int(1)), ("c", Value::Int(2))])
        );
        assert!(!change(Some("c")).apply(&mut renamed), "done already");

        let mut dropped = before;
        assert!(change(None).apply(&mut dropped));
        assert_eq!(dropped, props(&[("k", Value::Int(1))]));
        assert!(!change(None).apply(&mut dropped));
    }

    /// A transaction that removed the new name before the rename, where nobody
    /// had it, does not hide the renamed value.
    #[test]
    fn a_null_under_the_new_name_gives_way() {
        let mut both = props(&[("a", Value::Int(2)), ("c", Value::Null)]);
        assert!(change(Some("c")).apply(&mut both));
        assert_eq!(both, props(&[("c", Value::Int(2))]));
        let mut only_null = props(&[("c", Value::Null)]);
        assert!(change(Some("c")).apply(&mut only_null));
        assert!(only_null.is_empty());
        let mut removed = props(&[("a", Value::Null)]);
        assert!(change(Some("c")).apply(&mut removed));
        assert_eq!(removed, props(&[("c", Value::Null)]), "still a removal");
    }

    #[test]
    fn rows_with_the_new_name_or_a_label_that_shares_it_are_in_the_way() {
        let mut schema = Schema::default();
        let mut draft = SchemaDraft::new(&mut schema);
        for label in ["Doc", "Note", "Tag"] {
            draft.add_label(label).unwrap();
        }
        let int = uni_common::DataType::Int64;
        draft.add_property("Doc", "a", int.clone(), true).unwrap();
        draft.add_property("Note", "a", int, true).unwrap();
        let labels = |of: &[&str]| of.iter().map(|l| (*l).to_string()).collect::<Vec<_>>();

        let rename = change(Some("c"));
        let mut found = RowsInTheWay::default();
        let clear = props(&[("a", Value::Int(1)), ("c", Value::Null)]);
        found.look_at_node(&schema, &rename, &labels(&["Doc", "Tag"]), &clear);
        assert!(found.into_blockers(&rename).is_empty());

        let mut found = RowsInTheWay::default();
        let taken = props(&[("c", Value::Int(1))]);
        found.look_at_node(&schema, &rename, &labels(&["Doc"]), &taken);
        found.look_at_node(&schema, &rename, &labels(&["Doc", "Note"]), &clear);
        let blockers = found.into_blockers(&rename);
        assert_eq!(blockers.len(), 2, "{blockers:?}");
        assert!(blockers[0].starts_with("1 node with a value for 'c'"));
        assert!(blockers[1].contains("on 1 node"), "{blockers:?}");

        // Relationships of the same name are counted for themselves.
        let mut found = RowsInTheWay::default();
        found.look_at_node(&schema, &rename, &labels(&["Doc"]), &taken);
        found.look_at_relationship(&rename, &taken);
        found.look_at_relationship(&rename, &taken);
        found.look_at_relationship(&rename, &clear);
        let blockers = found.into_blockers(&rename);
        assert_eq!(blockers.len(), 2, "{blockers:?}");
        assert!(blockers[0].starts_with("1 node with"), "{blockers:?}");
        assert!(blockers[1].starts_with("2 relationships with"));
    }
}
