// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

use crate::backend::StorageBackend;
use crate::backend::table_names;
use crate::backend::types::ScalarIndexType;
use crate::storage::arrow_convert::build_timestamp_column_from_vid_map;
use crate::storage::property_builder::PropertyColumnBuilder;
use anyhow::{Result, anyhow};
use arrow_array::builder::{FixedSizeBinaryBuilder, ListBuilder, StringBuilder};
use arrow_array::{ArrayRef, BooleanArray, RecordBatch, UInt64Array};
use arrow_schema::{Field, Schema as ArrowSchema, TimeUnit};
use sha3::{Digest, Sha3_256};
use std::collections::HashMap;
use std::sync::Arc;
use uni_common::Properties;
use uni_common::core::id::{UniId, Vid};
use uni_common::core::schema::{Schema, is_derived_property_name, is_engine_column_name};

/// The rendering of a property value that content UIDs hash.
///
/// `Value`'s `Display`, except that a map's entries come in key order. The
/// `Display` of a map follows `HashMap` iteration order, which differs between
/// two equal maps, so a map-valued property (a CRDT, a declared map) hashed
/// into a different UID each time it was rebuilt: the UID a flush registered
/// never matched the one fork diff and promote computed from the row read back.
/// Every value without a map renders exactly as `Display` does, so existing
/// UIDs of such rows are unchanged.
pub fn uid_value_rendering(value: &uni_common::Value) -> String {
    fn render(value: &uni_common::Value, out: &mut String) {
        use std::fmt::Write as _;
        match value {
            uni_common::Value::Map(map) => {
                let mut keys: Vec<&String> = map.keys().collect();
                keys.sort_unstable();
                out.push('{');
                for (i, key) in keys.into_iter().enumerate() {
                    if i > 0 {
                        out.push_str(", ");
                    }
                    out.push_str(key);
                    out.push_str(": ");
                    render(&map[key], out);
                }
                out.push('}');
            }
            uni_common::Value::List(items) => {
                out.push('[');
                for (i, item) in items.iter().enumerate() {
                    if i > 0 {
                        out.push_str(", ");
                    }
                    render(item, out);
                }
                out.push(']');
            }
            other => {
                // Writing to a `String` cannot fail.
                let _ = write!(out, "{other}");
            }
        }
    }
    let mut out = String::new();
    render(value, &mut out);
    out
}

/// The properties a content UID covers, in key order.
///
/// The one rule for every content UID, a vertex's and an edge's. A column the
/// engine fills (a generated property, a MUVERA encoding, a JSON full-text
/// index's text, a keyed index's key; see [`is_engine_column_name`]) is not
/// part of the content, and a null is a property the row does not have. Both
/// are left out, so a row read back from its columns, or through a query,
/// hashes as the write that produced it did.
pub(crate) fn uid_properties(
    properties: &Properties,
) -> impl Iterator<Item = (&String, &uni_common::Value)> {
    sorted_properties(properties, |name, value| {
        !value.is_null() && !is_engine_column_name(name)
    })
}

/// The properties `keep` accepts, in key order.
fn sorted_properties(
    properties: &Properties,
    keep: impl Fn(&str, &uni_common::Value) -> bool,
) -> impl Iterator<Item = (&String, &uni_common::Value)> {
    let mut kept: Vec<_> = properties
        .iter()
        .filter(|(name, value)| keep(name, value))
        .collect();
    kept.sort_unstable_by_key(|(name, _)| *name);
    kept.into_iter()
}

/// A per-label vertex dataset handle.
///
/// Builds the Arrow record batches for a label's vertex table and derives
/// vertex identity. The on-disk data is read and written exclusively through
/// the [`StorageBackend`]; this type no longer
/// opens a raw `lance::Dataset`, so the on-disk path lives in exactly one place
/// (the backend) and cannot drift.
pub struct VertexDataset {
    label: String,
    #[cfg_attr(not(feature = "lance-backend"), allow(dead_code))]
    _label_id: u16,
}

impl VertexDataset {
    /// Construct a per-label vertex dataset handle.
    ///
    /// `base_uri` is accepted for call-site stability but unused — the on-disk
    /// data is reached through the `StorageBackend`, not a path constructed here.
    pub fn new(_base_uri: &str, label: &str, label_id: u16) -> Self {
        Self {
            label: label.to_string(),
            _label_id: label_id,
        }
    }

    /// Compute UniId from vertex content.
    /// Canonical form: sorted JSON of (label, ext_id, properties).
    ///
    /// Nulls and the columns the engine fills are left out (`uid_properties`),
    /// as in an edge's UID.
    pub fn compute_vertex_uid(label: &str, ext_id: Option<&str>, properties: &Properties) -> UniId {
        Self::hash_content(label, ext_id, uid_properties(properties))
    }

    /// The UID 6.x stored and registered for this content.
    ///
    /// It covered nulls and the engine's generated and encoding columns, which
    /// no query result shows, so promote never found such a row by it. Rows
    /// keep it, in `_uid` and in the UID index, until they are written again;
    /// see `StorageManager::uid_index_is_complete`. For tests that make such
    /// rows.
    #[doc(hidden)]
    pub fn legacy_vertex_uid(label: &str, ext_id: Option<&str>, properties: &Properties) -> UniId {
        let hashed = sorted_properties(properties, |name, _| !is_derived_property_name(name));
        Self::hash_content(label, ext_id, hashed)
    }

    /// Hashes a label, an `ext_id` and properties already in key order.
    fn hash_content<'a>(
        label: &str,
        ext_id: Option<&str>,
        properties: impl Iterator<Item = (&'a String, &'a uni_common::Value)>,
    ) -> UniId {
        let mut hasher = Sha3_256::new();

        // Include label
        hasher.update(label.as_bytes());
        hasher.update(b"\x00"); // separator

        // Include ext_id if present
        if let Some(eid) = ext_id {
            hasher.update(eid.as_bytes());
        }
        hasher.update(b"\x00");

        for (key, value) in properties {
            hasher.update(key.as_bytes());
            hasher.update(b"=");
            hasher.update(uid_value_rendering(value).as_bytes());
            hasher.update(b"\x00");
        }

        let hash: [u8; 32] = hasher.finalize().into();
        UniId::from_bytes(hash)
    }

    /// Build a record batch from vertices with optional timestamp metadata.
    ///
    /// If timestamps are not provided, they default to None (null).
    pub fn build_record_batch(
        &self,
        vertices: &[(Vid, Vec<String>, Properties)],
        deleted: &[bool],
        versions: &[u64],
        schema: &Schema,
    ) -> Result<RecordBatch> {
        self.build_record_batch_with_timestamps(vertices, deleted, versions, schema, None, None)
    }

    /// Build a record batch with explicit timestamp metadata.
    ///
    /// # Arguments
    /// * `vertices` - Vertex ID, labels, and properties triples
    /// * `deleted` - Deletion flags per vertex
    /// * `versions` - Version numbers per vertex
    /// * `schema` - Database schema
    /// * `created_at` - Optional map of Vid -> nanoseconds since epoch
    /// * `updated_at` - Optional map of Vid -> nanoseconds since epoch
    pub fn build_record_batch_with_timestamps(
        &self,
        vertices: &[(Vid, Vec<String>, Properties)],
        deleted: &[bool],
        versions: &[u64],
        schema: &Schema,
        created_at: Option<&HashMap<Vid, i64>>,
        updated_at: Option<&HashMap<Vid, i64>>,
    ) -> Result<RecordBatch> {
        let arrow_schema = self.get_arrow_schema(schema)?;
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(arrow_schema.fields().len());

        let vids: Vec<u64> = vertices.iter().map(|(v, _, _)| v.as_u64()).collect();
        columns.push(Arc::new(UInt64Array::from(vids)));

        let mut uid_builder = FixedSizeBinaryBuilder::new(32);
        for (_vid, _labels, props) in vertices.iter() {
            let ext_id = props.get("ext_id").and_then(|v| v.as_str());
            let uid = Self::compute_vertex_uid(&self.label, ext_id, props);
            uid_builder.append_value(uid.as_bytes())?;
        }
        columns.push(Arc::new(uid_builder.finish()));

        columns.push(Arc::new(BooleanArray::from(deleted.to_vec())));
        columns.push(Arc::new(UInt64Array::from(versions.to_vec())));

        // Build ext_id column (extracted from properties as dedicated column)
        let mut ext_id_builder = StringBuilder::new();
        for (_vid, _labels, props) in vertices.iter() {
            if let Some(ext_id_val) = props.get("ext_id").and_then(|v| v.as_str()) {
                ext_id_builder.append_value(ext_id_val);
            } else {
                ext_id_builder.append_null();
            }
        }
        columns.push(Arc::new(ext_id_builder.finish()));

        // Build _labels column (List<Utf8>)
        let mut labels_builder = ListBuilder::new(StringBuilder::new());
        for (_vid, labels, _props) in vertices.iter() {
            let values = labels_builder.values();
            for lbl in labels {
                values.append_value(lbl);
            }
            labels_builder.append(true);
        }
        columns.push(Arc::new(labels_builder.finish()));

        // Build _created_at and _updated_at columns using shared builder
        let vids = vertices.iter().map(|(v, _, _)| *v);
        columns.push(build_timestamp_column_from_vid_map(
            vids.clone(),
            created_at,
        ));
        columns.push(build_timestamp_column_from_vid_map(vids, updated_at));

        // Derived columns (a JSON full-text index's text, a keyed index's
        // key) are computed here from their source values, never carried in
        // the row's properties: the content UID above hashes the properties
        // as written.
        let derived = derived_rows(schema, &self.label, vertices);

        // Build property columns using shared builder
        let prop_columns = PropertyColumnBuilder::new(schema, &self.label, vertices.len())
            .with_deleted(deleted)
            .build(|i| match &derived {
                Some(rows) => &rows[i],
                None => &vertices[i].2,
            })?;

        columns.extend(prop_columns);

        // Build overflow_json column for non-schema properties
        let overflow_column = self.build_overflow_json_column(vertices, schema)?;
        columns.push(overflow_column);

        RecordBatch::try_new(arrow_schema, columns).map_err(|e| anyhow!(e))
    }

    /// Build the overflow_json column containing properties not in schema.
    fn build_overflow_json_column(
        &self,
        vertices: &[(Vid, Vec<String>, Properties)],
        schema: &Schema,
    ) -> Result<ArrayRef> {
        crate::storage::property_builder::build_overflow_json_column(
            vertices.len(),
            &self.label,
            schema,
            |i| &vertices[i].2,
            crate::storage::property_builder::stored_in_ext_id_column,
        )
    }

    pub fn get_arrow_schema(&self, schema: &Schema) -> Result<Arc<ArrowSchema>> {
        let mut fields = vec![
            Field::new("_vid", arrow_schema::DataType::UInt64, false),
            Field::new("_uid", arrow_schema::DataType::FixedSizeBinary(32), true),
            Field::new("_deleted", arrow_schema::DataType::Boolean, false),
            Field::new("_version", arrow_schema::DataType::UInt64, false),
            // New metadata columns per STORAGE_DESIGN.md
            Field::new("ext_id", arrow_schema::DataType::Utf8, true),
            Field::new(
                "_labels",
                arrow_schema::DataType::List(Arc::new(Field::new(
                    "item",
                    arrow_schema::DataType::Utf8,
                    true,
                ))),
                true,
            ),
            Field::new(
                "_created_at",
                arrow_schema::DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
                true,
            ),
            Field::new(
                "_updated_at",
                arrow_schema::DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
                true,
            ),
        ];

        if let Some(label_props) = schema.properties.get(&self.label) {
            let mut sorted_props: Vec<_> = label_props.iter().collect();
            sorted_props.sort_by_key(|(name, _)| *name);

            for (name, meta) in sorted_props {
                fields.push(Field::new(name, meta.r#type.to_arrow(), meta.nullable));
            }
        }

        // Add overflow_json column for non-schema properties (`uni_common::cypher_value_codec` binary)
        fields.push(Field::new(
            "overflow_json",
            arrow_schema::DataType::LargeBinary,
            true,
        ));

        Ok(Arc::new(ArrowSchema::new(fields)))
    }

    // ========================================================================
    // Backend-agnostic Methods
    // ========================================================================

    /// Open or create a vertex table via the storage backend.
    pub async fn open_or_create(
        &self,
        backend: &dyn StorageBackend,
        schema: &Schema,
    ) -> Result<()> {
        let table_name = table_names::vertex_table_name(&self.label);
        let arrow_schema = self.get_arrow_schema(schema)?;
        backend
            .open_or_create_table(&table_name, arrow_schema)
            .await
    }

    /// Write a batch to a vertex table.
    ///
    /// Creates the table if it doesn't exist, otherwise appends to it.
    /// Race-safe under async-flush — see
    /// `crate::storage::manager::write_batch_with_lance_conflict_retry`.
    pub async fn write_batch(
        &self,
        backend: &dyn StorageBackend,
        batch: RecordBatch,
        _schema: &Schema,
    ) -> Result<()> {
        let table_name = table_names::vertex_table_name(&self.label);
        crate::storage::manager::write_batch_with_lance_conflict_retry(backend, &table_name, batch)
            .await
    }

    /// Ensure default scalar indexes exist on system columns (_vid, _uid, ext_id).
    pub async fn ensure_default_indexes(&self, backend: &dyn StorageBackend) -> Result<()> {
        let table_name = table_names::vertex_table_name(&self.label);
        // Nothing to index on a table that does not exist (#182). Reachable on
        // a tombstone-only flush for this label, where the full-row write that
        // would have created it was skipped.
        if !backend.table_exists(&table_name).await? {
            return Ok(());
        }
        let indices = backend.list_indexes(&table_name).await?;

        let has_index = |col: &str| {
            indices
                .iter()
                .any(|idx| idx.columns.contains(&col.to_string()))
        };

        for column in &["_vid", "_uid", "ext_id"] {
            if has_index(column) {
                continue;
            }
            log::info!("Creating {} BTree index for label '{}'", column, self.label);
            if let Err(e) = backend
                .create_scalar_index(&table_name, &[*column], ScalarIndexType::BTree, None)
                .await
            {
                crate::storage::record_default_index_failure(&table_name, column, &e);
            }
        }

        Ok(())
    }

    /// Get the table name for this vertex dataset.
    pub fn table_name(&self) -> String {
        table_names::vertex_table_name(&self.label)
    }

    /// Replace a vertex table's contents atomically.
    ///
    /// Used by compaction to rewrite the table with merged data.
    pub async fn replace(
        &self,
        backend: &dyn StorageBackend,
        batch: RecordBatch,
        schema: &Schema,
    ) -> Result<()> {
        let table_name = self.table_name();
        let arrow_schema = self.get_arrow_schema(schema)?;
        backend
            .replace_table_atomic(&table_name, vec![batch], arrow_schema)
            .await
    }
}

/// Each row's properties with every derived column of `label` filled from
/// its source property: the text of each JSON full-text index and the key
/// columns of each keyed scalar index whose columns the catalog registers.
/// `None` when the label has no such column.
///
/// Derived values are computed here, at batch build, and never carried in a
/// row's properties: the content UID hashes the properties as written, and an
/// unflushed row has no derived column.
pub(crate) fn derived_rows(
    schema: &Schema,
    label: &str,
    vertices: &[(Vid, Vec<String>, Properties)],
) -> Option<Vec<Properties>> {
    use uni_common::core::schema::IndexDefinition;
    let registered = |column: &str| {
        schema
            .properties
            .get(label)
            .is_some_and(|p| p.contains_key(column))
    };
    let mut json_fts = Vec::new();
    let mut keys = Vec::new();
    for idx in &schema.indexes {
        match idx {
            IndexDefinition::JsonFullText(cfg)
                if cfg.label == label && registered(&cfg.derived_column()) =>
            {
                json_fts.push(cfg);
            }
            IndexDefinition::Scalar(cfg) if cfg.label == label && cfg.properties.len() == 1 => {
                if let Some(key) = &cfg.key
                    && key.columns.iter().all(|c| registered(c))
                {
                    keys.push((key, cfg.properties[0].as_str()));
                }
            }
            _ => {}
        }
    }
    if json_fts.is_empty() && keys.is_empty() {
        return None;
    }
    Some(
        vertices
            .iter()
            .map(|(_, _, props)| {
                let mut row = props.clone();
                for cfg in &json_fts {
                    let text = props
                        .get(&cfg.column)
                        .and_then(|v| uni_common::core::schema::json_fts_text(v, &cfg.paths));
                    row.insert(
                        cfg.derived_column(),
                        text.map_or(uni_common::Value::Null, uni_common::Value::String),
                    );
                }
                for (key, property) in &keys {
                    crate::storage::index_keys::fill_key_columns(key, property, props, &mut row);
                }
                row
            })
            .collect(),
    )
}
