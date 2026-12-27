// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! `UniConfig::crdt_decode_mode` governs a Cypher read of a flushed CRDT.
//!
//! A stored CRDT that fails validation (written before validation existed,
//! or corrupted) is a typed error under `Strict` and is quarantined under
//! `Lenient`: logged and returned as the stored JSON. The Cypher result path
//! (`arrow_to_value` over the scanned `Binary` column) used to decode it
//! `Strict` whatever the configuration said, so `Lenient` had no effect on a
//! plain `MATCH … RETURN`.
//!
//! The invalid value is planted below the write path, which refuses it: the
//! flushed label table's CRDT column is rewritten in place through the
//! storage backend and the cut republished.
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration -E 'test(crdt_decode_mode_cypher)'

// Rust guideline compliant

use std::sync::Arc;

use anyhow::{Result, anyhow};
use arrow_array::{Array, ArrayRef, BinaryArray, RecordBatch};
use uni_common::CrdtDecodeMode;
use uni_db::{CrdtType, DataType, Uni, UniConfig, Value};
use uni_store::backend::types::{ScanRequest, WriteMode};

/// An ORSet whose live dot `(a, 2)` lies beyond its version vector `a: 1`:
/// it parses, and `uni_crdt::decode` refuses it (#369).
pub(super) const INVALID_ORSET: &str = r#"{"t":"os","d":{"dots":{"x":[["a",2]]},"vv":{"a":1}}}"#;

/// [`INVALID_ORSET`] as MessagePack, the form a flushed CRDT column stores.
///
/// Encoded by hand: every `uni_crdt` constructor and decoder validates, so
/// none can produce it. The layout mirrors the JSON (`to_msgpack` writes
/// named maps, which decode through the same serde path).
fn invalid_orset_msgpack() -> Vec<u8> {
    fn str(out: &mut Vec<u8>, s: &str) {
        let len = u8::try_from(s.len()).expect("short string");
        assert!(len < 32, "fixstr only");
        out.push(0xa0 | len);
        out.extend_from_slice(s.as_bytes());
    }
    let mut out = Vec::new();
    out.push(0x82); // {"t": "os", "d": {...}}
    str(&mut out, "t");
    str(&mut out, "os");
    str(&mut out, "d");
    out.push(0x82); // {"dots": {...}, "vv": {...}}
    str(&mut out, "dots");
    out.push(0x81); // {"x": [["a", 2]]}
    str(&mut out, "x");
    out.push(0x91);
    out.push(0x92);
    str(&mut out, "a");
    out.push(0x02);
    str(&mut out, "vv");
    out.push(0x81); // {"a": 1}
    str(&mut out, "a");
    out.push(0x01);
    out
}

/// A database in `mode` holding one flushed `:Doc` whose `tags` CRDT is
/// [`INVALID_ORSET`] on disk.
pub(crate) async fn db_with_invalid_flushed_crdt(mode: CrdtDecodeMode) -> Result<Uni> {
    let db = Uni::in_memory()
        .config(UniConfig {
            crdt_decode_mode: mode,
            auto_flush_interval: None,
            auto_flush_threshold: usize::MAX,
            ..Default::default()
        })
        .build()
        .await?;
    db.schema()
        .label("Doc")
        .property("id", DataType::Int64)
        .property("tags", DataType::Crdt(CrdtType::ORSet))
        .apply()
        .await?;
    let tx = db.session().tx().await?;
    tx.execute(r#"CREATE (:Doc {id: 1, tags: '{"t":"os","d":{"dots":{},"vv":{}}}'})"#)
        .await?;
    tx.commit().await?;
    db.flush().await?;

    let bytes = invalid_orset_msgpack();
    let refusal = uni_crdt::decode(bytes.as_slice())
        .err()
        .ok_or_else(|| anyhow!("the planted bytes decoded as a valid CRDT"))?;
    assert!(
        refusal.to_string().contains("beyond the version vector"),
        "the planted bytes must parse and fail validation, got: {refusal}"
    );

    let storage = db.storage();
    let backend = storage.head_backend();
    let table = "vertices_Doc";
    let batches = backend.scan(ScanRequest::all(table)).await?;
    let mut rewritten = Vec::with_capacity(batches.len());
    let mut planted = 0usize;
    for batch in batches {
        let idx = batch.schema().index_of("tags")?;
        let column: ArrayRef = Arc::new(BinaryArray::from_iter_values(std::iter::repeat_n(
            bytes.as_slice(),
            batch.num_rows(),
        )));
        planted += column.len();
        let mut columns = batch.columns().to_vec();
        columns[idx] = column;
        rewritten.push(RecordBatch::try_new(batch.schema(), columns)?);
    }
    assert_eq!(planted, 1, "one flushed Doc row");
    backend
        .write(table, rewritten, WriteMode::Overwrite)
        .await?;
    storage.publish_cut().await?;
    Ok(db)
}

/// Read shapes that decode the stored CRDT at different places: the result
/// conversion, a projection through `WITH`, a list built by an expression,
/// an aggregate, and the same on the threads a subquery expression and a
/// distinct `UNION` run on.
const SHAPES: &[(&str, &str)] = &[
    ("return", "MATCH (d:Doc {id: 1}) RETURN d.tags AS v"),
    (
        "with",
        "MATCH (d:Doc {id: 1}) WITH d.tags AS t RETURN t AS v",
    ),
    ("list", "MATCH (d:Doc {id: 1}) RETURN [d.tags][0] AS v"),
    (
        "collect",
        "MATCH (d:Doc {id: 1}) RETURN collect(d.tags)[0] AS v",
    ),
    (
        "collect subquery",
        "MATCH (d:Doc {id: 1}) RETURN COLLECT { MATCH (e:Doc) RETURN [e.tags][0] }[0] AS v",
    ),
    (
        "nested subquery",
        "MATCH (d:Doc {id: 1}) RETURN COLLECT { MATCH (e:Doc) \
         RETURN COLLECT { MATCH (f:Doc) RETURN [f.tags][0] }[0] }[0] AS v",
    ),
    (
        "pattern comprehension",
        "MATCH (d:Doc {id: 1}) RETURN [(d)-[:SELF*0..1]->(e:Doc) | [e.tags][0]][0] AS v",
    ),
    (
        "union",
        "MATCH (d:Doc {id: 1}) RETURN [d.tags][0] AS v \
         UNION MATCH (d:Doc {id: 1}) RETURN [d.tags][0] AS v",
    ),
    (
        "aggregate in a union",
        "MATCH (d:Doc {id: 1}) RETURN collect(d.tags)[0] AS v \
         UNION MATCH (d:Doc {id: 1}) RETURN collect(d.tags)[0] AS v",
    ),
];

#[tokio::test]
async fn crdt_decode_mode_cypher_strict_refuses_an_invalid_flushed_crdt() -> Result<()> {
    let db = db_with_invalid_flushed_crdt(CrdtDecodeMode::Strict).await?;
    for (tag, q) in SHAPES {
        let err =
            db.session().query(q).await.err().ok_or_else(|| {
                anyhow!("{tag}: Strict returned an invalid CRDT instead of an error")
            })?;
        let msg = err.to_string();
        assert!(
            msg.contains("beyond the version vector"),
            "{tag}: Strict must refuse with the validation error, got: {msg}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn crdt_decode_mode_cypher_lenient_quarantines_an_invalid_flushed_crdt() -> Result<()> {
    let db = db_with_invalid_flushed_crdt(CrdtDecodeMode::Lenient).await?;
    let want: serde_json::Value = serde_json::from_str(INVALID_ORSET)?;
    let mut refused = Vec::new();
    for (tag, q) in SHAPES {
        let rows = match db.session().query(q).await {
            Ok(rows) => rows,
            Err(e) => {
                refused.push(format!("{tag}: {e}"));
                continue;
            }
        };
        assert_eq!(rows.rows().len(), 1, "{tag}");
        let got: serde_json::Value = rows.rows()[0]
            .value("v")
            .cloned()
            .unwrap_or(Value::Null)
            .into();
        assert_eq!(
            got, want,
            "{tag}: Lenient returns the stored value unchanged, never a fabricated one"
        );
    }
    assert!(
        refused.is_empty(),
        "Lenient refused:\n{}",
        refused.join("\n")
    );
    Ok(())
}
