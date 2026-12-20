// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Expressions whose result unifies a CRDT property with a value of another
//! type: `coalesce`, `CASE` and `nullIf`.
//!
//! A CRDT column is `Binary` MessagePack. `coalesce` lowers to a `CASE`, and
//! the `CASE` branch unification (`find_common_result_type`) took any mix it
//! had no rule for to `Utf8` and cast every branch to it. Casting MessagePack
//! bytes to `Utf8` failed with "Encountered non UTF-8 data", flushed or not,
//! valid CRDT or not; a null CRDT beside `0` came back as the string `'0'`.
//! The same fallback stringified other mixes (`CASE … THEN 1 ELSE 'x' END`
//! returned `'1'`) or failed on them (a map has no `Utf8` cast). The
//! physically compiled `CASE` left mixed branches as they were, which
//! `CaseExpr` then refused or mistyped, DataFusion's `CaseBuilder` refused
//! literal branches of different types at build time, and DataFusion's
//! `nullif` refused arguments of different types.
//!
//! Cypher's `CASE`, `coalesce` and `nullIf` return the chosen value as it is,
//! so each case below must return what a plain read of that value returns.
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration -E 'test(crdt_type_unification)'

// Rust guideline compliant

use anyhow::{Result, anyhow};
use uni_common::CrdtDecodeMode;
use uni_db::{CrdtType, DataType, Uni, UniConfig, Value};

use super::crdt_decode_mode_cypher::{INVALID_ORSET, db_with_invalid_flushed_crdt};

/// A valid ORSet holding `"x"`, as Cypher writes one.
const ORSET: &str = r#"{"t":"os","d":{"dots":{"x":[["a",1]]},"vv":{"a":1}}}"#;

/// A database with `:Doc {id: 1}` holding [`ORSET`] in `tags` and
/// `:Doc {id: 2}` with no `tags`, flushed to storage or left in L0.
async fn db(flush: bool) -> Result<Uni> {
    let db = Uni::in_memory()
        .config(UniConfig {
            auto_flush_interval: None,
            auto_flush_threshold: usize::MAX,
            ..Default::default()
        })
        .build()
        .await?;
    db.schema()
        .label("Doc")
        .property("id", DataType::Int64)
        .property_nullable("tags", DataType::Crdt(CrdtType::ORSet))
        .apply()
        .await?;
    let tx = db.session().tx().await?;
    tx.execute(&format!("CREATE (:Doc {{id: 1, tags: '{ORSET}'}})"))
        .await?;
    tx.execute("CREATE (:Doc {id: 2})").await?;
    tx.commit().await?;
    if flush {
        db.flush().await?;
    }
    Ok(db)
}

/// The single row's `v` for `q`.
async fn one(db: &Uni, q: &str) -> Result<Value> {
    let rows = db
        .session()
        .query(q)
        .await
        .map_err(|e| anyhow!("{q}: {e}"))?;
    assert_eq!(rows.rows().len(), 1, "{q}: one row");
    Ok(rows.rows()[0].value("v").cloned().unwrap_or(Value::Null))
}

/// Run every `(query, expected)` pair against a flushed and an unflushed
/// database; `None` expects the value `RETURN d.tags` gives for `:Doc {id: 1}`.
async fn check(cases: &[(&str, Option<Value>)]) -> Result<()> {
    for flush in [false, true] {
        let db = db(flush).await?;
        let tags = one(&db, "MATCH (d:Doc {id: 1}) RETURN d.tags AS v").await?;
        assert!(
            matches!(tags, Value::Map(_)),
            "flush={flush}: a plain read returns the CRDT as a map, got {tags:?}"
        );
        for (q, want) in cases {
            let want = want.clone().unwrap_or_else(|| tags.clone());
            let got = one(&db, q).await?;
            assert_eq!(got, want, "flush={flush}: {q}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn crdt_type_unification_coalesce() -> Result<()> {
    check(&[
        (
            "MATCH (d:Doc {id: 1}) RETURN coalesce(d.tags, 0) AS v",
            None,
        ),
        (
            "MATCH (d:Doc {id: 2}) RETURN coalesce(d.tags, 0) AS v",
            Some(Value::Int(0)),
        ),
        (
            "MATCH (d:Doc {id: 1}) RETURN coalesce(d.tags, 'x') AS v",
            None,
        ),
        (
            "MATCH (d:Doc {id: 2}) RETURN coalesce(d.tags, 'x') AS v",
            Some(Value::String("x".into())),
        ),
        (
            "MATCH (d:Doc {id: 1}) RETURN coalesce(d.tags, 1.5) AS v",
            None,
        ),
        (
            "MATCH (d:Doc {id: 1}) RETURN coalesce(d.tags, [1]) AS v",
            None,
        ),
        (
            "MATCH (d:Doc {id: 1}) RETURN coalesce(d.tags, {a: 1}) AS v",
            None,
        ),
        (
            "MATCH (d:Doc {id: 1}) WITH coalesce(d.tags, 0) AS t RETURN t AS v",
            None,
        ),
        (
            "MATCH (d:Doc {id: 1}) RETURN head(collect(coalesce(d.tags, 0))) AS v",
            None,
        ),
        (
            "MATCH (d:Doc) WHERE coalesce(d.tags, 0) = 0 RETURN d.id AS v",
            Some(Value::Int(2)),
        ),
    ])
    .await
}

#[tokio::test]
async fn crdt_type_unification_case() -> Result<()> {
    check(&[
        (
            "MATCH (d:Doc {id: 1}) RETURN CASE WHEN true THEN d.tags ELSE 0 END AS v",
            None,
        ),
        (
            "MATCH (d:Doc {id: 1}) RETURN CASE WHEN false THEN 0 ELSE d.tags END AS v",
            None,
        ),
        (
            "MATCH (d:Doc {id: 1}) RETURN CASE d.id WHEN 1 THEN d.tags ELSE 0 END AS v",
            None,
        ),
        (
            "MATCH (d:Doc {id: 1}) RETURN CASE WHEN true THEN d.tags ELSE 'x' END AS v",
            None,
        ),
        (
            "MATCH (d:Doc {id: 1}) RETURN CASE WHEN true THEN d.tags ELSE d.id END AS v",
            None,
        ),
        (
            "MATCH (d:Doc {id: 1}) RETURN CASE WHEN false THEN d.tags ELSE d.id END AS v",
            Some(Value::Int(1)),
        ),
    ])
    .await
}

/// A branch the DataFusion translator cannot express (a list comprehension)
/// sends the whole `CASE` through the physical expression compiler, which
/// unifies branch types on its own.
#[tokio::test]
async fn crdt_type_unification_physically_compiled_case() -> Result<()> {
    check(&[
        (
            "MATCH (d:Doc {id: 1}) RETURN coalesce(d.tags, size([x IN [1] | x])) AS v",
            None,
        ),
        (
            "MATCH (d:Doc {id: 2}) RETURN coalesce(d.tags, size([x IN [1] | x])) AS v",
            Some(Value::Int(1)),
        ),
    ])
    .await
}

#[tokio::test]
async fn crdt_type_unification_nullif() -> Result<()> {
    check(&[
        ("MATCH (d:Doc {id: 1}) RETURN nullIf(d.tags, 0) AS v", None),
        (
            "MATCH (d:Doc {id: 1}) RETURN nullIf(d.tags, 'x') AS v",
            None,
        ),
        (
            "MATCH (d:Doc {id: 1}) RETURN nullIf(d.id, 'x') AS v",
            Some(Value::Int(1)),
        ),
        (
            "MATCH (d:Doc {id: 1}) RETURN nullIf({a: d.id}, 0) AS v",
            Some(Value::Map([("a".to_string(), Value::Int(1))].into())),
        ),
    ])
    .await
}

/// The same unification over values that are not CRDTs: a mix of types the
/// old `Utf8` fallback stringified or could not cast, and literal branches
/// of different types, which `CaseBuilder` refused.
#[tokio::test]
async fn crdt_type_unification_mixed_non_crdt_branches() -> Result<()> {
    let date = one(
        &db(false).await?,
        "MATCH (d:Doc {id: 1}) RETURN date('2020-01-01') AS v",
    )
    .await?;
    check(&[
        (
            "MATCH (d:Doc {id: 1}) RETURN CASE WHEN d.id = 1 THEN d.id ELSE 'x' END AS v",
            Some(Value::Int(1)),
        ),
        (
            "MATCH (d:Doc {id: 1}) RETURN CASE WHEN d.id = 1 THEN d.id = 1 ELSE 'x' END AS v",
            Some(Value::Bool(true)),
        ),
        (
            "MATCH (d:Doc {id: 1}) RETURN CASE WHEN d.id = 1 THEN [d.id] ELSE 0 END AS v",
            Some(Value::List(vec![Value::Int(1)])),
        ),
        (
            "MATCH (d:Doc {id: 1}) RETURN CASE WHEN d.id = 1 THEN {a: d.id} ELSE 0 END AS v",
            Some(Value::Map([("a".to_string(), Value::Int(1))].into())),
        ),
        (
            "MATCH (d:Doc {id: 1}) RETURN CASE WHEN d.id = 1 THEN 1 ELSE 'x' END AS v",
            Some(Value::Int(1)),
        ),
        (
            "MATCH (d:Doc {id: 1}) RETURN CASE WHEN d.id = 1 THEN date('2020-01-01') ELSE 0 END AS v",
            Some(date.clone()),
        ),
        (
            "MATCH (d:Doc {id: 1}) RETURN coalesce(date('2020-01-01'), 0) AS v",
            Some(date.clone()),
        ),
    ])
    .await
}

/// Unification shapes over a stored CRDT that fails validation: `Strict`
/// refuses with the validation error and `Lenient` returns the stored value,
/// as they do for a plain read. Both used to fail on the `Utf8` cast first.
const INVALID_SHAPES: &[&str] = &[
    "MATCH (d:Doc {id: 1}) RETURN coalesce(d.tags, 0) AS v",
    "MATCH (d:Doc {id: 1}) RETURN CASE WHEN true THEN d.tags ELSE 'x' END AS v",
    "MATCH (d:Doc {id: 1}) RETURN nullIf(d.tags, 0) AS v",
];

#[tokio::test]
async fn crdt_type_unification_invalid_crdt_strict() -> Result<()> {
    let db = db_with_invalid_flushed_crdt(CrdtDecodeMode::Strict).await?;
    for q in INVALID_SHAPES {
        let err = db
            .session()
            .query(q)
            .await
            .err()
            .ok_or_else(|| anyhow!("{q}: Strict returned an invalid CRDT"))?;
        let msg = err.to_string();
        assert!(
            msg.contains("beyond the version vector"),
            "{q}: Strict must refuse with the validation error, got: {msg}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn crdt_type_unification_invalid_crdt_lenient() -> Result<()> {
    let db = db_with_invalid_flushed_crdt(CrdtDecodeMode::Lenient).await?;
    let want: serde_json::Value = serde_json::from_str(INVALID_ORSET)?;
    for q in INVALID_SHAPES {
        let got: serde_json::Value = one(&db, q).await?.into();
        assert_eq!(got, want, "{q}: Lenient returns the stored value unchanged");
    }
    Ok(())
}
