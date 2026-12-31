// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! The value-transport oracle at the engine's edges: COPY, Locy `DERIVE`,
//! and procedure and aggregate results.
//!
//! See [`super::value_transport`] for the values and the comparison. The
//! producers here used to hand a list or a map over as JSON *text*, which was
//! a list only to the functions that parsed text that looked like JSON.

// Rust guideline compliant

use std::collections::HashMap;

use anyhow::{Context as _, Result};
use uni_db::{DataType, Uni, Value};
use uni_query::{ProcedureOutput, ProcedureValueType, RegisteredProcedure};

use super::value_transport::{AWKWARD_STRINGS, Changed, awkward, ints, map, storable, text};

async fn write(db: &Uni, q: &str) -> Result<()> {
    let tx = db.session().tx().await?;
    tx.execute(q).await.with_context(|| q.to_owned())?;
    tx.commit().await?;
    Ok(())
}

/// The value `r` of the only row of `q`.
async fn one(db: &Uni, q: &str) -> Result<Value> {
    let rows = db.session().query(q).await.with_context(|| q.to_owned())?;
    rows.rows()
        .first()
        .and_then(|r| r.value("r"))
        .cloned()
        .with_context(|| format!("{q}: no row"))
}

/// `(k, p)` of every row of `q`, by `k`.
async fn by_key(db: &Uni, q: &str) -> Result<HashMap<i64, Value>> {
    let rows = db.session().query(q).await.with_context(|| q.to_owned())?;
    Ok(rows
        .rows()
        .iter()
        .filter_map(|r| {
            Some((
                r.value("k").and_then(Value::as_i64)?,
                r.value("p").cloned()?,
            ))
        })
        .collect())
}

/// Create one `:Src {k: i, p: values[i]}` per value.
async fn seed(db: &Uni, values: &[Value]) -> Result<()> {
    let tx = db.session().tx().await?;
    for (i, v) in values.iter().enumerate() {
        tx.execute_with("CREATE (:Src {k: $k, p: $v})")
            .param("k", Value::Int(i as i64))
            .param("v", v.clone())
            .run()
            .await?;
    }
    tx.commit().await?;
    Ok(())
}

/// COPY TO and FROM keep every value (Parquet) and every string (CSV, whose
/// empty cell is null).
#[tokio::test]
async fn copy_keeps_the_value() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut changed = Changed::default();
    let strings: Vec<Value> = AWKWARD_STRINGS
        .iter()
        .filter(|s| !s.is_empty())
        .map(|s| text(s))
        .collect();
    for (format, values) in [
        ("parquet", awkward().into_iter().filter(storable).collect()),
        ("parquet", strings.clone()),
        ("csv", strings),
    ] {
        for declared in [false, true] {
            if declared && !values.iter().all(|v| matches!(v, Value::String(_))) {
                continue;
            }
            let mut dbs = Vec::new();
            for _ in 0..2 {
                let db = Uni::in_memory().build().await?;
                if declared {
                    db.schema()
                        .label("Src")
                        .property_nullable("k", DataType::Int64)
                        .property_nullable("p", DataType::String)
                        .apply()
                        .await?;
                }
                dbs.push(db);
            }
            seed(&dbs[0], &values).await?;
            let file = dir
                .path()
                .join(format!("out-{declared}-{}.{format}", values.len()));
            let file = crate::paths::slashed(&file);
            write(
                &dbs[0],
                &format!("COPY Src TO '{file}' WITH {{format: '{format}'}}"),
            )
            .await?;
            write(
                &dbs[1],
                &format!("COPY Src FROM '{file}' WITH {{format: '{format}'}}"),
            )
            .await?;
            let rows = dbs[1]
                .session()
                .query("MATCH (n:Src) RETURN n.k AS k, n.p AS p")
                .await?;
            for r in rows.rows() {
                // An undeclared CSV column is text, the key's included.
                let k = match r.value("k") {
                    Some(Value::String(s)) => s.parse::<usize>()?,
                    Some(Value::Int(i)) => *i as usize,
                    other => anyhow::bail!("key {other:?}"),
                };
                let route = format!("COPY {format} (declared: {declared})");
                changed.check(&route, &values[k], r.value("p"));
            }
            assert_eq!(rows.rows().len(), values.len(), "COPY {format}");
        }
    }
    changed.finish();
    Ok(())
}

/// `DERIVE` stores each value on the new node and relationship as it was.
#[tokio::test]
async fn derive_keeps_the_value() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    // A vector property without a declared type is stored as a list: `DERIVE`
    // writes it as a Cypher list, which only a declared vector turns back.
    let values: Vec<Value> = awkward()
        .into_iter()
        .filter(storable)
        .filter(|v| !matches!(v, Value::Vector(_)))
        .collect();
    seed(&db, &values).await?;
    let program = "CREATE RULE copy AS MATCH (c:Src) \
         DERIVE (NEW x:Out {k: c.k, p: c.p})<-[:MADE {k: c.k, p: c.p}]-(c) \n\
         DERIVE copy";
    let mut changed = Changed::default();
    let tx = db.session().tx().await?;
    tx.locy(program).await?;
    tx.commit().await?;
    for flushed in [false, true] {
        if flushed {
            db.flush().await?;
        }
        for q in [
            "MATCH (n:Out) RETURN n.k AS k, n.p AS p",
            "MATCH ()-[r:MADE]->() RETURN r.k AS k, r.p AS p",
        ] {
            let got = by_key(&db, q).await?;
            for (i, v) in values.iter().enumerate() {
                changed.check(
                    &format!("DERIVE / {q} (flushed: {flushed})"),
                    v,
                    got.get(&(i as i64)),
                );
            }
        }
    }
    changed.finish();
    Ok(())
}

/// A Locy rule yields and filters on JSON-looking text as text.
#[tokio::test]
async fn locy_facts_keep_the_value() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let values: Vec<Value> = awkward().into_iter().filter(storable).collect();
    seed(&db, &values).await?;
    let result = db
        .session()
        .locy("CREATE RULE f AS MATCH (c:Src) YIELD KEY c.k AS k, c.p AS p\nQUERY f RETURN k, p")
        .await?;
    let mut changed = Changed::default();
    let mut got = HashMap::new();
    for row in result.rows().context("no rows")? {
        if let (Some(Value::Int(k)), Some(p)) = (row.get("k"), row.get("p")) {
            got.insert(*k, p.clone());
        }
    }
    for (i, v) in values.iter().enumerate() {
        changed.check("QUERY f RETURN k, p", v, got.get(&(i as i64)));
    }
    changed.finish();
    Ok(())
}

/// The list yields of the schema procedures are lists, not their JSON text.
#[tokio::test]
async fn schema_procedures_yield_lists() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("P")
        .property("a", DataType::String)
        .property("b", DataType::String)
        .done()
        .label("Q")
        .done()
        .edge_type("E", &["P", "Q"], &["Q"])
        .apply()
        .await?;
    write(&db, "CREATE INDEX pa FOR (n:P) ON (n.a)").await?;
    write(&db, "CREATE CONSTRAINT ua ON (n:P) ASSERT (a, b) IS UNIQUE").await?;
    let list = |xs: &[&str]| Value::List(xs.iter().map(|x| text(x)).collect());
    let mut changed = Changed::default();
    for (call, column, want) in [
        (
            "CALL uni.schema.indexes() YIELD name, properties AS c WITH c WHERE name = 'pa'",
            "indexes.properties",
            list(&["a"]),
        ),
        (
            "CALL uni.schema.constraints() YIELD name, properties AS c WITH c WHERE name = 'ua'",
            "constraints.properties",
            list(&["a", "b"]),
        ),
        (
            "CALL uni.schema.edgeTypes() YIELD sourceLabels AS c WITH c",
            "edgeTypes.sourceLabels",
            list(&["P", "Q"]),
        ),
        (
            "CALL uni.schema.edgeTypes() YIELD targetLabels AS c WITH c",
            "edgeTypes.targetLabels",
            list(&["Q"]),
        ),
        // Per row of an outer clause, where the columns are typed separately.
        (
            "UNWIND [1] AS i CALL uni.schema.edgeTypes() YIELD targetLabels AS c WITH c",
            "edgeTypes.targetLabels per row",
            list(&["Q"]),
        ),
    ] {
        let Value::List(items) = &want else {
            unreachable!("every case wants a list")
        };
        changed.check(
            column,
            &want,
            one(&db, &format!("{call} RETURN c AS r"))
                .await
                .ok()
                .as_ref(),
        );
        for (f, w) in [
            ("size(c)", Value::Int(items.len() as i64)),
            ("c[0]", items[0].clone()),
            ("'P' IN c", Value::Bool(items.contains(&text("P")))),
        ] {
            let got = one(&db, &format!("{call} RETURN {f} AS r")).await.ok();
            changed.check(&format!("{column}: {f}"), &w, got.as_ref());
        }
    }
    changed.finish();
    Ok(())
}

/// An untyped output of a registered procedure keeps each value.
#[tokio::test]
async fn untyped_procedure_output_keeps_the_value() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let values = awkward();
    db.procedure_registry().register(RegisteredProcedure {
        name: "test.any".to_owned(),
        params: vec![],
        outputs: ["k", "p"]
            .into_iter()
            .map(|name| ProcedureOutput {
                name: name.to_owned(),
                output_type: ProcedureValueType::Any,
            })
            .collect(),
        data: values
            .iter()
            .enumerate()
            .map(|(i, v)| {
                HashMap::from([
                    ("k".to_owned(), Value::Int(i as i64)),
                    ("p".to_owned(), v.clone()),
                ])
            })
            .collect(),
    });
    let mut changed = Changed::default();
    for q in [
        "CALL test.any() YIELD k, p RETURN k, p",
        "UNWIND [1] AS i CALL test.any() YIELD k, p RETURN k, p",
        "CALL test.any() YIELD k, p WITH k, [p] AS ps RETURN k, ps[0] AS p",
    ] {
        let got = by_key(&db, q).await?;
        for (i, v) in values.iter().enumerate() {
            changed.check(q, v, got.get(&(i as i64)));
        }
    }
    changed.finish();
    Ok(())
}

/// A script aggregate that returns a map, a list or a string returns exactly
/// that, in the projection and to the functions above it.
#[cfg(feature = "rhai-plugins")]
#[tokio::test]
async fn script_aggregate_result_keeps_the_value() -> Result<()> {
    use uni_plugin::{Capability, CapabilitySet};

    const PLUGIN: &str = r#"
        fn uni_manifest() {
            #{
                id: "vt",
                version: "0.1.0",
                determinism: "pure",
                aggregate_fns: [
                    #{ name: "stats", args: ["string"], returns: "map", state: "map" },
                    #{ name: "all", args: ["string"], returns: "any", state: "map" },
                    #{ name: "last", args: ["string"], returns: "any", state: "map" },
                ],
            }
        }
        fn stats_init() { #{ xs: [] } }
        fn stats_accumulate(s, x) { s.xs.push(x); s }
        fn stats_merge(a, b) { a.xs += b.xs; a }
        fn stats_finalize(s) { #{ n: s.xs.len(), mean: 1.0, first: s.xs[0], none: () } }
        fn all_init() { #{ xs: [] } }
        fn all_accumulate(s, x) { s.xs.push(x); s }
        fn all_merge(a, b) { a.xs += b.xs; a }
        fn all_finalize(s) { s.xs }
        fn last_init() { #{ xs: [] } }
        fn last_accumulate(s, x) { s.xs.push(x); s }
        fn last_merge(a, b) { a.xs += b.xs; a }
        fn last_finalize(s) { s.xs[s.xs.len() - 1] }
    "#;
    let db = Uni::in_memory().build().await?;
    let loader = uni_plugin_rhai::RhaiLoader::new();
    let caps = CapabilitySet::from_iter_of([Capability::AggregateFn]);
    db.load_rhai_plugin(&loader, PLUGIN, &caps)?;
    let mut changed = Changed::default();
    let source = "UNWIND ['[1,2]', '\"x\"'] AS x WITH x ORDER BY x DESC";
    for (expr, want) in [
        (
            "vt.stats(x)",
            map([
                ("n", Value::Int(2)),
                ("mean", Value::Float(1.0)),
                ("first", text("[1,2]")),
                ("none", Value::Null),
            ]),
        ),
        ("vt.all(x)", Value::List(vec![text("[1,2]"), text("\"x\"")])),
        ("size(vt.all(x))", Value::Int(2)),
        ("vt.last(x)", text("\"x\"")),
        ("size(vt.last(x))", Value::Int(3)),
    ] {
        let q = format!("{source} RETURN {expr} AS r");
        match one(&db, &q).await {
            Ok(got) => changed.check(&q, &want, Some(&got)),
            Err(e) => changed.0.push(format!("{q} failed: {e:#}")),
        }
    }
    changed.finish();
    Ok(())
}

/// A list of small integers is not a byte string, wherever it is read:
/// `[2, 5]` came back as 5, and `[0, 1]` as null.
#[tokio::test]
async fn a_small_integer_list_is_not_bytes() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let lists = [ints(&[2, 5]), ints(&[0, 1]), ints(&[256, 5]), ints(&[])];
    let tx = db.session().tx().await?;
    for (i, xs) in lists.iter().enumerate() {
        tx.execute_with("CREATE (:A {k: $k})-[:R {k: $k, xs: $xs}]->(:B {k: $k, xs: $xs})")
            .param("k", Value::Int(i as i64))
            .param("xs", xs.clone())
            .run()
            .await?;
    }
    tx.commit().await?;
    let mut changed = Changed::default();
    for flushed in [false, true] {
        if flushed {
            db.flush().await?;
        }
        for q in [
            "MATCH (:A)-[:R]->(b) RETURN b.k AS k, b.xs AS p",
            "MATCH (:A)-[]->(b) RETURN b.k AS k, b.xs AS p",
            "MATCH (:A)-[:R*1..1]->(b) RETURN b.k AS k, b.xs AS p",
            "MATCH (a:A) WITH a, [(a)-[:R]->(b) | b.xs] AS l RETURN a.k AS k, l[0] AS p",
            "MATCH (a:A) WITH a, [(a)-[r:R]->() | r.xs] AS l RETURN a.k AS k, l[0] AS p",
            "MATCH ()-[r:R]->() RETURN r.k AS k, r.xs AS p",
        ] {
            let got = by_key(&db, q).await?;
            for (i, xs) in lists.iter().enumerate() {
                let route = format!("{q} (flushed: {flushed})");
                changed.check(&route, xs, got.get(&(i as i64)));
            }
        }
    }
    changed.finish();
    Ok(())
}

/// The query the 7.0.0 release notes give for finding values an earlier
/// release stored as another type lists exactly the values that are not text.
#[tokio::test]
async fn the_release_notes_query_finds_values_that_are_not_text() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let values: Vec<Value> = awkward().into_iter().filter(storable).collect();
    seed(&db, &values).await?;
    for flushed in [false, true] {
        if flushed {
            db.flush().await?;
        }
        let rows = db
            .session()
            .query(
                "MATCH (n:Src) WHERE n.p IS NOT NULL AND (n.p STARTS WITH '') IS NULL \
                 RETURN n.k AS k, n.p AS p",
            )
            .await?;
        let mut found: Vec<i64> = rows
            .rows()
            .iter()
            .filter_map(|r| r.value("k").and_then(Value::as_i64))
            .collect();
        found.sort_unstable();
        let want: Vec<i64> = values
            .iter()
            .enumerate()
            .filter(|(_, v)| !matches!(v, Value::String(_)))
            .map(|(i, _)| i as i64)
            .collect();
        assert_eq!(found, want, "flushed: {flushed}");
    }
    Ok(())
}
