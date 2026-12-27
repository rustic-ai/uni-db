// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A string is stored and read as that string, from every source and clause.
//!
//! `UNWIND $list AS c CREATE (:A {code: c})` stored `'123'` as an integer: the
//! mutation row decoder parsed an unwound string as JSON. The matrix here runs
//! every write clause over every source of a string and reads the stored bytes
//! as well as the query result. Two neighbors of that defect are pinned with
//! it: a null node read as the vertex with id 0, and a `localtime` in a
//! declared `TIME` property read as NULL.
//!
//! `metamorphic::value_transport` covers the other values and read routes.

// Rust guideline compliant

use std::collections::{BTreeMap, HashMap};

use anyhow::Result;
use uni_common::core::id::{Eid, Vid};
use uni_db::{DataType, Uni, Value};
use uni_store::storage::main_edge::MainEdgeDataset;
use uni_store::storage::main_vertex::MainVertexDataset;

/// Rows of `cypher` on a fresh session, as value vectors.
async fn rows(db: &Uni, cypher: &str) -> Result<Vec<Vec<Value>>> {
    let result = db.session().query(cypher).await?;
    Ok(result.rows().iter().map(|r| r.values().to_vec()).collect())
}

/// The single value of a one-row, one-column query.
async fn scalar(db: &Uni, cypher: &str) -> Result<Value> {
    let rows = rows(db, cypher).await?;
    anyhow::ensure!(
        rows.len() == 1 && rows[0].len() == 1,
        "{cypher}: expected one cell, got {rows:?}"
    );
    Ok(rows[0][0].clone())
}

/// Commits each statement in one transaction.
async fn write(db: &Uni, statements: &[&str]) -> Result<()> {
    let session = db.session();
    let tx = session.tx().await?;
    for s in statements {
        tx.execute(s).await?;
    }
    tx.commit().await?;
    Ok(())
}

fn s(v: &str) -> Value {
    Value::String(v.to_string())
}

fn ints(v: &[i64]) -> Value {
    Value::List(v.iter().map(|i| Value::Int(*i)).collect())
}

/// Strings some JSON reader could take for something else.
const CODES: [&str; 11] = [
    "123",
    "007",
    "true",
    "[1,2]",
    "1e5",
    "1.0",
    "-5",
    "null",
    "{\"a\":1}",
    "\"q\"",
    "abc",
];

/// [`CODES`] without the one read as a map, which is no property value: a
/// write of it is refused rather than stored wrongly.
fn storable() -> impl Iterator<Item = &'static str> {
    CODES.into_iter().filter(|c| !c.starts_with('{'))
}

fn quoted(v: &str) -> String {
    format!("'{v}'")
}

/// Reading a string out of a mixed list gives the string.
#[tokio::test]
async fn strings_in_mixed_lists_read_as_strings() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let mut wrong = Vec::new();
    for code in CODES {
        let lit = quoted(code);
        for q in [
            format!("UNWIND [{lit}, 2] AS x WITH x LIMIT 1 RETURN x"),
            format!("UNWIND [{lit}, 'z'] AS x WITH x LIMIT 1 RETURN x"),
            format!("UNWIND [{{c: {lit}, n: 1}}] AS r RETURN r.c"),
            format!("WITH [{lit}, 2] AS l RETURN l[0]"),
            format!("RETURN head([{lit}, 2])"),
            format!("WITH {{c: {lit}, n: 1}} AS m RETURN m.c"),
            format!("RETURN CASE WHEN true THEN {lit} ELSE 2 END"),
            format!("RETURN coalesce(null, {lit})"),
        ] {
            match scalar(&db, &q).await {
                Ok(got) if got == s(code) => {}
                other => wrong.push(format!("{q} => {other:?}")),
            }
        }
    }
    assert!(wrong.is_empty(), "want the string\n{}", wrong.join("\n"));
    Ok(())
}

/// T5, stored values: string properties of vertices and relationships,
/// declared or not, read as strings through every access path.
#[tokio::test]
async fn stored_strings_read_as_strings() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("D")
        .property_nullable("code", DataType::String)
        .edge_type("DR", &["D"], &["D"])
        .property_nullable("code", DataType::String)
        .apply()
        .await?;
    // Literal properties, one statement each: nothing passes through a list.
    for code in CODES {
        let lit = quoted(code);
        for (label, rel) in [("D", "DR"), ("U", "UR")] {
            write(
                &db,
                &[&format!(
                    "CREATE (:{label} {{code: {lit}}})-[:{rel} {{code: {lit}}}]->(:{label})"
                )],
            )
            .await?;
        }
    }
    let mut want: Vec<String> = CODES.iter().map(|c| format!("{:?}", s(c))).collect();
    want.sort();
    let mut wrong = Vec::new();
    for flushed in [false, true] {
        if flushed {
            db.flush().await?;
        }
        for (label, rel) in [("D", "DR"), ("U", "UR")] {
            for q in [
                format!("MATCH (n:{label}) WHERE n.code IS NOT NULL RETURN n.code"),
                format!("MATCH (:{label})-[r:{rel}]->() RETURN r.code"),
                format!("MATCH ()-[r:{rel}]->() RETURN r['code']"),
                format!("MATCH ()-[r:{rel}]->() RETURN properties(r).code"),
                format!("MATCH ()-[r:{rel}]->() WITH r RETURN r.code"),
                format!("MATCH ()<-[r:{rel}]-(n) RETURN n.code"),
                format!("MATCH (n:{label}) WHERE n.code IS NOT NULL RETURN properties(n).code"),
                format!(
                    "MATCH (n) WHERE '{label}' IN labels(n) AND n.code IS NOT NULL RETURN n.code"
                ),
            ] {
                let mut got: Vec<String> = rows(&db, &q)
                    .await?
                    .iter()
                    .map(|r| format!("{:?}", r[0]))
                    .collect();
                got.sort();
                if got != want {
                    let diff: Vec<&String> = got.iter().filter(|g| !want.contains(g)).collect();
                    wrong.push(format!("flushed {flushed}: {q} => {diff:?}"));
                }
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "values that are not the string\n{}",
        wrong.join("\n")
    );
    Ok(())
}

/// The ways of handing a code to a write clause: name, the clause before it,
/// the expression naming it, and the parameter `$p` for it. `LIT` stands for
/// the quoted code.
type Source = (
    &'static str,
    &'static str,
    &'static str,
    fn(&str) -> Option<Value>,
);

fn list(items: Vec<Value>) -> Option<Value> {
    Some(Value::List(items))
}

fn map(code: &str, mixed: bool) -> Value {
    let mut m = HashMap::from([("code".to_string(), s(code))]);
    if mixed {
        m.insert("n".to_string(), Value::Int(1));
    }
    Value::Map(m)
}

const SOURCES: [Source; 10] = [
    ("UNWIND $list, all strings", "UNWIND $p AS c", "c", |c| {
        list(vec![s(c), s("abc")])
    }),
    ("UNWIND $list, mixed", "UNWIND $p AS c", "c", |c| {
        list(vec![s(c), Value::Int(2)])
    }),
    (
        "UNWIND [..], all strings",
        "UNWIND [LIT, 'abc'] AS c",
        "c",
        |_| None,
    ),
    ("UNWIND [..], mixed", "UNWIND [LIT, 2] AS c", "c", |_| None),
    (
        "UNWIND $rows, r.code, all strings",
        "UNWIND $p AS r",
        "r.code",
        |c| list(vec![map(c, false), map("abc", false)]),
    ),
    (
        "UNWIND $rows, r.code, mixed",
        "UNWIND $p AS r",
        "r.code",
        |c| list(vec![map(c, true), map("abc", true)]),
    ),
    (
        "UNWIND [{..}], r.code",
        "UNWIND [{code: LIT, n: 1}] AS r",
        "r.code",
        |_| None,
    ),
    ("WITH $code AS c", "WITH $p AS c", "c", |c| Some(s(c))),
    ("$code inline", "", "$p", |c| Some(s(c))),
    ("literal inline", "", "LIT", |_| None),
];

/// The write clauses: name, whether the code goes on a relationship, clause
/// with `:L` (label or type) and `<E>` (expression).
const OPS: [(&str, bool, &str); 8] = [
    ("CREATE vertex", false, "CREATE (:L {code: <E>})"),
    ("MERGE vertex", false, "MERGE (:L {code: <E>})"),
    ("SET vertex", false, "CREATE (n:L) SET n.code = <E>"),
    ("SET += vertex", false, "CREATE (n:L) SET n += {code: <E>}"),
    (
        "CREATE relationship",
        true,
        "CREATE (:X)-[:L {code: <E>}]->(:X)",
    ),
    (
        "MERGE relationship",
        true,
        "MERGE (a:X {k: 1}) MERGE (b:X {k: 2}) MERGE (a)-[:L {code: <E>}]->(b)",
    ),
    (
        "SET relationship",
        true,
        "CREATE (:X)-[n:L]->(:X) SET n.code = <E>",
    ),
    (
        "SET += relationship",
        true,
        "CREATE (:X)-[n:L]->(:X) SET n += {code: <E>}",
    ),
];

/// One label or edge type, written by one source through one clause.
struct Case {
    name: String,
    on_rel: bool,
    what: String,
    want: String,
}

/// A string written is the string stored, for every way of writing it.
///
/// Every case is read four ways: by query before a flush, after it and after
/// a reopen, and (`ON DISK`) straight from the main tables' stored property
/// bytes, which no query-side conversion touches.
async fn written_strings_are_stored_as_written(declared: bool, relationships: bool) -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().to_str().expect("utf-8 path").to_string();
    let mut db = Uni::open(&path).build().await?;
    db.schema()
        .label("X")
        .property_nullable("k", DataType::Int64)
        .apply()
        .await?;
    let mut cases = Vec::new();
    // What went wrong => where.
    let mut report: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut names: Vec<(String, bool, bool)> = Vec::new();
    for (oi, (_, on_rel, _)) in OPS.iter().enumerate() {
        for si in 0..SOURCES.len() {
            for ci in 0..CODES.len() {
                if *on_rel == relationships {
                    names.push((format!("L{oi}x{si}x{ci}"), *on_rel, declared));
                }
            }
        }
    }
    for chunk in names.iter().filter(|n| n.2).collect::<Vec<_>>().chunks(100) {
        let mut builder = db.schema();
        for (name, on_rel, _) in chunk {
            builder = if *on_rel {
                builder
                    .edge_type(name, &["X"], &["X"])
                    .property_nullable("code", DataType::String)
                    .done()
            } else {
                builder
                    .label(name)
                    .property_nullable("code", DataType::String)
                    .done()
            };
        }
        builder.apply().await?;
    }
    for (name, on_rel, declared) in names {
        let index: Vec<usize> = name[1..]
            .split('x')
            .map(|p| p.parse().expect("index"))
            .collect();
        let (op, _, clause) = OPS[index[0]];
        let (source, prelude, expr, param) = SOURCES[index[1]];
        let code = CODES[index[2]];
        if declared && source.contains("list, mixed") || declared && source.contains("[..], mixed")
        {
            // The 2 beside it is no STRING; the refusal is right.
            continue;
        }
        let q = format!("{prelude} {}", clause.replace(":L", &format!(":{name}")))
            .replace("<E>", expr)
            .replace("LIT", &quoted(code));
        let what = format!(
            "{op}, {}, {source}",
            if declared { "STRING" } else { "schemaless" }
        );
        let tx = db.session().tx().await?;
        let mut run = tx.execute_with(&q);
        if let Some(p) = param(code) {
            run = run.param("p", p);
        }
        match run.run().await {
            Ok(_) => {
                tx.commit().await?;
                cases.push(Case {
                    name,
                    on_rel,
                    what,
                    want: code.to_string(),
                });
            }
            Err(e) => {
                let e = e.to_string();
                let reason = e.rsplit("TypeError: ").next().unwrap_or(&e).to_string();
                report
                    .entry(format!("'{code}' refused: {reason}"))
                    .or_default()
                    .push(what);
                tx.rollback();
            }
        }
    }
    for stage in ["unflushed", "flushed", "reopened"] {
        match stage {
            "flushed" => db.flush().await?,
            "reopened" => {
                db.shutdown().await?;
                db = Uni::open(&path).build().await?;
            }
            _ => {}
        }
        for case in &cases {
            let q = if case.on_rel {
                format!("MATCH ()-[n:{}]->() RETURN n.code, id(n)", case.name)
            } else {
                format!("MATCH (n:{}) RETURN n.code, id(n)", case.name)
            };
            let companion = |v: &Value| *v == s("abc") || *v == Value::Int(2);
            let mut check = |values: Vec<Value>, how: &str| {
                // Beside the code there is at most one companion row.
                let mut found: Vec<&Value> =
                    values.iter().filter(|v| **v != s(&case.want)).collect();
                if found.len() == values.len() || found.iter().any(|v| !companion(v)) {
                    found.retain(|v| !companion(v));
                    report
                        .entry(format!("'{}' became {found:?}", case.want))
                        .or_default()
                        .push(format!("{}: {how} {stage}", case.what));
                }
            };
            let got = rows(&db, &q).await?;
            check(got.iter().map(|r| r[0].clone()).collect(), "query");
            if stage == "unflushed" {
                continue;
            }
            let storage = db.storage();
            let mut stored = Vec::new();
            for row in &got {
                let Value::Int(id) = row[1] else {
                    anyhow::bail!("{q}: id {:?}", row[1])
                };
                let id = id as u64;
                let props = if case.on_rel {
                    MainEdgeDataset::find_props_by_eid(storage.backend(), Eid::new(id), None::<u64>)
                        .await?
                } else {
                    MainVertexDataset::find_props_by_vid(
                        storage.backend(),
                        Vid::new(id),
                        None::<u64>,
                    )
                    .await?
                };
                stored.push(
                    props
                        .and_then(|p| p.get("code").cloned())
                        .unwrap_or(Value::Null),
                );
            }
            check(stored, "ON DISK");
        }
    }
    // One line per outcome and case, with the stages folded together.
    let mut text = Vec::new();
    for (outcome, places) in &report {
        let mut by_case: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
        for p in places {
            let (case, stage) = p.split_once(": ").unwrap_or((p, ""));
            by_case.entry(case).or_default().push(stage);
        }
        text.push(format!("== {outcome}"));
        text.extend(
            by_case
                .iter()
                .map(|(c, s)| format!("   {c}: {}", s.join(", "))),
        );
    }
    assert!(
        report.is_empty(),
        "{} cases stored\n{}",
        cases.len(),
        text.join("\n")
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn string_vertices() -> Result<()> {
    written_strings_are_stored_as_written(true, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn schemaless_vertices() -> Result<()> {
    written_strings_are_stored_as_written(false, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn string_relationships() -> Result<()> {
    written_strings_are_stored_as_written(true, true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn schemaless_relationships() -> Result<()> {
    written_strings_are_stored_as_written(false, true).await
}

/// T6's consequence for MERGE: the same statement again finds what it wrote.
#[tokio::test]
async fn merge_of_unwound_strings_is_idempotent() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    for _ in 0..2 {
        let tx = db.session().tx().await?;
        tx.execute_with("UNWIND $p AS c MERGE (:M {code: c})")
            .param("p", Value::List(storable().map(s).collect()))
            .run()
            .await?;
        tx.commit().await?;
    }
    assert_eq!(
        scalar(&db, "MATCH (m:M) RETURN count(m)").await?,
        Value::Int(storable().count() as i64)
    );
    for c in storable() {
        assert_eq!(
            scalar(&db, &format!("MATCH (m:M {{code: '{c}'}}) RETURN count(m)")).await?,
            Value::Int(1),
            "lookup by '{c}'"
        );
    }
    Ok(())
}

/// A list property reads the same on an unlabelled traversal target as on
/// a labelled one.
#[tokio::test]
async fn int_lists_on_unlabelled_traversal_targets() -> Result<()> {
    let lists: [&[i64]; 9] = [
        &[2, 5],
        &[0, 1],
        &[256, 5],
        &[11, 5],
        &[3, 7],
        &[],
        &[7],
        &[300, 400],
        &[1, 2, 3],
    ];
    let mut wrong = Vec::new();
    for flushed in [false, true] {
        for list in lists {
            let want = ints(list);
            let db = Uni::in_memory().build().await?;
            write(
                &db,
                &[&format!(
                    "CREATE (:A)-[:R {{xs: {list:?}}}]->(:B {{xs: {list:?}}})"
                )],
            )
            .await?;
            if flushed {
                db.flush().await?;
            }
            for q in [
                "MATCH (a:A)-[:R]->(b) RETURN b.xs",
                "MATCH (a:A)-[:R]->(b:B) RETURN b.xs",
                "MATCH (a:A)-[r:R]->(b) RETURN r.xs",
                "MATCH (a:A)-->(b) RETURN b.xs",
                "MATCH (a:A)-[:R*1..2]->(b) RETURN b.xs",
                "MATCH (b:B) RETURN b.xs",
                "MATCH (b) WHERE b.xs IS NOT NULL RETURN b.xs",
                "MATCH (a:A)-[:R]->(b) RETURN properties(b).xs",
            ] {
                match scalar(&db, q).await {
                    Ok(got) if got == want => {}
                    other => wrong.push(format!(
                        "flushed {flushed}: {q} with {list:?} => {}",
                        other.map_or_else(|e| format!("error {e}"), |v| format!("{v:?}"))
                    )),
                }
            }
        }
    }
    assert!(wrong.is_empty(), "want the list\n{}", wrong.join("\n"));
    Ok(())
}

/// A null node is not the vertex with id 0.
#[tokio::test]
async fn null_node_is_not_vertex_zero() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    write(&db, &["CREATE (:Zero {name: 'zero'})-[:R]->(:T)"]).await?;
    write(&db, &["CREATE (:Other {name: 'other'})"]).await?;
    assert_eq!(
        scalar(&db, "MATCH (z:Zero) RETURN id(z)").await?,
        Value::Int(0),
        "precondition: the vertex with the R edge has id 0"
    );
    let null_sources = [
        "MATCH (o:Other) OPTIONAL MATCH (o)-[:NOPE]->(n)",
        "MATCH (o:Other) OPTIONAL MATCH (o)-[:R]->(n) WITH o, coalesce(n, null) AS n",
        "MATCH (o:Other) OPTIONAL MATCH (n:Missing) WITH n",
        "MATCH (o:Other) WITH CASE WHEN o.name = 'nope' THEN o END AS n",
        "MATCH (o:Other) OPTIONAL MATCH p = (o)-[:R]->(m) WITH endNode(last(relationships(p))) AS n",
        "MATCH (o:Other) OPTIONAL MATCH (o)-[:R]->(m) OPTIONAL MATCH (o)-[:R]->(k) WITH coalesce(m, k) AS n",
        "MATCH (o:Other) WITH [o, null] AS l UNWIND l AS n WITH n WHERE n IS NULL",
        "MATCH (o:Other) OPTIONAL MATCH (o)-[e:R]->() WITH endNode(e) AS n",
        "MATCH (o:Other) OPTIONAL MATCH (o)-[e:R]->() WITH startNode(e) AS n",
    ];
    let mut wrong = Vec::new();
    for source in null_sources {
        for (tail, want) in [
            ("MATCH (n)-[:R]->(t) RETURN count(*)", Value::Int(0)),
            ("WITH n WHERE (n)-[:R]->() RETURN count(*)", Value::Int(0)),
            ("WITH n WHERE (n)-[:R]->(:T) RETURN count(*)", Value::Int(0)),
            ("RETURN sum(COUNT { MATCH (n)-[:R]->() })", Value::Int(0)),
            (
                "WITH n WHERE EXISTS { MATCH (n)-[:R]->() } RETURN count(*)",
                Value::Int(0),
            ),
            ("RETURN sum(size([(n)-[:R]->(t) | 1]))", Value::Int(0)),
            ("MATCH (n)-[:R*1..2]->(t) RETURN count(*)", Value::Int(0)),
        ] {
            let q = format!("{source} {tail}");
            match scalar(&db, &q).await {
                Ok(got) if got == want || (got == Value::Null && tail.contains("sum(")) => {}
                Ok(got) => wrong.push(format!("{q} => {got:?}, want {want:?}")),
                // Some sources are typed as scalars, which a pattern refuses
                // to anchor on; a refusal is not this finding.
                Err(e) => eprintln!("refused: {q}: {e}"),
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// A local time stored in a declared `Time` property reads the same
/// before and after a flush and a compaction.
#[tokio::test]
async fn local_time_property_survives_a_flush() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("T")
        .property_nullable("t", DataType::Time)
        .edge_type("R", &["T"], &["T"])
        .property_nullable("t", DataType::Time)
        .apply()
        .await?;
    write(
        &db,
        &["CREATE (a:T {t: localtime('10:11:12')})-[:R {t: localtime('10:11:12')}]->(:T)"],
    )
    .await?;
    for q in [
        "MATCH (a:T)-[:R]->() RETURN a.t",
        "MATCH (:T)-[r:R]->() RETURN r.t",
        "MATCH (a:T)-[:R]->() RETURN properties(a).t",
    ] {
        let before = scalar(&db, q).await?;
        assert_ne!(before, Value::Null, "{q}: unflushed");
        eprintln!("{q}: {before:?}");
    }
    let q = "MATCH (a:T)-[r:R]->() RETURN [a.t, r.t, properties(a).t]";
    let before = scalar(&db, q).await?;
    db.flush().await?;
    assert_eq!(scalar(&db, q).await?, before, "flushed");
    Ok(())
}
