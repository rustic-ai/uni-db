// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Two keys collide exactly when openCypher's `=` holds between them.

// Rust guideline compliant

use std::collections::HashMap;

use anyhow::Result;
use uni_common::core::schema::{ConstraintTarget, PointType};
use uni_db::{DataType, Uni, Value};

use super::{scalar, unique, verdict, write};

/// `(expression, expression, equal)`. Each side is stored in a column that
/// takes any value.
const PAIRS: &[(&str, &str, bool)] = &[
    ("1", "1.0", true),
    ("1", "2", false),
    ("1", "'1'", false),
    ("true", "'true'", false),
    ("0.0", "-0.0", true),
    ("0", "-0.0", true),
    // Numbers compare exactly: 2^53 + 1 is not the float 2^53.
    ("9007199254740993", "9007199254740992.0", false),
    ("9007199254740992", "9007199254740992.0", true),
    // NaN equals nothing, itself included.
    ("0.0 / 0.0", "0.0 / 0.0", false),
    ("[0.0 / 0.0]", "[0.0 / 0.0]", false),
    ("'a'", "'A'", false),
    ("'a'", "'a'", true),
    ("''", "''", true),
    ("'a|b'", "'a'", false),
    // One text in two Unicode normalization forms.
    ("'\u{e9}'", "'e\u{301}'", false),
    ("[1, 2]", "[1.0, 2]", true),
    ("[1, [2, 3]]", "[1, [2, 3.0]]", true),
    ("[1, [2, 3]]", "[1, [2, 4]]", false),
    ("[1, 2]", "[2, 1]", false),
    ("[[1], [2]]", "[[1, 2]]", false),
    ("['1']", "[1]", false),
    // A list that holds null is not equal to itself.
    ("[1, null]", "[1, null]", false),
    ("date('2020-01-01')", "date('2020-01-01')", true),
    ("date('2020-01-01')", "date('2020-01-02')", false),
    ("date('2020-01-01')", "'2020-01-01'", false),
    (
        "localdatetime('2020-01-01T00:00:00')",
        "date('2020-01-01')",
        false,
    ),
    ("time('10:00:00Z')", "time('10:00:00Z')", true),
    // Zoned values compare by instant, also inside a list.
    ("time('10:00:00Z')", "time('11:00:00+01:00')", true),
    ("time('10:00:00Z')", "time('10:00:00+01:00')", false),
    ("localtime('10:00:00')", "time('10:00:00Z')", false),
    (
        "localdatetime('2020-01-01T10:00:00')",
        "datetime('2020-01-01T10:00:00Z')",
        false,
    ),
    (
        "[datetime('2020-01-01T10:00:00Z')]",
        "[datetime('2020-01-01T11:00:00+01:00')]",
        true,
    ),
    ("duration('P1D')", "duration('P1D')", true),
    ("duration('P1D')", "duration('PT24H')", false),
    ("point({x: 1.0, y: 2.0})", "point({x: 1.0, y: 2.0})", true),
    ("point({x: 1.0, y: 2.0})", "point({x: 2.0, y: 1.0})", false),
];

/// Zoned datetimes at one instant, and at two.
const ZONED: &[(&str, &str)] = &[
    (
        "datetime('2020-01-01T10:00:00Z')",
        "datetime('2020-01-01T10:00:00Z')",
    ),
    (
        "datetime('2020-01-01T10:00:00Z')",
        "datetime('2020-01-01T11:00:00+01:00')",
    ),
    (
        "datetime('2020-01-01T10:00:00Z')",
        "datetime('2020-01-01T10:00:00+01:00')",
    ),
];

/// Two values of a column of one type, and whether they are equal.
struct Case {
    data_type: DataType,
    a: String,
    b: String,
    equal: bool,
}

impl Case {
    fn new(data_type: DataType, a: &str, b: &str, equal: bool) -> Self {
        Self {
            data_type,
            a: a.to_string(),
            b: b.to_string(),
            equal,
        }
    }
}

async fn run(db: &Uni, cypher: &str, v: &Value) -> Result<()> {
    let tx = db.session().tx().await?;
    tx.execute_with(cypher).param("v", v.clone()).run().await?;
    tx.commit().await?;
    Ok(())
}

/// Stores `a` of every case and tries `b` beside it on each path: a vertex, an
/// edge, a batch, a bulk load, and the constraint declared over both. Every
/// case has labels and edge types of its own in one database.
async fn check(cases: &[Case]) -> Result<()> {
    let calc = Uni::in_memory().build().await?;
    let mut values = Vec::new();
    for case in cases {
        values.push((
            scalar(&calc, &format!("RETURN {} AS v", case.a)).await?,
            scalar(&calc, &format!("RETURN {} AS v", case.b)).await?,
        ));
    }
    let mut wrong = Vec::new();
    for flushed in [false, true] {
        let db = Uni::in_memory().build().await?;
        let mut schema = db.schema().label("X").done();
        // `P` and `E` have the constraint from the start, `Q` and `F` get it
        // once both values are stored.
        for (i, case) in cases.iter().enumerate() {
            for name in ["P", "Q"] {
                schema = schema
                    .label(&format!("{name}{i}"))
                    .property_nullable("v", case.data_type.clone())
                    .done();
            }
            for name in ["E", "F"] {
                schema = schema
                    .edge_type(&format!("{name}{i}"), &["X"], &["X"])
                    .property_nullable("v", case.data_type.clone())
                    .done();
            }
        }
        schema.apply().await?;
        write(&db, &["CREATE (:X)"]).await?;
        let vertex = |label: &str, i: usize| format!("CREATE (:{label}{i} {{v: $v}})");
        let edge =
            |name: &str, i: usize| format!("MATCH (x:X) CREATE (x)-[:{name}{i} {{v: $v}}]->(x)");
        for (i, (a, b)) in values.iter().enumerate() {
            db.schema_manager().add_constraint(unique(
                &format!("p{i}"),
                ConstraintTarget::Label(format!("P{i}")),
            ))?;
            db.schema_manager().add_constraint(unique(
                &format!("e{i}"),
                ConstraintTarget::EdgeType(format!("E{i}")),
            ))?;
            run(&db, &vertex("P", i), a).await?;
            run(&db, &edge("E", i), a).await?;
            for v in [a, b] {
                run(&db, &vertex("Q", i), v).await?;
                run(&db, &edge("F", i), v).await?;
            }
        }
        if flushed {
            db.flush().await?;
        }
        for (i, (case, (_, b))) in cases.iter().zip(&values).enumerate() {
            let props = || HashMap::from([("v".to_string(), b.clone())]);
            let label = format!("P{i}");
            let mut out = Vec::new();
            let tx = db.session().tx().await?;
            let batch = tx.bulk_insert_vertices(&label, vec![props()]).await;
            out.push(("batch", verdict(batch)?));
            tx.rollback();
            let tx = db.session().tx().await?;
            let mut bulk = tx.bulk_writer().build()?;
            out.push((
                "bulk",
                verdict(bulk.insert_vertices(&label, vec![props()]).await)?,
            ));
            bulk.abort().await?;
            tx.rollback();
            out.push(("vertex", verdict(run(&db, &vertex("P", i), b).await)?));
            out.push(("edge", verdict(run(&db, &edge("E", i), b).await)?));
            for (what, ddl) in [
                (
                    "declare vertex",
                    format!("CREATE CONSTRAINT q{i} ON (n:Q{i}) ASSERT n.v IS UNIQUE"),
                ),
                (
                    "declare edge",
                    format!("CREATE CONSTRAINT f{i} ON ()-[r:F{i}]-() ASSERT r.v IS UNIQUE"),
                ),
            ] {
                out.push((what, verdict(write(&db, &[&ddl]).await)?));
            }
            for (path, accepted) in out {
                if accepted == case.equal {
                    wrong.push(format!(
                        "{} beside {} ({:?}), {path}, flushed {flushed}: {}",
                        case.a,
                        case.b,
                        case.data_type,
                        if accepted { "accepted" } else { "refused" }
                    ));
                }
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}

/// Each pair collides on every path exactly when its two sides are equal.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn keys_collide_exactly_when_equal() -> Result<()> {
    let calc = Uni::in_memory().build().await?;
    let mut cases = Vec::new();
    for (a, b, equal) in PAIRS {
        // The engine's own `=` agrees with the table, with two exceptions of its
        // own: it compares zoned values inside a list by offset too, unlike the
        // same values outside one, and gives null for two 2-D points, for the
        // `z` they lack.
        if !a.starts_with("[datetime") && !a.starts_with("point") {
            let says = scalar(&calc, &format!("RETURN {a} = {b} AS v")).await?;
            assert_eq!(says == Value::Bool(true), *equal, "{a} = {b}: {says:?}");
        }
        cases.push(Case::new(DataType::CypherValue, a, b, *equal));
    }
    check(&cases).await
}

/// Zoned datetimes follow the language's own `=`, in a typed column and an
/// untyped one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn zoned_datetimes_collide_as_they_compare() -> Result<()> {
    let calc = Uni::in_memory().build().await?;
    let mut cases = Vec::new();
    for (a, b) in ZONED {
        let equal = scalar(&calc, &format!("RETURN {a} = {b} AS v")).await? == Value::Bool(true);
        for data_type in [DataType::CypherValue, DataType::DateTime] {
            cases.push(Case::new(data_type, a, b, equal));
        }
    }
    assert!(cases[2].equal, "one instant in two zones is one value");
    check(&cases).await
}

/// A value collides with itself in a column of every type that stores it in
/// another form, before and after the flush that converts it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn typed_columns_collide_after_conversion() -> Result<()> {
    let cases: Vec<Case> = [
        (DataType::Float32, "0.1", "0.1", true),
        (DataType::Float64, "1", "1.0", true),
        (DataType::Float64, "0.0", "-0.0", true),
        (DataType::Float64, "0.0 / 0.0", "0.0 / 0.0", false),
        (
            DataType::Date,
            "date('2020-01-01')",
            "date('2020-01-01')",
            true,
        ),
        (
            DataType::Timestamp,
            "datetime('2020-01-01T10:00:00Z')",
            "datetime('2020-01-01T10:00:00Z')",
            true,
        ),
        (
            DataType::Duration,
            "duration('P1D')",
            "duration('P1D')",
            true,
        ),
        (
            DataType::List(Box::new(DataType::Float64)),
            "[1, 2.5]",
            "[1.0, 2.5]",
            true,
        ),
        (
            DataType::List(Box::new(DataType::String)),
            "['a', 'b']",
            "['a|b']",
            false,
        ),
        (
            DataType::Point(PointType::Cartesian2D),
            "point({x: 1.0, y: 2.0})",
            "point({x: 1.0, y: 2.0})",
            true,
        ),
        (
            DataType::Point(PointType::Geographic),
            "point({latitude: 1.0, longitude: 2.0})",
            "point({latitude: 2.0, longitude: 1.0})",
            false,
        ),
        (
            DataType::Vector { dimensions: 2 },
            "[1.0, 0.0]",
            "[2.0, 0.0]",
            false,
        ),
        (
            DataType::Vector { dimensions: 2 },
            "[1.0, 0.0]",
            "[1.0, 0.0]",
            true,
        ),
    ]
    .into_iter()
    .map(|(t, a, b, equal)| Case::new(t, a, b, equal))
    .collect();
    check(&cases).await
}

/// The key a constraint compares and the key `DISTINCT` groups by follow one
/// rule, except where openCypher separates equality from equivalence and where
/// a zoned value is written in two offsets.
#[tokio::test]
async fn constraint_and_grouping_keys_agree() -> Result<()> {
    /// Pairs the two rules tell apart, as `(a, b, key equal, one group)`.
    const APART: &[(&str, &str, bool, bool)] = &[
        // Nothing equals null or NaN, yet DISTINCT makes one group of them.
        ("0.0 / 0.0", "0.0 / 0.0", false, true),
        ("[0.0 / 0.0]", "[0.0 / 0.0]", false, true),
        ("[1, null]", "[1, null]", false, true),
        ("{a: null}", "{a: null}", false, true),
        // One instant in two offsets: equal, and two groups.
        ("time('10:00:00Z')", "time('11:00:00+01:00')", true, false),
        (
            "datetime('2020-01-01T10:00:00Z')",
            "datetime('2020-01-01T11:00:00+01:00')",
            true,
            false,
        ),
        (
            "[datetime('2020-01-01T10:00:00Z')]",
            "[datetime('2020-01-01T11:00:00+01:00')]",
            true,
            false,
        ),
        (
            "{t: datetime('2020-01-01T10:00:00Z')}",
            "{t: datetime('2020-01-01T11:00:00+01:00')}",
            true,
            false,
        ),
    ];
    /// Nested values [`PAIRS`] does not have.
    const NESTED: &[(&str, &str, bool)] = &[
        ("{a: 1}", "{a: 1.0}", true),
        ("{a: 1, b: 2}", "{b: 2, a: 1}", true),
        ("{a: 1}", "{a: 1, b: 2}", false),
        ("{a: {b: [1, 2.0]}}", "{a: {b: [1.0, 2]}}", true),
        ("{a: {b: [1, 2.0]}}", "{a: {b: [1.0, 3]}}", false),
        ("[{a: 1}, {b: -0.0}]", "[{a: 1.0}, {b: 0}]", true),
        ("[[], [1]]", "[[1], []]", false),
        ("[true]", "['true']", false),
        ("[9007199254740993]", "[9007199254740992.0]", false),
        // Three levels and more are encoded in another form than fewer.
        ("[[[[1]]]]", "[[[[1.0]]]]", true),
        ("[[[[1]]]]", "[[[[2]]]]", false),
        ("[[[[1]]]]", "[[[1]]]", false),
        ("[1, [[[[2]]]]]", "[1.0, [[[[2.0]]]]]", true),
        ("{a: {b: {c: {d: [1]}}}}", "{a: {b: {c: {d: [1.0]}}}}", true),
        ("{a: {b: {c: {d: [1]}}}}", "{a: {b: {c: {e: [1]}}}}", false),
        ("[{a: [{b: [-0.0]}]}]", "[{a: [{b: [0]}]}]", true),
        // Both encodings are 1 KB or more, where grouping uses a digest.
        ("range(1, 500)", "[x IN range(1, 500) | x * 1.0]", true),
        ("range(1, 500)", "range(1, 499) + [501]", false),
    ];
    let db = Uni::in_memory().build().await?;
    let mut wrong = Vec::new();
    let mut found = Vec::new();
    for (a, b) in PAIRS
        .iter()
        .map(|(a, b, _)| (*a, *b))
        .chain(ZONED.iter().copied())
        .chain(NESTED.iter().map(|(a, b, _)| (*a, *b)))
        .chain(APART.iter().map(|(a, b, ..)| (*a, *b)))
    {
        let key = |v: &Value| uni_store::runtime::constraints::value_key(v);
        let left = scalar(&db, &format!("RETURN {a} AS v")).await?;
        let right = scalar(&db, &format!("RETURN {b} AS v")).await?;
        let keys_equal = key(&left).is_some() && key(&left) == key(&right);
        let groups = scalar(
            &db,
            &format!("WITH {a} AS a, {b} AS b UNWIND [a, b] AS x WITH DISTINCT x RETURN count(*)"),
        )
        .await?;
        let grouped = scalar(
            &db,
            &format!(
                "WITH {a} AS a, {b} AS b UNWIND [a, b] AS x WITH x, count(*) AS n RETURN count(*)"
            ),
        )
        .await?;
        if groups != grouped {
            wrong.push(format!(
                "{a} | {b}: DISTINCT {groups:?}, GROUP BY {grouped:?}"
            ));
        }
        let one_group = groups == Value::Int(1);
        let nested = NESTED.iter().find(|(x, y, _)| (*x, *y) == (a, b));
        if let Some((_, _, equal)) = nested
            && (*equal != keys_equal || *equal != one_group)
        {
            wrong.push(format!(
                "{a} | {b}: expected {equal}, constraint {keys_equal}, one group {one_group}"
            ));
        }
        if keys_equal != one_group && !found.contains(&(a, b, keys_equal, one_group)) {
            found.push((a, b, keys_equal, one_group));
        }
    }
    let unexpected: Vec<_> = found.iter().filter(|p| !APART.contains(p)).collect();
    let missing: Vec<_> = APART.iter().filter(|p| !found.contains(p)).collect();
    assert!(
        wrong.is_empty() && unexpected.is_empty() && missing.is_empty(),
        "{}\nunexpected differences (constraint equal, one group): {unexpected:#?}\n\
         differences that are gone: {missing:#?}",
        wrong.join("\n")
    );
    Ok(())
}
