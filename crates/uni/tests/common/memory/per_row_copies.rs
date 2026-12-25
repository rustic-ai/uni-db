//! A value that is long and read once per row is not copied once per row (#370).
//!
//! The row interpreter answered `$l[i]` by copying `$l`, so a bulk write cost
//! rows x length. Each statement here runs over [`ROWS`] rows with a parameter of
//! 1,000 and of 16,000 elements. What it allocates may grow by a few copies of
//! the parameter (converting it, planning with it), never by one per row.

// Rust guideline compliant

use std::collections::HashMap;

use uni_db::{Uni, Value};

use super::{allocated_during, exclusive};

const ROWS: i64 = 300;
const SHORT: usize = 1_000;
const LONG: usize = 16 * SHORT;

/// How many whole copies of the parameter a statement may make, however many
/// rows it has. A copy per row would be 300.
const COPIES_PER_STATEMENT: f64 = 10.0;

fn text(i: usize) -> Value {
    Value::String(format!("value-{i:08}"))
}

fn list(len: usize) -> Value {
    Value::List((0..len).map(text).collect())
}

fn map(len: usize) -> Value {
    Value::Map((0..len).map(|i| (format!("k{i}"), text(i))).collect())
}

/// Bytes one copy of the parameters allocates.
async fn copy_bytes(params: &HashMap<String, Value>) -> usize {
    allocated_during(async { drop(params.clone()) }).await.1
}

/// Bytes `statement` allocates with parameters of `len` elements, what one copy
/// of those parameters allocates, and the values it left in `:R(v)`.
async fn run(statement: &str, len: usize) -> anyhow::Result<(usize, usize, Vec<Value>)> {
    let db = Uni::in_memory().build().await?;
    let setup = db.session().tx().await?;
    setup
        .execute("UNWIND range(0, 299) AS i CREATE (:Seed {i: i, v: 'old'}), (:R {i: -1 - i})")
        .await?;
    setup.commit().await?;
    let params = HashMap::from([
        (
            "i".to_string(),
            Value::List((0..ROWS).map(Value::Int).collect()),
        ),
        ("l".to_string(), list(len)),
        ("m".to_string(), map(len)),
    ]);
    let copy = copy_bytes(&params).await;

    let tx = db.session().tx().await?;
    let mut call = tx.execute_with(statement);
    for (name, value) in params {
        call = call.param(name, value);
    }
    let (outcome, bytes) = allocated_during(call.run()).await;
    outcome.map_err(|e| anyhow::anyhow!("{statement}: {e}"))?;
    tx.commit().await?;

    let rows = db
        .session()
        .query("MATCH (r:R) WHERE r.v IS NOT NULL RETURN r.i AS i, r.v AS v ORDER BY i")
        .await?;
    let values = rows
        .rows()
        .iter()
        .map(|row| row.values()[1].clone())
        .collect();
    Ok((bytes, copy, values))
}

/// Runs `statement` with a short and a long parameter, and returns how many
/// copies of the parameter the extra allocation amounts to.
async fn copies(statement: &str) -> anyhow::Result<(f64, Vec<Value>)> {
    let (short, short_copy, short_values) = run(statement, SHORT).await?;
    let (long, long_copy, long_values) = run(statement, LONG).await?;
    assert_eq!(short_values.len(), long_values.len(), "{statement}");
    let extra = long.saturating_sub(short) as f64;
    Ok((extra / (long_copy - short_copy) as f64, long_values))
}

async fn assert_flat(statements: &[(&str, Option<Value>)]) -> anyhow::Result<()> {
    let _alone = exclusive().await;
    let mut offenders = Vec::new();
    for (statement, seventh) in statements {
        let (copies, values) = copies(statement).await?;
        println!("{copies:8.1} copies  {statement}");
        if copies > COPIES_PER_STATEMENT {
            offenders.push(format!("{copies:.1} copies: {statement}"));
        }
        if let Some(expected) = seventh {
            assert_eq!(values.len(), ROWS as usize, "{statement}");
            assert_eq!(&values[7], expected, "{statement}");
        }
    }
    assert!(offenders.is_empty(), "\n{}", offenders.join("\n"));
    Ok(())
}

/// Every write clause, reading one element per row.
#[tokio::test(flavor = "multi_thread")]
async fn write_clauses_copy_only_the_element_they_read() -> anyhow::Result<()> {
    assert_flat(&[
        ("UNWIND $i AS i CREATE (:R {i: i, v: $l[i]})", Some(text(7))),
        ("UNWIND $i AS i CREATE (:R {i: i, v: $m.k7})", Some(text(7))),
        (
            "UNWIND $i AS i CREATE (:X {i: i})-[:T {v: $l[i]}]->(:R {i: i, v: $m.k7})",
            Some(text(7)),
        ),
        ("UNWIND $i AS i MERGE (r:R {i: i, v: $l[i]})", Some(text(7))),
        (
            "UNWIND $i AS i MERGE (r:R {i: i}) ON CREATE SET r.v = $l[i] ON MATCH SET r.v = 'no'",
            Some(text(7)),
        ),
        (
            "UNWIND $i AS i MERGE (s:Seed {i: i}) ON MATCH SET s.v = $l[i] CREATE (:R {i: i, v: s.v})",
            Some(text(7)),
        ),
        (
            "UNWIND $i AS i CREATE (r:R {i: i}) SET r.v = $l[i]",
            Some(text(7)),
        ),
        (
            "UNWIND $i AS i CREATE (r:R {i: i}) SET r += {v: $m['k7']}",
            Some(text(7)),
        ),
        (
            "UNWIND $i AS i FOREACH (z IN [1] | CREATE (:R {i: i, v: $l[i]}))",
            Some(text(7)),
        ),
        (
            "UNWIND $i AS i CALL { WITH i CREATE (:R {i: i, v: $l[i]}) }",
            Some(text(7)),
        ),
    ])
    .await
}

/// Every expression that reads a part of a value, or tests it.
#[tokio::test(flavor = "multi_thread")]
async fn expressions_copy_only_the_part_they_return() -> anyhow::Result<()> {
    let one = |v: &str| format!("UNWIND $i AS i CREATE (:R {{i: i, v: {v}}})");
    let cases = [
        ("$l[-1 - i]", None),
        ("$l[999999 + i]", None),
        ("$l[i..i + 2]", None),
        ("$l[-3..]", None),
        ("$m['k' + toString(i)]", Some(text(7))),
        ("size($l) + i", None),
        ("head($l)", Some(text(0))),
        ("last($l)", None),
        ("coalesce($m, {}).k7", Some(text(7))),
        ("($m = {a: i})", Some(Value::Bool(false))),
        ("('value-00000003' IN $l)", Some(Value::Bool(true))),
        ("($l IS NULL)", Some(Value::Bool(false))),
        ("coalesce($l, [])[i]", Some(text(7))),
        ("CASE WHEN i >= 0 THEN $l ELSE [] END[i]", Some(text(7))),
        ("($l = [i])", Some(Value::Bool(false))),
        ("[$l[i], $m.k7][0]", Some(text(7))),
        ("{a: $l[i]}.a", Some(text(7))),
        ("[x IN [0, 1] | $l[i + x]][0]", Some(text(7))),
        (
            "any(x IN [0, 1] WHERE $l[i] = $l[7])",
            Some(Value::Bool(true)),
        ),
        ("reduce(a = '', x IN [0] | a + $l[i])", Some(text(7))),
    ];
    let statements: Vec<(String, Option<Value>)> =
        cases.into_iter().map(|(v, want)| (one(v), want)).collect();
    let statements: Vec<(&str, Option<Value>)> = statements
        .iter()
        .map(|(s, want)| (s.as_str(), want.clone()))
        .collect();
    assert_flat(&statements).await
}

/// A parameter given a name by `WITH` is still the parameter.
#[tokio::test(flavor = "multi_thread")]
async fn a_renamed_parameter_is_not_copied_into_the_rows() -> anyhow::Result<()> {
    assert_flat(&[
        (
            "WITH $l AS l UNWIND $i AS i CREATE (:R {i: i, v: l[i]})",
            Some(text(7)),
        ),
        (
            "WITH $m AS m UNWIND $i AS i MERGE (:R {i: i, v: m.k7})",
            Some(text(7)),
        ),
        (
            "WITH $l AS l UNWIND $i AS i WITH l AS k, i CREATE (r:R {i: i}) SET r.v = k[i]",
            Some(text(7)),
        ),
        (
            "WITH $l AS l UNWIND $i AS i WITH l[i] AS v, i CREATE (:R {i: i, v: v})",
            Some(text(7)),
        ),
    ])
    .await
}

/// The same in queries that return rows, whose results keep their names.
#[tokio::test(flavor = "multi_thread")]
async fn a_renamed_parameter_is_not_copied_by_reads() -> anyhow::Result<()> {
    let _alone = exclusive().await;
    let db = Uni::in_memory().build().await?;
    let int = Value::Int;
    let mut offenders = Vec::new();
    for (query, columns, first) in [
        (
            "WITH $l AS l UNWIND $i AS i RETURN l[i] ORDER BY i",
            vec!["l[i]"],
            vec![text(0)],
        ),
        (
            "WITH $l AS l UNWIND $i AS i RETURN count(l[i])",
            vec!["count(l[i])"],
            vec![int(ROWS)],
        ),
        (
            "WITH $l AS l UNWIND $i AS i RETURN i, count(l[i]) + 1 AS n, max(l[i]) AS m ORDER BY i",
            vec!["i", "n", "m"],
            vec![int(0), int(2), text(0)],
        ),
        (
            "WITH $l AS l UNWIND $i AS i WITH l, i WHERE l[i] <> 'q' RETURN count(l[i]) AS n",
            vec!["n"],
            vec![int(ROWS)],
        ),
        (
            "WITH $l AS l UNWIND $i AS i WITH l[i] AS v, i % 2 AS g RETURN g, count(v) AS n ORDER BY g",
            vec!["g", "n"],
            vec![int(0), int(ROWS / 2)],
        ),
    ] {
        let mut allocated = Vec::new();
        for len in [SHORT, LONG] {
            let indexes = Value::List((0..ROWS).map(Value::Int).collect());
            let copy = allocated_during(async { drop(list(len).clone()) }).await.1 / 2;
            let session = db.session();
            let call = session
                .query_with(query)
                .param("l", list(len))
                .param("i", indexes);
            let (result, bytes) = allocated_during(call.fetch_all()).await;
            let result = result.map_err(|e| anyhow::anyhow!("{query}: {e}"))?;
            assert_eq!(result.columns(), columns, "{query}");
            assert_eq!(result.rows()[0].values(), first, "{query}");
            allocated.push((bytes, copy));
        }
        let [(short, short_copy), (long, long_copy)] = allocated[..] else {
            unreachable!("two lengths");
        };
        let copies = long.saturating_sub(short) as f64 / (long_copy - short_copy) as f64;
        println!("{copies:8.1} copies  {query}");
        if copies > 40.0 {
            offenders.push(format!("{copies:.1} copies: {query}"));
        }
    }
    // Both spellings of one aggregate stay two columns.
    let result = db
        .session()
        .query_with("WITH $l AS l UNWIND [0, 1] AS i RETURN count(l[i]) AS a, count($l[i]) AS b")
        .param("l", list(3))
        .fetch_all()
        .await?;
    assert_eq!(result.rows()[0].values(), [int(2), int(2)]);
    assert!(offenders.is_empty(), "\n{}", offenders.join("\n"));
    Ok(())
}

/// A subquery in a write clause runs whether or not it mentions what is in
/// scope: only the names it mentions are passed on, and only those are bound.
#[tokio::test]
async fn a_subquery_in_a_write_clause_need_not_mention_the_scope() -> anyhow::Result<()> {
    let db = Uni::in_memory().build().await?;
    db.schema().label("One").done().apply().await?;
    let call = "CALL uni.schema.labels() YIELD label";
    for (value, expected) in [
        (format!("COUNT {{ {call} RETURN label }}"), Value::Int(1)),
        (
            format!("EXISTS {{ {call} RETURN label }}"),
            Value::Bool(true),
        ),
        (
            format!("COLLECT {{ {call} RETURN label }}[0]"),
            Value::String("One".to_owned()),
        ),
        (
            format!("COUNT {{ {call} WITH label WHERE x = 1 RETURN label }}"),
            Value::Int(1),
        ),
        (
            format!("COUNT {{ {call} MATCH (o) WHERE id(o) = id(n) RETURN label }}"),
            Value::Int(1),
        ),
        (format!("COUNT {{ {call} RETURN * }}"), Value::Int(1)),
    ] {
        for statement in [
            format!("WITH 1 AS x MATCH (n:One) CREATE (o:Two {{v: {value}}}) RETURN o.v AS v"),
            format!("WITH 1 AS x MATCH (n:One) SET n.v = {value} RETURN n.v AS v"),
        ] {
            let tx = db.session().tx().await?;
            tx.execute("CREATE (:One)").await?;
            let result = tx
                .query(&statement)
                .await
                .map_err(|e| anyhow::anyhow!("{statement}: {e}"))?;
            assert_eq!(result.rows()[0].values(), [expected.clone()], "{statement}");
            tx.rollback();
        }
    }
    Ok(())
}

/// What each access form answers, bounds and NULLs included.
#[tokio::test]
async fn access_by_reference_answers_as_by_value() -> anyhow::Result<()> {
    let db = Uni::in_memory().build().await?;
    let cases = [
        ("$l[0]", Value::Int(1)),
        ("$l[2]", Value::Int(3)),
        ("$l[-1]", Value::Int(3)),
        ("$l[-3]", Value::Int(1)),
        ("$l[-4]", Value::Null),
        ("$l[3]", Value::Null),
        ("$l[null]", Value::Null),
        ("$none[0]", Value::Null),
        ("$m.a", Value::Int(1)),
        ("$m.zz", Value::Null),
        ("$m['a']", Value::Int(1)),
        ("$m['zz']", Value::Null),
        ("$m[null]", Value::Null),
        ("$none.a", Value::Null),
        ("$m.deep.b[1]", Value::Int(8)),
        ("$m.deep['b'][-1]", Value::Int(8)),
        ("size($l[1..])", Value::Int(2)),
        ("size($l[-2..-1])", Value::Int(1)),
        ("size($l[5..])", Value::Int(0)),
        ("size($l[null..])", Value::Null),
        ("(2 IN $l)", Value::Bool(true)),
        ("(9 IN $l)", Value::Bool(false)),
        ("(9 IN $holes)", Value::Null),
        ("(null IN $l)", Value::Null),
        ("size($none)", Value::Null),
        ("reduce(a = 0, x IN $l | a + x * $l[0])", Value::Int(6)),
        ("size([x IN $l WHERE x > $l[0] | x])", Value::Int(2)),
    ];
    let int = Value::Int;
    let params = [
        ("l", Value::List(vec![int(1), int(2), int(3)])),
        ("holes", Value::List(vec![int(1), Value::Null])),
        ("none", Value::Null),
        ("f", Value::Float(1.5)),
        (
            "m",
            Value::Map(HashMap::from([
                ("a".to_string(), int(1)),
                (
                    "deep".to_string(),
                    Value::Map(HashMap::from([(
                        "b".to_string(),
                        Value::List(vec![int(7), int(8)]),
                    )])),
                ),
            ])),
        ),
    ];
    for (n, (expr, want)) in cases.iter().enumerate() {
        let tx = db.session().tx().await?;
        let mut call = tx.execute_with(&format!("CREATE (:Answer {{n: {n}, v: {expr}}})"));
        for (name, value) in &params {
            call = call.param(*name, value.clone());
        }
        call.run()
            .await
            .map_err(|e| anyhow::anyhow!("{expr}: {e}"))?;
        tx.commit().await?;
        let rows = db
            .session()
            .query(&format!("MATCH (a:Answer {{n: {n}}}) RETURN a.v AS v"))
            .await?;
        assert_eq!(&rows.rows()[0].values()[0], want, "{expr}");
    }
    for (expr, message) in [
        ("$l['a']", "list index must be an integer"),
        ("$m[1]", "Map index must be a string"),
        ("$f.x", "Cannot access property"),
        ("$missing[0]", "missing"),
    ] {
        let tx = db.session().tx().await?;
        let mut call = tx.execute_with(&format!("CREATE (:Answer {{v: {expr}}})"));
        for (name, value) in &params {
            call = call.param(*name, value.clone());
        }
        let error = call.run().await.expect_err(expr).to_string();
        assert!(error.contains(message), "{expr}: {error}");
    }
    Ok(())
}
