// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A user's map is a map, whatever its keys are called.
//!
//! The engine recognised an entity map — one encoding of a node or edge — by
//! an id key alone: any map with `_id`, `_vid` or `vid` was "vertex N" and any
//! with `_eid` "edge N", their other keys ignored. So `{_id: 0, x: 1} =
//! {_id: 0, x: 2}` was true, `IN` agreed, `collect(DISTINCT ...)` kept one of
//! them, and `UNWIND` / `RETURN` turned the map into a node. `_id` is a common
//! key in imported JSON, and `properties(n)` of a node with an `_id` property
//! is exactly such a map. An entity map is now recognised by a structural
//! tell: `_labels` for a vertex, a type or endpoints for an edge.
//!
//! `collect(DISTINCT ...)` also keyed values by their display string, merging
//! values that print alike (`1` and `'1'`); it now keys by structure.
//!
//! Found by re-probing a W1 audit suspect on the W3 topology fixture.
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration -E 'test(user_maps_are_not_entities)'

// Rust guideline compliant

use std::collections::HashMap;

use anyhow::Result;
use uni_db::{Uni, Value};

async fn row(db: &Uni, query: &str) -> Result<Vec<Value>> {
    let result = db.session().query(query).await?;
    assert_eq!(result.rows().len(), 1, "{query}");
    Ok(result.rows()[0].values().to_vec())
}

fn map(entries: &[(&str, i64)]) -> Value {
    Value::Map(
        entries
            .iter()
            .map(|(k, v)| ((*k).to_string(), Value::Int(*v)))
            .collect::<HashMap<_, _>>(),
    )
}

#[tokio::test]
async fn user_maps_are_not_entities_in_comparison_and_distinct() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    for key in ["_id", "_vid", "vid", "_eid"] {
        let query = format!(
            "RETURN {{{key}: 0, x: 1}} = {{{key}: 0, x: 2}} AS eq, \
             {{{key}: 0, x: 1}} IN [{{{key}: 0, x: 2}}] AS inside, \
             size(collect(DISTINCT {{{key}: 0, x: 1}}) + collect(DISTINCT {{{key}: 0, x: 2}})) AS two"
        );
        assert_eq!(
            row(&db, &query).await?,
            vec![Value::Bool(false), Value::Bool(false), Value::Int(2)],
            "{query}"
        );
        let query = format!(
            "UNWIND [{{{key}: 0, x: 1}}, {{{key}: 0, x: 2}}] AS m RETURN size(collect(DISTINCT m))"
        );
        assert_eq!(row(&db, &query).await?, vec![Value::Int(2)], "{query}");
    }
    assert_eq!(
        row(&db, "UNWIND [{_vid: 0, x: 1}] AS m RETURN m").await?,
        vec![map(&[("_vid", 0), ("x", 1)])]
    );
    assert_eq!(
        row(&db, "RETURN {_eid: 0, x: 1} AS m").await?,
        vec![map(&[("_eid", 0), ("x", 1)])]
    );
    // Values that print alike are still distinct; equal maps are one.
    assert_eq!(
        row(
            &db,
            "UNWIND [1, '1', [1], ['1'], {a: 1, b: 2}, {b: 2, a: 1}] AS v \
             RETURN size(collect(DISTINCT v))"
        )
        .await?,
        vec![Value::Int(5)]
    );
    Ok(())
}

/// `properties(n)` of nodes whose own properties are named `_id` / `vid`.
#[tokio::test]
async fn user_maps_are_not_entities_properties_with_id_keys() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let tx = db.session().tx().await?;
    tx.execute(
        "CREATE (:S {_id: 7, x: 1}), (:S {_id: 7, x: 2}), (:S {vid: 1, x: 3}), (:S {vid: 1, x: 4})",
    )
    .await?;
    tx.commit().await?;
    assert_eq!(
        row(
            &db,
            "MATCH (s:S) RETURN size(collect(DISTINCT properties(s))), \
             count(DISTINCT properties(s)), size(collect(DISTINCT s))"
        )
        .await?,
        vec![Value::Int(4), Value::Int(4), Value::Int(4)]
    );
    Ok(())
}

fn map_of(entries: &[(&str, Value)]) -> Value {
    Value::Map(
        entries
            .iter()
            .map(|(k, v)| ((*k).to_string(), v.clone()))
            .collect(),
    )
}

/// Maps a document may hold, each with `x` in it; the first is the control.
///
/// None spells the names the engine keeps for itself in full (`_vid` with
/// `_labels`, `_eid` with a type).
fn documents(x: i64) -> Vec<(&'static str, Value)> {
    let int = Value::Int;
    let text = |s: &str| Value::String(s.into());
    let labels = || Value::List(vec![text("A")]);
    let inner = || map(&[("x", x)]);
    vec![
        (
            "control",
            map_of(&[("a", int(1)), ("b", int(2)), ("x", int(x))]),
        ),
        (
            "eid, src, dst",
            map_of(&[
                ("eid", int(1)),
                ("src", int(2)),
                ("dst", int(3)),
                ("x", int(x)),
            ]),
        ),
        (
            "src, dst",
            map_of(&[("src", int(2)), ("dst", int(3)), ("x", int(x))]),
        ),
        (
            "_id, src, dst",
            map_of(&[
                ("_id", int(1)),
                ("src", int(2)),
                ("dst", int(3)),
                ("x", int(x)),
            ]),
        ),
        (
            "eid, edge_type",
            map_of(&[("eid", int(1)), ("edge_type", text("ROAD")), ("x", int(x))]),
        ),
        (
            "_id, _type",
            map_of(&[("_id", int(7)), ("_type", text("user")), ("x", int(x))]),
        ),
        (
            "_id in digits, _type",
            map_of(&[("_id", text("7")), ("_type", text("user")), ("x", int(x))]),
        ),
        (
            "_id in letters, _type",
            map_of(&[("_id", text("ab7")), ("_type", text("user")), ("x", int(x))]),
        ),
        (
            "_id, _labels, properties",
            map_of(&[
                ("_id", text("7")),
                ("_labels", labels()),
                ("properties", inner()),
            ]),
        ),
        (
            "vid, _labels",
            map_of(&[("vid", int(7)), ("_labels", labels()), ("x", int(x))]),
        ),
        (
            "_id, _labels",
            map_of(&[("_id", int(7)), ("_labels", labels()), ("x", int(x))]),
        ),
        (
            "_id, _type, _src, _dst, properties",
            map_of(&[
                ("_id", int(1)),
                ("_type", text("R")),
                ("_src", int(2)),
                ("_dst", int(3)),
                ("properties", inner()),
            ]),
        ),
        (
            "nodes, relationships",
            map_of(&[
                ("nodes", Value::List(vec![int(1)])),
                ("relationships", Value::List(vec![int(x)])),
            ]),
        ),
    ]
}

/// The whole of a value as text, map keys sorted.
///
/// `Value`'s own equality takes two maps of one identity for equal, which is
/// what these tests must not do.
fn whole(value: &Value) -> String {
    match value {
        Value::Map(m) => {
            let sorted: std::collections::BTreeMap<_, _> =
                m.iter().map(|(k, v)| (k, whole(v))).collect();
            format!("map {sorted:?}")
        }
        Value::List(items) => format!("{:?}", items.iter().map(whole).collect::<Vec<_>>()),
        other => format!("{other:?}"),
    }
}

/// `value` written as a Cypher literal.
fn literal(value: &Value) -> String {
    match value {
        Value::Map(m) => {
            let entries: Vec<_> = m
                .iter()
                .map(|(k, v)| format!("{k}: {}", literal(v)))
                .collect();
            format!("{{{}}}", entries.join(", "))
        }
        Value::List(items) => {
            format!(
                "[{}]",
                items.iter().map(literal).collect::<Vec<_>>().join(", ")
            )
        }
        Value::String(s) => format!("'{s}'"),
        Value::Int(i) => i.to_string(),
        other => panic!("no literal for {other:?}"),
    }
}

/// The one cell of a query over `$a`, `$b` and `$c`, or the error's text.
async fn cell(
    tx: &uni_db::Transaction,
    query: &str,
    params: &[(&str, Value)],
) -> Result<Value, String> {
    let mut statement = tx.query_with(query);
    for (name, value) in params {
        statement = statement.param(*name, value.clone());
    }
    let result = statement.fetch_all().await.map_err(|e| format!("{e:#}"))?;
    match result.rows() {
        [row] => Ok(row.values()[0].clone()),
        rows => Err(format!("one row expected, got {}", rows.len())),
    }
}

/// What a query must answer, compared in full.
fn expect(
    wrong: &mut Vec<String>,
    document: &str,
    query: &str,
    got: Result<Value, String>,
    want: &Value,
) {
    let got = got.map_or_else(|e| format!("error {e}"), |v| whole(&v));
    if got != whole(want) {
        wrong.push(format!("{document}: {query}: {got}, want {}", whole(want)));
    }
}

/// A map comes back as it was given, by every way through a statement.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn user_maps_are_not_entities_when_returned() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let session = db.session();
    let tx = session.tx().await?;
    let mut wrong = Vec::new();
    for (document, a) in documents(1) {
        let params = [("a", a.clone())];
        let list = Value::List(vec![a.clone()]);
        let nested = map_of(&[("q", a.clone())]);
        let Value::Map(entries) = &a else {
            unreachable!("a document is a map");
        };
        let mut keys: Vec<&String> = entries.keys().collect();
        keys.sort();
        let keys = Value::List(keys.into_iter().map(|k| Value::String(k.clone())).collect());
        for (query, want) in [
            (format!("RETURN {} AS r", literal(&a)), &a),
            ("RETURN $a AS r".to_string(), &a),
            ("WITH $a AS m WITH m RETURN m AS r".to_string(), &a),
            ("RETURN [$a] AS r".to_string(), &list),
            ("RETURN [$a][0] AS r".to_string(), &a),
            ("RETURN {q: $a} AS r".to_string(), &nested),
            ("RETURN {q: $a}.q AS r".to_string(), &a),
            ("UNWIND [$a] AS r RETURN r".to_string(), &a),
            ("UNWIND [$a] AS m RETURN collect(m) AS r".to_string(), &list),
            ("RETURN [m IN [$a] | m] AS r".to_string(), &list),
            ("RETURN coalesce(null, $a) AS r".to_string(), &a),
            ("RETURN CASE WHEN true THEN $a END AS r".to_string(), &a),
            // Graph9 [4]: the properties of a map are the map.
            ("RETURN properties($a) AS r".to_string(), &a),
            // Map3 [2].
            (
                "UNWIND keys($a) AS k WITH k ORDER BY k RETURN collect(k) AS r".to_string(),
                &keys,
            ),
        ] {
            let got = cell(&tx, &query, &params).await;
            expect(&mut wrong, document, &query, got, want);
        }
        // The routes of a session answer as the transaction's.
        let query = "RETURN $a AS r";
        let fetched = session
            .query_with(query)
            .param("a", a.clone())
            .fetch_all()
            .await?;
        expect(
            &mut wrong,
            document,
            "fetch_all",
            Ok(fetched.rows()[0].values()[0].clone()),
            &a,
        );
        let streamed = session
            .query_with(query)
            .param("a", a.clone())
            .cursor()
            .await?
            .collect_remaining()
            .await?;
        expect(
            &mut wrong,
            document,
            "cursor",
            Ok(streamed[0].values()[0].clone()),
            &a,
        );
    }
    tx.rollback();
    assert!(wrong.is_empty(), "{}: {wrong:#?}", wrong.len());
    Ok(())
}

/// openCypher 9, equality: two maps are equal when they have the same keys
/// with equal values. `$a`, `$b` and `$c` differ in one value.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn user_maps_are_not_entities_when_compared() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let tx = db.session().tx().await?;
    let mut wrong = Vec::new();
    for (((document, a), (_, b)), (_, c)) in
        documents(1).into_iter().zip(documents(2)).zip(documents(3))
    {
        let sorted = Value::List(vec![a.clone(), b.clone(), c.clone()]);
        let params = [("a", a), ("b", b.clone()), ("c", c)];
        for (query, want) in [
            ("RETURN $a = $a AS r", Value::Bool(true)),
            ("RETURN $a = $b AS r", Value::Bool(false)),
            ("RETURN $a <> $b AS r", Value::Bool(true)),
            ("RETURN [$a] = [$b] AS r", Value::Bool(false)),
            ("RETURN $a IN [$b] AS r", Value::Bool(false)),
            ("RETURN $a IN [$b, $a] AS r", Value::Bool(true)),
            ("RETURN 7 IN [$a] AS r", Value::Bool(false)),
            ("RETURN 1 IN [$a] AS r", Value::Bool(false)),
            (
                "UNWIND [$a, $b, $a] AS m WITH DISTINCT m RETURN count(*) AS r",
                Value::Int(2),
            ),
            (
                "UNWIND [$a, $b, $a] AS m WITH m, count(*) AS c RETURN count(*) AS r",
                Value::Int(2),
            ),
            (
                "UNWIND [$a, $b, $a] AS m RETURN size(collect(DISTINCT m)) AS r",
                Value::Int(2),
            ),
            (
                "UNWIND [$a, $b, $a] AS m RETURN count(DISTINCT m) AS r",
                Value::Int(2),
            ),
            (
                "UNWIND [$a, $b] AS m UNWIND [$a, $b] AS n WITH m, n WHERE m = n \
                 RETURN count(*) AS r",
                Value::Int(2),
            ),
            (
                "RETURN CASE $b WHEN $a THEN 'same' ELSE 'other' END AS r",
                Value::String("other".into()),
            ),
            ("RETURN nullIf($b, $a) AS r", b.clone()),
            ("RETURN nullIf($a, $a) AS r", Value::Null),
            (
                "UNWIND [$c, $a, $b] AS m WITH m ORDER BY m RETURN collect(m) AS r",
                sorted,
            ),
        ] {
            let got = cell(&tx, query, &params).await;
            expect(&mut wrong, document, query, got, &want);
        }
    }
    tx.rollback();
    assert!(wrong.is_empty(), "{}: {wrong:#?}", wrong.len());
    Ok(())
}

/// The same for maps a property holds: read, matched, merged, unique, and the
/// key of a rule.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn user_maps_are_not_entities_when_stored() -> Result<()> {
    use uni_db::DataType;
    use uni_db::locy::CommandResult;

    let mut wrong = Vec::new();
    for ((document, a), ((_, b), (_, c))) in documents(1)
        .into_iter()
        .zip(documents(2).into_iter().zip(documents(3)))
    {
        let db = Uni::in_memory().build().await?;
        db.schema()
            .label("J")
            .property("k", DataType::Int64)
            .property_nullable("m", DataType::CypherValue)
            .label("U")
            .property_nullable("m", DataType::CypherValue)
            .apply()
            .await?;
        let session = db.session();
        session
            .run("CREATE CONSTRAINT um ON (u:U) ASSERT u.m IS UNIQUE")
            .await?;
        let tx = session.tx().await?;
        tx.execute_with("CREATE (:J {k: 1, m: $a}), (:J {k: 2, m: $b})")
            .param("a", a.clone())
            .param("b", b.clone())
            .run()
            .await?;
        tx.commit().await?;

        let params = [("a", a.clone()), ("b", b.clone()), ("c", c.clone())];
        let whole_node = map_of(&[("k", Value::Int(1)), ("m", a.clone())]);
        let reads = [
            ("MATCH (n:J {k: 1}) RETURN n.m AS r", a.clone()),
            ("MATCH (n:J {k: 1}) RETURN properties(n) AS r", whole_node),
            ("MATCH (n:J {k: 1}) RETURN properties(n).m AS r", a.clone()),
            (
                "MATCH (n:J {k: 1}) RETURN collect(n.m) AS r",
                Value::List(vec![a.clone()]),
            ),
            (
                "MATCH (n:J) WHERE n.m = $a RETURN count(n) AS r",
                Value::Int(1),
            ),
            (
                "MATCH (n:J) WHERE n.m <> $a RETURN count(n) AS r",
                Value::Int(1),
            ),
            ("MATCH (n:J {m: $a}) RETURN count(n) AS r", Value::Int(1)),
            ("MATCH (n:J {m: $c}) RETURN count(n) AS r", Value::Int(0)),
            (
                "MATCH (n:J), (o:J) WHERE n.m = o.m RETURN count(*) AS r",
                Value::Int(2),
            ),
            ("MATCH (n:J) RETURN count(DISTINCT n.m) AS r", Value::Int(2)),
            (
                "MATCH (n:J) WITH n.m AS m, count(*) AS c RETURN count(*) AS r",
                Value::Int(2),
            ),
        ];
        // Unflushed, then flushed.
        for flushed in [false, true] {
            if flushed {
                db.flush().await?;
            }
            let tx = session.tx().await?;
            for (query, want) in &reads {
                let got = cell(&tx, query, &params).await;
                expect(&mut wrong, document, query, got, want);
            }
            let node = cell(&tx, "MATCH (n:J {k: 1}) RETURN n AS r", &params).await;
            let property = match node {
                Ok(Value::Node(n)) => Ok(n.properties.get("m").cloned().unwrap_or(Value::Null)),
                Ok(other) => Err(format!("a node expected, got {other:?}")),
                Err(e) => Err(e),
            };
            expect(
                &mut wrong,
                document,
                "the property of the node",
                property,
                &a,
            );

            // A new map is a third node, a known one is none.
            for (merge, want) in [
                ("MERGE (n:J {k: 3, m: $c}) RETURN count(n) AS r", 3),
                ("MERGE (n:J {k: 1, m: $a}) RETURN count(n) AS r", 3),
                ("MERGE (n:J {k: 1, m: $c}) RETURN count(n) AS r", 4),
            ] {
                if let Err(e) = cell(&tx, merge, &params).await {
                    wrong.push(format!("{document}: {merge}: {e}"));
                }
                let got = cell(&tx, "MATCH (n:J) RETURN count(n) AS r", &params).await;
                expect(&mut wrong, document, merge, got, &Value::Int(want));
            }
            tx.rollback();
        }

        // The constraint refuses the same map and no other.
        for (value, unique) in [(&a, true), (&b, true), (&a, false)] {
            let tx = session.tx().await?;
            let written = tx
                .execute_with("CREATE (:U {m: $v})")
                .param("v", value.clone())
                .run()
                .await;
            let accepted = match written {
                Ok(_) => tx.commit().await.is_ok(),
                Err(_) => false,
            };
            if accepted != unique {
                wrong.push(format!(
                    "{document}: UNIQUE: {} accepted: {accepted}",
                    whole(value)
                ));
            }
        }

        let result = session
            .locy("CREATE RULE r AS MATCH (n:J) YIELD KEY n.m AS m\nQUERY r RETURN m")
            .await?;
        let Some(CommandResult::Query(facts)) = result.command_results.last() else {
            anyhow::bail!("{document}: no QUERY result");
        };
        if facts.len() != 2 {
            wrong.push(format!("{document}: {} facts of 2 keys", facts.len()));
        }
    }
    assert!(wrong.is_empty(), "{}: {wrong:#?}", wrong.len());
    Ok(())
}

/// A function of a node or a relationship takes no map, whatever its keys, and
/// a function of a map takes all of it.
#[tokio::test]
async fn user_maps_are_not_entities_to_functions() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    // Graph4 [6]: `type()` takes a relationship only.
    for query in [
        "RETURN type({a: 1}) AS r",
        "RETURN type({edge_type: 'x'}) AS r",
        "RETURN type({_type: 'x'}) AS r",
        "RETURN type({_id: 7, _type: 'x'}) AS r",
        "RETURN labels({_labels: ['A']}) AS r",
        "RETURN labels({_id: 7, _labels: ['A']}) AS r",
        "RETURN id({_id: 7, _type: 'x'}) AS r",
        "RETURN id({vid: 7, _labels: ['A']}) AS r",
    ] {
        let got = db.session().query(query).await;
        assert!(
            got.is_err(),
            "{query}: {:?}",
            got.map(|r| r.rows().to_vec())
        );
    }
    let mut wrong = Vec::new();
    let text = Value::String("x".into());
    let typed = map_of(&[("_type", text), ("a", Value::Int(1))]);
    let no_vid = map_of(&[("_vid", Value::Null), ("a", Value::Int(1))]);
    let no_eid = map_of(&[("_eid", Value::Null), ("a", Value::Int(1))]);
    for (query, want) in [
        ("RETURN properties({_type: 'x', a: 1}) AS r", typed),
        ("RETURN properties({_vid: null, a: 1}) AS r", no_vid),
        ("RETURN properties({_eid: null, a: 1}) AS r", no_eid),
        ("RETURN size(keys({_type: 'x', a: 1})) AS r", Value::Int(2)),
        (
            "RETURN size(keys({_labels: ['A'], _id: 7, a: 1})) AS r",
            Value::Int(3),
        ),
        // Map3 [4]: a key whose value is null is a key.
        ("RETURN size(keys({_vid: null, a: 1})) AS r", Value::Int(2)),
    ] {
        let got = match row(&db, query).await {
            Ok(row) => Ok(row[0].clone()),
            Err(e) => Err(format!("{e:#}")),
        };
        expect(&mut wrong, "functions", query, got, &want);
    }
    assert!(wrong.is_empty(), "{}: {wrong:#?}", wrong.len());
    Ok(())
}
