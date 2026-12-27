// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! `elementId(n)` works on a node or relationship a MATCH bound.
//!
//! `elementId` is registered as needing only its argument's identity, so the
//! planner never materializes the entity itself — but `elementId` was compiled
//! as a function over the whole entity. Every call on a scan- or
//! traversal-bound variable failed to plan: "No field named n". It now reads
//! the identity column, as `id(n)` does, and returns it as a string.
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration -E 'test(element_id_of_bound_variables)'

// Rust guideline compliant

use anyhow::Result;
use uni_db::{DataType, Uni, Value};

#[tokio::test]
async fn element_id_of_bound_variables_is_the_id_as_a_string() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("N")
        .property("k", DataType::Int)
        .edge_type("R", &["N"], &["N"])
        .done()
        .apply()
        .await?;
    let session = db.session();
    let tx = session.tx().await?;
    tx.execute("CREATE (:N {k: 1})-[:R]->(:N {k: 2}), (:N {k: 3})")
        .await?;
    tx.commit().await?;

    let result = db
        .session()
        .query(
            "MATCH (a:N)-[r:R]->(b:N) \
             RETURN elementId(a), id(a), elementId(r), id(r), elementId(b), id(b)",
        )
        .await?;
    let row = result.rows()[0].values().to_vec();
    for pair in row.chunks(2) {
        let Value::Int(id) = pair[1] else {
            panic!("id() returned {:?}", pair[1]);
        };
        assert_eq!(pair[0], Value::String(id.to_string()));
    }

    let result = db
        .session()
        .query("MATCH (a:N {k: 3}) OPTIONAL MATCH (a)-[r:R]->(b) RETURN elementId(b), elementId(r)")
        .await?;
    assert_eq!(result.rows()[0].values(), &[Value::Null, Value::Null]);
    Ok(())
}

/// `elementId(x)` answers in every expression position `id(x)` answers in,
/// for every encoding of the entity: a list comprehension, a pattern
/// comprehension, `reduce`, an entity re-bound by `UNWIND` over a collected
/// list, `WHERE`, `ORDER BY`, a property value a `CREATE` writes (the
/// row-at-a-time evaluator) and `null`.
///
/// The documented contract (`website/docs/features/cypher-querying.md`) is
/// that `elementId` is the string form of `id`; each probe compares the two.
#[tokio::test]
async fn element_id_answers_wherever_id_does() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("N")
        .property("k", DataType::Int)
        .label("Out")
        .property_nullable("e", DataType::String)
        .edge_type("R", &["N"], &["N"])
        .done()
        .apply()
        .await?;
    let session = db.session();
    let tx = session.tx().await?;
    tx.execute("CREATE (:N {k: 1})-[:R]->(:N {k: 2})").await?;
    tx.commit().await?;

    let probes = [
        (
            "list comprehension",
            "MATCH (a:N {k: 1}) RETURN [x IN [a] | elementId(x)] = [toString(id(a))] AS ok",
        ),
        (
            "pattern comprehension",
            "MATCH (a:N {k: 1}) \
             RETURN [(a)-[r:R]->(b) | elementId(r)] = [(a)-[r:R]->(b) | toString(id(r))] AS ok",
        ),
        (
            "reduce",
            "MATCH (a:N {k: 1}) \
             RETURN reduce(s = '', x IN [a] | s + elementId(x)) = toString(id(a)) AS ok",
        ),
        (
            "unwound collected list",
            "MATCH (a:N) WITH collect(a) AS ns UNWIND ns AS n \
             WITH n WHERE n.k = 1 RETURN elementId(n) = toString(id(n)) AS ok",
        ),
        (
            "where",
            "MATCH (a:N {k: 1}) WITH toString(id(a)) AS want \
             MATCH (b:N) WHERE elementId(b) = want RETURN count(b) = 1 AS ok",
        ),
        (
            "order by",
            "MATCH (a:N) WITH a ORDER BY elementId(a) LIMIT 1 \
             RETURN elementId(a) IS NOT NULL AS ok",
        ),
        (
            "comprehension over a collected list",
            "MATCH (a:N) WITH collect(a) AS ns \
             RETURN [x IN ns | elementId(x)] = [x IN ns | toString(id(x))] AS ok",
        ),
        (
            "quantifier over a collected list",
            "MATCH (a:N) WITH collect(a) AS ns \
             RETURN all(x IN ns WHERE elementId(x) = toString(id(x))) AS ok",
        ),
        (
            "nodes of a path",
            "MATCH p = (:N {k: 1})-[:R]->(:N) \
             RETURN [x IN nodes(p) | elementId(x)] = [x IN nodes(p) | toString(id(x))] AS ok",
        ),
        (
            "start node",
            "MATCH (a:N)-[r:R]->(b:N) RETURN elementId(startNode(r)) = toString(id(a)) AS ok",
        ),
        (
            "case",
            "MATCH (a:N {k: 1}) \
             RETURN CASE WHEN a.k = 1 THEN elementId(a) END = toString(id(a)) AS ok",
        ),
        (
            "map projection",
            "MATCH (a:N {k: 1}) RETURN a {e: elementId(a)}.e = toString(id(a)) AS ok",
        ),
        (
            "argument computed by a comprehension",
            "MATCH (a:N) WITH collect(a) AS ns \
             RETURN elementId(head([x IN ns WHERE x.k = 1 | x])) \
                  = toString(id(head([x IN ns WHERE x.k = 1 | x]))) AS ok",
        ),
        (
            "argument computed by a pattern comprehension",
            "MATCH (a:N {k: 1}) \
             RETURN elementId(head([(a)-[r:R]->(b) | b])) \
                  = toString(id(head([(a)-[r:R]->(b) | b]))) AS ok",
        ),
        ("null", "RETURN elementId(null) IS NULL AS ok"),
    ];
    for (what, query) in probes {
        let rows = db
            .session()
            .query(query)
            .await
            .map_err(|e| anyhow::anyhow!("{what}: {e:#}"))?;
        assert_eq!(
            rows.rows().first().and_then(|r| r.value("ok")),
            Some(&Value::Bool(true)),
            "{what}: {query}"
        );
    }

    let tx = session.tx().await?;
    tx.execute("MATCH (a:N {k: 1}) CREATE (:Out {e: elementId(a)})")
        .await
        .map_err(|e| anyhow::anyhow!("CREATE property value: {e:#}"))?;
    tx.commit().await?;
    let rows = db
        .session()
        .query("MATCH (a:N {k: 1}), (o:Out) RETURN o.e = toString(id(a)) AS ok")
        .await?;
    assert_eq!(
        rows.rows().first().and_then(|r| r.value("ok")),
        Some(&Value::Bool(true)),
        "CREATE property value"
    );
    Ok(())
}
