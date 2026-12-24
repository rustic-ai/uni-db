// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A pattern is judged by what its variables are bound to, not by whether
//! their names were seen.
//!
//! An unlabelled pattern reads every label unless its variable holds a vertex
//! an earlier clause matched, and so was judged. The walk kept names only:
//! a string bound to `n`, a null bound to `r` or an `n` a `WITH` had just
//! dropped all counted as judged, and a principal barred from `Secret` read it
//! through them. A write to a map spelled like a vertex, or to a node
//! parameter, named no label either.
//!
//! `authz_generated` looks for the class with random statements; these are the
//! shapes found by hand.

// Rust guideline compliant

use anyhow::Result;
use uni_common::core::id::Vid;
use uni_db::Value;

use super::authz_reroute::{as_user, is_denied, store};

/// Runs `statement` in a transaction as `user`, with a node parameter.
async fn denied(statement: &str) -> Result<bool> {
    let db = store().await?;
    let tx = as_user(db.session(), "barred").tx().await?;
    let node = Value::Node(uni_common::Node {
        vid: Vid::from(2),
        labels: vec!["Doc".into()],
        properties: Default::default(),
    });
    let result = tx
        .query_with(statement)
        .param("node", node)
        .fetch_all()
        .await;
    Ok(is_denied(&result))
}

async fn all_denied(statements: &[&str]) -> Result<()> {
    let mut passed = Vec::new();
    for statement in statements {
        if !denied(statement).await? {
            passed.push(*statement);
        }
    }
    assert!(passed.is_empty(), "not refused: {passed:#?}");
    Ok(())
}

#[tokio::test]
async fn a_name_that_holds_no_element_does_not_narrow_a_pattern() -> Result<()> {
    all_denied(&[
        "UNWIND ['x'] AS n RETURN COLLECT { MATCH (n) RETURN n.t } AS l",
        "WITH null AS n RETURN COLLECT { MATCH (n) RETURN labels(n) } AS l",
        "UNWIND ['x'] AS r RETURN COLLECT { MATCH (:Doc)-[r]->(:Doc) RETURN type(r) } AS l",
        "WITH null AS r MATCH (a:Doc)-[r]->(b:Doc) RETURN type(r) AS t",
        "WITH {_vid: 2, _labels: ['Doc']} AS n RETURN COLLECT { MATCH (n) RETURN n.t } AS l",
        "MATCH (d:Doc) WITH coalesce({_vid: 2}, d) AS n RETURN COLLECT { MATCH (n) RETURN n.t } AS l",
        "MATCH (n:Doc) RETURN [n IN ['x'] | COUNT { MATCH (n) }] AS l",
        "MATCH (n:Doc) RETURN any(n IN ['x'] WHERE EXISTS { MATCH (n) }) AS l",
        "MATCH (n:Doc) RETURN reduce(n = 0, x IN [1] | COUNT { MATCH (n) }) AS l",
        "MATCH (d:Doc) CALL { RETURN 'x' AS n } RETURN COLLECT { MATCH (n) RETURN n.t } AS l",
        "WITH {nodes: [{_vid: 2}]} AS p UNWIND nodes(p) AS n RETURN COUNT { MATCH (n) } AS c",
        "WITH $node AS n RETURN COLLECT { MATCH (n) RETURN n.t } AS l",
    ])
    .await
}

#[tokio::test]
async fn a_dropped_name_does_not_narrow_a_pattern() -> Result<()> {
    all_denied(&[
        "MATCH (n:Doc) WITH 1 AS c WHERE EXISTS { MATCH (n) WHERE n.t = 'classified' } RETURN c",
        "MATCH (n:Doc) WITH 1 AS c ORDER BY COUNT { MATCH (n) } RETURN c",
        "MATCH (n:Doc) WITH DISTINCT 1 AS c ORDER BY COUNT { MATCH (n) } RETURN c",
        "MATCH (:Doc)-[r:LIKES]->(:Doc) WITH 1 AS c \
         WHERE EXISTS { MATCH (:Doc)-[r]->(:Doc) } RETURN c",
        "MATCH (n:Doc) RETURN 1 AS c ORDER BY COUNT { MATCH (n) }",
        // Bound again to what the projection makes of it.
        "MATCH (n:Doc) WITH n.t AS n WHERE EXISTS { MATCH (n) } RETURN n",
    ])
    .await
}

#[tokio::test]
async fn a_write_to_an_unjudged_element_is_refused() -> Result<()> {
    all_denied(&[
        "UNWIND [{_vid: 2, _labels: ['Doc']}] AS n SET n.zz = 1",
        "UNWIND [{_vid: 2, _labels: ['Doc']}] AS n SET n += {zz: 1} RETURN n",
        "UNWIND [{_vid: 2, _labels: ['Doc']}] AS n SET n:Doc",
        "UNWIND [{_vid: 2, _labels: ['Doc']}] AS n REMOVE n.t",
        "WITH $node AS n SET n.t = 'owned'",
        "WITH $node AS n DETACH DELETE n",
        "UNWIND [2] AS n CREATE (n)-[:LIKES]->(:Doc)",
        "UNWIND [2] AS n MERGE (n)-[:LIKES]->(:Doc)",
        "FOREACH (n IN [{_vid: 2, _labels: ['Doc']}] | SET n.zz = 1)",
        "MATCH (:Doc)-[r:LIKES]->(:Doc) WITH coalesce({_eid: 1, _type: 'HID'}, r) AS x DELETE x",
    ])
    .await
}

/// What the principal may read stays readable through every kind of name.
#[tokio::test]
async fn a_judged_element_keeps_narrowing_a_pattern() -> Result<()> {
    let db = store().await?;
    let user = as_user(db.session(), "barred");
    for statement in [
        "MATCH (n:Doc) RETURN COLLECT { MATCH (n) RETURN n.t } AS l",
        "MATCH (n:Doc) WITH n AS m WHERE EXISTS { MATCH (m) WHERE m.t IS NOT NULL } RETURN m",
        "MATCH (n:Doc) WITH n, 1 AS c ORDER BY COUNT { MATCH (n) } RETURN c",
        "MATCH (n:Doc) UNWIND [n, null] AS m RETURN COUNT { MATCH (m) } AS c",
        "MATCH p = (:Doc)-[:LIKES]->(:Doc) UNWIND nodes(p) AS m RETURN COUNT { MATCH (m) } AS c",
        "MATCH (:Doc)-[r:LIKES]->(:Doc) WITH coalesce(null, r) AS s \
         MATCH (:Doc)-[s]->(b:Doc) RETURN b.t",
        "MATCH (n:Doc) CALL { WITH n MATCH (n)-[:LIKES]->(m:Doc) RETURN m } RETURN m.t",
    ] {
        let result = user.query(statement).await;
        assert!(result.is_ok(), "{statement}: {result:?}");
    }
    Ok(())
}

/// A variable that is judged as bound is bound where the pattern is matched.
///
/// The body of a subquery was not given an outer name with an underscore in
/// front or a dot in it, nor a relationship that two clauses had matched, nor
/// anything matched before an administrative procedure, and matched every label
/// in its place.
#[tokio::test]
async fn a_judged_name_is_bound_in_a_subquery() -> Result<()> {
    let db = store().await?;
    let tx = db.session().tx().await?;
    tx.execute("MATCH (d:Doc) CREATE (d)-[:LIKES]->(d)").await?;
    tx.commit().await?;
    let user = as_user(db.session(), "barred");
    let every = db.session().query("MATCH (n) RETURN n.t").await?;
    let docs = user.query("MATCH (n:Doc) RETURN n.t").await?;
    assert!(docs.rows().len() < every.rows().len());
    for name in ["_m", "`a.b`"] {
        for bind in [
            format!("MATCH (n:Doc) WITH coalesce(null, n) AS {name}"),
            format!("MATCH (n:Doc) WITH collect(n) AS ns UNWIND ns AS {name}"),
            format!("MATCH ({name}:Doc) CALL uni.admin.compactionStatus() YIELD l1_runs"),
        ] {
            let statement =
                format!("{bind} UNWIND COLLECT {{ MATCH ({name}) RETURN {name}.t }} AS t RETURN t");
            let read = user.query(&statement).await?;
            assert_eq!(read.rows().len(), docs.rows().len(), "{statement}");
        }
    }
    let twice = "MATCH (a:Doc)-[r:LIKES]->(b:Doc) MATCH (a)-[r]->(b) \
                 UNWIND COLLECT { MATCH (a:Doc)-[r]->(:Doc) RETURN type(r) } AS t RETURN t";
    let read = user.query(twice).await?;
    assert!(!read.rows().is_empty());
    for row in read.rows() {
        assert_eq!(row.get::<String>("t")?, "LIKES");
    }
    Ok(())
}

/// A label is judged by its whole name, so the scan must not take a part of
/// the name for a label. `` (n:`Secret:Secret`) `` was no label the policy
/// knew, and read every `Secret`.
#[tokio::test]
async fn a_part_of_a_label_name_reads_nothing() -> Result<()> {
    let db = store().await?;
    let mut read = Vec::new();
    for flushed in [false, true] {
        if flushed {
            db.flush().await?;
        }
        for label in ["Secret:Secret", "Secret:", ":Secret", ":", ""] {
            for statement in [
                format!("MATCH (n:`{label}`) RETURN n.t AS t"),
                format!("MATCH (n:`{label}`) SET n.t = 'x' RETURN n.t AS t"),
                format!("MATCH (d:Doc) RETURN COUNT {{ MATCH (n:`{label}`) }} AS t"),
                format!("MATCH (d:Doc) OPTIONAL MATCH (n:`{label}`) RETURN n.t AS t"),
            ] {
                let tx = as_user(db.session(), "barred").tx().await?;
                // Refused, or nothing found.
                if let Ok(result) = tx.query(&statement).await {
                    for row in result.rows() {
                        if !matches!(row.values(), [Value::Null | Value::Int(0)]) {
                            read.push(format!("{statement} (flushed {flushed}): {row:?}"));
                        }
                    }
                }
                tx.rollback();
            }
        }
    }
    assert!(read.is_empty(), "{}: {read:#?}", read.len());
    Ok(())
}
