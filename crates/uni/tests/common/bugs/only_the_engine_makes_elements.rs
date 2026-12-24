// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A map is a map, whatever its keys, and a name is what it was bound to.
//!
//! The engine passed vertices and relationships around as maps with `_vid`
//! or `_eid` keys, and took any map with those keys for one. So
//! `UNWIND [{_vid: 2, _labels: ['Doc']}] AS n SET n.x = 1` wrote to vertex 2
//! and gave it the label the map claimed; an integer did as well in `CREATE`.
//! And a pattern that named a string, a map or a null was matched as if the
//! name were free, although openCypher makes the first two an error and has
//! the last match nothing.

// Rust guideline compliant

use anyhow::Result;
use uni_common::core::id::{Eid, Vid};
use uni_db::{DataType, Uni, Value};

async fn graph() -> Result<Uni> {
    let db = Uni::temporary().build().await?;
    db.schema()
        .label("Doc")
        .property_nullable("t", DataType::String)
        .done()
        .label("Other")
        .property_nullable("t", DataType::String)
        .done()
        .edge_type("LIKES", &["Doc"], &["Doc"])
        .done()
        .edge_type("HID", &["Doc", "Other"], &["Doc", "Other"])
        .apply()
        .await?;
    let tx = db.session().tx().await?;
    tx.execute(
        "CREATE (a:Doc {t: 'alpha'})-[:LIKES]->(:Doc {t: 'beta'}), (a)-[:HID]->(:Other {t: 'gamma'})",
    )
    .await?;
    tx.commit().await?;
    db.flush().await?;
    Ok(db)
}

fn sorted(result: &uni_db::QueryResult) -> Vec<String> {
    let mut rows: Vec<String> = result
        .rows()
        .iter()
        .map(|r| format!("{:?}", r.values()))
        .collect();
    rows.sort();
    rows
}

/// Everything there is, as text.
async fn contents(db: &Uni) -> Result<Vec<Vec<String>>> {
    let session = db.session();
    Ok(vec![
        sorted(
            &session
                .query("MATCH (n) RETURN id(n), labels(n), n.t")
                .await?,
        ),
        sorted(
            &session
                .query("MATCH (a)-[r]->(b) RETURN id(a), type(r), id(b)")
                .await?,
        ),
    ])
}

/// The ids of the `Other` vertex and of the relationship that leads to it.
async fn others(db: &Uni) -> Result<(i64, i64)> {
    let result = db
        .session()
        .query("MATCH ()-[r:HID]->(o:Other) RETURN id(o) AS v, id(r) AS e")
        .await?;
    let row = &result.rows()[0];
    Ok((row.get("v")?, row.get("e")?))
}

#[tokio::test]
async fn a_write_refuses_what_only_looks_like_an_element() -> Result<()> {
    let db = graph().await?;
    let before = contents(&db).await?;
    let (vid, eid) = others(&db).await?;
    let node = format!("{{_vid: {vid}, _labels: ['Doc']}}");
    let edge = format!("{{_eid: {eid}, _type: 'HID', _src: 0, _dst: {vid}}}");
    let mut accepted = Vec::new();
    let mut telling = Vec::new();
    for element in [
        node.clone(),
        vid.to_string(),
        format!("'{vid}'"),
        "$node".into(),
        "$map".into(),
        "$bytes".into(),
    ] {
        for write in [
            "SET n.x = 1",
            "SET n += {x: 1}",
            "SET n = {x: 1}",
            "SET n:Doc",
            "REMOVE n.t",
            "REMOVE n:Other",
            "DELETE n",
            "DETACH DELETE n",
            "CREATE (n)-[:HID]->(:Doc)",
            "CREATE (:Doc)-[:HID]->(n)",
            "MERGE (n)-[:HID]->(:Doc {t: 'new'})",
            "MERGE (:Doc {t: 'new'})-[:HID]->(n)",
            "FOREACH (m IN [n] | SET m.x = 1)",
            "FOREACH (m IN [n] | DETACH DELETE m)",
        ] {
            for bind in [
                format!("WITH {element} AS n"),
                format!("UNWIND [{element}] AS n"),
                format!("MATCH (d:Doc {{t: 'alpha'}}) WITH coalesce({element}, d) AS n"),
                format!(
                    "MATCH (d:Doc {{t: 'alpha'}}) WITH CASE WHEN true THEN {element} ELSE d END AS n"
                ),
                format!("CALL {{ RETURN {element} AS n }} WITH n"),
            ] {
                run(
                    &db,
                    &format!("{bind} {write}"),
                    vid,
                    &mut accepted,
                    &mut telling,
                )
                .await?;
            }
        }
    }
    for element in [edge, "$edge".to_owned()] {
        for write in ["SET r.x = 1", "SET r += {x: 1}", "REMOVE r.x", "DELETE r"] {
            for bind in [
                format!("WITH {element} AS r"),
                format!("UNWIND [{element}] AS r"),
                format!("MATCH (:Doc)-[q:LIKES]->(:Doc) WITH coalesce({element}, q) AS r"),
            ] {
                run(
                    &db,
                    &format!("{bind} {write}"),
                    vid,
                    &mut accepted,
                    &mut telling,
                )
                .await?;
            }
        }
    }
    assert!(accepted.is_empty(), "accepted: {accepted:#?}");
    assert!(telling.is_empty(), "tells what is stored: {telling:#?}");
    assert_eq!(contents(&db).await?, before);
    Ok(())
}

/// Runs a statement that must fail without naming what the id stands for.
async fn run(
    db: &Uni,
    statement: &str,
    vid: i64,
    accepted: &mut Vec<String>,
    telling: &mut Vec<String>,
) -> Result<()> {
    let id = u64::try_from(vid)?;
    let node = Value::Node(uni_common::Node {
        vid: Vid::from(id),
        labels: vec!["Doc".into()],
        properties: Default::default(),
    });
    let edge = Value::Edge(uni_common::Edge {
        eid: Eid::from(1),
        edge_type: "LIKES".into(),
        src: Vid::from(0),
        dst: Vid::from(1),
        properties: Default::default(),
    });
    let map = [
        ("_vid".to_owned(), Value::Int(vid)),
        ("_labels".to_owned(), Value::List(vec!["Doc".into()])),
    ];
    // The bytes the engine itself writes for that node.
    let bytes = Value::Bytes(uni_common::cypher_value_codec::encode(&node));
    let tx = db.session().tx().await?;
    match tx
        .query_with(statement)
        .param("map", Value::Map(map.into_iter().collect()))
        .param("bytes", bytes)
        .param("node", node)
        .param("edge", edge)
        .fetch_all()
        .await
    {
        Ok(_) => accepted.push(statement.to_owned()),
        Err(e) if e.to_string().contains("Other") => telling.push(format!("{statement}: {e}")),
        Err(_) => {}
    }
    tx.rollback();
    Ok(())
}

#[tokio::test]
async fn a_map_has_no_properties_but_its_own() -> Result<()> {
    let db = graph().await?;
    let (vid, _) = others(&db).await?;
    for expression in [
        format!("{{_vid: {vid}, _labels: ['Doc']}}"),
        format!("startNode({{_eid: 0, _type: 'LIKES', _src: {vid}, _dst: {vid}}})"),
        format!("nodes({{nodes: [{{_vid: {vid}, _labels: ['Doc']}}], relationships: []}})[0]"),
        "$node".to_owned(),
    ] {
        for statement in [
            format!("MATCH (d:Doc) WITH {expression} AS v RETURN v.t AS t"),
            format!("MATCH (d:Doc) SET d.t = {expression}.t RETURN d.t AS t"),
            format!("MATCH (d:Doc) WITH d, {expression} AS v SET d.t = v.t RETURN d.t AS t"),
            format!("RETURN [v IN [{expression}] | v.t] AS t"),
            format!("UNWIND [{expression}] AS v RETURN v.t AS t, v AS v"),
        ] {
            let tx = db.session().tx().await?;
            let node = Value::Node(uni_common::Node {
                vid: Vid::from(u64::try_from(vid)?),
                labels: vec!["Doc".into()],
                properties: Default::default(),
            });
            let shown = match tx
                .query_with(&statement)
                .param("node", node)
                .fetch_all()
                .await
            {
                Ok(result) => format!("{:?}", sorted(&result)),
                Err(e) => e.to_string(),
            };
            assert!(!shown.contains("gamma"), "{statement}: {shown}");
            tx.rollback();
        }
    }
    Ok(())
}

#[tokio::test]
async fn a_null_matches_nothing() -> Result<()> {
    let db = graph().await?;
    for (statement, rows) in [
        ("WITH null AS r MATCH (a:Doc)-[r]->(b) RETURN b.t AS t", 0),
        (
            "WITH null AS r MATCH (a:Doc)-[r:LIKES]->(b) RETURN b.t AS t",
            0,
        ),
        ("WITH null AS n MATCH (n) RETURN n AS t", 0),
        ("WITH null AS n MATCH (n:Doc) RETURN n AS t", 0),
        ("WITH null AS n MATCH (n)-[:LIKES]->(b) RETURN b.t AS t", 0),
        (
            "WITH null AS n MATCH (a:Doc)-[:LIKES]->(n) RETURN a.t AS t",
            0,
        ),
        (
            "WITH null AS n MATCH (a:Doc)-[:NEW]->(n) RETURN a.t AS t",
            0,
        ),
        (
            "WITH null AS n OPTIONAL MATCH (n)-[:LIKES]->(b) RETURN b.t AS t",
            1,
        ),
        (
            "WITH null AS r OPTIONAL MATCH (:Doc)-[r]->(b) RETURN b.t AS t",
            1,
        ),
        (
            "WITH null AS n OPTIONAL MATCH (:Doc)-[:LIKES]->(n) RETURN n AS t",
            1,
        ),
        // The endpoints of an undirected relationship, one of them null.
        ("WITH null AS n MATCH (n)-[r:LIKES]-(:Doc) RETURN r AS t", 0),
        (
            "WITH null AS n OPTIONAL MATCH (n)-[r:LIKES]-(:Doc) RETURN r AS t",
            1,
        ),
        (
            "WITH null AS n OPTIONAL MATCH (:Doc)-[r:LIKES]-(n) RETURN r AS t",
            1,
        ),
        (
            "MATCH (d:Doc) WITH d, null AS n OPTIONAL MATCH (n)-[r:LIKES]-(d) \
             WHERE r.w IS NULL RETURN r AS t",
            2,
        ),
        (
            "UNWIND [null] AS n UNWIND COLLECT { MATCH (n) RETURN 1 } AS t RETURN t",
            0,
        ),
        (
            "UNWIND [null] AS r UNWIND COLLECT { MATCH ()-[r]->() RETURN 1 } AS t RETURN t",
            0,
        ),
    ] {
        let result = db.session().query(statement).await;
        let result = result.map_err(|e| anyhow::anyhow!("{statement}: {e}"))?;
        assert_eq!(
            result.rows().len(),
            rows,
            "{statement}: {:?}",
            sorted(&result)
        );
    }
    Ok(())
}

#[tokio::test]
async fn a_pattern_cannot_name_a_value() -> Result<()> {
    let db = graph().await?;
    for bind in [
        "WITH 'x' AS n",
        "UNWIND [2] AS n",
        "WITH {_vid: 0} AS n",
        "WITH [1] AS n",
    ] {
        for use_of in [
            "MATCH (n) RETURN 1 AS o",
            "MATCH (n)-[:LIKES]->() RETURN 1 AS o",
            "MATCH ()-[:LIKES]->(n) RETURN 1 AS o",
            "MATCH ()-[n]->() RETURN 1 AS o",
            "RETURN COLLECT { MATCH (n) RETURN 1 } AS o",
            "RETURN COLLECT { MATCH ()-[n]->() RETURN 1 } AS o",
            "RETURN EXISTS { MATCH (n)-[:LIKES]->() } AS o",
            "RETURN COUNT { MATCH ()-[:LIKES]->(n) } AS o",
            "RETURN [(n)-[:LIKES]->(m) | m.t] AS o",
            "RETURN [(m)-[:LIKES]->(n) | m.t] AS o",
        ] {
            let statement = format!("{bind} {use_of}");
            let error = match db.session().query(&statement).await {
                Ok(result) => panic!("{statement}: {:?}", sorted(&result)),
                Err(e) => e.to_string(),
            };
            assert!(
                error.contains("VariableTypeConflict"),
                "{statement}: {error}"
            );
        }
    }
    Ok(())
}

/// A loop variable hides an outer node of its name, properties and all.
#[tokio::test]
async fn a_loop_variable_hides_an_outer_node() -> Result<()> {
    let db = graph().await?;
    for (expression, expected) in [
        ("[n IN [{t: 'own'}] | n.t]", "own"),
        ("[n IN [{t: 'own'}] WHERE n.t = 'own' | 'own']", "own"),
        ("toString(any(n IN [{t: 'own'}] WHERE n.t = 'own'))", "true"),
        ("reduce(s = '', n IN [{t: 'own'}] | s + n.t)", "own"),
        (
            "[n IN [other] | COLLECT { MATCH (n) RETURN n.t }[0]]",
            "beta",
        ),
        ("[n IN [other] | [(n)<-[:LIKES]-(m) | n.t][0]]", "beta"),
    ] {
        let statement = format!(
            "MATCH (n:Doc {{t: 'alpha'}}), (other:Doc {{t: 'beta'}}) \
             RETURN n.t AS outer, {expression} AS v"
        );
        let result = db.session().query(&statement).await;
        let shown = sorted(&result.map_err(|e| anyhow::anyhow!("{statement}: {e}"))?);
        assert!(
            shown.len() == 1 && shown[0].contains("alpha") && shown[0].contains(expected),
            "{statement}: {shown:?}"
        );
    }
    Ok(())
}

/// `n._vid` is where the engine keeps the identity of `n`.
#[tokio::test]
async fn an_identity_column_cannot_be_named() -> Result<()> {
    let db = graph().await?;
    for statement in [
        "WITH 2 AS `n._vid` CREATE (n)-[:HID]->(:Doc)",
        "MATCH (n:Doc) WITH n, 2 AS `n._vid` MATCH (n)-[:HID]->(m) RETURN m.t",
        "UNWIND [2] AS `n._vid` RETURN 1 AS o",
        "CALL { RETURN 2 AS `n._vid` } RETURN 1 AS o",
        "MATCH (`n._vid`:Doc) RETURN 1 AS o",
        "RETURN COLLECT { WITH 2 AS `n._vid` RETURN 1 } AS o",
    ] {
        let tx = db.session().tx().await?;
        let error = tx.query(statement).await.map(|r| sorted(&r));
        assert!(
            matches!(&error, Err(e) if e.to_string().contains("InvalidVariableName")),
            "{statement}: {error:?}"
        );
        tx.rollback();
    }
    // A property that is spelled so is only a name.
    db.session()
        .query("MATCH (n:Doc) RETURN n._vid, n.t AS `n.t`")
        .await?;
    Ok(())
}

/// Statements that bind `n` to a stored or given value of bytes.
const BYTES_AS_N: &[&str] = &[
    "MATCH (h:Blob) WITH h.b AS n",
    "MATCH (h:Blob) WITH h, h.b AS n",
    "MATCH (h:Blob) UNWIND [h.b] AS n",
    "MATCH (h:Blob) UNWIND [h.b, 1] AS n",
    "MATCH (h:Blob) WITH coalesce(null, h.b) AS n",
    "MATCH (h:Blob) WITH {k: h.b}.k AS n",
    "MATCH (h:Blob) WITH properties(h).b AS n",
    "MATCH (h:Blob) WITH head(collect(h.b)) AS n",
    "MATCH (h:Blob) WITH CASE WHEN true THEN h.b ELSE h END AS n",
    "MATCH (h:Blob) CALL { WITH h RETURN h.b AS n } WITH n",
    "MATCH (h:Blob) UNWIND [x IN [h.b] | x] AS n",
    "MATCH (h:Blob) UNWIND [x IN [1] | h.b] AS n",
    "MATCH (h:Blob) UNWIND [x IN [h.b] WHERE x IS NOT NULL] AS n",
    "MATCH (h:Blob) UNWIND tail([1, h.b]) AS n",
    "MATCH (h:Blob) UNWIND [h.b] + [h.b] AS n",
    "MATCH (h:Blob) UNWIND [h.b][0..1] AS n",
    "MATCH (h:Blob) UNWIND reverse([h.b]) AS n",
    "MATCH (h:Blob) UNWIND [[h.b]] AS m UNWIND m AS n",
    "MATCH (h:Blob) UNWIND [{k: h.b}] AS m WITH m.k AS n",
    "MATCH (h:Blob) WITH {k: [h.b]}.k AS m UNWIND m AS n",
    "MATCH (h:Blob) WITH collect(h.b) AS m UNWIND m AS n",
    "MATCH (h:Blob) WITH collect({k: h.b}) AS m UNWIND m AS o WITH o.k AS n",
    "MATCH (h:Blob) WITH reduce(a = null, x IN [h.b] | x) AS n",
    "MATCH (h:Blob) WITH reduce(a = h.b, x IN [1] | a) AS n",
    "MATCH (h:Blob) WITH max(h.b) AS n",
    "MATCH (h:Blob) WITH max(coalesce(h.b, null)) AS n",
    "MATCH (h:Blob) WITH collect([h.b]) AS m UNWIND m AS o UNWIND o AS n",
    "MATCH (h:Blob) WITH collect(DISTINCT coalesce(h.b, null)) AS m UNWIND m AS n",
    "MATCH (h:Blob) WITH coalesce(h.b, null) AS n, count(*) AS c",
    "MATCH (h:Blob) WITH [h.b] AS m, count(*) AS c UNWIND m AS n",
    "MATCH (h:Blob) WITH max(coalesce(h.b, null)) OVER () AS n",
    "MATCH (h:Blob) WITH coalesce([h.b], null) AS m UNWIND m AS n",
    "MATCH (h:Blob) WITH nullIf(h.b, 1) AS n",
    "MATCH (h:Blob) WITH h {.b}.b AS n",
    "MATCH (h:Blob) WITH h['b'] AS n",
    "MATCH (h:Blob) UNWIND COLLECT { MATCH (h) RETURN h.b } AS n",
    "MATCH p = (h:Blob) UNWIND [x IN nodes(p) | x.b] AS n",
    "MATCH (h:Blob) WITH h.b AS n ORDER BY n",
    "WITH $bytes AS n",
    "UNWIND [$bytes] AS n",
    "UNWIND [$bytes, 1] AS n",
    "UNWIND $list AS n",
    "WITH $in.k AS n",
];

/// Bytes that spell what the engine writes for a node are bytes.
#[tokio::test]
async fn stored_bytes_are_no_element() -> Result<()> {
    let db = graph().await?;
    db.schema()
        .label("Blob")
        .property_nullable("b", DataType::Bytes)
        .apply()
        .await?;
    let before = contents(&db).await?;
    let (vid, _) = others(&db).await?;
    let node = Value::Node(uni_common::Node {
        vid: Vid::from(u64::try_from(vid)?),
        labels: vec!["Doc".into()],
        properties: Default::default(),
    });
    let bytes = uni_common::cypher_value_codec::encode(&node);
    let mut found = Vec::new();
    for flushed in [false, true] {
        for bind in BYTES_AS_N {
            for use_of in [
                "SET n.x = 1",
                "SET n:Doc",
                "DETACH DELETE n",
                "CREATE (n)-[:HID]->(:Doc)",
                "MERGE (n)-[:HID]->(:Doc)",
                "RETURN n.t AS o",
                "RETURN COLLECT { MATCH (n) RETURN n.t } AS o",
                "RETURN [(n)<-[:HID]-(m) | n.t] AS o",
                "RETURN n AS o",
                "UNWIND [n] AS m RETURN labels(m) AS o",
            ] {
                let tx = db.session().tx().await?;
                if flushed {
                    tx.execute("MATCH (h:Blob) DELETE h").await?;
                }
                tx.query_with("CREATE (:Blob {b: $b})")
                    .param("b", Value::Bytes(bytes.clone()))
                    .fetch_all()
                    .await?;
                let statement = format!("{bind} {use_of}");
                let of = |v: &[u8]| Value::Bytes(v.to_vec());
                let result = tx
                    .query_with(&statement)
                    .param("bytes", of(&bytes))
                    .param("list", Value::List(vec![of(&bytes)]))
                    .param("in", Value::Map([("k".to_owned(), of(&bytes))].into()))
                    .fetch_all()
                    .await;
                if use_of == "RETURN n AS o" && result.is_err() {
                    found.push(format!("{statement}: {result:?}"));
                }
                if let Ok(result) = result {
                    let rows = sorted(&result).join(" ");
                    let made = rows.contains("Node") || rows.contains("gamma");
                    let bytes_only = use_of != "RETURN n AS o" || rows.contains("Bytes");
                    if made || !bytes_only || rows.contains("Doc") || !use_of.starts_with("RETURN")
                    {
                        found.push(format!("{statement}: {rows}"));
                    }
                }
                tx.rollback();
            }
        }
        if !flushed {
            let tx = db.session().tx().await?;
            tx.query_with("CREATE (:Blob {b: $b})")
                .param("b", Value::Bytes(bytes.clone()))
                .fetch_all()
                .await?;
            tx.commit().await?;
            db.flush().await?;
        }
    }
    assert!(
        found.is_empty(),
        "{} taken for an element: {found:#?}",
        found.len()
    );
    assert_eq!(contents(&db).await?[1], before[1]);
    Ok(())
}

/// Raw and encoded bytes of one value are equal, wherever either comes from.
#[tokio::test]
async fn bytes_are_compared_by_value() -> Result<()> {
    let db = graph().await?;
    db.schema()
        .label("Blob")
        .property_nullable("b", DataType::Bytes)
        .property_nullable("c", DataType::Bytes)
        .property_nullable("s", DataType::Bytes)
        .apply()
        .await?;
    let encoded = |s: &str| uni_common::cypher_value_codec::encode(&Value::String(s.to_owned()));
    let tx = db.session().tx().await?;
    tx.query_with("CREATE (:Blob {b: $b, c: $c, s: $s})")
        .param("b", Value::Bytes(vec![2, 1, 0]))
        .param("c", Value::Bytes(vec![2, 1, 1]))
        .param("s", Value::Bytes(encoded("abc")))
        .fetch_all()
        .await?;
    tx.commit().await?;
    for (holds, expected) in [
        ("h.b = h.b", true),
        ("h.b = h.c", false),
        ("(h.b < h.c) IS NULL", true),
        ("(h.c STARTS WITH 'a') IS NULL", true),
        ("(h.s STARTS WITH 'a') IS NULL", true),
        ("coalesce(h.b, null) = h.b", true),
        ("coalesce(null, h.b) = h.c", false),
        ("h.b IN [h.c, h.b]", true),
        ("h.b IN [h.c]", false),
        ("h.b IN [1, h.b]", true),
        ("coalesce(h.b, 1) IN [h.b]", true),
        ("[h.b] = [h.b]", true),
        ("[h.b] = [h.c]", false),
        ("nullIf(h.b, h.b) IS NULL", true),
        ("nullIf(h.b, h.c) = h.b", true),
        ("coalesce(nullIf(h.b, h.b), h.c) = h.c", true),
        ("{k: h.b}.k = h.b", true),
        ("any(x IN [h.c, h.b] WHERE x = h.b)", true),
        ("CASE WHEN true THEN h.b ELSE h.c END = h.b", true),
        ("h.b = $b", true),
        ("[h.b] = [$b]", true),
        ("size([h.b, h.c]) = 2", true),
        ("count { MATCH (o:Blob) WHERE o.b = h.b } = 1", true),
    ] {
        let statement = format!("MATCH (h:Blob) RETURN {holds} AS o");
        let result = db
            .session()
            .query_with(&statement)
            .param("b", Value::Bytes(vec![2, 1, 0]))
            .fetch_all()
            .await?;
        assert_eq!(
            result.rows()[0].values()[0],
            Value::Bool(expected),
            "{statement}"
        );
    }
    let counted = db
        .session()
        .query("MATCH (h:Blob) RETURN count(coalesce(nullIf(h.b, h.b), null)) AS o")
        .await?;
    assert_eq!(
        counted.rows()[0].get::<i64>("o")?,
        0,
        "a null is not counted"
    );
    Ok(())
}

/// An id a user makes up never reaches storage.
///
/// The offsets of a flushed adjacency are sized by the largest vertex id, so
/// a relationship from vertex 2^40 made the next traversal, and every one
/// after a reopen, ask for four terabytes and abort the process.
#[tokio::test]
async fn a_made_up_id_reaches_no_storage() -> Result<()> {
    let db = graph().await?;
    let before = contents(&db).await?;
    let ghost = r#"{_vid: 1099511627776, _labels: ['Doc']}"#;
    for write in [
        "SET n.t = 'ghost'",
        "SET n += {t: 'ghost'}",
        "SET n:Doc",
        "CREATE (n)-[:LIKES]->(:Doc)",
        "CREATE (:Doc)-[:LIKES]->(n)",
        "MERGE (n)-[:LIKES]->(:Doc)",
        "MATCH (d:Doc) CREATE (d)-[:LIKES]->(n)",
    ] {
        for bind in [
            format!("UNWIND [{ghost}] AS n"),
            format!("WITH {ghost} AS n"),
            "WITH $node AS n".to_owned(),
            "UNWIND [1099511627776] AS n".to_owned(),
        ] {
            let node = Value::Node(uni_common::Node {
                vid: Vid::from(1 << 40),
                labels: vec!["Doc".into()],
                properties: Default::default(),
            });
            let tx = db.session().tx().await?;
            let result = tx
                .query_with(&format!("{bind} {write}"))
                .param("node", node)
                .fetch_all()
                .await;
            assert!(result.is_err(), "{bind} {write}: {result:?}");
            tx.rollback();
        }
    }
    db.flush().await?;
    let session = db.session();
    let ids = session
        .query("MATCH (n) RETURN max(id(n)) AS o")
        .await?
        .rows()[0]
        .get::<i64>("o")?;
    assert!(ids < 1 << 20, "a vertex has id {ids}");
    session
        .query("MATCH (g:Doc)-[:LIKES]->(x:Doc) RETURN count(x) AS o")
        .await?;
    assert_eq!(contents(&db).await?, before);
    Ok(())
}

/// A write to a null changes nothing, also where the type is known to be null.
#[tokio::test]
async fn a_write_to_null_does_nothing() -> Result<()> {
    let db = graph().await?;
    let before = contents(&db).await?;
    for write in [
        "SET n.t = 'x'",
        "SET n:Doc",
        "REMOVE n.t",
        "DELETE n",
        "DETACH DELETE n",
    ] {
        let tx = db.session().tx().await?;
        let rows = tx
            .query_with(&format!("WITH null AS n {write} RETURN n"))
            .fetch_all()
            .await?;
        assert_eq!(rows.rows()[0].values(), [Value::Null], "{write}");
        tx.commit().await?;
    }
    assert_eq!(contents(&db).await?, before);
    Ok(())
}

/// A returned field was taken for a helper column of the map returned beside
/// it, folded into the map and read as null.
#[tokio::test]
async fn a_field_is_returned_beside_its_map() -> Result<()> {
    let db = graph().await?;
    for map in [
        "{a: 1}",
        "{_vid: 1, a: 1}",
        "{_vid: 1, _labels: ['Doc'], a: 1}",
    ] {
        for bind in [format!("WITH {map} AS m"), format!("UNWIND [{map}] AS m")] {
            for field in ["m.a", "m['a']"] {
                let statement = format!("{bind} RETURN {field}, m, 5 AS `m.b`, m.b AS none");
                let rows = db.session().query(&statement).await?;
                let row = rows.rows()[0].values();
                assert_eq!(row[0], Value::Int(1), "{statement}");
                assert_eq!(row[2], Value::Int(5), "{statement}");
                assert_eq!(row[3], Value::Null, "{statement}");
            }
        }
    }
    Ok(())
}

/// A subquery's pattern refers to the outer element by its name, however that
/// is spelled and however the element came to it.
///
/// Names with an underscore in front or a dot in them were not passed to the
/// body when the element was not in columns of its own, and the pattern then
/// matched every vertex there is.
#[tokio::test]
async fn an_outer_name_of_any_spelling_is_the_outer_element() -> Result<()> {
    let db = graph().await?;
    let session = db.session();
    for name in ["m", "_m", "__m", "`a.b`", "`_a.b`"] {
        for bind in [
            format!("MATCH (n:Doc) WITH coalesce(null, n) AS {name}"),
            format!("MATCH (n:Doc) WITH collect(n) AS ns UNWIND ns AS {name}"),
            format!("MATCH ({name}:Doc) WITH {name}, count(*) AS c"),
            format!("MATCH ({name}:Doc)"),
        ] {
            for (body, rows) in [
                (
                    format!("COLLECT {{ MATCH ({name}) RETURN {name}.t }}"),
                    [
                        r#"[List([String("alpha")])]"#,
                        r#"[List([String("beta")])]"#,
                    ],
                ),
                (
                    format!("COUNT {{ MATCH ({name}) }}"),
                    ["[Int(1)]", "[Int(1)]"],
                ),
                (
                    format!("[({name})-[:LIKES]->(o) | o.t]"),
                    ["[List([String(\"beta\")])]", "[List([])]"],
                ),
                (
                    format!("EXISTS {{ ({name})-[:LIKES]->() }}"),
                    ["[Bool(false)]", "[Bool(true)]"],
                ),
            ] {
                let statement = format!("{bind} RETURN {body} AS l");
                let result = session.query(&statement).await;
                let result = result.map_err(|e| anyhow::anyhow!("{statement}: {e}"))?;
                assert_eq!(sorted(&result), rows, "{statement}");
            }
        }
        let bind = format!("MATCH (:Doc)-[r:LIKES]->() WITH coalesce(null, r) AS {name}");
        let statement = format!("{bind} RETURN COLLECT {{ MATCH ()-[{name}]->(o) RETURN o.t }}");
        let result = session.query(&statement).await;
        let result = result.map_err(|e| anyhow::anyhow!("{statement}: {e}"))?;
        assert_eq!(
            sorted(&result),
            [r#"[List([String("beta")])]"#],
            "{statement}"
        );
    }
    Ok(())
}

/// A relationship that two clauses match is still that relationship in a
/// subquery.
///
/// What the second clause walked to stayed in the row under a name the
/// subquery's own step used too. The subquery then left the relationship out
/// and matched every other one of the vertex instead.
#[tokio::test]
async fn a_relationship_matched_twice_is_the_same_in_a_subquery() -> Result<()> {
    let db = graph().await?;
    let tx = db.session().tx().await?;
    tx.execute("MATCH (b:Doc {t: 'beta'}) CREATE (b)-[:HID]->(b)")
        .await?;
    tx.commit().await?;
    for again in [
        "MATCH (a)-[r]->()",
        "MATCH (a)-[r:LIKES]-()",
        "OPTIONAL MATCH (a)-[r]->()",
        "MATCH (a)-[r]->(b)",
        "MATCH (a)-[r]->() MATCH ()-[r]->(b)",
    ] {
        for (body, expected) in [
            (
                "COLLECT { MATCH (b)<-[r]-(o) RETURN o.t }",
                r#"List([String("alpha")])"#,
            ),
            ("COUNT { MATCH (b)<-[r]-(b) }", "Int(0)"),
            ("EXISTS { (b)-[r]-(b) }", "Bool(false)"),
            ("[(b)<-[r]-(o) | o.t]", r#"List([String("alpha")])"#),
            ("COUNT { MATCH (b)<--(b) }", "Int(1)"),
        ] {
            let statement = format!("MATCH (a:Doc)-[r:LIKES]->(b:Doc) {again} RETURN {body} AS l");
            let result = db.session().query(&statement).await;
            let result = result.map_err(|e| anyhow::anyhow!("{statement}: {e}"))?;
            assert_eq!(sorted(&result), [format!("[{expected}]")], "{statement}");
        }
    }
    Ok(())
}

/// A subquery in a write clause sees the outer relationship, whatever else
/// the statement reads of it.
///
/// A write clause passes its rows as values, and the plan had kept only the
/// id of a relationship nothing else read: the subquery failed.
#[tokio::test]
async fn a_subquery_in_a_write_matches_the_outer_relationship() -> Result<()> {
    let db = graph().await?;
    for bind in [
        "MATCH (a:Doc)-[r:LIKES]->(b:Doc)",
        "MATCH (a:Doc)-[r]->(b:Doc)",
        "MATCH (b:Doc)<-[r:LIKES]-(a:Doc)",
        "MATCH (a:Doc)-[r:LIKES]->(b:Doc) MATCH (a)-[r]->()",
        "MATCH (b:Doc {t: 'beta'}) OPTIONAL MATCH (a)-[r:LIKES]->(b)",
    ] {
        for value in [
            "COUNT { MATCH (b)<-[r]-() }",
            "size(COLLECT { MATCH (b)<-[r]-(o) RETURN o.t })",
            "CASE WHEN EXISTS { ()-[r]->(b) } THEN 1 ELSE 0 END",
            "COUNT { MATCH ()-[r]->() WHERE type(r) = 'LIKES' }",
        ] {
            for write in [
                format!("SET b.n = {value}"),
                format!("CREATE (:Out {{n: {value}}})"),
                format!("CREATE (:Out {{n: {value}}}) CREATE (:Other)"),
                format!("MERGE (:Out {{n: {value}}})"),
                format!("MERGE (made:Out) ON CREATE SET made.n = {value}"),
                format!("FOREACH (i IN [{value}] | CREATE (:Out {{n: i}}))"),
                format!("FOREACH (i IN [0] | CREATE (:Out {{n: {value}}}))"),
            ] {
                let tx = db.session().tx().await?;
                let statement = format!("{bind} {write}");
                let done = tx.execute(&statement).await;
                done.map_err(|e| anyhow::anyhow!("{statement}: {e}"))?;
                let read = tx
                    .query("MATCH (n) WHERE n.n IS NOT NULL RETURN n.n")
                    .await?;
                assert_eq!(sorted(&read), ["[Int(1)]"], "{statement}");
                tx.rollback();
            }
        }
    }
    Ok(())
}

/// An unnamed element of a subquery is not an unnamed element outside it.
///
/// Both are given a name by the planner, and the same one: the body took the
/// outer element for its own and matched nothing else.
#[tokio::test]
async fn an_unnamed_element_is_not_the_outer_one() -> Result<()> {
    let db = graph().await?;
    let tx = db.session().tx().await?;
    tx.execute("MATCH (a:Doc {t: 'alpha'}), (b:Doc {t: 'beta'}) CREATE (b)-[:HID]->(a)")
        .await?;
    tx.commit().await?;
    // alpha -LIKES-> beta, alpha -HID-> gamma, beta -HID-> alpha.
    for bind in [
        "MATCH (a:Doc {t: 'beta'})-->()",
        "MATCH ()<--(a:Doc {t: 'beta'})",
        "MATCH ()-->(a:Doc {t: 'beta'})-->()",
        "MATCH (a:Doc {t: 'beta'}) OPTIONAL MATCH (a)-[:LIKES]->()",
        "MATCH (a:Doc {t: 'beta'})-[*1..1]->()",
    ] {
        for (value, expected) in [
            ("COUNT { MATCH () }", 3),
            ("COUNT { MATCH ()-->() }", 3),
            ("COUNT { MATCH (a)<-[:LIKES]-() }", 1),
            ("COUNT { MATCH (a)-->()-->() }", 2),
            (
                "COUNT { MATCH (a)-->() WHERE EXISTS { ()-[:LIKES]->() } }",
                1,
            ),
            ("size(COLLECT { MATCH (o)-->() RETURN o.t })", 3),
            ("COUNT { MATCH (o)-->() RETURN * }", 3),
            (
                "CASE WHEN EXISTS { MATCH ()-[:LIKES]->(a) } THEN 1 ELSE 0 END",
                1,
            ),
            (
                "CASE WHEN EXISTS { (a)-[:HID]->()-[:HID]->() } THEN 1 ELSE 0 END",
                1,
            ),
        ] {
            let statement = format!("{bind} RETURN {value} AS n");
            let result = db.session().query(&statement).await;
            let result = result.map_err(|e| anyhow::anyhow!("{statement}: {e}"))?;
            assert_eq!(
                sorted(&result),
                [format!("[Int({expected})]")],
                "{statement}"
            );

            let tx = db.session().tx().await?;
            let statement = format!("{bind} SET a.n = {value} RETURN a.n");
            let result = tx.query(&statement).await;
            let result = result.map_err(|e| anyhow::anyhow!("{statement}: {e}"))?;
            assert_eq!(
                sorted(&result),
                [format!("[Int({expected})]")],
                "{statement}"
            );
            tx.rollback();
        }
        for (read, expected) in [
            (
                format!("{bind} RETURN size([(a)<-[:LIKES]-() | 1]) AS n"),
                1,
            ),
            (format!("{bind} RETURN size([(a)-->()-->() | 1]) AS n"), 2),
            (
                format!("{bind} WITH a WHERE (a)-->()-->() RETURN 1 AS n"),
                1,
            ),
            (
                format!("{bind} CALL {{ MATCH () RETURN count(*) AS n }} RETURN n"),
                3,
            ),
            (
                format!(
                    "{bind} CALL {{ WITH a MATCH (a)-->()-->() RETURN count(*) AS n }} RETURN n"
                ),
                2,
            ),
        ] {
            let result = db.session().query(&read).await;
            let result = result.map_err(|e| anyhow::anyhow!("{read}: {e}"))?;
            assert_eq!(sorted(&result), [format!("[Int({expected})]")], "{read}");
        }
    }
    for (statement, expected) in [
        (
            "MATCH (a:Doc {t: 'beta'})-->() WHERE EXISTS { (a)<-[:LIKES]-() } RETURN a.t",
            1,
        ),
        (
            "MATCH (a:Doc {t: 'beta'})-->() WHERE (a)<-[:LIKES]-() RETURN a.t",
            1,
        ),
        (
            "MATCH (a:Doc {t: 'beta'})-->() WHERE COUNT { MATCH () } = 3 RETURN a.t",
            1,
        ),
    ] {
        let result = db.session().query(statement).await;
        let result = result.map_err(|e| anyhow::anyhow!("{statement}: {e}"))?;
        assert_eq!(result.rows().len(), expected, "{statement}");
    }
    Ok(())
}

/// The clauses around an administrative procedure see the elements that were
/// matched.
///
/// They are evaluated row by row, from a match that was planned on its own and
/// returned ids alone: `RETURN n` was a number, everything about `r` null, a
/// subquery that names `n` matched every node, and a named path panicked.
#[tokio::test]
async fn clauses_around_an_administrative_procedure_see_the_elements() -> Result<()> {
    let db = graph().await?;
    let session = db.session();
    let of_nodes = [
        "n",
        "n.t",
        "n['t']",
        "labels(n)",
        "id(n)",
        "properties(n)",
        "keys(n)",
        "n:Doc",
        "COUNT { MATCH (n) }",
        "COLLECT { MATCH (n)-->(o) RETURN o.t }",
        "EXISTS { (n)-->() }",
        "collect(n)",
    ];
    let of_relationships = [
        "r",
        "r.w",
        "type(r)",
        "id(r)",
        "properties(r)",
        "startNode(r)",
        "endNode(r).t",
        "COUNT { MATCH ()-[r]->() }",
        "[n.t, m.t]",
    ];
    for (bind, relationships, path) in [
        ("MATCH (n:Doc)", false, false),
        ("MATCH (n)-[r]->(m)", true, false),
        (
            "MATCH (n:Doc) OPTIONAL MATCH (n)-[r:LIKES]->(m)",
            true,
            false,
        ),
        ("MATCH p = (n:Doc)-[r]->(m)", true, true),
        ("MATCH p = (n:Doc)", false, true),
    ] {
        let mut values = of_nodes.to_vec();
        if relationships {
            values.extend(of_relationships);
        }
        if path {
            values.extend(["length(p)", "nodes(p)", "relationships(p)", "p"]);
        }
        for value in values {
            let mut answers = Vec::new();
            for between in [
                "CALL uni.admin.compactionStatus() YIELD l1_runs",
                "WITH *, 0 AS l1_runs",
            ] {
                let statement = format!("{bind} {between} RETURN {value} AS v");
                let result = session.query(&statement).await;
                let result = result.map_err(|e| anyhow::anyhow!("{statement}: {e}"))?;
                let mut rows: Vec<uni_db::Value> = result
                    .rows()
                    .iter()
                    .map(|r| r.values()[0].clone())
                    .collect();
                rows.sort_by_key(|v| match v {
                    uni_db::Value::Node(n) => format!("{} {:?}", n.vid.as_u64(), n.labels),
                    uni_db::Value::Edge(e) => format!("{} {}", e.eid.as_u64(), e.edge_type),
                    uni_db::Value::Path(p) => format!("{:?}", p.edges.first().map(|e| e.eid)),
                    other => format!("{other:?}"),
                });
                let properties: Vec<_> = rows.iter().map(|v| v.entity_properties()).collect();
                answers.push((rows, properties));
            }
            assert!(!answers[0].0.is_empty(), "{bind} {value}");
            assert_eq!(answers[0], answers[1], "{bind} {value}");
        }
    }
    Ok(())
}
