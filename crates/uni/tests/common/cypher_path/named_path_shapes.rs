// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A named path holds every part of its pattern, whatever the parts are.
//!
//! A path is the alternating sequence of the nodes and relationships its
//! pattern matched (openCypher 9). A pattern is put together from plain
//! relationships, variable-length ones and quantified groups, and different
//! operators bind them, so the tests run every sequence of up to four parts.
//! Each part takes one step along the chain `0 -> 1 -> 2 -> 3 -> 4`, so the
//! path of `k` parts is known without the engine: the nodes `0..=k` and the
//! relationships `1..=k`.

// Rust guideline compliant

use anyhow::{Result, anyhow, ensure};
use uni_db::{DataType, Path, Session, Uni, Value};

const LONGEST: usize = 4;

/// One part of a pattern, which takes one step along the chain.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Part {
    /// `-[:T]->()`
    Fixed,
    /// `-[:T*1..1]->()`
    Variable,
    /// ` (()-[:T]->()){1} ()`
    Group,
}

/// Whether the variables inside a group have names, which decides the operator
/// that walks it. Named ones need a declared relationship type.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Inner {
    Named,
    Unnamed,
}

/// Every sequence of one to [`LONGEST`] parts.
fn shapes() -> Vec<Vec<Part>> {
    let mut all: Vec<Vec<Part>> = Vec::new();
    let mut longest = vec![Vec::new()];
    for _ in 0..LONGEST {
        longest = longest
            .iter()
            .flat_map(|shape: &Vec<Part>| {
                [Part::Fixed, Part::Variable, Part::Group].map(|part| {
                    let mut longer = shape.clone();
                    longer.push(part);
                    longer
                })
            })
            .collect();
        all.extend(longest.iter().cloned());
    }
    all
}

/// Whether a relationship follows a group.
fn continues_after_a_group(shape: &[Part]) -> bool {
    shape
        .windows(2)
        .any(|pair| pair[0] == Part::Group && pair[1] != Part::Group)
}

fn pattern(shape: &[Part], inner: Inner) -> String {
    let mut text = "p = (n0:N {id: 0})".to_owned();
    for (i, part) in (1..).zip(shape) {
        text += &match (part, inner) {
            (Part::Fixed, _) => format!("-[:T]->(n{i})"),
            (Part::Variable, _) => format!("-[:T*1..1]->(n{i})"),
            (Part::Group, Inner::Named) => format!(" ((u{i})-[:T]->(v{i})){{1}} (n{i})"),
            (Part::Group, Inner::Unnamed) => format!(" (()-[:T]->()){{1}} (n{i})"),
        };
    }
    text
}

/// The chain `0 -> 1 -> 2 -> 3 -> 4`; relationship `w` ends at node `w`.
async fn chain(declared: bool, flushed: bool) -> Result<Uni> {
    let db = Uni::in_memory().build().await?;
    if declared {
        db.schema()
            .label("N")
            .property("id", DataType::Int64)
            .edge_type("T", &["N"], &["N"])
            .property("w", DataType::Int64)
            .apply()
            .await?;
    }
    let tx = db.session().tx().await?;
    tx.execute(
        "CREATE (:N {id: 0})-[:T {w: 1}]->(:N {id: 1})-[:T {w: 2}]->(:N {id: 2})\
         -[:T {w: 3}]->(:N {id: 3})-[:T {w: 4}]->(:N {id: 4})",
    )
    .await?;
    tx.commit().await?;
    if flushed {
        db.flush().await?;
    }
    Ok(db)
}

/// What is wrong with the path that `pattern` binds, if anything.
///
/// Reads the path through the functions of the language and as a value, whose
/// relationships must connect the nodes beside them.
async fn defect(session: &Session, pattern: &str, steps: usize) -> Result<()> {
    let steps = i64::try_from(steps)?;
    let read = session
        .query(&format!(
            "MATCH {pattern} RETURN length(p) AS length, [n IN nodes(p) | n.id] AS ids, \
             [r IN relationships(p) | r.w] AS ws"
        ))
        .await?;
    ensure!(read.len() == 1, "{} rows, want 1", read.len());
    let row = &read.rows()[0];
    let length: i64 = row.get("length")?;
    let ids: Vec<Option<i64>> = row.get("ids")?;
    let ws: Vec<Option<i64>> = row.get("ws")?;
    let want_ids: Vec<Option<i64>> = (0..=steps).map(Some).collect();
    let want_ws: Vec<Option<i64>> = (1..=steps).map(Some).collect();
    ensure!(
        length == steps && ids == want_ids && ws == want_ws,
        "length {length}, nodes {ids:?}, relationships {ws:?}"
    );

    let read = session.query(&format!("MATCH {pattern} RETURN p")).await?;
    ensure!(read.len() == 1, "{} paths, want 1", read.len());
    let path: Path = read.rows()[0].get("p")?;
    ensure!(
        path.nodes.len() == want_ids.len() && path.edges.len() == want_ws.len(),
        "the value has {} nodes and {} relationships",
        path.nodes.len(),
        path.edges.len()
    );
    for (id, node) in (0..).zip(&path.nodes) {
        ensure!(
            node.labels == ["N"] && node.properties.get("id") == Some(&Value::Int(id)),
            "node {id} of the value is {node:?}"
        );
    }
    for ((w, edge), ends) in (1..).zip(&path.edges).zip(path.nodes.windows(2)) {
        ensure!(
            edge.edge_type == "T"
                && edge.properties.get("w") == Some(&Value::Int(w))
                && edge.src == ends[0].vid
                && edge.dst == ends[1].vid,
            "relationship {w} of the value is {edge:?}"
        );
    }
    Ok(())
}

/// Checks the shapes `wanted` selects, before and after a flush.
async fn check(inner: Inner, declared: bool, wanted: impl Fn(&[Part]) -> bool) -> Result<()> {
    let shapes: Vec<Vec<Part>> = shapes().into_iter().filter(|s| wanted(s)).collect();
    ensure!(!shapes.is_empty(), "no shape selected");
    let mut wrong = Vec::new();
    for flushed in [false, true] {
        let db = chain(declared, flushed).await?;
        let session = db.session();
        for shape in &shapes {
            let pattern = pattern(shape, inner);
            if let Err(e) = defect(&session, &pattern, shape.len()).await {
                wrong.push(format!(
                    "declared {declared}, flushed {flushed}, {pattern}: {e}"
                ));
            }
        }
    }
    ensure!(wrong.is_empty(), "{}:\n{}", wrong.len(), wrong.join("\n"));
    Ok(())
}

#[test]
fn there_are_120_shapes() {
    let shapes = shapes();
    assert_eq!(shapes.len(), 3 + 9 + 27 + 81);
    let distinct: std::collections::HashSet<String> =
        shapes.iter().map(|s| pattern(s, Inner::Named)).collect();
    assert_eq!(distinct.len(), shapes.len());
}

fn fixed_alone(shape: &[Part]) -> bool {
    shape.iter().all(|&part| part == Part::Fixed)
}

fn with_variable_length(shape: &[Part]) -> bool {
    shape.contains(&Part::Variable) && !shape.contains(&Part::Group)
}

fn ends_in_groups(shape: &[Part]) -> bool {
    shape.contains(&Part::Group) && !continues_after_a_group(shape)
}

/// One test per kind of shape and store, to stay far below the time a test may
/// take.
macro_rules! paths_hold_every_part {
    ($($name:ident: $inner:ident, $declared:literal, $wanted:ident;)*) => {$(
        #[tokio::test(flavor = "multi_thread")]
        async fn $name() -> Result<()> {
            check(Inner::$inner, $declared, $wanted).await
        }
    )*};
}

paths_hold_every_part! {
    paths_of_fixed_relationships: Unnamed, true, fixed_alone;
    paths_of_fixed_relationships_undeclared: Unnamed, false, fixed_alone;
    paths_with_variable_length_relationships: Unnamed, true, with_variable_length;
    paths_with_variable_length_relationships_undeclared: Unnamed, false, with_variable_length;
    paths_that_end_in_groups: Named, true, ends_in_groups;
    paths_that_end_in_unnamed_groups: Unnamed, true, ends_in_groups;
    paths_that_end_in_unnamed_groups_undeclared: Unnamed, false, ends_in_groups;
    paths_that_go_on_after_a_group: Named, true, continues_after_a_group;
    paths_that_go_on_after_an_unnamed_group: Unnamed, true, continues_after_a_group;
    paths_that_go_on_after_an_unnamed_group_undeclared: Unnamed, false, continues_after_a_group;
}

/// The lists of `query`'s column `ids`, in a fixed order.
async fn lists(session: &Session, query: &str) -> Result<Vec<Option<Vec<i64>>>> {
    let result = session
        .query(query)
        .await
        .map_err(|e| anyhow!("{query}: {e}"))?;
    let mut lists = Vec::new();
    for row in result.rows() {
        lists.push(row.get("ids")?);
    }
    lists.sort();
    Ok(lists)
}

/// Paths with more than one match, walked against the arrows, to a bound end,
/// without a match, and read inside the statement.
#[tokio::test(flavor = "multi_thread")]
async fn paths_past_a_variable_part_in_every_clause() -> Result<()> {
    let ids = "RETURN [n IN nodes(p) | n.id] AS ids";
    let list = |ids: &[i64]| Some(ids.to_vec());
    let cases = [
        (
            format!("MATCH p = (:N {{id: 0}})-[:T*1..2]->()-[:T]->() {ids}"),
            vec![list(&[0, 1, 2]), list(&[0, 1, 2, 3])],
        ),
        // A variable part may take no step.
        (
            format!("MATCH p = (:N {{id: 2}})-[:T*0..0]->()-[:T]->() {ids}"),
            vec![list(&[2, 3])],
        ),
        (
            format!("MATCH p = (:N {{id: 0}})-[:T]->()-[:T*0..1]->()-[:T]->() {ids}"),
            vec![list(&[0, 1, 2]), list(&[0, 1, 2, 3])],
        ),
        (
            format!("MATCH p = (:N {{id: 3}})<-[:T*2..2]-()<-[:T]-() {ids}"),
            vec![list(&[3, 2, 1, 0])],
        ),
        // The end is bound already. The second pattern has no variable part.
        (
            format!("MATCH (b:N {{id: 3}}) MATCH p = (:N {{id: 0}})-[:T*2..2]->()-[:T]->(b) {ids}"),
            vec![list(&[0, 1, 2, 3])],
        ),
        (
            format!("MATCH (b:N {{id: 3}}) MATCH p = (:N)-[:T]->()-[:T]->()-[:T]->(b) {ids}"),
            vec![list(&[0, 1, 2, 3])],
        ),
        (
            format!("MATCH p = (:N {{id: 0}})-[:T*2..2]->()-[:T]->() WHERE length(p) = 3 {ids}"),
            vec![list(&[0, 1, 2, 3])],
        ),
        (
            format!("MATCH p = (:N {{id: 0}})-[:T*2..2]->()-[:T]->() WHERE length(p) = 2 {ids}"),
            vec![],
        ),
        (
            format!("MATCH p = (:N {{id: 0}})-[:T*2..2]->()-[:T]->() WITH p {ids}"),
            vec![list(&[0, 1, 2, 3])],
        ),
        // An optional clause binds the whole path or none of it: from 2 only
        // the variable part matches.
        (
            format!("MATCH (a:N) OPTIONAL MATCH p = (a)-[:T*2..2]->()-[:T]->() {ids}"),
            vec![None, None, None, list(&[0, 1, 2, 3]), list(&[1, 2, 3, 4])],
        ),
        (
            format!("MATCH (a:N) OPTIONAL MATCH p = (a)-[:T]->()-[:T*2..2]->() {ids}"),
            vec![None, None, None, list(&[0, 1, 2, 3]), list(&[1, 2, 3, 4])],
        ),
        (
            "MATCH (a:N) WHERE EXISTS { MATCH p = (a)-[:T*2..2]->()-[:T]->() \
             WHERE length(p) = 3 } RETURN [a.id] AS ids"
                .to_owned(),
            vec![list(&[0]), list(&[1])],
        ),
        (
            "MATCH (a:N {id: 0}) \
             RETURN [p = (a)-[:T*2..2]->()-[:T]->() | length(p)] AS ids"
                .to_owned(),
            vec![list(&[3])],
        ),
        // No node of the comprehension's pattern is bound outside it.
        (
            "MATCH (a:N {id: 0}) \
             RETURN [p = (:N {id: 1})-[:T*2..2]->()-[:T]->() | length(p)] AS ids"
                .to_owned(),
            vec![list(&[3])],
        ),
        // Conditions on the nodes of the path, which is bound above them.
        (
            format!("MATCH p = (a:N)-[:T*1..1]->()-[:T]->(c:N) WHERE a.id = 1 AND c.id = 3 {ids}"),
            vec![list(&[1, 2, 3])],
        ),
        (
            format!(
                "MATCH (x:N {{id: 4}}) OPTIONAL MATCH p = (a:N)-[:T*1..1]->()-[:T]->(c:N) \
                 WHERE a.id = 1 {ids}"
            ),
            vec![list(&[1, 2, 3])],
        ),
        (
            format!(
                "MATCH (x:N {{id: 4}}) OPTIONAL MATCH p = (a:N)-[:T*1..1]->()-[:T]->(c:N) \
                 WHERE a.id = 3 {ids}"
            ),
            vec![None],
        ),
    ];
    let mut wrong = Vec::new();
    for (declared, flushed) in [(true, false), (true, true), (false, false), (false, true)] {
        let db = chain(declared, flushed).await?;
        let session = db.session();
        for (query, want) in &cases {
            match lists(&session, query).await {
                Ok(got) if got == *want => {}
                Ok(got) => wrong.push(format!(
                    "declared {declared}, flushed {flushed}, {query}: {got:?}, want {want:?}"
                )),
                Err(e) => wrong.push(format!("declared {declared}, flushed {flushed}, {e}")),
            }
        }
    }
    ensure!(wrong.is_empty(), "{}:\n{}", wrong.len(), wrong.join("\n"));
    Ok(())
}

/// A map on an unnamed relationship is a filter; the relationship is part of
/// the path all the same.
#[tokio::test(flavor = "multi_thread")]
async fn a_property_map_on_an_unnamed_relationship_keeps_it_in_the_path() -> Result<()> {
    for (declared, flushed) in [(true, false), (true, true), (false, false), (false, true)] {
        let db = chain(declared, flushed).await?;
        let session = db.session();
        for (pattern, steps) in [
            ("p = (:N {id: 0})-[:T {w: 1}]->()", 1),
            ("p = (:N {id: 0})-[:T*1..1]->()-[:T {w: 2}]->()", 2),
            ("p = (:N {id: 0})-[:T {w: 1}]->()-[:T*1..1]->()", 2),
        ] {
            defect(&session, pattern, steps)
                .await
                .map_err(|e| anyhow!("declared {declared}, flushed {flushed}, {pattern}: {e}"))?;
        }
        let optional = "MATCH (a:N) OPTIONAL MATCH p = (a)-[:T {w: 1}]->() \
                        RETURN [n IN nodes(p) | n.id] AS ids";
        let got = lists(&session, optional).await?;
        ensure!(
            got == [None, None, None, None, Some(vec![0, 1])],
            "declared {declared}, flushed {flushed}, {optional}: {got:?}"
        );
    }
    Ok(())
}

/// A step that may take none ends where it starts, in a store without any
/// relationship type too: its end is that node, and has to carry its label.
#[tokio::test(flavor = "multi_thread")]
async fn a_step_of_no_length_without_relationship_types() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("N")
        .property("id", DataType::Int64)
        .label("M")
        .property("id", DataType::Int64)
        .apply()
        .await?;
    let tx = db.session().tx().await?;
    tx.execute("CREATE (:N {id: 0}), (:M {id: 1})").await?;
    tx.commit().await?;
    let session = db.session();
    for (query, want) in [
        (
            "MATCH (a:N)-[*0..1]->(b) RETURN [a.id, b.id] AS ids",
            vec![Some(vec![0, 0])],
        ),
        (
            "MATCH p = (a:N)-[*0..1]->(b)-[*0..1]->(c) \
             RETURN [n IN nodes(p) | n.id] + [b.id, c.id] AS ids",
            vec![Some(vec![0, 0, 0])],
        ),
        ("MATCH (a:N)-[*0..1]->(b:M) RETURN [a.id] AS ids", vec![]),
        (
            "MATCH p = (a:N)-[*0..1]->(b:M) RETURN [a.id] AS ids",
            vec![],
        ),
    ] {
        let got = lists(&session, query).await?;
        ensure!(got == want, "{query}: {got:?}, want {want:?}");
    }
    Ok(())
}
