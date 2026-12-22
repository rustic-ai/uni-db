// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Readers that warm adjacency themselves see a pinned snapshot's edges, and a
//! live reader afterwards sees the head's.
//!
//! The algorithm projection, `uni.algo.shortestPath` and the Locy neighbour
//! aggregator warm the adjacency CSR with a version taken from the storage
//! view. The question this pins: does a warm made for a pinned snapshot leak
//! into what a live reader uses, or a live warm into what the snapshot uses?
//!
//! The graph: `a`, `b`, `c` and the edge `a->b` at the snapshot; after it,
//! `a->c` is created and `a->b` deleted, and both are flushed.
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration -E 'test(algo_pinned_snapshot)'

// Rust guideline compliant

use anyhow::Result;
use uni_db::{DataType, Session, Uni};

async fn seed() -> Result<(Uni, String)> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("N")
        .property("name", DataType::String)
        .edge_type("R", &["N"], &["N"])
        .apply()
        .await?;
    let s = db.session();
    let tx = s.tx().await?;
    tx.execute("CREATE (a:N {name: 'a'}), (b:N {name: 'b'}), (c:N {name: 'c'}), (a)-[:R]->(b)")
        .await?;
    tx.commit().await?;
    let snapshot = db.create_snapshot("before").await?;
    let tx = s.tx().await?;
    tx.execute("MATCH (a:N {name: 'a'}), (c:N {name: 'c'}) CREATE (a)-[:R]->(c)")
        .await?;
    tx.execute("MATCH (:N {name: 'a'})-[r:R]->(:N {name: 'b'}) DELETE r")
        .await?;
    tx.commit().await?;
    db.flush().await?;
    Ok((db, snapshot))
}

async fn vid(s: &Session, name: &str) -> Result<i64> {
    Ok(
        s.query(&format!("MATCH (n:N {{name: '{name}'}}) RETURN id(n) AS v"))
            .await?
            .rows()[0]
            .get("v")?,
    )
}

/// Whether `uni.algo.shortestPath` finds a path `a -> to`.
async fn reachable(s: &Session, to: &str) -> Result<bool> {
    let (a, t) = (vid(s, "a").await?, vid(s, to).await?);
    let rows = s
        .query(&format!(
            "MATCH (a), (t) WHERE id(a) = {a} AND id(t) = {t} \
             CALL uni.algo.shortestPath(a, t, ['R']) YIELD length RETURN length"
        ))
        .await?;
    Ok(!rows.rows().is_empty())
}

/// The names in `a`'s weakly connected component, by `uni.algo.wcc`.
async fn wcc_with_a(s: &Session) -> Result<Vec<String>> {
    let rows = s
        .query(
            "CALL uni.algo.wcc({nodeLabels: ['N'], edgeTypes: ['R']}, {}) \
             YIELD nodeId, componentId \
             MATCH (n) WHERE id(n) = nodeId \
             RETURN n.name AS name, componentId AS comp",
        )
        .await?;
    let comps: Vec<(String, i64)> = rows
        .rows()
        .iter()
        .map(|r| Ok((r.get::<String>("name")?, r.get::<i64>("comp")?)))
        .collect::<Result<_>>()?;
    let a_comp = comps.iter().find(|(n, _)| n == "a").map(|(_, c)| *c);
    let mut out: Vec<String> = comps
        .into_iter()
        .filter(|(_, c)| Some(*c) == a_comp)
        .map(|(n, _)| n)
        .collect();
    out.sort();
    Ok(out)
}

/// What a reader of each view must answer: (`a->b`, `a->c`, `a`'s component).
async fn check(s: &Session, at_snapshot: bool, stage: &str) -> Vec<String> {
    let want = if at_snapshot {
        (true, false, vec!["a".to_string(), "b".to_string()])
    } else {
        (false, true, vec!["a".to_string(), "c".to_string()])
    };
    let mut bad = Vec::new();
    match reachable(s, "b").await {
        Ok(v) if v == want.0 => {}
        other => bad.push(format!(
            "{stage}: shortestPath a->b = {other:?}, want {}",
            want.0
        )),
    }
    match reachable(s, "c").await {
        Ok(v) if v == want.1 => {}
        other => bad.push(format!(
            "{stage}: shortestPath a->c = {other:?}, want {}",
            want.1
        )),
    }
    match wcc_with_a(s).await {
        Ok(v) if v == want.2 => {}
        other => bad.push(format!("{stage}: wcc(a) = {other:?}, want {:?}", want.2)),
    }
    bad
}

/// A pinned reader first, then a live one, then the pinned one again.
#[tokio::test]
async fn algo_pinned_snapshot_then_head() -> Result<()> {
    let (db, snapshot) = seed().await?;
    let mut pinned = db.session();
    pinned.pin_to_version(&snapshot).await?;
    let live = db.session();
    let mut bad = check(&pinned, true, "pinned, first").await;
    bad.extend(check(&live, false, "live, after pinned").await);
    bad.extend(check(&pinned, true, "pinned, after live").await);
    assert!(bad.is_empty(), "{}", bad.join("\n"));
    Ok(())
}

/// A live reader first, then a pinned one, then the live one again.
#[tokio::test]
async fn algo_pinned_snapshot_after_head() -> Result<()> {
    let (db, snapshot) = seed().await?;
    let live = db.session();
    let mut bad = check(&live, false, "live, first").await;
    let mut pinned = db.session();
    pinned.pin_to_version(&snapshot).await?;
    bad.extend(check(&pinned, true, "pinned, after live").await);
    bad.extend(check(&live, false, "live, after pinned").await);
    assert!(bad.is_empty(), "{}", bad.join("\n"));
    Ok(())
}

/// Sets `lance_version` on every entity entry of snapshot `id`'s manifest
/// under `root`, as a writer that stamped the field would have.
fn stamp_lance_versions(root: &std::path::Path, id: &str, value: u64) -> Result<usize> {
    let mut stamped = 0;
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in std::fs::read_dir(&dir)? {
            let path = entry?.path();
            if path.is_dir() {
                stack.push(path);
            } else if path.file_name().and_then(|n| n.to_str()) == Some(&format!("{id}.json")) {
                let mut json: serde_json::Value = serde_json::from_slice(&std::fs::read(&path)?)?;
                for section in ["vertices", "edges"] {
                    if let Some(map) = json.get_mut(section).and_then(|m| m.as_object_mut()) {
                        for entry in map.values_mut() {
                            entry["lance_version"] = serde_json::json!(value);
                            stamped += 1;
                        }
                    }
                }
                std::fs::write(&path, serde_json::to_vec(&json)?)?;
            }
        }
    }
    Ok(stamped)
}

/// A manifest's per-table Lance dataset version is not a row-version
/// ceiling: a manifest that records one (an older manifest, or a writer that
/// stamps it) must not hide the snapshot's rows from readers that warm the
/// adjacency themselves.
#[tokio::test]
async fn algo_pinned_snapshot_ignores_a_stamped_lance_version() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = Uni::open(dir.path().to_str().expect("utf8"))
        .build()
        .await?;
    db.schema()
        .label("N")
        .property("name", DataType::String)
        .edge_type("R", &["N"], &["N"])
        .apply()
        .await?;
    let s = db.session();
    // Commits before the edge, so its row version is well above 1.
    for i in 0..4 {
        let tx = s.tx().await?;
        tx.execute(&format!("CREATE (:Pad {{i: {i}}})")).await?;
        tx.commit().await?;
    }
    let tx = s.tx().await?;
    tx.execute("CREATE (a:N {name: 'a'}), (b:N {name: 'b'}), (c:N {name: 'c'}), (a)-[:R]->(b)")
        .await?;
    tx.commit().await?;
    db.flush().await?;
    let snapshot = db.create_snapshot("before").await?;
    let tx = s.tx().await?;
    tx.execute("MATCH (a:N {name: 'a'}), (c:N {name: 'c'}) CREATE (a)-[:R]->(c)")
        .await?;
    tx.execute("MATCH (:N {name: 'a'})-[r:R]->(:N {name: 'b'}) DELETE r")
        .await?;
    tx.commit().await?;
    db.flush().await?;

    let stamped = stamp_lance_versions(dir.path(), &snapshot, 1)?;
    assert!(
        stamped > 0,
        "control: the snapshot's manifest was found and stamped"
    );

    let mut pinned = db.session();
    pinned.pin_to_version(&snapshot).await?;
    let bad = check(&pinned, true, "pinned, stamped lance_version").await;
    assert!(bad.is_empty(), "{}", bad.join("\n"));
    Ok(())
}
