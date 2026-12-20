// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Catalog id integrity probes.
//!
//! Each test asserts the correct behaviour: a catalog never holds two labels
//! or two edge types under one numeric id, and no id is handed out twice for
//! different names, whichever path the catalog took (a fork's overlay, a
//! loaded schema file, a persisted schemaless registry). The last test pins
//! lost-pointer recovery after a snapshot restore.

// Rust guideline compliant

use std::collections::HashMap;

use anyhow::Result;
use uni_common::core::fork::SchemaDelta;
use uni_common::core::schema::{
    EdgeTypeMeta, LabelMeta, Schema, SchemaElementState, SchemaManager, SchemalessEdgeTypeRegistry,
};
use uni_db::{DataType, Uni, UniConfig};

fn quiesced(path: &str) -> uni_db::UniBuilder {
    Uni::open(path).config(UniConfig {
        auto_flush_interval: None,
        ..Default::default()
    })
}

async fn count(session: &uni_db::Session, cypher: &str) -> Result<i64> {
    Ok(session.query(cypher).await?.rows()[0].get::<i64>("c")?)
}

async fn strings(session: &uni_db::Session, cypher: &str) -> Result<Vec<String>> {
    let rs = session.query(cypher).await?;
    rs.rows()
        .iter()
        .map(|r| Ok(r.get::<String>("t")?))
        .collect()
}

/// Ids that more than one name holds in `ids`.
fn duplicated<I: std::hash::Hash + Eq + Copy + std::fmt::Debug>(
    ids: impl Iterator<Item = (String, I)>,
) -> Vec<(I, Vec<String>)> {
    let mut by_id: HashMap<I, Vec<String>> = HashMap::new();
    for (name, id) in ids {
        by_id.entry(id).or_default().push(name);
    }
    let mut dups: Vec<(I, Vec<String>)> = by_id
        .into_iter()
        .filter(|(_, names)| names.len() > 1)
        .map(|(id, mut names)| {
            names.sort();
            (id, names)
        })
        .collect();
    dups.sort_by_key(|(_, names)| names.clone());
    dups
}

fn label_meta(id: u16) -> LabelMeta {
    LabelMeta {
        id,
        created_at: chrono::Utc::now(),
        state: SchemaElementState::Active,
        description: None,
    }
}

fn edge_type_meta(id: u32) -> EdgeTypeMeta {
    EdgeTypeMeta {
        id,
        src_labels: vec![],
        dst_labels: vec![],
        state: SchemaElementState::Active,
        description: None,
        endpoint_conformance: Default::default(),
    }
}

// ---------------------------------------------------------------------------
// Candidate 1: a fork overlay's declared ids are restored verbatim.
// ---------------------------------------------------------------------------

/// The merged view of a fork whose overlay declared a label and an edge type
/// at ids primary has since given to other names must not hold two names
/// under one id.
#[tokio::test]
async fn fork_overlay_ids_do_not_collide_with_later_primary_ids() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let manager = SchemaManager::load(dir.path().join("schema.json")).await?;
    let mut primary = Schema::default();
    // Declared on primary after the fork point, at the ids the fork's own
    // `max + 1` over its view had already handed out.
    primary.labels.insert("Thing".into(), label_meta(1));
    primary.labels.insert("PrimaryLater".into(), label_meta(2));
    primary
        .edge_types
        .insert("PRIMARY_LATER".into(), edge_type_meta(1));
    manager.replace_schema(primary);

    let overlay = SchemaDelta {
        added_labels: vec![("ForkLocal".into(), label_meta(2))],
        added_edge_types: vec![("FORK_LOCAL".into(), edge_type_meta(1))],
        ..Default::default()
    };
    let merged = manager.with_overlay(&overlay).schema();

    let label_dups = duplicated(merged.labels.iter().map(|(n, m)| (n.clone(), m.id)));
    let type_dups = duplicated(merged.edge_types.iter().map(|(n, m)| (n.clone(), m.id)));
    assert!(
        label_dups.is_empty() && type_dups.is_empty(),
        "fork merged view holds names sharing one id: labels {label_dups:?}, edge types \
         {type_dups:?}"
    );
    Ok(())
}

/// End to end: a fork declares a label, primary later declares another label
/// (same id by `max + 1` over each view), and the reopened fork must still
/// see each label's own rows only.
#[tokio::test]
async fn reopened_fork_label_reads_survive_a_primary_id_collision() -> Result<()> {
    reopened_fork_label_reads(true).await
}

/// Control for the test above: the same fork, with no primary declaration
/// after the fork point (so no id collision).
#[tokio::test]
async fn reopened_fork_label_reads_control_without_primary_ddl() -> Result<()> {
    reopened_fork_label_reads(false).await
}

async fn reopened_fork_label_reads(primary_declares: bool) -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = quiesced(dir.path().to_str().unwrap()).build().await?;
    db.schema()
        .label("Thing")
        .property("k", DataType::Int64)
        .apply()
        .await?;
    let session = db.session();
    let tx = session.tx().await?;
    tx.execute("CREATE (:Thing {k: 1})").await?;
    tx.commit().await?;
    db.flush().await?;

    {
        let fork = session.fork("f").await?;
        fork.fork_schema().label("ForkLocal").apply().await?;
        let tx = fork.tx().await?;
        tx.execute("CREATE (:ForkLocal {k: 10})").await?;
        tx.commit().await?;
        fork.flush().await?;
        assert_eq!(
            count(&fork, "MATCH (n:ForkLocal) RETURN count(n) AS c").await?,
            1
        );
    }

    if primary_declares {
        db.schema()
            .label("PrimaryLater")
            .property("k", DataType::Int64)
            .apply()
            .await?;
        let tx = session.tx().await?;
        tx.execute("CREATE (:PrimaryLater {k: 20}), (:PrimaryLater {k: 21})")
            .await?;
        tx.commit().await?;
        db.flush().await?;
    }

    let fork = session.fork("f").await?;
    let fork_local = count(&fork, "MATCH (n:ForkLocal) RETURN count(n) AS c").await?;
    let primary_later = count(&fork, "MATCH (n:PrimaryLater) RETURN count(n) AS c").await?;
    let all_labels = fork
        .query("MATCH (n) RETURN labels(n) AS l, n.k AS k ORDER BY k")
        .await
        .map(|rs| format!("{:?}", rs.rows()));
    assert_eq!(
        (fork_local, primary_later),
        (1, 0),
        "reopened fork: ForkLocal should read its 1 row and PrimaryLater (declared on primary \
         after the fork point) none; labels seen: {all_labels:?}"
    );
    drop(fork);
    db.shutdown().await?;
    Ok(())
}

/// End to end, edge types: a fork declares an edge type, primary later
/// declares another (same id), and the reopened fork's edges keep their type.
#[tokio::test]
async fn reopened_fork_edge_types_survive_a_primary_id_collision() -> Result<()> {
    reopened_fork_edge_types(true).await
}

/// Control for the test above: no primary declaration after the fork point.
#[tokio::test]
async fn reopened_fork_edge_types_control_without_primary_ddl() -> Result<()> {
    reopened_fork_edge_types(false).await
}

async fn reopened_fork_edge_types(primary_declares: bool) -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = quiesced(dir.path().to_str().unwrap()).build().await?;
    db.schema()
        .label("Thing")
        .property("k", DataType::Int64)
        .apply()
        .await?;
    let session = db.session();
    let tx = session.tx().await?;
    tx.execute("CREATE (:Thing {k: 1}), (:Thing {k: 2})")
        .await?;
    tx.commit().await?;
    db.flush().await?;

    {
        let fork = session.fork("f").await?;
        fork.fork_schema()
            .edge_type("FORK_LOCAL", &["Thing"], &["Thing"])
            .apply()
            .await?;
        let tx = fork.tx().await?;
        tx.execute("MATCH (a:Thing {k: 1}), (b:Thing {k: 2}) CREATE (a)-[:FORK_LOCAL]->(b)")
            .await?;
        tx.commit().await?;
        fork.flush().await?;
        assert_eq!(
            count(&fork, "MATCH ()-[r:FORK_LOCAL]->() RETURN count(r) AS c").await?,
            1
        );
    }

    if primary_declares {
        db.schema()
            .edge_type("PRIMARY_LATER", &["Thing"], &["Thing"])
            .apply()
            .await?;
        let tx = session.tx().await?;
        tx.execute(
            "MATCH (a:Thing {k: 2}), (b:Thing {k: 1}) \
             CREATE (a)-[:PRIMARY_LATER]->(b), (a)-[:PRIMARY_LATER]->(b)",
        )
        .await?;
        tx.commit().await?;
        db.flush().await?;
    }

    let fork = session.fork("f").await?;
    let types = strings(&fork, "MATCH ()-[r]->() RETURN type(r) AS t ORDER BY t").await?;
    let fork_local = count(&fork, "MATCH ()-[r:FORK_LOCAL]->() RETURN count(r) AS c").await?;
    let primary_later = count(&fork, "MATCH ()-[r:PRIMARY_LATER]->() RETURN count(r) AS c").await?;
    assert_eq!(
        (types.clone(), fork_local, primary_later),
        (vec!["FORK_LOCAL".to_string()], 1, 0),
        "reopened fork must see only its own FORK_LOCAL edge"
    );
    drop(fork);
    db.shutdown().await?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Candidate 2: `Uni::load_schema` publishes an inconsistent catalog.
// ---------------------------------------------------------------------------

/// The current catalog as JSON, via `save_schema`.
async fn saved_schema(db: &Uni, dir: &std::path::Path) -> Result<serde_json::Value> {
    let path = dir.join("current_schema.json");
    db.save_schema(&path).await?;
    Ok(serde_json::from_slice(&std::fs::read(&path)?)?)
}

async fn load_json(db: &Uni, dir: &std::path::Path, v: &serde_json::Value) -> uni_db::Result<()> {
    let path = dir.join("loaded_schema.json");
    std::fs::write(&path, serde_json::to_vec_pretty(v).unwrap()).unwrap();
    db.load_schema(&path).await
}

/// Two labels under one id must be refused, not published.
#[tokio::test]
async fn load_schema_refuses_duplicate_label_ids() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = quiesced(dir.path().join("db").to_str().unwrap())
        .build()
        .await?;
    db.schema().label("A").apply().await?;
    let mut v = saved_schema(&db, dir.path()).await?;
    let a = v["labels"]["A"].clone();
    v["labels"]["B"] = a;
    let result = load_json(&db, dir.path(), &v).await;
    let published = saved_schema(&db, dir.path()).await?["labels"].clone();
    assert!(
        result.is_err(),
        "load_schema accepted labels A and B under one id; catalog now: {published:?}"
    );
    db.shutdown().await?;
    Ok(())
}

/// Two edge types under one id must be refused, not published.
#[tokio::test]
async fn load_schema_refuses_duplicate_edge_type_ids() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = quiesced(dir.path().join("db").to_str().unwrap())
        .build()
        .await?;
    db.schema().label("A").apply().await?;
    db.schema().edge_type("R", &["A"], &["A"]).apply().await?;
    let mut v = saved_schema(&db, dir.path()).await?;
    let r = v["edge_types"]["R"].clone();
    v["edge_types"]["S"] = r;
    let result = load_json(&db, dir.path(), &v).await;
    assert!(
        result.is_err(),
        "load_schema accepted edge types R and S under one id"
    );
    db.shutdown().await?;
    Ok(())
}

/// A declared edge type id in the schemaless id space (bit 31) must be
/// refused: it would alias a schemaless type's id.
#[tokio::test]
async fn load_schema_refuses_declared_edge_type_id_in_schemaless_space() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = quiesced(dir.path().join("db").to_str().unwrap())
        .build()
        .await?;
    db.schema().label("A").apply().await?;
    db.schema().edge_type("R", &["A"], &["A"]).apply().await?;
    let mut v = saved_schema(&db, dir.path()).await?;
    v["edge_types"]["R"]["id"] = serde_json::json!(0x8000_0001u32);
    let result = load_json(&db, dir.path(), &v).await;
    assert!(
        result.is_err(),
        "load_schema accepted a declared edge type with a schemaless (bit 31) id"
    );
    db.shutdown().await?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Candidate 3: a schemaless edge-type id handed out twice.
// ---------------------------------------------------------------------------

/// A persisted registry whose counter does not exceed an id it holds must
/// not hand that id to a second name.
#[test]
fn decoded_registry_with_stale_counter_does_not_reuse_an_id() {
    let held = 0x8000_0001u32;
    let json = serde_json::json!({
        "name_to_id": { "OLD": held },
        "id_to_name": { held.to_string(): "OLD" },
        "next_local_id": 1,
    });
    let mut registry: SchemalessEdgeTypeRegistry =
        serde_json::from_value(json).expect("registry decodes");
    let fresh = registry.get_or_assign_id("NEW");
    assert_ne!(
        fresh,
        held,
        "id {fresh:#x} handed to NEW while OLD holds it; OLD now resolves to {:?}",
        registry.type_name_by_id(held)
    );
}

/// End to end: loading a schema file whose schemaless registry has a stale
/// counter must not let a new schemaless type take an existing type's id.
#[tokio::test]
async fn load_schema_stale_schemaless_counter_keeps_edge_types_apart() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = quiesced(dir.path().join("db").to_str().unwrap())
        .build()
        .await?;
    let session = db.session();
    let tx = session.tx().await?;
    tx.execute("CREATE (:N {k: 1})-[:OLD]->(:N {k: 2})").await?;
    tx.commit().await?;
    db.flush().await?;

    let mut v = saved_schema(&db, dir.path()).await?;
    v["schemaless_registry"]["next_local_id"] = serde_json::json!(1);
    let loaded = load_json(&db, dir.path(), &v).await;

    let tx = session.tx().await?;
    tx.execute("CREATE (:N {k: 3})-[:NEW]->(:N {k: 4})").await?;
    tx.commit().await?;
    let types = strings(&session, "MATCH ()-[r]->() RETURN type(r) AS t ORDER BY t").await?;
    assert_eq!(
        types,
        vec!["NEW".to_string(), "OLD".to_string()],
        "after load_schema (result {loaded:?}) the OLD edge must keep its type"
    );
    db.shutdown().await?;
    Ok(())
}

/// End to end: loading a schema file that does not list a published
/// schemaless type (a file written by hand, or before the type existed) must
/// not free that type's id for another name.
#[tokio::test]
async fn load_schema_without_registry_keeps_existing_schemaless_types() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = quiesced(dir.path().join("db").to_str().unwrap())
        .build()
        .await?;
    let session = db.session();
    let tx = session.tx().await?;
    tx.execute("CREATE (:N {k: 1})-[:OLD]->(:N {k: 2})").await?;
    tx.commit().await?;
    db.flush().await?;

    let mut v = saved_schema(&db, dir.path()).await?;
    v.as_object_mut().unwrap().remove("schemaless_registry");
    let loaded = load_json(&db, dir.path(), &v).await;

    let tx = session.tx().await?;
    tx.execute("CREATE (:N {k: 3})-[:NEW]->(:N {k: 4})").await?;
    tx.commit().await?;
    let types = strings(&session, "MATCH ()-[r]->() RETURN type(r) AS t ORDER BY t").await?;
    assert_eq!(
        types,
        vec!["NEW".to_string(), "OLD".to_string()],
        "after load_schema (result {loaded:?}) the OLD edge must keep its type"
    );
    db.shutdown().await?;
    Ok(())
}

/// A provisional name left by a rolled-back transaction keeps its id; a
/// later name gets a fresh one, and both read back under their own names.
#[tokio::test]
async fn rolled_back_schemaless_name_does_not_share_an_id() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = quiesced(dir.path().join("db").to_str().unwrap())
        .build()
        .await?;
    let session = db.session();
    let tx = session.tx().await?;
    tx.execute("CREATE (:N {k: 1})-[:TMP]->(:N {k: 2})").await?;
    tx.rollback();
    let tx = session.tx().await?;
    tx.execute("CREATE (:N {k: 3})-[:KEEP]->(:N {k: 4})")
        .await?;
    tx.execute("CREATE (:N {k: 5})-[:TMP]->(:N {k: 6})").await?;
    tx.commit().await?;
    db.flush().await?;
    drop(session);
    db.shutdown().await?;

    let db = quiesced(dir.path().join("db").to_str().unwrap())
        .build()
        .await?;
    let session = db.session();
    let types = strings(&session, "MATCH ()-[r]->() RETURN type(r) AS t ORDER BY t").await?;
    assert_eq!(types, vec!["KEEP".to_string(), "TMP".to_string()]);
    db.shutdown().await?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Candidate 4: lost-pointer recovery picks the newest manifest.
// ---------------------------------------------------------------------------

/// After a restore, the restore's manifest carries the same version mark as
/// the pre-restore manifest it supersedes. With the `latest` pointer lost,
/// recovery must resume from the restored state, not resurrect the rows the
/// restore removed.
#[tokio::test]
async fn lost_pointer_after_restore_recovers_the_restored_state() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().to_str().unwrap();
    {
        let db = quiesced(path).build().await?;
        db.schema()
            .label("P")
            .property("name", DataType::String)
            .apply()
            .await?;
        let tx = db.session().tx().await?;
        tx.execute("CREATE (:P {name: 'kept'})").await?;
        tx.commit().await?;
        db.flush().await?;
        let snap = db.create_snapshot("before").await?;
        let tx = db.session().tx().await?;
        tx.execute("CREATE (:P {name: 'undone'})").await?;
        tx.commit().await?;
        db.flush().await?;
        db.restore_snapshot(&snap).await?;
        db.shutdown().await?;
    }
    std::fs::remove_file(dir.path().join("storage/catalog/latest"))?;

    let db = quiesced(path).build().await?;
    let names = strings(&db.session(), "MATCH (n:P) RETURN n.name AS t ORDER BY t").await?;
    assert_eq!(names, vec!["kept".to_string()]);
    db.shutdown().await?;
    Ok(())
}
