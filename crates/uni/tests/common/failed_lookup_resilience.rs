// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A database operation whose storage lookup fails reports the failure.
//!
//! The public-API half of `failed_lookup_is_not_absence` in `uni-store`: each
//! operation here used to take a lookup that failed for one that found
//! nothing, and went on. An open whose manifest listing failed started the
//! store over at version 0; a promote whose baseline could not be read
//! deleted nothing and saw no conflict; a snapshot whose manifest could not
//! be read was missing from the list; a property that could not be read was
//! NULL.
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration --features failpoints \
//!     -E 'test(failed_lookup_resilience)'

use anyhow::Result;
use uni_db::{DataType, Uni, UniConfig};

async fn people(path: &std::path::Path) -> Result<Uni> {
    people_with(path, UniConfig::default()).await
}

async fn people_with(path: &std::path::Path, config: UniConfig) -> Result<Uni> {
    let db = Uni::open(path.to_str().unwrap())
        .config(config)
        .build()
        .await?;
    db.schema()
        .label("Person")
        .property("name", DataType::String)
        .apply()
        .await?;
    let tx = db.session().tx().await?;
    tx.execute("CREATE (:Person {ext_id: 'p1', name: 'Alice'})")
        .await?;
    tx.execute("CREATE (:Person {ext_id: 'p2', name: 'Bob'})")
        .await?;
    tx.commit().await?;
    db.flush().await?;
    Ok(db)
}

/// `<root>/…/catalog/<name>`, wherever the layout puts the catalog.
fn catalog(root: &std::path::Path, name: &str) -> std::path::PathBuf {
    [root.join("storage/catalog"), root.join("catalog")]
        .into_iter()
        .map(|c| c.join(name))
        .find(|p| p.exists())
        .unwrap_or_else(|| panic!("no catalog/{name} under {}", root.display()))
}

/// Makes the content-id index of `Person` unreadable until dropped.
///
/// Promote asks this index which rows primary already holds.
struct BrokenUidIndex(Vec<(std::path::PathBuf, Vec<u8>)>);

impl BrokenUidIndex {
    fn new(root: &std::path::Path) -> Self {
        let rel = "indexes/uni_id_to_vid/Person/index.lance/_versions";
        let versions = [root.join("storage").join(rel), root.join(rel)]
            .into_iter()
            .find(|p| p.is_dir())
            .expect("Person has a content-id index");
        let manifests: Vec<_> = std::fs::read_dir(versions)
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| p.extension().is_some_and(|e| e == "manifest"))
            .map(|p| (p.clone(), std::fs::read(&p).unwrap()))
            .collect();
        assert!(!manifests.is_empty());
        for (path, _) in &manifests {
            std::fs::write(path, b"not a manifest").unwrap();
        }
        Self(manifests)
    }
}

impl Drop for BrokenUidIndex {
    fn drop(&mut self) {
        for (path, bytes) in &self.0 {
            std::fs::write(path, bytes).unwrap();
        }
    }
}

/// Every vertex and edge of primary, in a comparable form.
async fn everything(db: &Uni) -> Result<Vec<String>> {
    let mut rows = Vec::new();
    for query in [
        "MATCH (n) RETURN labels(n) AS l, n.ext_id AS e, n.name AS name",
        "MATCH (a)-[r]->(b) RETURN type(r) AS t, a.name AS a, b.name AS b",
    ] {
        let result = db.session().query(query).await?;
        rows.extend(result.rows().iter().map(|r| format!("{:?}", r.values())));
    }
    rows.sort();
    Ok(rows)
}

/// A promote that cannot find out which rows primary holds stops, with the
/// writes of its earlier patterns rolled back; the same call then succeeds. It
/// used to insert the rows, duplicates included, and commit.
#[tokio::test]
async fn a_promote_that_cannot_check_primary_applies_nothing_resilience() -> Result<()> {
    use uni_db::UniError;
    use uni_db::api::fork_diff::PromotePattern;

    let dir = tempfile::tempdir()?;
    let db = people(dir.path()).await?;
    db.schema()
        .label("City")
        .property("name", DataType::String)
        .edge_type("KNOWS", &["Person"], &["Person"])
        .apply()
        .await?;
    let fork = db.session().fork("work").await?;
    let tx = fork.tx().await?;
    tx.execute("CREATE (:City {name: 'Oslo'})").await?;
    tx.execute(
        "MATCH (a:Person {name: 'Alice'}), (b:Person {name: 'Bob'}) CREATE (a)-[:KNOWS]->(b)",
    )
    .await?;
    tx.commit().await?;
    drop(fork);
    let before = everything(&db).await?;
    assert_eq!(before.len(), 2, "control: two people, no edge: {before:?}");

    // `City` is new on primary, so its insert succeeds first. Then `Person`
    // rows both sides hold are looked up: as rows, and as edge endpoints.
    for person in [
        PromotePattern::label("Person"),
        PromotePattern::edge_type("KNOWS"),
    ] {
        let patterns = [PromotePattern::label("City"), person];
        let broken = BrokenUidIndex::new(dir.path());
        let result = db.promote_from_fork("work", &patterns).await;
        drop(broken);
        assert_eq!(everything(&db).await?, before, "primary is unchanged");
        match result {
            Err(UniError::ForkLifecycle { name, stage, .. }) => {
                assert_eq!((name.as_str(), stage), ("work", "promote_lookup"));
            }
            other => panic!("not a typed lookup error: {other:?}"),
        }
    }

    let patterns = [
        PromotePattern::label("City"),
        PromotePattern::label("Person"),
        PromotePattern::edge_type("KNOWS"),
    ];
    let report = db.promote_from_fork("work", &patterns).await?;
    assert_eq!(
        (
            report.vertices_inserted,
            report.vertices_skipped_uid_conflict,
            report.edges_inserted
        ),
        (1, 2, 1),
        "{report:?}"
    );
    assert_eq!(everything(&db).await?.len(), before.len() + 2);
    Ok(())
}

/// A damaged manifest does not hide the other snapshots, and the snapshot it
/// belongs to is an error to whoever asks for it by its id (7.0.2 RFC, C3, fix
/// 5). A manifest whose read failed is an error of the list too: see
/// `a_failed_read_of_a_manifest_fails_the_list` in `uni-store`.
#[tokio::test]
async fn listing_snapshots_leaves_out_a_damaged_manifest_resilience() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = people(dir.path()).await?;
    let id = db.create_snapshot("damaged").await?;
    let other = db.create_snapshot("kept").await?;
    let listed = db.list_snapshots().await?;
    assert!(
        listed.iter().any(|m| m.snapshot_id == id),
        "control: the snapshot is listed"
    );

    let manifest = catalog(dir.path(), &format!("manifests/{id}.json"));
    std::fs::write(manifest, b"{ not a manifest")?;
    let mut listed = Vec::new();
    for manifest in db.list_snapshots().await? {
        listed.push(manifest.snapshot_id);
    }
    let mut called = Vec::new();
    let result = db
        .session()
        .query("CALL uni.admin.snapshot.list() YIELD snapshot_id RETURN snapshot_id")
        .await?;
    for row in result.rows() {
        called.push(row.get::<String>("snapshot_id")?);
    }
    for ids in [&listed, &called] {
        assert!(ids.contains(&other) && !ids.contains(&id), "{ids:?}");
    }
    let restored = db.restore_snapshot(&id).await;
    assert!(
        restored
            .as_ref()
            .is_err_and(|e| e.to_string().contains(&format!("{id}.json"))),
        "{restored:?}"
    );
    Ok(())
}

#[cfg(feature = "failpoints")]
mod injected {
    use anyhow::Result;
    use uni_db::api::fork_diff::{PromoteOptions, PromotePattern};

    use uni_db::{Uni, UniConfig};

    use super::{catalog, people, people_with};

    /// A stored `Alice -[:KNOWS {w: 1}]-> Bob`.
    async fn knows(db: &Uni) -> Result<()> {
        db.schema()
            .edge_type("KNOWS", &["Person"], &["Person"])
            .property("w", uni_db::DataType::Int64)
            .apply()
            .await?;
        let tx = db.session().tx().await?;
        tx.execute(
            "MATCH (a:Person {ext_id: 'p1'}), (b:Person {ext_id: 'p2'}) \
             CREATE (a)-[:KNOWS {w: 1}]->(b)",
        )
        .await?;
        tx.commit().await?;
        db.flush().await?;
        Ok(())
    }

    /// An open that finds no `latest` pointer asks whether manifests exist.
    /// If that listing fails, the store may hold data: without a WAL to say so,
    /// it was started over at version 0, and every later write was older than
    /// the stored rows.
    #[tokio::test]
    async fn an_open_that_cannot_list_manifests_fails_resilience() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let config = UniConfig {
            wal_enabled: false,
            ..UniConfig::default()
        };
        let open = || {
            Uni::open(dir.path().to_str().unwrap())
                .config(config.clone())
                .build()
        };
        people_with(dir.path(), config.clone())
            .await?
            .shutdown()
            .await?;
        std::fs::remove_file(catalog(dir.path(), "latest"))?;

        fail::cfg("snapshot::list-manifests", "return").unwrap();
        let opened = open().await;
        fail::remove("snapshot::list-manifests");
        assert!(
            opened.is_err(),
            "the store opened as though it had no manifests"
        );

        let db = open().await?;
        let tx = db.session().tx().await?;
        tx.execute("MATCH (n:Person {ext_id: 'p1'}) SET n.name = 'Carol'")
            .await?;
        tx.commit().await?;
        db.flush().await?;
        let rows = db
            .session()
            .query("MATCH (n:Person {ext_id: 'p1'}) RETURN n.name AS name")
            .await?;
        assert_eq!(rows.rows()[0].get::<String>("name")?, "Carol");
        Ok(())
    }

    /// A fork starts from primary's tables, so every committed row must be in
    /// them first. A flush that stalls or fails keeps its rows in memory, and
    /// the fork was created without them.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_fork_is_not_created_without_the_rows_of_an_unfinished_flush_resilience() -> Result<()>
    {
        use std::time::Duration;
        // (how long the stalled flush runs before it fails, wait before forking)
        for (stream_timeout, wait) in [(5_000, 0), (200, 1500)] {
            let dir = tempfile::tempdir()?;
            let config = UniConfig {
                async_flush_enabled: true,
                flush_stream_timeout: Duration::from_millis(stream_timeout),
                drop_fork_drain_timeout: Duration::from_millis(300),
                auto_flush_threshold: 1,
                auto_flush_min_mutations: 1,
                auto_flush_interval: None,
                ..UniConfig::default()
            };
            // Seeded under the default configuration: its healthy flush must not
            // meet the short stream timeout on a slow machine.
            people(dir.path()).await?.shutdown().await?;
            let db = Uni::open(dir.path().to_str().unwrap())
                .config(config)
                .build()
                .await?;
            // Once: the fork's own flush, which follows, must not stall too.
            fail::cfg("flush::stream-async-stall", "1*return").unwrap();
            let tx = db.session().tx().await?;
            tx.execute("CREATE (:Person {ext_id: 'p3', name: 'Carol'})")
                .await?;
            tx.commit().await?;
            tokio::time::sleep(Duration::from_millis(wait)).await;
            let forked = db.session().fork("f").await;
            fail::remove("flush::stream-async-stall");
            if let Ok(fork) = forked {
                let rows = fork.query("MATCH (n:Person) RETURN n.name AS name").await?;
                assert_eq!(
                    rows.rows().len(),
                    3,
                    "the fork is missing a committed row (stream timeout {stream_timeout} ms)"
                );
            }
        }
        Ok(())
    }

    /// Delete-promotion compares the fork with primary as of the fork point.
    /// When the keys of that state cannot be read, the promote must fail: it
    /// used to report a clean promote that deleted nothing.
    #[tokio::test]
    async fn a_promote_whose_baseline_cannot_be_read_fails_resilience() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let db = people(dir.path()).await?;
        let fork = db.session().fork("del").await?;
        let tx = fork.tx().await?;
        tx.execute("MATCH (n:Person {ext_id: 'p1'}) DETACH DELETE n")
            .await?;
        tx.commit().await?;
        let promote = async || {
            db.promote_from_fork_with_options(
                "del",
                &[PromotePattern::label("Person")],
                &PromoteOptions::with_merge(),
            )
            .await
        };

        // The first read of the ext_ids is the baseline's; later ones have
        // always reported their failure.
        fail::cfg("storage::vertex-ext-ids", "1*return->off").unwrap();
        let blind = promote().await;
        fail::remove("storage::vertex-ext-ids");
        assert!(
            blind.is_err(),
            "the promote carried on without its baseline: {blind:?}"
        );

        let report = promote().await?;
        assert_eq!(report.vertices_deleted, 1, "control: {report:?}");
        Ok(())
    }

    /// The commit reads the stored state of what it writes to tell an update
    /// from a create. When it cannot, it must be refused: it used to announce
    /// the update as a create, to triggers and CDC alike.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_commit_whose_pre_images_cannot_be_read_is_refused_resilience() -> Result<()> {
        use crate::triggers::event_support::{RecordingTrigger, register_trigger};
        use uni_plugin::traits::trigger::{TriggerEventMask, TriggerPhase};

        let dir = tempfile::tempdir()?;
        let db = people(dir.path()).await?;
        knows(&db).await?;
        let created = RecordingTrigger::new(
            TriggerPhase::BeforeCommit,
            TriggerEventMask::EDGE_CREATE,
            None,
        );
        register_trigger(&db, "created", created.clone())?;
        let updated = RecordingTrigger::new(
            TriggerPhase::BeforeCommit,
            TriggerEventMask::EDGE_UPDATE,
            None,
        );
        register_trigger(&db, "updated", updated.clone())?;

        let update = "MATCH ()-[r:KNOWS]->() SET r.w = 2";
        let tx = db.session().tx().await?;
        tx.execute(update).await?;
        fail::cfg("property_manager::scan", "return").unwrap();
        let blind = tx.commit().await;
        fail::remove("property_manager::scan");
        assert_eq!(created.rows(), 0, "the update was announced as a create");
        assert!(blind.is_err(), "the failed read is reported");

        let tx = db.session().tx().await?;
        tx.execute(update).await?;
        tx.commit().await?;
        assert_eq!(
            (created.rows(), updated.rows()),
            (0, 1),
            "control: an update is announced as one"
        );
        Ok(())
    }

    /// A bulk load records its row counts in a snapshot manifest. A count that
    /// fails used to leave the old number in place without a word.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_bulk_load_reports_an_edge_count_it_could_not_read_resilience() -> Result<()> {
        use uni_db::EdgeData;

        let dir = tempfile::tempdir()?;
        let db = people(dir.path()).await?;
        knows(&db).await?;
        let root = dir.path().to_path_buf();
        fail::cfg_callback("bulk::commit::save-snapshot", move || {
            let table = [
                root.join("storage/deltas_KNOWS_fwd.lance"),
                root.join("deltas_KNOWS_fwd.lance"),
            ]
            .into_iter()
            .find(|p| p.is_dir())
            .expect("the edges have a delta table");
            for entry in std::fs::read_dir(table.join("_versions")).unwrap() {
                std::fs::write(entry.unwrap().path(), b"not a manifest").unwrap();
            }
        })
        .unwrap();
        let tx = db.session().tx().await?;
        let mut bulk = tx.bulk_writer().build()?;
        let row = |name: &str| {
            std::collections::HashMap::from([(
                "name".to_string(),
                uni_db::Value::String(name.to_string()),
            )])
        };
        let vids = bulk
            .insert_vertices("Person", vec![row("Dan"), row("Eve")])
            .await?;
        bulk.insert_edges(
            "KNOWS",
            vec![EdgeData::new(
                vids[0],
                vids[1],
                std::collections::HashMap::from([("w".to_string(), uni_db::Value::Int(1))]),
            )],
        )
        .await?;
        let stats = bulk.commit().await?;
        fail::remove("bulk::commit::save-snapshot");
        assert!(
            stats
                .warnings
                .iter()
                .any(|w| w.contains("snapshot manifest")),
            "the unreadable count is not reported: {:?}",
            stats.warnings
        );
        Ok(())
    }

    /// A property whose read fails is an error in every row-evaluated
    /// expression, not NULL.
    #[tokio::test]
    async fn a_property_that_cannot_be_read_is_not_null_resilience() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let db = people(dir.path()).await?;
        knows(&db).await?;
        let mut blind = Vec::new();
        for query in super::ROW_EVALUATED_READS {
            let run = async || -> uni_common::Result<String> {
                let tx = db.session().tx().await?;
                let result = tx.query(query).await;
                tx.rollback();
                result.map(|r| format!("{:?}", r.rows()))
            };
            // The failing run comes first: a successful one caches what it read.
            fail::cfg("property_manager::scan", "return").unwrap();
            let faulted = run().await;
            fail::remove("property_manager::scan");
            let healthy = run()
                .await
                .unwrap_or_else(|e| panic!("control: {query}: {e}"));
            if let Ok(answer) = faulted {
                blind.push(format!("{query}: {answer} (healthy: {healthy})"));
            }
        }
        assert!(
            blind.is_empty(),
            "the failed read was an answer in:\n{}",
            blind.join("\n")
        );
        Ok(())
    }
}

/// Queries whose expressions the row evaluator looks up in storage: a property
/// a collected entity does not carry has no column to read it from, and only a
/// read that worked can say it does not exist.
#[cfg(feature = "failpoints")]
const ROW_EVALUATED_READS: &[&str] = &[
    "MATCH (n:Person) WITH collect(n) AS ns CREATE (m:Copy {v: ns[0].nick}) RETURN m.v AS v",
    "MATCH ()-[r:KNOWS]->() WITH collect(r) AS rs \
     CREATE (m:Copy {v: rs[0].nick}) RETURN m.v AS v",
    // Around an administrative procedure every clause is row-evaluated.
    "MATCH (n:Person {ext_id: 'p1'}) CALL uni.admin.compactionStatus() YIELD l1_runs \
     RETURN l1_runs ORDER BY n.zip",
    "MATCH (n:Person {ext_id: 'p1'}) CALL uni.admin.compactionStatus() YIELD l1_runs \
     WITH n AS k RETURN validAt(k, 'since', 'until', datetime()) AS v",
];
