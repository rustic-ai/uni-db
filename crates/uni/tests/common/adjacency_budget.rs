//! The adjacency cache: compaction of cold edge types, the `cache_size`
//! byte budget, and the limits that sit beside it.
//!
//! Every test here goes through the public API only.

use std::time::Duration;

use uni_db::{DataType, Uni, UniConfig};

/// Counts `T` edges with a traversal.
async fn count_t(db: &Uni) -> anyhow::Result<i64> {
    let rows = db
        .session()
        .query_with("MATCH (:A)-[r:T]->(:A) RETURN count(r) AS c")
        .fetch_all()
        .await?;
    Ok(rows.rows()[0].get::<i64>("c")?)
}

/// A config whose post-flush CSR compaction runs after every flush.
fn compact_every_flush() -> UniConfig {
    let mut cfg = UniConfig::default();
    cfg.compaction.frozen_segments_compact_threshold = 0;
    cfg
}

/// Compacting an edge type nobody has traversed this session must not hide
/// the edges already in storage.
///
/// The CSR compaction folds the overlay into a Main CSR per edge type. An
/// edge type with overlay entries but no Main CSR (never warmed) used to get
/// a Main CSR built from the overlay alone; with a CSR present, traversal
/// skips the warm from storage, so every edge flushed before this session
/// disappeared from reads.
#[tokio::test(flavor = "multi_thread")]
async fn cold_type_compaction_keeps_flushed_edges() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("db");
    {
        let db = Uni::open(path.to_string_lossy())
            .config(compact_every_flush())
            .build()
            .await?;
        db.schema()
            .label("A")
            .property("id", DataType::Int64)
            .done()
            .edge_type("T", &["A"], &["A"])
            .done()
            .apply()
            .await?;
        let tx = db.session().tx().await?;
        tx.execute("CREATE (:A {id: 1})-[:T]->(:A {id: 2})").await?;
        tx.commit().await?;
        db.flush().await?;
        db.shutdown().await?;
    }

    let db = Uni::open(path.to_string_lossy())
        .config(compact_every_flush())
        .build()
        .await?;
    // Two more edges of `T`, each flushed, with no traversal of `T` between.
    for _ in 0..2 {
        let tx = db.session().tx().await?;
        tx.execute("MATCH (a:A {id: 1}), (b:A {id: 2}) CREATE (a)-[:T]->(b)")
            .await?;
        tx.commit().await?;
        db.flush().await?;
        // The compaction runs on the blocking pool after the flush returns.
        tokio::time::sleep(Duration::from_millis(300)).await;
    }

    assert_eq!(
        count_t(&db).await?,
        3,
        "a traversal after compacting a never-warmed edge type must see the \
         edge flushed before reopen as well as the two written since"
    );
    Ok(())
}

/// Creates `edges` relationships of each type in `types`, each between two
/// fresh `:A` vertices, and flushes them to storage.
async fn populate(db: &Uni, types: &[&str], edges: usize) -> anyhow::Result<()> {
    let mut schema = db
        .schema()
        .label("A")
        .property("id", DataType::Int64)
        .done();
    for t in types {
        schema = schema.edge_type(t, &["A"], &["A"]).done();
    }
    schema.apply().await?;
    for (k, t) in types.iter().enumerate() {
        let base = (k * 1_000_000) as i64;
        let tx = db.session().tx().await?;
        tx.execute(&format!(
            "UNWIND range(0, {last}) AS i \
             CREATE (:A {{id: {base} + i}})-[:{t}]->(:A {{id: {base} + 500000 + i}})",
            last = edges - 1
        ))
        .await?;
        tx.commit().await?;
    }
    db.flush().await?;
    Ok(())
}

/// The rows of a full traversal of `t`, sorted.
async fn traverse(db: &Uni, t: &str) -> anyhow::Result<Vec<(i64, i64)>> {
    let rows = db
        .session()
        .query_with(&format!(
            "MATCH (a:A)-[:{t}]->(b:A) RETURN a.id AS a, b.id AS b"
        ))
        .fetch_all()
        .await?;
    let mut out: Vec<(i64, i64)> = rows
        .rows()
        .iter()
        .map(|r| Ok((r.get::<i64>("a")?, r.get::<i64>("b")?)))
        .collect::<anyhow::Result<_>>()?;
    out.sort_unstable();
    Ok(out)
}

fn with_cache_size(cache_size: usize) -> UniConfig {
    let mut cfg = UniConfig::default();
    cfg.cache_size = cache_size;
    cfg
}

const TYPES: [&str; 3] = ["T1", "T2", "T3"];

/// `cache_size` bounds the cached adjacency CSRs at every quiescent point, and
/// a budget too small for the working set costs re-reads, never results: the
/// same traversals under a tiny and an unbounded budget return the same rows.
#[tokio::test(flavor = "multi_thread")]
async fn adjacency_cache_respects_budget() -> anyhow::Result<()> {
    // The oracle: an unbounded cache, which also measures the working set.
    let oracle = Uni::temporary()
        .config(with_cache_size(usize::MAX))
        .build()
        .await?;
    populate(&oracle, &TYPES, 2_000).await?;
    let mut expected = Vec::new();
    for t in TYPES {
        expected.push(traverse(&oracle, t).await?);
    }
    let all = oracle.metrics().adjacency_cache_bytes as usize;
    assert!(all > 0, "the oracle cached nothing");
    assert_eq!(oracle.metrics().adjacency_cache_evictions, 0);

    // Room for about half the working set.
    let budget = all / 2;
    let db = Uni::temporary()
        .config(with_cache_size(budget))
        .build()
        .await?;
    populate(&db, &TYPES, 2_000).await?;
    for round in 0..2 {
        for (k, t) in TYPES.iter().enumerate() {
            let got = traverse(&db, t).await?;
            assert_eq!(got.len(), 2_000, "round {round}, {t}");
            assert_eq!(
                got, expected[k],
                "round {round}, {t}: rows differ from the oracle"
            );
            let m = db.metrics();
            assert!(
                m.adjacency_cache_bytes <= budget as u64,
                "round {round}, {t}: {} cached bytes over the {budget}-byte budget",
                m.adjacency_cache_bytes
            );
            assert_eq!(m.adjacency_cache_max_bytes, budget as u64);
        }
    }
    let m = db.metrics();
    assert!(
        m.adjacency_cache_evictions > 0,
        "nothing was evicted: {m:?}"
    );
    assert!(
        m.adjacency_cache_warms > TYPES.len() as u64,
        "evicted CSRs must be rebuilt on the next traversal: {m:?}"
    );
    Ok(())
}

/// A CSR larger than the whole budget is still built for the query that needs
/// it, and counted, and does not stay cached afterwards.
#[tokio::test(flavor = "multi_thread")]
async fn oversize_csr_is_admitted_and_reported() -> anyhow::Result<()> {
    let db = Uni::temporary()
        .config(with_cache_size(1024))
        .build()
        .await?;
    populate(&db, &["T1"], 2_000).await?;
    assert_eq!(traverse(&db, "T1").await?.len(), 2_000);
    let m = db.metrics();
    assert!(m.adjacency_cache_oversize_admissions >= 1, "{m:?}");
    assert!(m.adjacency_cache_bytes <= 1024, "{m:?}");
    Ok(())
}

/// Forks draw on the database's one budget instead of a full `cache_size`
/// each.
#[tokio::test(flavor = "multi_thread")]
async fn adjacency_budget_shared_with_forks() -> anyhow::Result<()> {
    let probe = Uni::temporary()
        .config(with_cache_size(usize::MAX))
        .build()
        .await?;
    populate(&probe, &["T1", "T2"], 2_000).await?;
    traverse(&probe, "T1").await?;
    let one = probe.metrics().adjacency_cache_bytes as usize;
    // Room for one of the two CSRs, not both.
    let budget = one * 3 / 2;

    let db = Uni::temporary()
        .config(with_cache_size(budget))
        .build()
        .await?;
    populate(&db, &["T1", "T2"], 2_000).await?;
    assert_eq!(traverse(&db, "T1").await?.len(), 2_000);
    let fork = db.session().fork("f").await?;
    let rows = fork
        .query_with("MATCH (a:A)-[:T2]->(b:A) RETURN count(*) AS c")
        .fetch_all()
        .await?;
    assert_eq!(rows.rows()[0].get::<i64>("c")?, 2_000);
    let m = db.metrics();
    assert!(
        m.adjacency_cache_bytes <= budget as u64,
        "primary and fork together hold {} bytes over the {budget}-byte budget",
        m.adjacency_cache_bytes
    );
    assert!(m.adjacency_cache_evictions >= 1, "{m:?}");
    // The primary's evicted CSR is rebuilt, with every edge.
    assert_eq!(traverse(&db, "T1").await?.len(), 2_000);
    Ok(())
}

/// At the default configuration, flushed edges leave the in-memory overlay:
/// the post-flush compaction runs every `frozen_segments_compact_threshold`
/// flushes (it never ran before, so the overlay held every edge written in
/// the session), and a never-traversed type's flushed edges are then read
/// from storage.
#[tokio::test(flavor = "multi_thread")]
async fn flushed_edges_leave_the_overlay_at_default_config() -> anyhow::Result<()> {
    let db = Uni::temporary().build().await?;
    populate(&db, &["T1"], 500).await?;
    let tx = db.session().tx().await?;
    tx.execute(
        "UNWIND range(0, 499) AS i CREATE (:A {id: 9000000 + i})-[:T1]->(:A {id: 9500000 + i})",
    )
    .await?;
    tx.commit().await?;
    db.flush().await?;
    // The compaction runs on the blocking pool after the flush returns.
    let mut overlay = u64::MAX;
    for _ in 0..50 {
        overlay = db.metrics().adjacency_overlay_bytes;
        if overlay == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(
        overlay, 0,
        "two flushes at the default threshold left the overlay full"
    );
    assert_eq!(traverse(&db, "T1").await?.len(), 1_000);
    Ok(())
}

/// `max_frontier_size` is the cap the variable-length search applies.
#[tokio::test(flavor = "multi_thread")]
async fn max_frontier_size_from_config() -> anyhow::Result<()> {
    async fn star(max_frontier_size: usize) -> anyhow::Result<Vec<String>> {
        let mut cfg = UniConfig::default();
        cfg.max_frontier_size = max_frontier_size;
        let db = Uni::temporary().config(cfg).build().await?;
        db.schema()
            .label("N")
            .property("id", DataType::Int64)
            .done()
            .edge_type("R", &["N"], &["N"])
            .done()
            .apply()
            .await?;
        let tx = db.session().tx().await?;
        tx.execute("CREATE (:N {id: 0})").await?;
        tx.execute("MATCH (h:N {id: 0}) UNWIND range(1, 50) AS i CREATE (h)-[:R]->(:N {id: i})")
            .await?;
        tx.commit().await?;
        let result = db
            .session()
            .query("MATCH p = (h:N {id: 0})-[:R*1..2]->(x:N) RETURN count(p) AS c")
            .await?;
        Ok(result.warnings().iter().map(|w| format!("{w:?}")).collect())
    }
    let capped = star(10).await?;
    assert!(
        capped
            .iter()
            .any(|w| w.contains("safety cap") && w.contains("50/10")),
        "a frontier of 50 over max_frontier_size = 10 must stop and say so: {capped:?}"
    );
    let uncapped = star(1_000).await?;
    assert!(
        uncapped.iter().all(|w| !w.contains("safety cap")),
        "{uncapped:?}"
    );
    Ok(())
}

/// `compaction.worker_threads` cannot be honoured (compaction is one task),
/// so any value but 1 is refused at build, naming the field.
#[tokio::test]
#[allow(deprecated)]
async fn compaction_worker_threads_unsupported_refused() -> anyhow::Result<()> {
    let mut cfg = UniConfig::default();
    cfg.compaction.worker_threads = 4;
    let err = match Uni::temporary().config(cfg).build().await {
        Ok(_) => anyhow::bail!("worker_threads = 4 was accepted"),
        Err(e) => e,
    };
    let text = err.to_string();
    assert!(text.contains("compaction.worker_threads"), "{text}");
    assert!(
        matches!(err, uni_db::UniError::InvalidArgument { .. }),
        "{err:?}"
    );
    // The default (1) still opens.
    Uni::temporary().build().await?;
    Ok(())
}

/// Opens the store at `path`, declares `:A(id)` and `T: A -> A`, writes one
/// `T` edge between `id` 1 and 2, flushes, and shuts down.
async fn store_with_flushed_edge(path: &std::path::Path) -> anyhow::Result<()> {
    let db = Uni::open(path.to_string_lossy()).build().await?;
    db.schema()
        .label("A")
        .property("id", DataType::Int64)
        .done()
        .label("B")
        .done()
        .edge_type("T", &["A"], &["A"])
        .done()
        .apply()
        .await?;
    let tx = db.session().tx().await?;
    tx.execute("CREATE (:A:B {id: 1})-[:T]->(:A {id: 2})")
        .await?;
    tx.commit().await?;
    db.flush().await?;
    db.shutdown().await?;
    Ok(())
}

/// MERGE's bound-endpoint fast path must see an edge that is only in storage.
///
/// Its existence probe read the CSR plus the in-memory overlay without
/// warming the CSR, so after a reopen (empty overlay) the stored edge looked
/// absent and MERGE created a duplicate.
#[tokio::test(flavor = "multi_thread")]
async fn merge_fast_path_sees_flushed_edge_after_reopen() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("db");
    store_with_flushed_edge(&path).await?;
    let db = Uni::open(path.to_string_lossy()).build().await?;
    let tx = db.session().tx().await?;
    tx.execute("MATCH (a:A {id: 1}), (b:A {id: 2}) MERGE (a)-[:T]->(b)")
        .await?;
    tx.commit().await?;
    assert_eq!(
        count_t(&db).await?,
        1,
        "MERGE duplicated a stored relationship"
    );
    Ok(())
}

/// Removing a label an edge's declared endpoint needs is refused for an edge
/// that is only in storage, as for one still in memory.
#[tokio::test(flavor = "multi_thread")]
async fn label_removal_check_sees_flushed_edge_after_reopen() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("db");
    store_with_flushed_edge(&path).await?;
    let db = Uni::open(path.to_string_lossy()).build().await?;
    let tx = db.session().tx().await?;
    let err = tx
        .execute("MATCH (n:A {id: 1}) REMOVE n:A")
        .await
        .err()
        .ok_or_else(|| {
            anyhow::anyhow!("removing :A left a stored T edge outside its declared source")
        })?;
    assert!(format!("{err}").contains("EdgeEndpointViolation"), "{err}");
    Ok(())
}

/// A quantified pattern whose hops read in different directions must see the
/// stored edges of every direction.
///
/// The traversal warmed only the pattern's overall direction. The `<-[:S]-`
/// hop read an `(S, Incoming)` CSR that was never built, so only the
/// in-memory overlay answered it: after a reopen (empty overlay) the pattern
/// matched nothing.
#[tokio::test(flavor = "multi_thread")]
async fn quantified_pattern_warms_every_hop_direction() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("db");
    {
        let db = Uni::open(path.to_string_lossy()).build().await?;
        db.schema()
            .label("N")
            .property("id", DataType::Int64)
            .done()
            .edge_type("R", &["N"], &["N"])
            .done()
            .edge_type("S", &["N"], &["N"])
            .done()
            .apply()
            .await?;
        let tx = db.session().tx().await?;
        tx.execute("CREATE (a:N {id: 0})-[:R]->(y:N {id: 1})<-[:S]-(b:N {id: 2})")
            .await?;
        tx.commit().await?;
        db.flush().await?;
        db.shutdown().await?;
    }
    let db = Uni::open(path.to_string_lossy()).build().await?;
    let rows = db
        .session()
        .query_with(
            "MATCH (a:N {id: 0}) MATCH (a)((x)-[:R]->(y)<-[:S]-(z)){1,1}(b) RETURN b.id AS b",
        )
        .fetch_all()
        .await?;
    let got: Vec<i64> = rows
        .rows()
        .iter()
        .map(|r| r.get::<i64>("b"))
        .collect::<Result<_, _>>()?;
    assert_eq!(got, vec![2], "the <-[:S]- hop must read stored S edges");
    Ok(())
}
