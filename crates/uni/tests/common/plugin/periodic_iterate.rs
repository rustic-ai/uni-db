// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! `uni.periodic.iterate(query, mutating_query, options_json)`.
//!
//! The procedure used to ignore its driver `query` and its options and run
//! `mutating_query` once. Its contract: run the driver query, then feed its
//! rows, `batchSize` at a time, to the mutating query, each batch in its own
//! transaction; every option is honoured or refused.
//!
//! `plugin::on_every_runtime` runs it on both kinds of runtime.

use anyhow::Result;
use uni_db::{Uni, UniError};

async fn db_with_items(n: i64) -> Result<Uni> {
    let db = Uni::in_memory().build().await?;
    let session = db.session();
    let tx = session.tx().await?;
    tx.execute(&format!(
        "UNWIND range(1, {n}) AS i CREATE (:Item {{id: i, k: i % 2}})"
    ))
    .await?;
    tx.commit().await?;
    Ok(db)
}

async fn count(db: &Uni, cypher: &str) -> Result<i64> {
    let rows = db.session().query(cypher).await?;
    Ok(rows.rows()[0].get::<i64>("c")?)
}

async fn iterate(db: &Uni, driver: &str, mutating: &str, options: &str) -> Result<(i64, i64)> {
    let cypher = format!(
        "CALL uni.periodic.iterate('{driver}', '{mutating}', '{options}') YIELD batches, total \
         RETURN batches, total"
    );
    let rows = db.session().run(cypher).await?;
    let row = &rows.rows()[0];
    Ok((row.get::<i64>("batches")?, row.get::<i64>("total")?))
}

async fn iterate_error(db: &Uni, driver: &str, mutating: &str, options: &str) -> UniError {
    let cypher =
        format!("CALL uni.periodic.iterate('{driver}', '{mutating}', '{options}') YIELD batches");
    match db.session().run(cypher).await {
        Ok(rows) => panic!("expected a refusal, got {:?}", rows.rows()),
        Err(e) => e,
    }
}

async fn iterate_err(db: &Uni, driver: &str, mutating: &str, options: &str) -> String {
    iterate_error(db, driver, mutating, options)
        .await
        .to_string()
}

/// The driver's rows reach the mutating query, bound by their column names.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn driver_rows_bind_into_the_mutating_query() -> Result<()> {
    let db = db_with_items(5).await?;
    let (batches, total) = iterate(
        &db,
        "MATCH (n:Item) RETURN n",
        "SET n.done = true",
        "{\"batchSize\": 2}",
    )
    .await?;
    assert_eq!((batches, total), (3, 5));
    assert_eq!(
        count(
            &db,
            "MATCH (n:Item) WHERE n.done = true RETURN count(n) AS c"
        )
        .await?,
        5
    );
    Ok(())
}

/// Each batch is one run of the mutating query over at most `batchSize` rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn batch_size_splits_the_driver_rows() -> Result<()> {
    let db = db_with_items(5).await?;
    let (batches, total) = iterate(
        &db,
        "MATCH (n:Item) RETURN n.id AS id",
        "WITH count(id) AS c CREATE (:BatchLog {rows: c})",
        "{\"batchSize\": 2}",
    )
    .await?;
    assert_eq!((batches, total), (3, 5));
    let rows = db
        .session()
        .query("MATCH (b:BatchLog) RETURN b.rows AS r ORDER BY r DESC")
        .await?;
    let sizes: Vec<i64> = rows
        .rows()
        .iter()
        .map(|r| r.get::<i64>("r"))
        .collect::<std::result::Result<_, _>>()?;
    assert_eq!(sizes, vec![2, 2, 1]);
    Ok(())
}

/// The default batch size is 1000: five rows make one batch.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn default_batch_size_is_one_thousand() -> Result<()> {
    let db = db_with_items(5).await?;
    let (batches, total) = iterate(
        &db,
        "MATCH (n:Item) RETURN n.id AS id",
        "WITH count(id) AS c CREATE (:BatchLog {rows: c})",
        "{}",
    )
    .await?;
    assert_eq!((batches, total), (1, 5));
    Ok(())
}

/// A driver with no rows runs no batch.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn empty_driver_runs_no_batch() -> Result<()> {
    let db = db_with_items(0).await?;
    let (batches, total) = iterate(
        &db,
        "MATCH (n:Item) RETURN n",
        "CREATE (:Marker)",
        "{\"batchSize\": 10}",
    )
    .await?;
    assert_eq!((batches, total), (0, 0));
    assert_eq!(
        count(&db, "MATCH (m:Marker) RETURN count(m) AS c").await?,
        0
    );
    Ok(())
}

/// `params` reach both the driver and the mutating query.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn params_reach_both_queries() -> Result<()> {
    let db = db_with_items(6).await?;
    let (batches, total) = iterate(
        &db,
        "MATCH (n:Item) WHERE n.k = $k RETURN n",
        "SET n.tag = $tag",
        "{\"batchSize\": 2, \"params\": {\"k\": 1, \"tag\": \"odd\"}}",
    )
    .await?;
    assert_eq!((batches, total), (2, 3));
    assert_eq!(
        count(
            &db,
            "MATCH (n:Item) WHERE n.tag = 'odd' RETURN count(n) AS c"
        )
        .await?,
        3
    );
    assert_eq!(
        count(
            &db,
            "MATCH (n:Item) WHERE n.tag IS NULL RETURN count(n) AS c"
        )
        .await?,
        3
    );
    Ok(())
}

/// A column name that is not a plain identifier is still bound.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unaliased_columns_are_bound_by_their_name() -> Result<()> {
    let db = db_with_items(3).await?;
    let (_, total) = iterate(
        &db,
        "MATCH (n:Item) RETURN n.id",
        "CREATE (:Copy {id: `n.id`})",
        "{}",
    )
    .await?;
    assert_eq!(total, 3);
    assert_eq!(count(&db, "MATCH (c:Copy) RETURN sum(c.id) AS c").await?, 6);
    Ok(())
}

/// Unknown and mistyped options are refused before anything runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bad_options_are_refused_before_any_batch() -> Result<()> {
    let db = db_with_items(3).await?;
    for (options, needle) in [
        ("{\"batchsize\": 2}", "batchsize"),
        ("{\"batchSize\": 0}", "batchSize"),
        ("{\"batchSize\": -1}", "batchSize"),
        ("{\"batchSize\": 2.5}", "batchSize"),
        ("{\"batchSize\": \"2\"}", "batchSize"),
        ("{\"params\": 3}", "params"),
        ("{\"batchMode\": \"SINGLE\"}", "batchMode"),
        ("[1]", "uni.periodic.iterate"),
        ("not json", "uni.periodic.iterate"),
    ] {
        let err = iterate_error(&db, "MATCH (n:Item) RETURN n", "SET n.done = true", options).await;
        assert!(
            matches!(err, UniError::InvalidArgument { .. }),
            "{options}: not an option refusal: {err:?}"
        );
        let err = err.to_string();
        assert!(
            err.contains(needle),
            "{options}: does not name {needle}: {err}"
        );
    }
    assert_eq!(
        count(
            &db,
            "MATCH (n:Item) WHERE n.done = true RETURN count(n) AS c"
        )
        .await?,
        0,
        "a refused call ran a batch"
    );
    Ok(())
}

/// Parallel batches are not implemented: `parallel: true` is refused, and
/// `parallel: false` (the sequential behaviour) is accepted.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn parallel_is_refused_and_sequential_accepted() -> Result<()> {
    let db = db_with_items(3).await?;
    let err = iterate_err(
        &db,
        "MATCH (n:Item) RETURN n",
        "SET n.done = true",
        "{\"parallel\": true}",
    )
    .await;
    assert!(err.contains("parallel"), "{err}");
    assert_eq!(
        count(
            &db,
            "MATCH (n:Item) WHERE n.done = true RETURN count(n) AS c"
        )
        .await?,
        0
    );
    let (batches, total) = iterate(
        &db,
        "MATCH (n:Item) RETURN n",
        "SET n.done = true",
        "{\"parallel\": false, \"batchSize\": 3}",
    )
    .await?;
    assert_eq!((batches, total), (1, 3));
    Ok(())
}

/// A failing batch stops the run; the batches before it stay committed and
/// the error says how many committed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failing_batch_stops_and_reports_committed_batches() -> Result<()> {
    let db = db_with_items(6).await?;
    let err = iterate_err(
        &db,
        "MATCH (n:Item) RETURN n.id AS id ORDER BY id",
        "CREATE (:Out {id: id, v: 10 / (id - 3)})",
        "{\"batchSize\": 2}",
    )
    .await;
    assert!(err.contains("batch 2"), "{err}");
    assert!(err.contains("1 batch"), "{err}");
    assert_eq!(
        count(&db, "MATCH (o:Out) RETURN count(o) AS c").await?,
        2,
        "batch 1 committed, batch 2 rolled back, batch 3 never ran"
    );
    Ok(())
}

/// The driver query runs read-only: a writing driver is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_writing_driver_is_refused() -> Result<()> {
    let db = db_with_items(2).await?;
    let err = iterate_err(&db, "CREATE (m:Marker) RETURN m", "SET m.x = 1", "{}").await;
    assert!(err.contains("driver"), "{err}");
    assert_eq!(
        count(&db, "MATCH (m:Marker) RETURN count(m) AS c").await?,
        0
    );
    Ok(())
}

/// `uni.periodic.list` yields its rows through Cypher: its failure counter
/// is an integer column the procedure-output decoder reads.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn periodic_list_yields_through_cypher() -> Result<()> {
    let db = Uni::temporary().build().await?;
    db.session()
        .run(
            "CALL uni.periodic.schedule('uni.system.compaction', 'periodic', '3600') \
             YIELD registered",
        )
        .await?;
    let rows = db
        .session()
        .query(
            "CALL uni.periodic.list() YIELD qname, status, consecutive_failures \
             WHERE qname = 'uni.system.compaction' RETURN consecutive_failures AS c",
        )
        .await?;
    assert_eq!(rows.rows().len(), 1);
    assert_eq!(rows.rows()[0].get::<i64>("c")?, 0);
    Ok(())
}

/// Runs `iterate` over nodes and relationships, which are matched by id.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn driver_elements_are_the_stored_ones() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let tx = db.session().tx().await?;
    tx.execute(
        "CREATE (a:Item {id: 1})-[:LIKES {w: 1}]->(b:Item:Hot {id: 2}), \
         (b)-[:HATES {w: 2}]->(a), (:Plain {id: 3}), ({id: 4})",
    )
    .await?;
    tx.commit().await?;
    for flushed in [false, true] {
        if flushed {
            db.flush().await?;
        }
        // Several labels, one without any, and a null in the column.
        let (_, total) = iterate(
            &db,
            "MATCH (n) OPTIONAL MATCH (n)-[r]->() RETURN n, r, n.id AS id",
            "SET n.seen = coalesce(n.seen, 0) + 1, r.seen = coalesce(r.seen, 0) + 1 \
             CREATE (:Log {id: id, had: r IS NOT NULL})",
            "{\"batchSize\": 3}",
        )
        .await?;
        assert_eq!(total, 4, "flushed {flushed}");
        let nodes = count(&db, "MATCH (n) WHERE n.seen = 1 RETURN count(n) AS c").await?;
        assert_eq!(nodes, 4, "flushed {flushed}");
        let rels = count(
            &db,
            "MATCH ()-[r]->() WHERE r.seen = 1 RETURN count(r) AS c",
        )
        .await?;
        assert_eq!(rels, 2, "flushed {flushed}");
        let logged = count(&db, "MATCH (l:Log) WHERE l.had RETURN count(l) AS c").await?;
        assert_eq!(logged, 2, "flushed {flushed}");
        let tx = db.session().tx().await?;
        tx.execute("MATCH (l:Log) DELETE l").await?;
        tx.execute("MATCH (n) REMOVE n.seen").await?;
        tx.execute("MATCH ()-[r]->() REMOVE r.seen").await?;
        tx.commit().await?;
    }

    // The second batch's node is gone when it runs; its row still runs.
    let (batches, _) = iterate(
        &db,
        "MATCH (n:Item) RETURN n ORDER BY n.id",
        "OPTIONAL MATCH (n)-->(m) WITH n, m DETACH DELETE m CREATE (:Ran {left: n IS NOT NULL})",
        "{\"batchSize\": 1}",
    )
    .await?;
    assert_eq!(batches, 2);
    assert_eq!(
        count(&db, "MATCH (r:Ran) WHERE r.left RETURN count(r) AS c").await?,
        1
    );
    assert_eq!(
        count(&db, "MATCH (r:Ran) WHERE NOT r.left RETURN count(r) AS c").await?,
        1
    );
    Ok(())
}
