// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Promotes that left edges behind, built-in jobs that failed on every run,
//! and calls of procedures that meant something else than they say.
//!
//! A promote with upsert looked an edge's endpoint up by the content of the
//! fork's row, which is not on primary before the commit when the same call
//! updates that row, so the edge was skipped. `uni.system.ttl_sweep` called a
//! function that does not exist. `CALL uni.bitwise.*` wrapped a shift that the
//! function of that name refuses. A `CALL` without `YIELD` inside a query
//! showed columns the engine makes for itself.
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration -E 'test(jobs_forks_review_7_0_2)'

// Rust guideline compliant

use std::time::{Duration, SystemTime};

use anyhow::{Context, Result};
use tokio_util::sync::CancellationToken;
use uni_db::api::fork_diff::{PromoteOptions, PromotePattern, PromoteReport};
use uni_db::{DataType, Uni, Value};
use uni_plugin::QName;
use uni_plugin::traits::background::{JobContext, JobOutcome, Schedule};

// ---------------------------------------------------------------- promote

/// Primary: Alice -[2000]-> Bob, and Carol. With `declared` the types are in
/// the schema, else primary knows them only from its data.
async fn people(declared: bool, flushed: bool) -> Result<Uni> {
    let db = Uni::in_memory().build().await?;
    if declared {
        db.schema()
            .label("Person")
            .property("name", DataType::String)
            .edge_type("KNOWS", &["Person"], &["Person"])
            .property("since", DataType::Int64)
            .apply()
            .await?;
    }
    write(
        &db,
        "CREATE (a:Person {ext_id: 'p1', name: 'Alice'}), (b:Person {ext_id: 'p2', name: 'Bob'}), \
         (:Person {ext_id: 'p3', name: 'Carol'}), (a)-[:KNOWS {since: 2000}]->(b)",
    )
    .await?;
    if flushed {
        db.flush().await?;
    }
    Ok(db)
}

async fn write(db: &Uni, cypher: &str) -> Result<()> {
    let tx = db.session().tx().await?;
    tx.execute(cypher).await?;
    tx.commit().await?;
    Ok(())
}

/// Runs `statements` on the fork `name`, made if it does not exist, one
/// transaction in all.
async fn on_fork(db: &Uni, name: &str, statements: &[&str]) -> Result<()> {
    let fork = db.session().fork(name).await?;
    let tx = fork.tx().await?;
    for statement in statements {
        tx.execute(*statement).await?;
    }
    tx.commit().await?;
    Ok(())
}

async fn promote(
    db: &Uni,
    patterns: &[PromotePattern],
    options: &PromoteOptions,
) -> Result<PromoteReport> {
    Ok(db
        .promote_from_fork_with_options("edit", patterns, options)
        .await?)
}

/// The rows of `query` on primary, each as its values joined by a space.
async fn rows(db: &Uni, query: &str) -> Result<Vec<String>> {
    let result = db.session().query(query).await?;
    let mut rows: Vec<String> = result
        .rows()
        .iter()
        .map(|row| {
            let values = row.values().iter().map(|value| match value {
                Value::String(text) => text.clone(),
                Value::Int(number) => number.to_string(),
                other => format!("{other:?}"),
            });
            values.collect::<Vec<_>>().join(" ")
        })
        .collect();
    rows.sort();
    Ok(rows)
}

const EDGES: &str = "MATCH (a)-[k:KNOWS]->(b) RETURN a.name AS a, k.since AS since, b.name AS b";
const NAMES: &str = "MATCH (p:Person) RETURN p.name AS name";

/// An edge whose source, destination or both the call updates is promoted, as
/// is one to a vertex found by content; what primary has is not doubled, and a
/// second promote changes nothing.
#[tokio::test]
async fn upsert_promotes_the_new_edges_of_the_vertices_it_updates() -> Result<()> {
    let vertices = PromotePattern::label("Person");
    let edges = PromotePattern::edge_type("KNOWS");
    let orders = [
        vec![vertices.clone(), edges.clone()],
        vec![edges.clone(), vertices.clone()],
    ];
    for declared in [true, false] {
        for flushed in [true, false] {
            for patterns in &orders {
                let case = format!("declared {declared}, flushed {flushed}, {patterns:?}");
                let db = people(declared, flushed).await?;
                on_fork(
                    &db,
                    "edit",
                    &[
                        "MATCH (a:Person {ext_id: 'p1'}) SET a.name = 'Alice B.'",
                        "MATCH (b:Person {ext_id: 'p2'}) SET b.name = 'Bob B.'",
                        "MATCH (a:Person {ext_id: 'p1'}), (b:Person {ext_id: 'p2'}), \
                               (c:Person {ext_id: 'p3'}) \
                         CREATE (d:Person {ext_id: 'p4', name: 'Dan'}), (z:Person {name: 'Zed'}), \
                                (a)-[:KNOWS {since: 2001}]->(d), (d)-[:KNOWS {since: 2002}]->(b), \
                                (a)-[:KNOWS {since: 2003}]->(b), (c)-[:KNOWS {since: 2004}]->(d), \
                                (a)-[:KNOWS {since: 2005}]->(z)",
                    ],
                )
                .await?;
                // Primary has the same Zed, without an `ext_id` and not flushed:
                // only the scan of the label finds it.
                write(&db, "CREATE (:Person {name: 'Zed'})").await?;

                let options = PromoteOptions::with_upsert();
                let first = promote(&db, patterns, &options).await?;
                assert_eq!(
                    (
                        first.vertices_updated,
                        first.vertices_inserted,
                        first.edges_inserted,
                        first.edges_skipped_duplicate,
                        first.edges_skipped_no_endpoint,
                    ),
                    (2, 1, 5, 1, 0),
                    "{case}: {first:?}"
                );
                let names = ["Alice B.", "Bob B.", "Carol", "Dan", "Zed"];
                let expected = [
                    "Alice B. 2000 Bob B.",
                    "Alice B. 2001 Dan",
                    "Alice B. 2003 Bob B.",
                    "Alice B. 2005 Zed",
                    "Carol 2004 Dan",
                    "Dan 2002 Bob B.",
                ];
                assert_eq!(rows(&db, NAMES).await?, names, "{case}");
                assert_eq!(rows(&db, EDGES).await?, expected, "{case}");

                let second = promote(&db, patterns, &options).await?;
                assert_eq!(
                    (
                        second.vertices_updated,
                        second.vertices_inserted,
                        second.edges_inserted,
                        second.edges_skipped_duplicate,
                    ),
                    (0, 0, 0, 6),
                    "{case}: {second:?}"
                );
                assert_eq!(rows(&db, NAMES).await?, names, "{case}");
                assert_eq!(rows(&db, EDGES).await?, expected, "{case}");
                db.shutdown().await?;
            }
        }
    }
    Ok(())
}

/// With upsert an edge pattern alone finds an edited endpoint by its `ext_id`;
/// the vertex itself is not touched.
#[tokio::test]
async fn an_edge_pattern_alone_finds_an_edited_endpoint() -> Result<()> {
    let db = people(true, true).await?;
    on_fork(
        &db,
        "edit",
        &[
            "MATCH (a:Person {ext_id: 'p1'}) SET a.name = 'Alice B.'",
            "MATCH (a:Person {ext_id: 'p1'}), (c:Person {ext_id: 'p3'}) \
             CREATE (a)-[:KNOWS {since: 2001}]->(c)",
        ],
    )
    .await?;
    let edges = [PromotePattern::edge_type("KNOWS")];

    let plain = promote(&db, &edges, &PromoteOptions::insert_only()).await?;
    assert_eq!(
        (plain.edges_inserted, plain.edges_skipped_no_endpoint),
        (0, 2),
        "without upsert the edited row is another vertex: {plain:?}"
    );
    let upsert = promote(&db, &edges, &PromoteOptions::with_upsert()).await?;
    assert_eq!(
        (upsert.edges_inserted, upsert.vertices_updated),
        (1, 0),
        "{upsert:?}"
    );
    assert_eq!(
        rows(&db, EDGES).await?,
        ["Alice 2000 Bob", "Alice 2001 Carol"]
    );
    Ok(())
}

/// Two patterns that select the same edge insert it once.
#[tokio::test]
async fn an_edge_of_two_patterns_is_inserted_once() -> Result<()> {
    let db = people(true, true).await?;
    on_fork(
        &db,
        "edit",
        &[
            "MATCH (a:Person {ext_id: 'p1'}), (c:Person {ext_id: 'p3'}) \
           CREATE (a)-[:KNOWS {since: 2001}]->(c)",
        ],
    )
    .await?;
    let patterns = [
        PromotePattern::edge_type("KNOWS"),
        PromotePattern::edge_type("KNOWS").where_clause("r.since > 2000"),
    ];
    let report = promote(&db, &patterns, &PromoteOptions::insert_only()).await?;
    assert_eq!(report.per_pattern_inserted, [1, 0], "{report:?}");
    assert_eq!(rows(&db, EDGES).await?.len(), 2);
    Ok(())
}

/// Without upsert an edited vertex is inserted as a copy without its `ext_id`,
/// its edges with it. The next promote knows the copy again.
#[tokio::test]
async fn an_insert_only_promote_copies_an_edited_vertex_once() -> Result<()> {
    let db = people(true, true).await?;
    on_fork(
        &db,
        "edit",
        &[
            "MATCH (a:Person {ext_id: 'p1'}) SET a.name = 'Alice B.'",
            "MATCH (a:Person {ext_id: 'p1'}), (c:Person {ext_id: 'p3'}) \
             CREATE (a)-[:KNOWS {since: 2001}]->(c)",
        ],
    )
    .await?;
    let patterns = [
        PromotePattern::label("Person"),
        PromotePattern::edge_type("KNOWS"),
    ];
    let names = ["Alice", "Alice B.", "Bob", "Carol"];
    let expected = ["Alice 2000 Bob", "Alice B. 2000 Bob", "Alice B. 2001 Carol"];
    for (run, inserted) in [(1, (1, 2)), (2, (0, 0))] {
        let report = promote(&db, &patterns, &PromoteOptions::insert_only()).await?;
        assert_eq!(
            (report.vertices_inserted, report.edges_inserted),
            inserted,
            "run {run}: {report:?}"
        );
        assert_eq!(rows(&db, NAMES).await?, names, "run {run}");
        assert_eq!(rows(&db, EDGES).await?, expected, "run {run}");
    }
    Ok(())
}

/// A merge that leaves a vertex as primary edited it still promotes the
/// vertex's new edges, in the call that deletes what the fork deleted.
#[tokio::test]
async fn a_merge_promotes_the_edges_of_a_conflicting_vertex() -> Result<()> {
    let db = people(true, true).await?;
    on_fork(
        &db,
        "edit",
        &[
            "MATCH (a:Person {ext_id: 'p1'}) SET a.name = 'Alice F.'",
            "MATCH (c:Person {ext_id: 'p3'}) DETACH DELETE c",
            "MATCH (a:Person {ext_id: 'p1'}) \
             CREATE (a)-[:KNOWS {since: 2001}]->(:Person {ext_id: 'p4', name: 'Dan'})",
        ],
    )
    .await?;
    write(
        &db,
        "MATCH (a:Person {ext_id: 'p1'}) SET a.name = 'Alice P.'",
    )
    .await?;
    let patterns = [
        PromotePattern::label("Person"),
        PromotePattern::edge_type("KNOWS"),
    ];
    let report = promote(&db, &patterns, &PromoteOptions::with_merge()).await?;
    assert_eq!(
        (
            report.vertices_conflicting,
            report.vertices_deleted,
            report.vertices_inserted,
            report.edges_inserted,
        ),
        (1, 1, 1, 1),
        "{report:?}"
    );
    assert_eq!(rows(&db, NAMES).await?, ["Alice P.", "Bob", "Dan"]);
    assert_eq!(
        rows(&db, EDGES).await?,
        ["Alice P. 2000 Bob", "Alice P. 2001 Dan"]
    );
    Ok(())
}

// ------------------------------------------------------------------- jobs

/// Runs every registered job once, as the scheduler's driver does, and checks
/// that each succeeds.
fn run_all_jobs(db: &Uni) -> Result<()> {
    let host = db
        .scheduler_host()
        .job_host()
        .context("the database gives its jobs a host")?;
    let jobs = db.plugin_registry().background_jobs();
    let mut names: Vec<String> = jobs.iter().map(|j| j.definition().id.to_string()).collect();
    names.sort();
    assert_eq!(
        names,
        [
            "uni.system.compaction",
            "uni.system.statistics_refresh",
            "uni.system.ttl_sweep",
        ]
    );
    for job in jobs.iter() {
        let context = JobContext::new(CancellationToken::new(), None).with_host(host.as_ref());
        let outcome = job.execute(context)?;
        assert!(
            matches!(outcome, JobOutcome::Done),
            "{}: {outcome:?}",
            job.definition().id
        );
    }
    Ok(())
}

/// Every built-in job succeeds on an empty database and on one with rows in
/// memory and in storage, and the sweep deletes exactly the expired nodes, of
/// declared and undeclared labels.
///
/// A job waits for storage through `block_in_place`, which needs the
/// multi-thread runtime.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_builtin_job_succeeds_and_the_sweep_deletes_what_expired() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    run_all_jobs(&db)?;
    db.schema()
        .label("Declared")
        .property("name", DataType::String)
        .apply()
        .await?;
    run_all_jobs(&db)?;

    for flushed in [false, true] {
        write(
            &db,
            "CREATE (:Declared {name: 'expired', __ttl: 1})-[:R]->(:Declared {name: 'no ttl'}), \
                    (:Free {name: 'expired too', __ttl: datetime().epochMillis - 60000}), \
                    (:Free {name: 'later', __ttl: datetime().epochMillis + 3600000}), \
                    (:Free {name: 'text', __ttl: '1'}), (:Free {name: 'a date', __ttl: datetime()})",
        )
        .await?;
        if flushed {
            db.flush().await?;
        }
        run_all_jobs(&db)?;
        assert_eq!(
            rows(&db, "MATCH (n) RETURN n.name AS name").await?,
            ["a date", "later", "no ttl", "text"],
            "flushed {flushed}"
        );
        write(&db, "MATCH (n) DETACH DELETE n").await?;
    }
    Ok(())
}

/// `uni.periodic.list()` says why the last run of a job failed.
///
/// The job is not due before tomorrow, so the driver leaves it alone and the
/// test records the runs.
#[tokio::test]
async fn the_list_of_jobs_says_why_a_run_failed() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let id = QName::new("uni", "system.compaction");
    let scheduler = db.scheduler_host().scheduler();
    let tomorrow = SystemTime::now() + Duration::from_secs(86_400);
    scheduler.add_scheduled_job(id.clone(), Schedule::Once(tomorrow));
    let list = "CALL uni.periodic.list() YIELD qname, consecutive_failures, last_error \
                RETURN qname, consecutive_failures AS failures, last_error";

    assert_eq!(rows(&db, list).await?, ["uni.system.compaction 0 Null"]);
    scheduler.mark_failed(&id, "the disk is full");
    assert_eq!(
        rows(&db, list).await?,
        ["uni.system.compaction 1 the disk is full"]
    );
    scheduler.mark_finished(&id, true);
    assert_eq!(rows(&db, list).await?, ["uni.system.compaction 0 Null"]);
    Ok(())
}

// ------------------------------------------------------------- procedures

/// The value of a query of one row and one column, or that it is refused.
async fn answer(db: &Uni, query: &str) -> std::result::Result<Value, String> {
    let result = db.session().query(query).await.map_err(|e| e.to_string())?;
    Ok(result.rows()[0].values()[0].clone())
}

/// `CALL uni.bitwise.f(..)` answers what `RETURN uni.bitwise.f(..)` does, a
/// refusal and a null included.
#[tokio::test]
async fn a_procedure_named_like_a_function_means_the_same() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let numbers = [
        "0",
        "1",
        "-1",
        "6",
        "63",
        "64",
        "9223372036854775807",
        "null",
    ];
    let two = ["and", "or", "xor", "shiftLeft", "shiftRight"];
    let mut calls: Vec<String> = numbers.iter().map(|a| format!("not({a})")).collect();
    for name in two {
        for a in numbers {
            calls.extend(numbers.iter().map(|b| format!("{name}({a}, {b})")));
        }
    }
    for call in calls {
        let function = answer(&db, &format!("RETURN uni.bitwise.{call} AS result")).await;
        let procedure = answer(&db, &format!("CALL uni.bitwise.{call}")).await;
        match (&function, &procedure) {
            (Ok(function), Ok(procedure)) => assert_eq!(function, procedure, "{call}"),
            (Err(_), Err(refused)) => assert!(refused.contains("between 0 and 63"), "{refused}"),
            _ => panic!("{call}: the function {function:?}, the procedure {procedure:?}"),
        }
    }
    let null = answer(&db, "CALL uni.bitwise.and(null, 1)").await;
    assert_eq!(null, Ok(Value::Null));
    assert!(
        answer(&db, "CALL uni.bitwise.shiftLeft(1, 64)")
            .await
            .is_err()
    );
    Ok(())
}

/// A procedure with results, called without `YIELD` as a part of a query, is
/// refused, wherever the call stands and whoever provides the procedure.
#[tokio::test]
async fn a_call_inside_a_query_names_the_results_it_takes() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("T")
        .property("name", DataType::String)
        .edge_type("R", &["T"], &["T"])
        .apply()
        .await?;
    write(&db, "CREATE (:T {name: 'x'})-[:R]->(:T {name: 'y'})").await?;
    let calls = [
        // An algorithm, a procedure of a plugin, and the executor's own.
        "uni.algo.gcwalks([0])",
        "uni.algo.pageRank(['T'], ['R'])",
        "uni.schema.labels()",
        "uni.bitwise.and(5, 1)",
        "uni.admin.compact()",
        "uni.admin.compactionStatus()",
        "uni.admin.verifyEdgeEndpoints()",
        "uni.admin.snapshot.create()",
        "uni.admin.snapshot.list()",
        "uni.schema.createLabel('Made', {})",
        "uni.schema.dropLabel('T')",
    ];
    for call in calls {
        for query in [
            format!("MATCH (a:T) CALL {call}"),
            format!("MATCH (a:T) CALL {call} RETURN a.name AS name"),
            format!("UNWIND [1] AS x CALL {call} RETURN x"),
            format!("CALL {call} RETURN 1 AS x"),
            format!("CALL {call} MATCH (a:T) RETURN a.name AS name"),
        ] {
            let Err(refused) = db.session().run(query.as_str()).await else {
                panic!("accepted: {query}");
            };
            let refused = refused.to_string();
            assert!(
                refused.contains("must name them with YIELD"),
                "{query}: {refused}"
            );
        }
    }
    // None of them ran.
    assert_eq!(rows(&db, "CALL uni.admin.snapshot.list()").await?.len(), 0);
    assert_eq!(
        rows(&db, "MATCH (a:T) RETURN a.name AS n").await?,
        ["x", "y"]
    );
    // Alone, a call returns every column.
    let alone = db.session().query("CALL uni.algo.gcwalks([0])").await?;
    assert!(!alone.columns().is_empty());
    assert!(alone.columns().iter().all(|c| !c.starts_with('_')));
    Ok(())
}
