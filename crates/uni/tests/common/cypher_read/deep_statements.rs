// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A statement with a very deep plan runs, or is refused with an error.
//!
//! Issue #374: 512 stages of `WITH … ORDER BY … WITH collect() … WITH` killed
//! the process. Every phase recurses once per plan node (planning, rewrites,
//! physical planning, each stream polling its input's, and dropping all of it),
//! so the parser bounds the depth and the statement gets the stack it needs.
//!
//! Each test runs in a child process, on a main-sized and on a small thread: the
//! deepest statement the parser accepts, then one step more.

// Rust guideline compliant

use std::time::Duration;

use uni_db::{Uni, UniConfig, UniError, Value};

use crate::child_run::{ChildEnd, is_child, run_in_child};
use crate::plan_shape::{assert_plan_avoids, assert_plan_uses};

/// The smallest stack a runtime thread has by default.
const SMALL_STACK: usize = 2 << 20;

/// The stack of a process's main thread.
const MAIN_STACK: usize = 8 << 20;

/// The most repetitions of a chain that the parser accepts.
fn deepest(chain: &(dyn Fn(usize) -> String + Sync)) -> usize {
    let accepted = |n: usize| match uni_cypher::parse(&chain(n)) {
        Ok(_) => true,
        Err(e) if e.to_string().contains("TooDeep") => false,
        Err(e) => panic!("{:.200}: {e}", chain(n)),
    };
    let (mut low, mut high) = (1, 8192);
    assert!(accepted(low) && !accepted(high), "{:.200}", chain(low));
    while high - low > 1 {
        let middle = (low + high) / 2;
        if accepted(middle) {
            low = middle;
        } else {
            high = middle;
        }
    }
    low
}

/// Runs `work` in a child process, on a thread with `stack` bytes.
fn in_child_on(stack: usize, test: &str, work: impl FnOnce() + Send) {
    if !is_child() {
        let name = format!("cypher_read::deep_statements::{test}");
        let end = run_in_child(&name, Duration::from_secs(340), 32_768);
        assert!(matches!(end, ChildEnd::Passed), "{end:?}");
        return;
    }
    std::thread::scope(|scope| {
        std::thread::Builder::new()
            .stack_size(stack)
            .spawn_scoped(scope, work)
            .expect("spawn")
            .join()
            .expect("no panic");
    });
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .thread_stack_size(SMALL_STACK)
        .enable_all()
        .build()
        .expect("runtime")
}

async fn database() -> Uni {
    let config = UniConfig {
        query_timeout: Duration::from_secs(600),
        ..UniConfig::default()
    };
    Uni::in_memory().config(config).build().await.expect("db")
}

fn assert_refused(result: uni_db::Result<uni_db::QueryResult>) {
    match result {
        Err(UniError::Parse { message, .. }) if message.contains("TooDeep") => {}
        other => panic!("{:?}", other.map(|r| r.len())),
    }
}

/// Runs `chain` at its deepest accepted length on a thread with `stack` bytes
/// and hands the rows to `check`; one step more must be refused.
fn deepest_runs_and_the_next_is_refused(
    stack: usize,
    test: &str,
    chain: &(dyn Fn(usize) -> String + Sync),
    check: &(dyn Fn(usize, &uni_db::QueryResult) + Sync),
) {
    in_child_on(stack, test, || {
        let depth = deepest(chain);
        runtime().block_on(async {
            let db = database().await;
            let start = std::time::Instant::now();
            let rows = db.session().query(&chain(depth)).await.expect("runs");
            eprintln!("{depth} levels in {:?}", start.elapsed());
            check(depth, &rows);
            assert_refused(db.session().query(&chain(depth + 1)).await);
            // The process and the database are fine.
            assert_eq!(db.session().query("RETURN 1").await.expect("runs").len(), 1);
        });
    });
}

fn single_int(rows: &uni_db::QueryResult) -> i64 {
    match rows.rows()[0].values() {
        [Value::Int(n)] => *n,
        other => panic!("{other:?}"),
    }
}

/// One stage of the statement in issue #374, `n` times.
fn stages(n: usize) -> String {
    let stage = "WITH x+1 AS x ORDER BY x WITH collect(x) AS a WITH a[0] AS x ";
    format!("WITH 0 AS x {}RETURN x", stage.repeat(n))
}

#[test]
fn stages_that_sort_collect_and_index_on_a_main_thread() {
    deepest_runs_and_the_next_is_refused(
        MAIN_STACK,
        "stages_that_sort_collect_and_index_on_a_main_thread",
        &stages,
        &|depth, rows| {
            assert!(depth >= 512, "the reported statement must run: {depth}");
            assert_eq!(single_int(rows), depth as i64);
        },
    );
}

#[test]
fn stages_that_sort_collect_and_index_on_a_small_thread() {
    deepest_runs_and_the_next_is_refused(
        SMALL_STACK,
        "stages_that_sort_collect_and_index_on_a_small_thread",
        &stages,
        &|depth, rows| assert_eq!(single_int(rows), depth as i64),
    );
}

#[test]
fn clauses_without_a_sort() {
    let chain = |n: usize| format!("WITH 0 AS x {}RETURN x", "WITH x+1 AS x ".repeat(n));
    deepest_runs_and_the_next_is_refused(
        SMALL_STACK,
        "clauses_without_a_sort",
        &chain,
        &|depth, rows| {
            assert_eq!(single_int(rows), depth as i64);
        },
    );
}

#[test]
fn union_all_branches() {
    let chain = |n: usize| vec!["RETURN 1 AS x"; n].join(" UNION ALL ");
    deepest_runs_and_the_next_is_refused(
        SMALL_STACK,
        "union_all_branches",
        &chain,
        &|depth, rows| {
            assert_eq!(rows.len(), depth);
        },
    );
}

#[test]
fn distinct_union_branches() {
    let chain = |n: usize| vec!["RETURN 1 AS x"; n].join(" UNION ");
    deepest_runs_and_the_next_is_refused(
        SMALL_STACK,
        "distinct_union_branches",
        &chain,
        &|_, rows| {
            assert_eq!(rows.len(), 1);
        },
    );
}

/// The deep branch of a distinct UNION runs on a thread DataFusion picks.
#[test]
fn a_deep_branch_of_a_union() {
    let chain = |n: usize| {
        let deep = "WITH x+1 AS x ".repeat(n);
        format!("WITH 0 AS x {deep}RETURN x UNION RETURN 1 AS x")
    };
    deepest_runs_and_the_next_is_refused(
        SMALL_STACK,
        "a_deep_branch_of_a_union",
        &chain,
        &|depth, rows| {
            assert_eq!(rows.len(), if depth == 1 { 1 } else { 2 });
        },
    );
}

#[test]
fn or_operands() {
    let chain = |n: usize| {
        let terms: Vec<String> = (0..=n).map(|i| format!("n.k = {i}")).collect();
        format!("MATCH (n:N) WHERE {} RETURN n.k", terms.join(" OR "))
    };
    deepest_runs_and_the_next_is_refused(SMALL_STACK, "or_operands", &chain, &|_, rows| {
        assert_eq!(rows.len(), 0);
    });
}

/// Chains whose plans use other operators, well past what a small thread's own
/// stack holds.
#[test]
fn chains_of_every_other_clause() {
    in_child_on(SMALL_STACK, "chains_of_every_other_clause", || {
        const DEPTH: usize = 400;
        let conditions: Vec<String> = (0..4 * DEPTH).map(|i| format!("a.k <> {i}")).collect();
        let read = [
            format!("MATCH (a:N) WHERE {} RETURN a", conditions.join(" AND ")),
            format!("MATCH (a:N){} RETURN count(*)", "-[:R]->()".repeat(DEPTH)),
            format!(
                "MATCH (a:N){} RETURN count(*)",
                "-[:R*1..2]-()".repeat(DEPTH)
            ),
            format!(
                "MATCH (a:N) {}RETURN a",
                "OPTIONAL MATCH (a)-[:R]->() ".repeat(DEPTH)
            ),
            format!(
                "WITH 0 AS x {}RETURN x",
                "UNWIND [x] AS y WITH y AS x ".repeat(DEPTH)
            ),
            // Run once per row, on a thread of the expression's own.
            format!(
                "MATCH (a:N) RETURN EXISTS {{ WITH a.k AS x {}WITH x WHERE x > 1 RETURN x }}",
                "WITH x+1 AS x ".repeat(DEPTH)
            ),
            format!(
                "WITH 0 AS x {}RETURN x",
                "WITH DISTINCT x LIMIT 1 ".repeat(DEPTH)
            ),
            format!(
                "WITH 0 AS x {}RETURN x",
                "WITH x WHERE x < 1 ".repeat(DEPTH)
            ),
            format!(
                "WITH 0 AS x {}RETURN x",
                (0..DEPTH)
                    .map(|i| format!("CALL {{ RETURN {i} AS z{i} }} "))
                    .collect::<String>()
            ),
        ];
        let write = [
            format!("MATCH (a:N) {}RETURN a.k", "SET a.k = 1 ".repeat(DEPTH)),
            format!("{}RETURN 1", "MERGE (:M {k: 1}) ".repeat(DEPTH)),
        ];
        runtime().block_on(async {
            let db = database().await;
            let tx = db.session().tx().await.expect("tx");
            tx.execute("CREATE (:N {k: 0})-[:R]->(:N {k: 1})")
                .await
                .expect("seed");
            tx.commit().await.expect("commit");
            for query in &read {
                let start = std::time::Instant::now();
                db.session().query(query).await.expect("runs");
                eprintln!("{:.60}: {:?}", query, start.elapsed());
            }
            for query in &write {
                let start = std::time::Instant::now();
                let tx = db.session().tx().await.expect("tx");
                tx.query(query).await.expect("runs");
                tx.commit().await.expect("commit");
                eprintln!("{:.60}: {:?}", query, start.elapsed());
            }
        });
    });
}

/// Every way to run a statement gives it the stack it needs.
#[test]
fn every_entry_point_runs_a_deep_statement() {
    in_child_on(
        SMALL_STACK,
        "every_entry_point_runs_a_deep_statement",
        || {
            let query = &stages(100);
            runtime().block_on(async {
                let db = database().await;
                let session = db.session();
                // Twice, for the plan cache.
                for _ in 0..2 {
                    assert_eq!(single_int(&session.query(query).await.expect("query")), 100);
                }
                let rows = session
                    .query_with(query)
                    .fetch_all()
                    .await
                    .expect("fetch_all");
                assert_eq!(single_int(&rows), 100);
                let mut cursor = session.query_with(query).cursor().await.expect("cursor");
                assert_eq!(
                    cursor
                        .next_batch()
                        .await
                        .expect("a batch")
                        .expect("rows")
                        .len(),
                    1
                );
                drop(cursor);
                drop(session.query_with(query).cursor().await.expect("cursor"));
                session.query_with(query).explain().await.expect("explain");
                session.query_with(query).profile().await.expect("profile");
                let prepared = session.prepare(query).await.expect("prepare");
                assert_eq!(
                    single_int(&prepared.execute(&[]).await.expect("execute")),
                    100
                );
                drop(prepared);
                session.locy(query).await.expect("locy");

                let tx = session.tx().await.expect("tx");
                for _ in 0..2 {
                    assert_eq!(single_int(&tx.query(query).await.expect("tx query")), 100);
                }
                let prepared = tx.prepare(query).await.expect("tx prepare");
                assert_eq!(
                    single_int(&prepared.execute(&[]).await.expect("execute")),
                    100
                );
            });
        },
    );
}

/// Allows everything, or refuses everything, after the walks a request needs.
struct Always(bool);

impl uni_plugin::traits::connector::AuthzPolicy for Always {
    fn check(
        &self,
        _: &uni_plugin::traits::connector::Principal,
        _: &uni_plugin::traits::connector::Action,
        _: &uni_plugin::traits::connector::Resource,
    ) -> Result<uni_plugin::traits::connector::Decision, uni_plugin::traits::connector::AuthzError>
    {
        use uni_plugin::traits::connector::Decision;
        Ok(if self.0 {
            Decision::Allow
        } else {
            Decision::Deny {
                reason: "always".to_owned(),
            }
        })
    }
}

async fn judged_database(allow: bool) -> Uni {
    let db = database().await;
    let caps = uni_plugin::CapabilitySet::from_iter_of([uni_plugin::Capability::Authz]);
    let id = uni_plugin::PluginId::new("always");
    let mut r = uni_plugin::PluginRegistrar::new(id, &caps, db.plugin_registry());
    r.authz_policy(std::sync::Arc::new(Always(allow)))
        .expect("policy");
    r.commit_to_registry().expect("registered");
    db
}

/// The deepest statement of each kind of syntax tree.
fn deepest_trees() -> Vec<String> {
    let terms = |n: usize, op: &str, joined: &str| {
        let terms: Vec<String> = (0..=n).map(|i| format!("n.k {op} {i}")).collect();
        format!("MATCH (n:N) WHERE {} RETURN n.k", terms.join(joined))
    };
    let or = |n: usize| terms(n, "=", " OR ");
    let and = |n: usize| terms(n, "<>", " AND ");
    let union = |n: usize| vec!["RETURN 1 AS x"; n].join(" UNION ALL ");
    let chains: [&(dyn Fn(usize) -> String + Sync); 4] = [&or, &and, &union, &stages];
    chains.iter().map(|chain| chain(deepest(chain))).collect()
}

/// With a policy registered, every entry point walks the statement before it
/// plans it, and a refusal is an answer, not a crash.
#[test]
fn a_policy_judges_the_deepest_statements() {
    in_child_on(
        SMALL_STACK,
        "a_policy_judges_the_deepest_statements",
        || {
            let statements = deepest_trees();
            runtime().block_on(async {
                let db = judged_database(false).await;
                let session = db.session();
                for cypher in &statements {
                    let tx = session.tx().await.expect("tx");
                    let with = tx.query_with(cypher).fetch_all().await;
                    tx.rollback();
                    let tx = session.tx().await.expect("tx");
                    let in_tx = tx.query(cypher).await;
                    tx.rollback();
                    for (how, refused) in [
                        ("query", session.query(cypher).await.err()),
                        ("run", session.run(cypher.as_str()).await.err()),
                        (
                            "fetch_all",
                            session.query_with(cypher).fetch_all().await.err(),
                        ),
                        ("explain", session.query_with(cypher).explain().await.err()),
                        ("tx query", in_tx.err()),
                        ("tx query_with", with.err()),
                    ] {
                        assert!(
                            matches!(refused, Some(UniError::AuthorizationDenied { .. })),
                            "{how}: {cypher:.40}: {refused:?}"
                        );
                    }
                }
            });
        },
    );
}

/// A prepared statement is walked for its request at every execution.
#[test]
fn a_policy_judges_deep_prepared_statements() {
    let test = "a_policy_judges_deep_prepared_statements";
    in_child_on(SMALL_STACK, test, || {
        // Without the last: its tree is flat, and planning it takes long.
        let statements = &deepest_trees()[..3];
        runtime().block_on(async {
            let db = judged_database(true).await;
            let session = db.session();
            for cypher in statements {
                let prepared = session.prepare(cypher).await.expect("prepare");
                prepared.execute(&[]).await.expect("execute");
                let tx = session.tx().await.expect("tx");
                let prepared = tx.prepare(cypher).await.expect("tx prepare");
                prepared.execute(&[]).await.expect("tx execute");
                tx.rollback();
                eprintln!("{cypher:.40}: ran");
            }
            let program = &stages(100);
            session.locy(program).await.expect("locy");
            session.locy_with(program).explain().expect("locy explain");
        });
    });
}

/// A condition close to the most operators the parser accepts, true for `n.k = 1`.
fn long_condition() -> String {
    let terms: Vec<String> = (0..4000).map(|i| format!("n.k = {i}")).collect();
    terms.join(" OR ")
}

/// Rules are compiled, copied, run and dropped apart from the program that
/// uses them, whose own text is short.
#[test]
fn deep_rules_are_compiled_registered_and_run() {
    let test = "deep_rules_are_compiled_registered_and_run";
    in_child_on(SMALL_STACK, test, || {
        let rule = &format!(
            "CREATE RULE r AS MATCH (n:N) WHERE {} YIELD KEY n",
            long_condition()
        );
        let goal = "QUERY r RETURN n.k AS k";
        let program = &format!("{rule}\n{goal}");
        runtime().block_on(async {
            let db = database().await;
            let tx = db.session().tx().await.expect("tx");
            tx.execute("CREATE (:N {k: 1})").await.expect("seed");
            tx.commit().await.expect("commit");
            let rows = |result: &uni_db::locy::LocyResult| match result.command_results.as_slice() {
                [uni_db::locy::CommandResult::Query(rows)] => rows.len(),
                other => panic!("{other:?}"),
            };

            let session = db.session();
            session.compile_locy(rule).expect("compile");
            session.locy_with(program).explain().expect("explain");
            let prepared = session.prepare_locy(program).await.expect("prepare");
            assert_eq!(rows(&prepared.execute(&[]).await.expect("execute")), 1);
            drop(prepared);

            session.rules().register(rule).await.expect("session rule");
            assert_eq!(rows(&session.locy(goal).await.expect("registered")), 1);
            let prepared = session.prepare_locy(goal).await.expect("prepare");
            assert_eq!(rows(&prepared.execute(&[]).await.expect("execute")), 1);

            db.rules().register(rule).await.expect("database rule");
            // It starts with a copy of the database's rules.
            let session = db.session();
            assert_eq!(rows(&session.locy(goal).await.expect("inherited")), 1);
            assert!(db.rules().remove("r").await.expect("remove"));
        });
    });
}

/// A stored procedure's body is only a text to the statements that declare and
/// call it, and row locks are taken before the statement is planned.
#[test]
fn deep_bodies_and_row_locks() {
    let test = "deep_bodies_and_row_locks";
    in_child_on(SMALL_STACK, test, || {
        let read = format!("MATCH (n:N) WHERE {} RETURN n.k AS k", long_condition());
        let declare =
            format!("CALL uni.plugin.declareProcedure('t.deep', '{read}', 'READ', '[]', '[]')");
        let locks = format!(
            "MATCH (n:N {{k: 1}}) WHERE {} FOR UPDATE RETURN n.k",
            long_condition()
        );
        runtime().block_on(async {
            let db = database().await;
            let session = db.session();
            let tx = session.tx().await.expect("tx");
            tx.execute("CREATE (:N {k: 1})").await.expect("seed");
            tx.query(&declare).await.expect("declare");
            tx.commit().await.expect("commit");
            let call = "CALL t.deep() YIELD row_json RETURN count(*)";
            assert_eq!(single_int(&session.query(call).await.expect("call")), 1);
            let tx = session.tx().await.expect("tx");
            assert_eq!(single_int(&tx.query(&locks).await.expect("locks")), 1);
            tx.rollback();
        });
    });
}

/// DataFusion runs the branches of a distinct UNION on threads of its own.
#[test]
fn only_a_deep_union_runs_its_branches_on_a_larger_stack() {
    let test = "only_a_deep_union_runs_its_branches_on_a_larger_stack";
    in_child_on(SMALL_STACK, test, || {
        runtime().block_on(async {
            let db = database().await;
            let session = db.session();
            let union = |n: usize| {
                let branch = "WITH x+1 AS x ".repeat(n);
                format!("WITH 0 AS x {branch}RETURN x UNION RETURN 1 AS x")
            };
            assert_plan_uses(&session, &union(200), "DeepStackExec").await;
            assert_plan_avoids(&session, &union(2), "DeepStackExec").await;
            assert_plan_uses(&session, &union(2), "StatementScopeExec").await;
        });
    });
}
