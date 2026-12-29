// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team
//
// Regression tests for the 2026-06-10 review #1: the plan cache keyed on query
// text + schema version only, but the planner *folds* parameterized
// `LIMIT $n` / `SKIP $n` into the cached plan as concrete values. A second call
// with a different value hit the cache and replayed the first call's bound
// limit/skip — returning the wrong number of rows.
//
// The fix folds the values of any LIMIT/SKIP-bound parameters into the cache
// key, so each distinct value gets its own entry. These tests cover both the
// session's cache and the one the transactions of a database share.
// Rust guideline compliant

use anyhow::Result;
use uni_db::{DataType, Uni, Value};

/// Seed `n` `Item` nodes with `idx` 0..n.
async fn seed_items(db: &Uni, n: i64) -> Result<()> {
    db.schema()
        .label("Item")
        .property("idx", DataType::Int64)
        .done()
        .apply()
        .await?;
    let rows: Vec<std::collections::HashMap<String, Value>> = (0..n)
        .map(|i| {
            let mut m = std::collections::HashMap::new();
            m.insert("idx".to_string(), Value::Int(i));
            m
        })
        .collect();
    let tx = db.session().tx().await?;
    tx.bulk_insert_vertices("Item", rows).await?;
    tx.commit().await?;
    Ok(())
}

/// Read path: `LIMIT $n` on a shared (cache-hot) session must honor each call's
/// value, not the first one baked into the cached plan.
#[tokio::test]
async fn read_path_parameterized_limit_not_frozen_by_cache() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    seed_items(&db, 100).await?;

    let session = db.session();
    let cypher = "MATCH (n:Item) RETURN n LIMIT $n";

    // First call primes the cache with LIMIT folded to 1.
    let r1 = session
        .query_with(cypher)
        .param("n", 1i64)
        .fetch_all()
        .await?;
    assert_eq!(r1.rows().len(), 1, "first call should return 1 row");

    // Second call, same text, different value — must return 5, not the cached 1.
    let r5 = session
        .query_with(cypher)
        .param("n", 5i64)
        .fetch_all()
        .await?;
    assert_eq!(
        r5.rows().len(),
        5,
        "LIMIT $n=5 must return 5 rows, not the cached LIMIT=1"
    );

    // Back to 1 — the original entry must still be correct.
    let r1b = session
        .query_with(cypher)
        .param("n", 1i64)
        .fetch_all()
        .await?;
    assert_eq!(r1b.rows().len(), 1, "LIMIT $n=1 must still return 1 row");
    Ok(())
}

/// Read path: `SKIP $n` is folded the same way and must not freeze.
#[tokio::test]
async fn read_path_parameterized_skip_not_frozen_by_cache() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    seed_items(&db, 10).await?;

    let session = db.session();
    let cypher = "MATCH (n:Item) RETURN n SKIP $s";

    let r0 = session
        .query_with(cypher)
        .param("s", 0i64)
        .fetch_all()
        .await?;
    assert_eq!(r0.rows().len(), 10, "SKIP 0 returns all 10");

    let r7 = session
        .query_with(cypher)
        .param("s", 7i64)
        .fetch_all()
        .await?;
    assert_eq!(
        r7.rows().len(),
        3,
        "SKIP $s=7 must return 3 rows, not the cached SKIP=0"
    );
    Ok(())
}

/// Read path: a const expression over a parameter (`LIMIT $n + 1`) is folded at
/// plan time too and must vary by the parameter's value.
#[tokio::test]
async fn read_path_parameterized_limit_expr_not_frozen() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    seed_items(&db, 100).await?;

    let session = db.session();
    let cypher = "MATCH (n:Item) RETURN n LIMIT $n + 1";

    let r2 = session
        .query_with(cypher)
        .param("n", 1i64)
        .fetch_all()
        .await?;
    assert_eq!(r2.rows().len(), 2, "LIMIT $n+1 with n=1 returns 2");

    let r6 = session
        .query_with(cypher)
        .param("n", 5i64)
        .fetch_all()
        .await?;
    assert_eq!(
        r6.rows().len(),
        6,
        "LIMIT $n+1 with n=5 must return 6, not the cached 2"
    );
    Ok(())
}

/// Transaction path: the same fold happens for the cache of the database; a `LIMIT $n` read inside a tx must not freeze.
#[tokio::test]
async fn tx_path_parameterized_limit_not_frozen_by_cache() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    seed_items(&db, 100).await?;

    let cypher = "MATCH (n:Item) RETURN n LIMIT $n";

    let tx = db.session().tx().await?;
    let r1 = tx.query_with(cypher).param("n", 1i64).fetch_all().await?;
    assert_eq!(r1.rows().len(), 1, "tx LIMIT $n=1 returns 1");

    let r5 = tx.query_with(cypher).param("n", 5i64).fetch_all().await?;
    assert_eq!(
        r5.rows().len(),
        5,
        "tx LIMIT $n=5 must return 5 rows, not the cached LIMIT=1"
    );
    tx.rollback();
    Ok(())
}

/// A count that calls `rand()` is planned as an expression and not as the
/// number one call gave.
///
/// ReturnSkipLimit1 \[3\] allows the call; the plan is
/// cached and reused, so a number in it would answer every later execution.
#[test]
fn a_random_count_is_no_constant_of_the_plan() -> Result<()> {
    use std::sync::Arc;
    use uni_db::core::schema::Schema;

    let env = uni_query::PlannerEnv::detached(Arc::new(Schema::default()));
    let params = uni_query::ParamBinding::bound([("n".to_string(), Value::Int(9))]);
    let mut wrong = Vec::new();
    for binding in [params, uni_query::ParamBinding::Deferred] {
        let env = env.with_params(binding.clone());
        for (count, constant) in [
            ("3 + 4", true),
            ("toInteger(rand() * 9)", false),
            ("toInteger(random() * 9)", false),
            ("toInteger(rand() * $n)", false),
        ] {
            for clause in ["LIMIT", "SKIP"] {
                let query = format!("UNWIND [1, 2] AS i RETURN i {clause} {count}");
                match env.planner().plan(uni_cypher::parse(&query)?) {
                    Ok(plan) => {
                        // `CountExpr::Const` or `CountExpr::Param`.
                        let folded = format!("{plan:?}").contains("Some(Const(");
                        if folded != constant {
                            wrong.push(format!("{query} under {binding:?}: folded {folded}"));
                        }
                    }
                    Err(e) => wrong.push(format!("{query} under {binding:?}: {e:#}")),
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}: {wrong:#?}", wrong.len());
    Ok(())
}

/// A count that calls `rand()` reads the parameters of its own execution.
///
/// `rand()` is at least 0 and less than 1, so `toInteger(rand())` is 0 and the
/// counts are known: `$n`, whatever the plan of the same text ran with before.
#[tokio::test]
async fn a_random_count_reads_the_parameters_of_its_execution() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    seed_items(&db, 10).await?;
    let session = db.session();
    for (template, rest) in [
        (
            "UNWIND range(1, 10) AS i WITH i LIMIT {n} RETURN count(i) AS c",
            false,
        ),
        (
            "UNWIND range(1, 10) AS i WITH i SKIP {n} RETURN count(i) AS c",
            true,
        ),
        (
            "UNWIND range(1, 10) AS i WITH i ORDER BY i DESC LIMIT {n} RETURN count(i) AS c",
            false,
        ),
        (
            "CALL { UNWIND range(1, 10) AS i RETURN i LIMIT {n} } RETURN count(i) AS c",
            false,
        ),
        (
            "MATCH (x:Item) WITH x LIMIT {n} RETURN count(x) AS c",
            false,
        ),
    ] {
        let query = template.replace("{n}", "toInteger(rand()) + $n");
        let tx = session.tx().await?;
        let prepared = session.prepare(&query).await?;
        for n in [2i64, 7, 0] {
            let expected = if rest { 10 - n } else { n };
            let in_session = session.query_with(&query).param("n", n).fetch_all().await?;
            let in_tx = tx.query_with(&query).param("n", n).fetch_all().await?;
            let of_prepared = prepared.execute(&[("n", Value::Int(n))]).await?;
            for (route, result) in [
                ("session", in_session),
                ("transaction", in_tx),
                ("prepared", of_prepared),
            ] {
                let count: i64 = result.rows()[0].get("c")?;
                assert_eq!(count, expected, "{route}, n = {n}: {query}");
            }
        }
        tx.rollback();
    }
    Ok(())
}

/// Return6 \[15\]: `rand()` in an aggregate is refused under either of its
/// names, and a count is judged by its value whenever that is known.
#[tokio::test]
async fn both_names_of_rand_are_judged_alike() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let session = db.session();
    for name in ["rand", "random", "RANDOM"] {
        for (query, detail) in [
            (
                format!("RETURN count({name}()) AS v"),
                "NonConstantExpression",
            ),
            (
                format!("UNWIND [1, 2] AS i RETURN sum(i * {name}()) AS v"),
                "NonConstantExpression",
            ),
            (
                format!("UNWIND [1, 2] AS i RETURN i LIMIT toInteger({name}()) - 1"),
                "NegativeIntegerArgument",
            ),
            (
                format!("UNWIND [1, 2] AS i RETURN i SKIP {name}() * 0 + 0.5"),
                "InvalidArgumentType",
            ),
            (
                format!("UNWIND [1, 2] AS i RETURN i LIMIT toInteger({name}() * i)"),
                "NonConstantExpression",
            ),
        ] {
            let error = match session.query(&query).await {
                Ok(result) => anyhow::bail!("{query}: {} rows", result.rows().len()),
                Err(e) => format!("{e:#}"),
            };
            assert!(error.contains(detail), "{query}: {error}");
        }
        let one = session
            .query(&format!("RETURN 0 <= {name}() AND {name}() < 1 AS v"))
            .await?;
        assert!(one.rows()[0].get::<bool>("v")?, "{name}");
    }
    Ok(())
}
