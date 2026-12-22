// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! EXPLAIN refuses what running the statement would refuse at planning.
//!
//! EXPLAIN built only the logical plan, and function names are resolved when
//! the physical plan is built (a `RETURN` expression) or just before the
//! statement runs (a `CREATE`/`SET` value, a `CALL` argument). So EXPLAIN of a
//! statement calling a function nothing registers printed a plan, while
//! running it was refused with `SyntaxError: UnknownFunction`.

// Rust guideline compliant

use anyhow::Result;
use uni_db::Uni;

use super::text;

/// EXPLAIN, both the `EXPLAIN` keyword and the builder's `explain()`, is
/// refused for an unknown function in every position running refuses it, and
/// still explains a statement whose functions resolve.
#[tokio::test]
async fn explain_refuses_an_unknown_function_as_running_does() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    db.functions()
        .register("known", |_args| Ok(uni_db::Value::Int(1)))?;
    let session = db.session();
    for q in [
        "RETURN nosuch.fn(1) AS v",
        "MATCH (n) WHERE nosuch.fn(n.x) > 1 RETURN n",
        "MATCH (n:Nothing) RETURN CASE WHEN false THEN nosuch.fn(1) ELSE 1 END AS v",
        "MATCH (n:Nothing) CREATE (:Made {v: nosuch.fn(1)})",
        "MATCH (n:Nothing) SET n.v = nosuch.fn(1)",
        "CREATE (n:Made) RETURN nosuch.fn(1) AS v",
        "UNWIND [] AS x RETURN nosuch.fn(x) AS v",
    ] {
        // Running it, in a transaction (some of these write), is refused.
        let tx = session.tx().await?;
        let run_msg = text(&tx.execute(q).await.expect_err(q));
        tx.rollback();
        assert!(run_msg.contains("nosuch.fn"), "running {q}: {run_msg}");
        // A session refuses a write statement, EXPLAIN or not, so the
        // keyword runs in a transaction.
        let tx = session.tx().await?;
        let keyword = tx
            .query(&format!("EXPLAIN {q}"))
            .await
            .map(|r| format!("{:?}", r.rows()));
        tx.rollback();
        let keyword = keyword.expect_err(&format!("EXPLAIN {q} must be refused"));
        assert!(
            text(&keyword).contains("Unknown function 'nosuch.fn'"),
            "EXPLAIN {q}: {}",
            text(&keyword)
        );
        let builder = session.query_with(q).explain().await;
        let err = builder.expect_err(&format!("explain() of {q} must be refused"));
        assert!(
            text(&err).contains("Unknown function 'nosuch.fn'"),
            "explain() of {q}: {}",
            text(&err)
        );
    }
    for q in [
        "RETURN known(1) AS v, abs(-1) AS w",
        "MATCH (n:Nothing) CREATE (:Made {v: known(1)})",
    ] {
        session
            .query_with(q)
            .explain()
            .await
            .map_err(|e| anyhow::anyhow!("explain() of {q}: {}", text(&e)))?;
        let tx = session.tx().await?;
        tx.query(&format!("EXPLAIN {q}"))
            .await
            .map_err(|e| anyhow::anyhow!("EXPLAIN {q}: {}", text(&e)))?;
        tx.rollback();
    }
    Ok(())
}
