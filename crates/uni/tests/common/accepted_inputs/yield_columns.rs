// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! `CALL p() YIELD x` refuses an output `p` does not declare.
//!
//! An unknown YIELD name was checked only when the procedure ran. In openCypher a YIELD
//! names fields of the procedure's declared output, so an unknown one is a
//! compile-time error, like an undefined variable.

use anyhow::Result;
use uni_db::Uni;

use super::text;

/// The refusal is made at compile time. An unknown name used to fail only
/// when the procedure ran (its output projection found no such column), so a
/// call that never ran (no input rows) accepted it.
#[tokio::test]
async fn unknown_yield_column_is_refused() -> Result<()> {
    // No indexes and no constraints: both procedures return no rows.
    let db = Uni::in_memory().build().await?;
    let session = db.session();
    // An in-query CALL with no input rows never ran the procedure, so the
    // name was never checked: accepted, and the query returned no rows.
    let err = session
        .query("UNWIND [] AS i CALL uni.schema.constraints() YIELD nme RETURN nme")
        .await
        .expect_err("an in-query YIELD of an unknown output must be refused");
    assert!(text(&err).contains("nme"), "{}", text(&err));

    // A standalone call failed only once the procedure ran, at its output
    // projection; it is refused while planning, listing the outputs.
    let err = session
        .query("CALL uni.schema.indexes() YIELD nope RETURN nope")
        .await
        .expect_err("YIELD of an output the procedure does not declare must be refused");
    let msg = text(&err);
    assert!(msg.contains("nope"), "{msg}");
    assert!(
        msg.contains("outputs are"),
        "the message lists the declared outputs: {msg}"
    );

    let err = session
        .query("CALL uni.schema.indexes() YIELD nope AS x RETURN x")
        .await
        .expect_err("an aliased unknown output must be refused");
    assert!(text(&err).contains("nope"), "{}", text(&err));
    Ok(())
}

/// A declared procedure yields `row_json`; any other name returned a column
/// of NULLs, one per row the body produced. (A declared procedure runs its
/// body with `block_in_place`, which needs the multi-threaded runtime.)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unknown_yield_of_a_declared_procedure_is_refused() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let tx = db.session().tx().await?;
    tx.execute("UNWIND range(1, 3) AS i CREATE (:P {i: i})")
        .await?;
    tx.execute(
        "CALL uni.plugin.declareProcedure('t.sc', 'MATCH (n:P) RETURN n.i AS i', \
         'READ', '[]', '[]')",
    )
    .await?;
    tx.commit().await?;
    let session = db.session();
    let err = session
        .query("CALL t.sc() YIELD i RETURN i")
        .await
        .expect_err("`i` is not an output of the declared procedure");
    let msg = text(&err);
    assert!(msg.contains("row_json"), "names the declared output: {msg}");
    let res = session
        .query("CALL t.sc() YIELD row_json RETURN row_json")
        .await?;
    assert_eq!(res.len(), 3);
    Ok(())
}

#[tokio::test]
async fn declared_yield_columns_still_work() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let tx = db.session().tx().await?;
    tx.execute("CREATE LABEL Person (name STRING)").await?;
    tx.commit().await?;
    let res = db
        .session()
        .query("CALL uni.schema.labels() YIELD label AS l RETURN l")
        .await?;
    assert_eq!(res.len(), 1);
    Ok(())
}
