// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A nested value costs what it holds, and a value too deep is refused.

// Rust guideline compliant

use std::time::Duration;

use anyhow::Result;
use uni_db::{DataType, Uni, Value};

use crate::child_run::{ChildEnd, is_child, run_in_child};

fn nested(depth: usize) -> Value {
    (0..depth).fold(Value::List(vec![]), |v, _| Value::List(vec![v]))
}

fn nested_map(depth: usize) -> Value {
    (0..depth).fold(Value::Map(Default::default()), |v, _| {
        Value::Map([("k".to_owned(), v)].into())
    })
}

fn in_child(test: &str) {
    let name = format!("hostile_input::nested_values::{test}");
    match run_in_child(&name, Duration::from_secs(40), 16_000) {
        ChildEnd::Passed => {}
        other => panic!("{test}: {other:?}"),
    }
}

/// Declares `N.v` with the type that holds any value.
async fn holding_any_value(db: &Uni) -> Result<()> {
    db.schema()
        .label("N")
        .property_nullable("k", DataType::Int64)
        .property_nullable("v", DataType::CypherValue)
        .apply()
        .await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_nested_parameter_takes_time_linear_in_its_size() -> Result<()> {
    if !is_child() {
        in_child("a_nested_parameter_takes_time_linear_in_its_size");
        return Ok(());
    }
    let db = Uni::in_memory().build().await?;
    for (deep, size) in [
        (nested(150), "size($deep)"),
        (nested_map(150), "size(keys($deep))"),
    ] {
        let rows = db
            .session()
            .query_with(&format!("RETURN {size} AS n, $deep AS v"))
            .param("deep", deep.clone())
            .fetch_all()
            .await?;
        assert_eq!(rows.rows()[0].get::<i64>("n")?, 1);
        assert_eq!(rows.rows()[0].value("v"), Some(&deep));
    }
    // OC9 p. 172: a map has no size. The refusal is not as long as the map.
    let e = db
        .session()
        .query_with("RETURN size($deep) AS n")
        .param("deep", nested_map(150))
        .fetch_all()
        .await
        .expect_err("the size of a map")
        .to_string();
    assert!(e.contains("size() is not supported for Map values"), "{e}");
    assert!(e.len() < 200, "{e}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_nested_value_is_stored_and_read_back() -> Result<()> {
    if !is_child() {
        in_child("a_nested_value_is_stored_and_read_back");
        return Ok(());
    }
    let db = Uni::temporary().build().await?;
    holding_any_value(&db).await?;
    let deep = nested_map(100);
    let tx = db.session().tx().await?;
    tx.execute_with("CREATE (:N {k: 1, v: $deep})")
        .param("deep", deep.clone())
        .run()
        .await?;
    tx.commit().await?;
    for flushed in [false, true] {
        if flushed {
            db.flush().await?;
        }
        let rows = db.session().query("MATCH (n:N) RETURN n.v AS v").await?;
        assert_eq!(rows.rows()[0].value("v"), Some(&deep), "flushed={flushed}");
    }
    Ok(())
}

fn is_too_deep(e: &uni_db::UniError) -> bool {
    e.to_string().contains("ValueTooDeep")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_value_from_outside_past_the_depth_limit_is_refused() -> Result<()> {
    if !is_child() {
        in_child("a_value_from_outside_past_the_depth_limit_is_refused");
        return Ok(());
    }
    let db = Uni::in_memory().build().await?;
    let deep = nested(1_000);
    let session = db.session();
    let refused = |what: &str, e: Option<uni_db::UniError>| {
        let e = e.unwrap_or_else(|| panic!("{what}: accepted"));
        assert!(is_too_deep(&e), "{what}: {e}");
    };
    refused(
        "query",
        session
            .query_with("RETURN size($d) AS n")
            .param("d", deep.clone())
            .fetch_all()
            .await
            .err(),
    );
    refused(
        "locy",
        session
            .locy_with("QUERY p WHERE x = $d")
            .param("d", deep.clone())
            .run()
            .await
            .err(),
    );
    let tx = session.tx().await?;
    refused(
        "transaction",
        tx.execute_with("CREATE (:N {v: $d})")
            .param("d", deep.clone())
            .run()
            .await
            .err(),
    );
    drop(tx);

    // The write paths that run no statement.
    holding_any_value(&db).await?;
    let row = || std::collections::HashMap::from([("v".to_owned(), deep.clone())]);
    let tx = session.tx().await?;
    refused(
        "bulk_insert_vertices",
        tx.bulk_insert_vertices("N", vec![row()]).await.err(),
    );
    drop(tx);
    let tx = session.tx().await?;
    let mut load = tx.bulk_writer().build()?;
    let e = match load.insert_vertices("N", vec![row()]).await {
        Ok(_) => load.commit().await.err(),
        Err(e) => Some(e),
    };
    let e = format!("{:#}", e.expect("bulk writer: accepted"));
    assert!(e.contains("ValueTooDeep"), "bulk writer: {e}");
    Ok(())
}

/// Nesting built by a statement, one level a row, without any deep input.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nesting_built_by_a_statement_is_bounded_too() -> Result<()> {
    if !is_child() {
        in_child("nesting_built_by_a_statement_is_bounded_too");
        return Ok(());
    }
    let db = Uni::in_memory().build().await?;
    let e = db
        .session()
        .query("RETURN size(reduce(a = [], x IN range(1, 100000) | [a])) AS n")
        .await
        .expect_err("a value 100,000 levels deep");
    assert!(is_too_deep(&e), "{e}");

    holding_any_value(&db).await?;
    let tx = db.session().tx().await?;
    tx.execute("CREATE (:N {v: []})").await?;
    let mut failed = None;
    for _ in 0..400 {
        if let Err(e) = tx.execute("MATCH (n:N) SET n.v = [n.v]").await {
            failed = Some(e);
            break;
        }
    }
    let e = failed.expect("400 levels stored");
    assert!(is_too_deep(&e), "{e}");
    Ok(())
}

/// The text of a data type is parsed by recursion, and a nested type is stored
/// in a catalog whose own parser has a limit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_data_type_nested_too_deep_is_refused() -> Result<()> {
    if !is_child() {
        in_child("a_data_type_nested_too_deep_is_refused");
        return Ok(());
    }
    let dir = tempfile::tempdir()?;
    let path = dir.path().to_str().expect("UTF-8 path");
    let db = Uni::open(path).build().await?;
    let of = |n: usize| format!("{}INT64{}", "LIST<".repeat(n), ">".repeat(n));
    for (label, levels, accepted) in [("Ok", 32, true), ("Bad", 33, false), ("Bad", 60_000, false)]
    {
        let tx = db.session().tx().await?;
        let answer = tx
            .execute_with(&format!(
                "CALL uni.schema.createLabel('{label}', {{properties: {{v: {{type: $t}}}}}})"
            ))
            .param("t", Value::from(of(levels)))
            .run()
            .await;
        match answer {
            Ok(_) => assert!(accepted, "{levels} levels accepted"),
            Err(e) => assert!(
                !accepted && e.to_string().contains("a data type nests"),
                "{levels}: {e}"
            ),
        }
    }
    db.shutdown().await?;
    Uni::open(path).build().await?;
    Ok(())
}
