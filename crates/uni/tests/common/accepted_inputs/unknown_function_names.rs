// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A call to a function nothing registers is refused as an unknown function.
//!
//! The expression translator turned any name it did not know into a
//! placeholder UDF, to be resolved against the query's registered functions
//! later. Called with no arguments, the placeholder's variadic signature was
//! what refused the call, so `foo.bar()` failed with "does not support zero
//! arguments": an error about arity, for a function that does not exist.

// Rust guideline compliant

use anyhow::Result;
use uni_db::Uni;

use super::text;

#[tokio::test]
async fn an_unknown_function_is_named_as_unknown() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let session = db.session();
    for (cypher, name) in [
        ("RETURN foo.bar() AS v", "foo.bar"),
        ("RETURN foo.bar(1) AS v", "foo.bar"),
        ("RETURN nosuchfn() AS v", "nosuchfn"),
        ("RETURN nosuchfn(1, 2) AS v", "nosuchfn"),
        ("UNWIND [1, 2] AS x RETURN x, foo.bar(x) AS v", "foo.bar"),
        // An argument that is itself a custom expression (compiled by the
        // physical expression compiler, not the logical translator).
        (
            "WITH [1, 2] AS xs RETURN foo.bar(head([x IN xs | x])) AS v",
            "foo.bar",
        ),
    ] {
        let err = session
            .query(cypher)
            .await
            .expect_err("an unknown function must be refused");
        let message = text(&err);
        assert!(
            message.contains(&format!("Unknown function '{name}'")),
            "{cypher}: {message}"
        );
        assert!(
            !message.contains("does not support zero arguments"),
            "{cypher}: {message}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn an_unknown_function_is_named_as_written() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let session = db.session();
    for cypher in [
        "RETURN toUpperr('a') AS v",
        "MATCH (n:Nothing) RETURN toUpperr(n.name) AS v",
    ] {
        let err = session
            .query(cypher)
            .await
            .expect_err("a misspelt function must be refused, rows or none");
        let message = text(&err);
        assert!(
            message.contains("Unknown function 'toUpperr'"),
            "{cypher}: {message}"
        );
        assert!(
            message.contains("SyntaxError: UnknownFunction"),
            "{cypher}: {message}"
        );
    }
    Ok(())
}
