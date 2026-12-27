// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Non-ASCII text in the paths that look for a date, a time or an operator.

// Rust guideline compliant

use anyhow::Result;
use uni_db::{Uni, Value};

/// Rows of `cypher` on a fresh session, as value vectors.
async fn rows(db: &Uni, cypher: &str) -> Result<Vec<Vec<Value>>> {
    let result = db.session().query(cypher).await?;
    Ok(result.rows().iter().map(|r| r.values().to_vec()).collect())
}

/// Text that has a colon or dashes where a time has them, and a
/// multi-byte character after, sorts as text.
#[tokio::test]
async fn non_ascii_strings_sort_as_text() -> Result<()> {
    let mut wrong = Vec::new();
    for values in [
        ["'12:3\u{e9}'", "'a'"],
        ["'12:\u{20ac}'", "'a'"],
        ["'2020-01-0\u{e9}'", "'a'"],
        ["'2020-01-\u{20ac}'", "'a'"],
    ] {
        let q = format!(
            "UNWIND [{}, {}] AS s RETURN s ORDER BY s",
            values[0], values[1]
        );
        let stored = "MATCH (n:S) RETURN n.v ORDER BY n.v".to_string();
        let want: Vec<Vec<Value>> = values
            .iter()
            .map(|v| vec![Value::String(v.trim_matches('\'').to_string())])
            .collect();
        for q in [q, stored] {
            let db = Uni::in_memory().build().await?;
            let tx = db.session().tx().await?;
            tx.execute(&format!(
                "UNWIND [{}, {}] AS s CREATE (:S {{v: s}})",
                values[0], values[1]
            ))
            .await?;
            tx.commit().await?;
            let q_run = q.clone();
            match tokio::spawn(async move { rows(&db, &q_run).await }).await {
                Ok(Ok(got)) if got == want => {}
                Ok(other) => wrong.push(format!("{q} {values:?} => {other:?}")),
                Err(e) => wrong.push(format!("{q} {values:?} => panic: {e}")),
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// Malformed temporal text with a multi-byte character is an error.
#[tokio::test]
async fn malformed_non_ascii_temporal_text_is_an_error() -> Result<()> {
    let mut wrong = Vec::new();
    for q in [
        "RETURN time('12:00+1\u{e9}')",
        "RETURN time('12:00+01:0\u{e9}')",
        "RETURN time('12:00+010\u{e9}')",
        "RETURN time('12:00[\u{e9}')",
        "RETURN time('12:00[')",
        "RETURN datetime('2020-01-01T00:00[\u{e9}')",
        "RETURN date('2020W1\u{e9}')",
        "RETURN localtime('120000.12345678\u{e9}')",
    ] {
        let ran = tokio::spawn(async move {
            let db = Uni::in_memory().build().await?;
            rows(&db, q).await
        })
        .await;
        match ran {
            Ok(Err(e)) if !e.to_string().to_lowercase().contains("panic") => {}
            Ok(other) => wrong.push(format!("{q} => {other:?}")),
            Err(join) => wrong.push(format!("{q} => panic: {join}")),
        }
    }
    assert!(wrong.is_empty(), "want a query error\n{}", wrong.join("\n"));
    Ok(())
}
