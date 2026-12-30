// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! `ABDUCE` tells when an option cut its answer.
//!
//! It tries at most `max_abduce_candidates` changes and returns at most
//! `max_abduce_results` of them. A result shortened by either looked like a
//! complete one.

// Rust guideline compliant

use anyhow::{Result, bail};
use uni_db::Uni;
use uni_db::locy::{CommandResult, LocyConfig};

/// `side` nodes `A` and as many `B`, with no edge between them: each of the
/// `side * side` edges that could be added makes `linked` hold.
async fn apart(side: usize) -> Result<Uni> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("A")
        .label("B")
        .edge_type("E", &["A"], &["B"])
        .apply()
        .await?;
    let create = format!("UNWIND range(1, {side}) AS i CREATE (:A), (:B)");
    db.session().run(create).await?;
    Ok(db)
}

/// The number of changes `ABDUCE` returns, and its notices about a cut.
async fn abduce(db: &Uni, candidates: usize, results: usize) -> Result<(usize, Vec<String>)> {
    let config = LocyConfig {
        max_abduce_candidates: candidates,
        max_abduce_results: results,
        ..Default::default()
    };
    let result = db
        .session()
        .locy_with(
            "CREATE RULE linked AS MATCH (a:A)-[:E]->(b:B) YIELD KEY a, KEY b \n\
             ABDUCE linked",
        )
        .with_config(config)
        .run()
        .await?;
    let notices = result.notices().into_iter();
    let notices = notices.filter(|n| n.contains("max_abduce_")).collect();
    match result.command_results.as_slice() {
        [CommandResult::Abduce(answer)] => Ok((answer.modifications.len(), notices)),
        other => bail!("expected one ABDUCE result, got {other:?}"),
    }
}

/// With bounds that nothing meets, every change is there and nothing is said.
#[tokio::test]
async fn abduce_within_its_bounds_is_complete() -> Result<()> {
    assert_eq!(abduce(&apart(6).await?, 100, 100).await?, (36, vec![]));
    // The bounds themselves cut nothing.
    assert_eq!(abduce(&apart(6).await?, 36, 36).await?, (36, vec![]));
    assert_eq!(abduce(&apart(3).await?, 20, 10).await?, (9, vec![]));
    Ok(())
}

#[tokio::test]
async fn abduce_names_the_bound_that_cut_it() -> Result<()> {
    let db = apart(6).await?;
    let mut wrong = Vec::new();
    for (candidates, results, named) in [
        // The defaults, where both cut.
        (20, 10, &["max_abduce_candidates", "max_abduce_results"][..]),
        (20, 100, &["max_abduce_candidates"]),
        (100, 10, &["max_abduce_results"]),
    ] {
        let (count, notices) = abduce(&db, candidates, results).await?;
        assert_eq!(count, candidates.min(results));
        for option in named {
            if !notices.iter().any(|n| n.contains(option)) {
                wrong.push(format!(
                    "{count} of 36 changes, {option} is not named: {notices:?}"
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// The cut is told where the command is part of another, too.
#[tokio::test]
async fn abduce_in_an_assume_body_names_its_bound() -> Result<()> {
    let config = LocyConfig {
        max_abduce_candidates: 5,
        ..Default::default()
    };
    let db = apart(3).await?;
    let result = db
        .session()
        .locy_with(
            "CREATE RULE linked AS MATCH (a:A)-[:E]->(b:B) YIELD KEY a, KEY b \n\
             ASSUME { CREATE (:A) } THEN { ABDUCE linked }",
        )
        .with_config(config)
        .run()
        .await?;
    let notices = result.notices();
    let told = notices.iter().any(|n| n.contains("max_abduce_candidates"));
    assert!(told, "{notices:?}");
    Ok(())
}
