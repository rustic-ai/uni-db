// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Forks can be dropped in parallel.
//!
//! To delete a branch, Lance lists all branches of the table and then reads
//! each. One that another drop deleted in between was an error, so about a
//! quarter of parallel drops failed, and left their forks half dropped.

// Rust guideline compliant

use std::sync::Arc;

use anyhow::Result;

use super::fork_point_pins::{SEEDED, check_no_refs, open, people, seed};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn forks_are_dropped_in_parallel() -> Result<()> {
    const FORKS: usize = 24;
    let dir = tempfile::tempdir()?;
    let db = Arc::new(open(dir.path().to_str().unwrap()).await?);
    seed(&db).await?;
    for round in 0..2 {
        for i in 0..FORKS {
            drop(db.session().fork(&format!("f{i}")).await?);
        }
        let drops: Vec<_> = (0..FORKS)
            .map(|i| {
                let db = Arc::clone(&db);
                tokio::spawn(async move { db.drop_fork(&format!("f{i}")).await })
            })
            .collect();
        // Forks made meanwhile see refs come and go as well.
        let made: Vec<_> = (0..4)
            .map(|i| {
                let db = Arc::clone(&db);
                tokio::spawn(async move {
                    let fork = db.session().fork(&format!("new{i}")).await?;
                    let read = people(&fork).await?;
                    drop(fork);
                    db.drop_fork(&format!("new{i}")).await?;
                    anyhow::Ok(read)
                })
            })
            .collect();
        let mut failed = Vec::new();
        for dropped in drops {
            if let Err(e) = dropped.await? {
                failed.push(e.to_string());
            }
        }
        assert!(
            failed.is_empty(),
            "round {round}: {} of {FORKS} failed: {failed:#?}",
            failed.len()
        );
        for new in made {
            assert_eq!(new.await??, SEEDED);
        }
        assert!(db.list_forks().await.is_empty());
        check_no_refs(dir.path())?;
    }
    assert_eq!(people(&db.session()).await?, SEEDED);
    let db = Arc::into_inner(db).expect("every task has ended");
    db.shutdown().await?;
    Ok(())
}
