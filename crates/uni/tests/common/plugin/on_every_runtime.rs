// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Plugins that run statements work on both kinds of tokio runtime.
//!
//! The body of a declared procedure ran under `block_in_place`, which panics on
//! a single-threaded runtime, and `uni.periodic.submit` and `iterate` were
//! refused there.

// Rust guideline compliant

use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use uni_db::{Session, Uni, UniError};
use uni_plugin::traits::connector::Principal;
use uni_plugin::{Capability, CapabilitySet};

/// Runs `test` on a single-threaded runtime and on a multi-threaded one.
fn on_each_runtime(test: impl AsyncFn() -> Result<()>) {
    let mut runtimes = [
        (
            "current_thread",
            tokio::runtime::Builder::new_current_thread(),
        ),
        ("multi_thread", tokio::runtime::Builder::new_multi_thread()),
    ];
    for (name, builder) in &mut runtimes {
        let runtime = builder
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("a runtime");
        // A call that waits for its own thread fails instead of hanging.
        let ran = runtime.block_on(async { tokio::time::timeout(LIMIT, test()).await });
        match ran {
            Ok(Ok(())) => {}
            Ok(Err(e)) => panic!("{name}: {e:#}"),
            Err(_) => panic!("{name}: not done after {LIMIT:?}"),
        }
    }
}

const LIMIT: Duration = Duration::from_secs(60);

/// A session that may declare procedures that write.
fn author(db: &Uni) -> Session {
    db.session().with_principal(Arc::new(Principal {
        id: "author".to_owned(),
        groups: vec![],
        capabilities: CapabilitySet::from_iter_of([Capability::ProcedureWrites]),
    }))
}

async fn count(db: &Uni, label: &str) -> Result<i64> {
    let query = format!("MATCH (n:{label}) RETURN count(n) AS n");
    Ok(db.session().query(&query).await?.rows()[0].get::<i64>("n")?)
}

#[test]
fn a_declared_procedure_runs_its_body() {
    on_each_runtime(async || {
        let db = Uni::in_memory().build().await?;
        let session = author(&db);
        let tx = session.tx().await?;
        for declaration in [
            "CALL uni.plugin.declareProcedure('d.make', 'CREATE (:Made {i: $i})', 'WRITE', \
             '[]', '[]', '[\"i\"]')",
            "CALL uni.plugin.declareProcedure('d.seen', \
             'MATCH (m:Made) RETURN count(m) AS n', 'READ', '[]')",
            // A body that calls another declared procedure.
            "CALL uni.plugin.declareProcedure('d.outer', \
             'CALL d.seen() YIELD row_json RETURN row_json AS inner', 'READ', '[]')",
            "CALL uni.plugin.declareProcedure('d.fails', 'RETURN 1 / 0 AS x', 'READ', '[]')",
        ] {
            tx.execute(declaration).await?;
        }
        tx.commit().await?;

        // Rolled back with its transaction, and kept with it.
        let tx = session.tx().await?;
        tx.query("CALL d.make(0)").await?;
        tx.rollback();
        assert_eq!(count(&db, "Made").await?, 0);
        let tx = session.tx().await?;
        tx.query("CALL d.make(1)").await?;
        tx.query("UNWIND [2, 3] AS i CALL d.make(i) YIELD row_json RETURN row_json")
            .await?;
        tx.commit().await?;
        assert_eq!(count(&db, "Made").await?, 3);

        for query in [
            "CALL d.outer() YIELD row_json RETURN row_json",
            "UNWIND [1] AS x CALL d.outer() YIELD row_json RETURN row_json",
        ] {
            let result = session.query(query).await?;
            let text = result.rows()[0].get::<String>("row_json")?;
            assert!(
                text.contains("inner") && text.contains('3'),
                "{query}: {text}"
            );
        }
        let error = session
            .query("CALL d.fails() YIELD row_json RETURN row_json")
            .await
            .expect_err("the body fails")
            .to_string();
        assert!(error.contains("declared procedure `d.fails`"), "{error}");
        Ok(())
    });
}

#[test]
fn a_declared_trigger_runs_its_action() {
    on_each_runtime(async || {
        let db = Uni::in_memory().build().await?;
        let session = author(&db);
        session
            .run(
                "CALL uni.plugin.declareTrigger('d.log', 'CREATE ON :Person', \
                 'CREATE (:Logged {vid: $vid})')",
            )
            .await?;
        session.run("CREATE (:Person), (:Person)").await?;
        // The action runs after the commit.
        while count(&db, "Logged").await? < 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Ok(())
    });
}

#[test]
fn periodic_procedures_run_their_statements() {
    on_each_runtime(async || {
        let db = Uni::in_memory().build().await?;
        let session = db.session();
        session
            .run("CALL uni.periodic.submit('UNWIND range(1, 5) AS i CREATE (:Item {i: i})')")
            .await?;
        assert_eq!(count(&db, "Item").await?, 5);

        let result = session
            .run(
                "CALL uni.periodic.iterate('MATCH (n:Item) RETURN n.i AS i', \
                 'CREATE (:Copy {i: i})', '{\"batchSize\": 2}') YIELD batches, total \
                 RETURN batches, total",
            )
            .await?;
        let row = &result.rows()[0];
        assert_eq!(
            (row.get::<i64>("batches")?, row.get::<i64>("total")?),
            (3, 5)
        );
        assert_eq!(count(&db, "Copy").await?, 5);

        // The statement's own error reaches the caller.
        let refused = session
            .run("CALL uni.periodic.submit('CREATE (:Unfinished')")
            .await
            .expect_err("no statement");
        assert!(matches!(refused, UniError::Parse { .. }), "{refused:?}");
        Ok(())
    });
}

/// The database's own record of a declaration made on a fork is a statement on
/// the primary, which the fork's commit waits for.
#[test]
fn a_declaration_on_a_fork_is_recorded() {
    on_each_runtime(async || {
        let db = Uni::temporary().build().await?;
        let fork = author(&db).fork("f").await?;
        let tx = fork.tx().await?;
        tx.execute("CALL uni.plugin.declareProcedure('d.one', 'RETURN 1 AS v', 'READ', '[]')")
            .await?;
        tx.commit().await?;
        assert_eq!(count(&db, "_DeclaredPlugin").await?, 1);
        Ok(())
    });
}
