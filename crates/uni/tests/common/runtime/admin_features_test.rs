// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

use std::time::Duration;

use anyhow::Result;
use uni_common::config::FileSandboxConfig;
use uni_common::{LimitOverride, UniConfig};
use uni_db::Uni;

#[tokio::test]
async fn test_admin_features() -> Result<()> {
    let db = Uni::in_memory().build().await?;

    // SHOW DATABASE
    let result = db.session().query("SHOW DATABASE").await?;
    assert_eq!(result.len(), 1);
    assert_eq!(result.rows()[0].get::<String>("name")?, "uni");

    // SHOW CONFIG
    let result = db.session().query("SHOW CONFIG").await?;
    let names: Vec<String> = result
        .rows()
        .iter()
        .map(|row| row.get("name"))
        .collect::<uni_db::Result<_>>()?;
    assert!(names.is_sorted(), "{names:?}");
    assert!(names.iter().any(|name| name == "wal_enabled"), "{names:?}");

    // Insert Data and Checkpoint for Statistics
    let tx = db.session().tx().await?;
    tx.execute("CREATE LABEL User (name STRING)").await?;
    tx.execute("CREATE (:User {name: 'Alice'})").await?;
    tx.commit().await?;
    db.flush().await?;

    // SHOW STATISTICS
    let result = db.session().query("SHOW STATISTICS").await?;
    assert!(!result.is_empty());
    let user_stat = result
        .rows()
        .iter()
        .find(|r| {
            if let Ok(name) = r.get::<String>("name") {
                name == "User"
            } else {
                false
            }
        })
        .expect("User statistics not found");
    assert_eq!(user_stat.get::<i64>("count")?, 1);

    // VACUUM
    let tx = db.session().tx().await?;
    tx.execute("VACUUM").await?;
    tx.commit().await?;
    // Implicitly verifies no error

    Ok(())
}

/// The value `SHOW CONFIG` gives for `option`.
async fn shown(db: &Uni, option: &str) -> Result<Option<String>> {
    let found = db.session().query("SHOW CONFIG").await?;
    for row in found.rows() {
        if row.get::<String>("name")? == option {
            return Ok(row.get("value")?);
        }
    }
    anyhow::bail!("{option} is not listed")
}

/// `SHOW CONFIG` answers the options the database was opened with, each time
/// it is opened, and no path of the host.
#[tokio::test]
async fn show_config_answers_the_options_in_effect() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().to_str().expect("utf8");
    for (timeout, seconds) in [("45s", 45), ("90s", 90)] {
        let mut config = UniConfig {
            query_timeout: Duration::from_secs(seconds),
            max_forks: None,
            ..Default::default()
        };
        config.compaction.check_interval = Duration::from_millis(1500);
        config.file_sandbox = FileSandboxConfig {
            enabled: true,
            allowed_paths: vec!["/srv/private".into()],
        };
        config.plugin_runtime_limits.python.fuel_per_call = LimitOverride::Lift;
        let db = Uni::open(path).config(config).build().await?;
        for (option, value) in [
            ("query_timeout", Some(timeout)),
            ("max_forks", None),
            ("compaction.check_interval", Some("1.5s")),
            ("file_sandbox.allowed_paths", Some("1 path")),
            ("plugin_runtime_limits.python.fuel_per_call", Some("lift")),
            ("plugin_runtime_limits.wasm.fuel_per_call", Some("inherit")),
        ] {
            assert_eq!(shown(&db, option).await?.as_deref(), value, "{option}");
        }
        let all = format!("{:?}", db.session().query("SHOW CONFIG").await?);
        assert!(!all.contains("private"), "{all}");
        db.shutdown().await?;
    }
    Ok(())
}

/// `(type, name, count, live)` of every row of `SHOW STATISTICS`.
async fn statistics(db: &Uni) -> Result<Vec<(String, String, i64, i64)>> {
    let found = db.session().query("SHOW STATISTICS").await?;
    let rows = found.rows().iter();
    rows.map(|row| {
        Ok((
            row.get("type")?,
            row.get("name")?,
            row.get("count")?,
            row.get("live")?,
        ))
    })
    .collect()
}

/// `SHOW STATISTICS` names what is declared and what only data has, before
/// anything is flushed too, and tells the rows written from those that live.
#[tokio::test]
async fn show_statistics_answers_before_and_after_a_flush() -> Result<()> {
    let row =
        |kind: &str, name: &str, count, live| (kind.to_string(), name.to_string(), count, live);
    let dir = tempfile::tempdir()?;
    let path = dir.path().to_str().expect("utf8");
    let config = || {
        let mut config = UniConfig {
            auto_flush_interval: None,
            ..Default::default()
        };
        config.compaction.enabled = false;
        config
    };
    let db = Uni::open(path).config(config()).build().await?;
    let session = db.session();
    for cypher in [
        "CREATE LABEL Doc (x INT)",
        "CREATE LABEL Unused (x INT)",
        "CREATE LABEL Gone (x INT)",
        "DROP LABEL Gone",
        "CREATE EDGE TYPE NEXT FROM Doc TO Doc",
        "CREATE (:Doc {x: 1})-[:NEXT]->(:Doc:Free {x: 2})",
    ] {
        session.run(cypher).await?;
    }
    assert_eq!(
        statistics(&db).await?,
        [
            row("Label", "Doc", 0, 2),
            row("Label", "Free", 0, 1),
            row("Label", "Unused", 0, 0),
            row("Edge", "NEXT", 0, 1),
        ]
    );

    db.flush().await?;
    session.run("MATCH (d:Doc {x: 1}) SET d.x = 3").await?;
    db.flush().await?;
    session.run("MATCH (d:Free) DETACH DELETE d").await?;
    let doc = row("Label", "Doc", 3, 1);
    assert!(statistics(&db).await?.contains(&doc));
    drop(session);
    db.shutdown().await?;

    let db = Uni::open(path).config(config()).build().await?;
    let reopened = statistics(&db).await?;
    let doc = reopened.iter().find(|(_, name, ..)| name == "Doc");
    assert_eq!(doc.map(|(.., live)| *live), Some(1), "{reopened:?}");
    let next = reopened.iter().find(|(_, name, ..)| name == "NEXT");
    assert_eq!(next.map(|(.., live)| *live), Some(0), "{reopened:?}");
    db.shutdown().await?;
    Ok(())
}
