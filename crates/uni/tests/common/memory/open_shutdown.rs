//! A database that was shut down leaves nothing behind (#371).

// Rust guideline compliant

use std::sync::{Arc, Weak};

use uni_db::Uni;

use super::{exclusive, live};

/// Opens and shuts down a store; returns a handle that dies with its parts.
async fn cycle(path: Option<&str>) -> anyhow::Result<Weak<uni_plugin::PluginRegistry>> {
    let builder = match path {
        Some(path) => Uni::open(path),
        None => Uni::in_memory(),
    };
    let db = builder.build().await?;
    let registry = Arc::downgrade(db.plugin_registry());
    db.shutdown().await?;
    Ok(registry)
}

/// Live bytes a cycle leaves, over `CYCLES` cycles after a warm-up.
async fn bytes_per_cycle(path: Option<&str>) -> anyhow::Result<usize> {
    const WARM_UP: usize = 5;
    const CYCLES: usize = 20;
    for _ in 0..WARM_UP {
        cycle(path).await?;
    }
    let before = live();
    for _ in 0..CYCLES {
        cycle(path).await?;
    }
    let left = live().saturating_sub(before) / CYCLES;
    println!("{left} bytes left per open and shutdown");
    Ok(left)
}

/// A few log and metric strings may stay; a store's parts may not.
const LEFT_BEHIND: usize = 8 * 1024;

#[tokio::test(flavor = "multi_thread")]
async fn a_shut_down_store_is_freed() -> anyhow::Result<()> {
    let _alone = exclusive().await;
    let mut survivors = 0;
    for _ in 0..5 {
        survivors += usize::from(cycle(None).await?.upgrade().is_some());
    }
    assert_eq!(
        survivors, 0,
        "of 5 stores shut down still have their plugin registry"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn opening_and_shutting_down_in_memory_stores_retains_no_memory() -> anyhow::Result<()> {
    let _alone = exclusive().await;
    let left = bytes_per_cycle(None).await?;
    assert!(
        left <= LEFT_BEHIND,
        "{left} bytes stay allocated per open and shutdown"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn reopening_a_store_on_disk_retains_no_memory() -> anyhow::Result<()> {
    let _alone = exclusive().await;
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("db");
    let left = bytes_per_cycle(path.to_str()).await?;
    assert!(
        left <= LEFT_BEHIND,
        "{left} bytes stay allocated per open and shutdown"
    );
    Ok(())
}

/// A fork's own parts go with it, too.
#[tokio::test(flavor = "multi_thread")]
async fn creating_and_dropping_forks_retains_no_memory() -> anyhow::Result<()> {
    let _alone = exclusive().await;
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("A")
        .property("x", uni_db::DataType::Int64)
        .apply()
        .await?;
    let fork = async |n: usize| -> anyhow::Result<()> {
        let name = format!("f{n}");
        drop(db.session().fork(&name).await?);
        db.drop_fork(&name).await?;
        Ok(())
    };
    for n in 0..5 {
        fork(n).await?;
    }
    let before = live();
    for n in 5..25 {
        fork(n).await?;
    }
    let left = live().saturating_sub(before) / 20;
    println!("{left} bytes left per fork");
    assert!(
        left <= LEFT_BEHIND,
        "{left} bytes stay allocated per fork created and dropped"
    );
    Ok(())
}
