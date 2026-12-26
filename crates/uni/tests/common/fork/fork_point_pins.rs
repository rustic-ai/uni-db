// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A fork keeps the files it reads of primary, whatever cleans up there.
//!
//! Version cleanup knows a fork's branch only by the path it was made under, as
//! text. Each branch off main therefore has a pin: a tag on the version it
//! starts from. Here a store is moved to give it another path, which is what a
//! mount point, a container or a renamed directory do too, and cleaned up there.

// Rust guideline compliant

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result};
use uni_common::core::fork::ForkId;
use uni_common::core::schema::DataType;
use uni_db::{Session, Uni, UniConfig, UniError};
use uni_store::backend::lance_branch;
use uni_store::fork::pin_name;

/// Nothing runs by itself, and cleanup takes every version it may.
pub(super) fn config() -> UniConfig {
    let mut config = UniConfig {
        async_flush_enabled: false,
        auto_flush_interval: None,
        disable_fork_sweeper: true,
        disable_fork_index_builder: true,
        ..Default::default()
    };
    config.compaction.enabled = false;
    config.compaction.version_retention = Duration::ZERO;
    config
}

pub(super) async fn open(uri: &str) -> Result<Uni> {
    Ok(Uni::open(uri).config(config()).build().await?)
}

pub(super) async fn write(session: &Session, statement: &str) -> Result<()> {
    let tx = session.tx().await?;
    tx.execute(statement).await?;
    tx.commit().await?;
    Ok(())
}

/// Three flushes of a hundred people each.
pub(super) async fn seed(db: &Uni) -> Result<()> {
    db.schema()
        .label("Person")
        .property("i", DataType::Int64)
        .apply()
        .await?;
    for batch in 0..3 {
        let (from, to) = (batch * 100, batch * 100 + 99);
        write(
            &db.session(),
            &format!("UNWIND range({from}, {to}) AS i CREATE (:Person {{i: i}})"),
        )
        .await?;
        db.flush().await?;
    }
    Ok(())
}

/// The fork `f` and its fork `n`, each with a row of its own.
pub(super) async fn fork_twice(db: &Uni) -> Result<()> {
    let f = db.session().fork("f").await?;
    write(&f, "CREATE (:Person {i: 1000})").await?;
    f.flush().await?;
    let n = f.fork("n").await?;
    write(&n, "CREATE (:Person {i: 2000})").await?;
    n.flush().await?;
    Ok(())
}

/// How many people there are, and the sum of their `i`, which has to be read
/// from their files.
pub(super) async fn people(session: &Session) -> Result<(i64, i64)> {
    let rows = session
        .query("MATCH (p:Person) RETURN count(p.i) AS c, sum(p.i) AS s")
        .await?;
    Ok((rows.rows()[0].get("c")?, rows.rows()[0].get("s")?))
}

/// What [`seed`] wrote.
pub(super) const SEEDED: (i64, i64) = (300, 44_850);

/// Checks that `f` and `n` read what they did when they were made.
pub(super) async fn check_forks(db: &Uni) -> Result<()> {
    let f = db.session().fork("f").await?;
    assert_eq!(people(&f).await.context("read f")?, (301, 45_850));
    let n = f.fork("n").await?;
    assert_eq!(people(&n).await.context("read n")?, (302, 47_850));
    Ok(())
}

/// Rewrites the people of primary and cleans up behind that, so that no version
/// primary needs has the files a fork reads. Returns the bytes that went.
pub(super) async fn clean_up(db: &Uni) -> Result<u64> {
    write(
        &db.session(),
        "MATCH (p:Person) WHERE p.i % 100 < 50 DELETE p",
    )
    .await?;
    db.flush().await?;
    let mut reclaimed = 0;
    for _ in 0..2 {
        reclaimed += db.compaction().compact("Person").await?.bytes_reclaimed;
    }
    Ok(reclaimed)
}

/// Every table of the store in `root`.
fn tables(root: &Path) -> Result<Vec<PathBuf>> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(root.join("storage"))? {
        let path = entry?.path();
        if path.extension().is_some_and(|e| e == "lance") {
            found.push(path);
        }
    }
    Ok(found)
}

/// The files of one kind of ref (`tags` or `branches`) of `table`, by the name
/// of the ref.
fn ref_files(table: &Path, kind: &str) -> Result<Vec<(String, PathBuf)>> {
    let dir = table.join("_refs").join(kind);
    if !dir.exists() {
        return Ok(Vec::new());
    }
    let mut found = Vec::new();
    for entry in std::fs::read_dir(dir)? {
        let path = entry?.path();
        let file = path.file_name().unwrap().to_string_lossy().into_owned();
        if let Some(name) = file.strip_suffix(".json") {
            found.push((name.to_string(), path));
        }
    }
    Ok(found)
}

fn json(path: &Path) -> Result<serde_json::Value> {
    Ok(serde_json::from_slice(&std::fs::read(path)?)?)
}

/// The pins there are, and those there should be: one for each branch off main,
/// at the version it starts from. Both as table, name and version.
type Pins = BTreeSet<(PathBuf, String, u64)>;

pub(super) fn pins(root: &Path) -> Result<(Pins, Pins)> {
    let (mut found, mut wanted) = (Pins::new(), Pins::new());
    for table in tables(root)? {
        for (name, file) in ref_files(&table, "tags")? {
            let tag = json(&file)?;
            if name.starts_with("fork_") && tag["branch"].is_null() {
                let version = tag["version"].as_u64().unwrap();
                found.insert((table.clone(), name, version));
            }
        }
        for (name, file) in ref_files(&table, "branches")? {
            let branch = json(&file)?;
            if branch["parentBranch"].is_null() {
                let version = branch["parentVersion"].as_u64().unwrap();
                wanted.insert((table.clone(), pin_name(&name).into_owned(), version));
            }
        }
    }
    Ok((found, wanted))
}

/// Checks that no branch and no tag of a fork is left in `root`.
pub(super) fn check_no_refs(root: &Path) -> Result<()> {
    for table in tables(root)? {
        for kind in ["tags", "branches"] {
            let left = ref_files(&table, kind)?;
            assert!(left.is_empty(), "{kind} left: {left:?}");
        }
    }
    Ok(())
}

fn registry(root: &Path) -> PathBuf {
    root.join("catalog").join("fork_registry.json")
}

fn edit_registry(root: &Path, edit: impl FnOnce(&mut serde_json::Value)) -> Result<()> {
    let path = registry(root);
    let mut file = json(&path)?;
    edit(&mut file);
    std::fs::write(path, serde_json::to_vec(&file)?)?;
    Ok(())
}

pub(super) fn is_marked_pinned(root: &Path) -> Result<bool> {
    Ok(json(&registry(root))?["fork_points_pinned"] == true)
}

fn remove_pins(root: &Path) -> Result<()> {
    let mut removed = 0;
    for table in tables(root)? {
        for (name, file) in ref_files(&table, "tags")? {
            if name.starts_with("fork_") {
                std::fs::remove_file(file)?;
                removed += 1;
            }
        }
    }
    assert!(removed > 0, "there was no pin to remove");
    Ok(())
}

/// Makes the closed store in `root` as an earlier release would have left it:
/// forks without pins, and a registry that says nothing of them.
pub(super) fn as_an_earlier_release(root: &Path) -> Result<()> {
    remove_pins(root)?;
    edit_registry(root, |file| {
        file.as_object_mut().unwrap().remove("fork_points_pinned");
    })
}

/// Makes the closed store in `root` as a crash would have left it that fell
/// between making the branches of `fork` and recording them.
pub(super) fn forget_branches(root: &Path, fork: &str) -> Result<()> {
    edit_registry(root, |file| {
        let branches = file["forks"][fork]["datasets"].as_object_mut().unwrap();
        assert!(!branches.is_empty(), "the fork had no branch on record");
        branches.clear();
    })
}

/// A closed store with [`seed`] and [`fork_twice`], in `home` of a directory,
/// and a second place for it.
async fn store_and_elsewhere() -> Result<(tempfile::TempDir, PathBuf, PathBuf)> {
    let dir = tempfile::tempdir()?;
    let (home, elsewhere) = (dir.path().join("home"), dir.path().join("elsewhere"));
    let db = open(home.to_str().unwrap()).await?;
    seed(&db).await?;
    fork_twice(&db).await?;
    db.shutdown().await?;
    Ok((dir, home, elsewhere))
}

/// Reads the forks of the store in `home`, and drops them.
async fn check_and_drop_forks(home: &Path) -> Result<()> {
    let db = open(home.to_str().unwrap()).await?;
    check_forks(&db).await?;
    db.drop_fork_cascade("f").await?;
    db.shutdown().await?;
    check_no_refs(home)
}

#[tokio::test]
async fn every_branch_off_main_has_a_pin_that_no_user_sees() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = open(dir.path().to_str().unwrap()).await?;
    seed(&db).await?;
    fork_twice(&db).await?;
    // Tables a fork is the first to write to are branched later.
    let f = db.session().fork("f").await?;
    write(
        &f,
        "MATCH (a:Person {i: 1}), (b:Person {i: 2}) CREATE (a)-[:KNOWS]->(b)",
    )
    .await?;
    f.flush().await?;
    drop(f);

    let (found, wanted) = pins(dir.path())?;
    assert!(wanted.len() > 2, "{wanted:?}");
    assert_eq!(found, wanted);

    assert_eq!(db.list_fork_tags("f").await?, Vec::<String>::new());
    // A pin does not stand in the way of a drop, and a tag of the user does.
    db.tag_fork("f", "audit").await?;
    assert_eq!(db.list_fork_tags("f").await?, ["audit"]);
    let refused = db.drop_fork_cascade("f").await;
    assert!(
        matches!(&refused, Err(UniError::ForkTagged { tags, .. }) if tags == &["audit"]),
        "{refused:?}"
    );
    db.untag_fork("f", "audit").await?;
    assert_eq!(pins(dir.path())?.0, wanted, "untagging took a pin along");

    db.drop_fork("n").await?;
    assert_eq!(pins(dir.path())?.0, wanted, "`n` had no pin of its own");
    db.drop_fork("f").await?;
    check_no_refs(dir.path())?;
    db.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn forks_survive_a_cleanup_under_another_path() -> Result<()> {
    let (_dir, home, elsewhere) = store_and_elsewhere().await?;
    std::fs::rename(&home, &elsewhere)?;
    let db = open(elsewhere.to_str().unwrap()).await?;
    assert!(clean_up(&db).await? > 0, "nothing was cleaned up");
    assert_eq!(people(&db.session()).await?.0, 150);
    db.shutdown().await?;
    std::fs::rename(&elsewhere, &home)?;
    check_and_drop_forks(&home).await
}

/// The first writable open pins the forks of earlier releases, before anything
/// can clean up.
#[tokio::test]
async fn forks_of_an_earlier_release_are_pinned_at_open() -> Result<()> {
    let (_dir, home, elsewhere) = store_and_elsewhere().await?;
    let (before, _) = pins(&home)?;
    as_an_earlier_release(&home)?;

    // A read-only handle writes nothing.
    let reader = Uni::open_existing(home.to_str().unwrap())
        .read_only()
        .config(config())
        .build()
        .await?;
    reader.shutdown().await?;
    assert_eq!(pins(&home)?.0, Pins::new());
    assert!(!is_marked_pinned(&home)?);

    std::fs::rename(&home, &elsewhere)?;
    let db = open(elsewhere.to_str().unwrap()).await?;
    let (found, wanted) = pins(&elsewhere)?;
    assert_eq!(found, wanted);
    assert_eq!(found.len(), before.len());
    assert!(is_marked_pinned(&elsewhere)?);
    assert!(clean_up(&db).await? > 0, "nothing was cleaned up");
    db.shutdown().await?;
    std::fs::rename(&elsewhere, &home)?;
    check_and_drop_forks(&home).await
}

/// Where a pin is missing after all, nothing is cleaned up under another path.
/// Compaction itself goes on.
#[tokio::test]
async fn cleanup_waits_while_a_fork_has_no_pin() -> Result<()> {
    let (_dir, home, elsewhere) = store_and_elsewhere().await?;
    remove_pins(&home)?;
    assert!(is_marked_pinned(&home)?, "the open would make the pins");
    std::fs::rename(&home, &elsewhere)?;
    let db = open(elsewhere.to_str().unwrap()).await?;
    write(
        &db.session(),
        "UNWIND range(300, 309) AS i CREATE (:Person {i: i})",
    )
    .await?;
    db.flush().await?;
    let compacted = db.compaction().compact("Person").await?;
    assert!(compacted.fragments_removed > 0, "{compacted:?}");
    assert_eq!(compacted.bytes_reclaimed, 0);
    assert_eq!(clean_up(&db).await?, 0);
    db.shutdown().await?;
    std::fs::rename(&elsewhere, &home)?;
    check_and_drop_forks(&home).await?;

    // The space is only deferred: without the forks, it goes.
    std::fs::rename(&home, &elsewhere)?;
    let db = open(elsewhere.to_str().unwrap()).await?;
    assert!(clean_up(&db).await? > 0, "nothing was cleaned up");
    db.shutdown().await?;
    Ok(())
}

/// A fork whose start is gone cannot be pinned. That is no failure of the pass,
/// and cleanup leaves the rest of its files alone.
#[tokio::test]
async fn a_fork_point_that_is_gone_stops_cleanup_but_not_the_open() -> Result<()> {
    let (_dir, home, elsewhere) = store_and_elsewhere().await?;
    let db = open(home.to_str().unwrap()).await?;
    write(&db.session(), "CREATE (:Person {i: 300})").await?;
    db.flush().await?;
    db.shutdown().await?;
    let (_, wanted) = pins(&home)?;
    let (table, pin, version) = wanted
        .iter()
        .find(|(table, ..)| table.ends_with("vertices_Person.lance"))
        .cloned()
        .context("the fork has a branch of the label")?;
    as_an_earlier_release(&home)?;
    let manifest = format!("{:020}.manifest", u64::MAX - version);
    std::fs::remove_file(table.join("_versions").join(manifest))?;

    std::fs::rename(&home, &elsewhere)?;
    let db = open(elsewhere.to_str().unwrap()).await?;
    assert!(is_marked_pinned(&elsewhere)?);
    let (found, wanted) = pins(&elsewhere)?;
    let missing: Vec<_> = wanted.difference(&found).map(|(_, name, _)| name).collect();
    assert_eq!(missing, [&pin]);
    assert_eq!(clean_up(&db).await?, 0);
    db.shutdown().await?;
    std::fs::rename(&elsewhere, &home)?;
    check_and_drop_forks(&home).await
}

/// What the registry does not name: a pin without a branch goes, a branch stays
/// and is pinned, since the registry may be what is wrong.
#[tokio::test]
async fn the_pass_removes_stray_pins_and_keeps_unknown_branches() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let db = open(root.to_str().unwrap()).await?;
    seed(&db).await?;
    drop(db.session().fork("known").await?);
    drop(db.session().fork("forgotten").await?);
    let forks = db.list_forks().await;
    let forgotten = forks.iter().find(|f| f.name == "forgotten").unwrap().id;
    db.shutdown().await?;
    let (all, _) = pins(root)?;

    let table = root.join("storage").join("vertices_Person.lance");
    let uri = table.to_str().unwrap();
    // What a release that knows no pins leaves of a fork it drops.
    let stray = format!("fork_{}_vertices_Person", ForkId::new());
    let version = lance_branch::current_version(uri).await?;
    lance_branch::create_branch(uri, &stray, version).await?;
    std::fs::remove_file(table.join("_refs/branches").join(format!("{stray}.json")))?;
    std::fs::remove_dir_all(table.join("tree").join(&stray))?;
    // Of the forgotten fork, one branch has a pin at the wrong version, as when
    // such a release made the branch anew.
    edit_registry(root, |file| {
        let file = file.as_object_mut().unwrap();
        file.remove("fork_points_pinned");
        file["forks"].as_object_mut().unwrap().remove("forgotten");
    })?;
    let moved = format!("fork_{forgotten}_vertices_Person");
    let path = table.join("_refs/tags").join(format!("{moved}.json"));
    let mut tag = json(&path)?;
    tag["version"] = 1.into();
    std::fs::write(&path, serde_json::to_vec(&tag)?)?;
    let (found, _) = pins(root)?;
    assert!(found.iter().any(|(_, name, _)| *name == stray), "{found:?}");
    assert_ne!(found, all);

    let db = open(root.to_str().unwrap()).await?;
    let (found, wanted) = pins(root)?;
    assert_eq!(found, all);
    assert_eq!(wanted, all);
    assert!(is_marked_pinned(root)?);
    db.shutdown().await?;
    Ok(())
}

/// A fork branches a table when it first writes to it, and records that after.
/// Who drops the fork finds a branch that a crash left without a record.
#[tokio::test]
async fn a_drop_deletes_branches_that_were_never_recorded() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = open(dir.path().to_str().unwrap()).await?;
    seed(&db).await?;
    drop(db.session().fork("f").await?);
    db.shutdown().await?;
    forget_branches(dir.path(), "f")?;
    let db = open(dir.path().to_str().unwrap()).await?;
    assert!(!pins(dir.path())?.0.is_empty());
    db.drop_fork("f").await?;
    check_no_refs(dir.path())?;
    db.shutdown().await?;
    Ok(())
}

/// A name that no file can have is cut in the pin as in the branch.
#[tokio::test]
async fn a_fork_of_a_label_with_a_long_name_is_pinned() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = open(dir.path().to_str().unwrap()).await?;
    let label = "L".repeat(230);
    db.schema()
        .label(&label)
        .property("i", DataType::Int64)
        .apply()
        .await?;
    write(&db.session(), &format!("CREATE (:{label} {{i: 1}})")).await?;
    db.flush().await?;
    drop(db.session().fork("f").await?);
    let (found, wanted) = pins(dir.path())?;
    assert!(!wanted.is_empty());
    assert_eq!(found, wanted);
    db.drop_fork("f").await?;
    check_no_refs(dir.path())?;
    db.shutdown().await?;
    Ok(())
}
