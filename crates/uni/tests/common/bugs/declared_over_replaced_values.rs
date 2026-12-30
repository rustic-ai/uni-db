// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Only the newest value of a row that exists stands in the way of a
//! declaration.
//!
//! A table keeps the rows that a delete or an update replaced until compaction
//! merges them. An undeclared `z: 1` of a deleted node still refused
//! `ALTER LABEL T ADD PROPERTY z STRING`, and nothing a user could do took it
//! away. The value stays where it is now, for who reads an earlier version.
//!
//! The same declaration is read here from the sides it left out: a snapshot
//! taken before it, a fork made before it, and a transaction open meanwhile.

// Rust guideline compliant

use anyhow::{Context, Result, ensure};
use uni_db::{DataType, Session, Transaction, Uni, UniConfig, UniError, Value};

fn config() -> UniConfig {
    let mut config = UniConfig {
        auto_flush_threshold: usize::MAX,
        auto_flush_interval: None,
        disable_fork_index_builder: true,
        disable_fork_sweeper: true,
        ..Default::default()
    };
    // The replaced rows have to be there still.
    config.compaction.enabled = false;
    config
}

async fn open(path: &str) -> Result<Uni> {
    Ok(Uni::open(path).config(config()).build().await?)
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Kind {
    Label,
    EdgeType,
}

const KINDS: [Kind; 2] = [Kind::Label, Kind::EdgeType];

impl Kind {
    fn pattern(self) -> &'static str {
        match self {
            Self::Label => "(n:T)",
            Self::EdgeType => "(:Stop)-[n:T]->(:Stop)",
        }
    }

    fn row(self, properties: &str) -> String {
        match self {
            Self::Label => format!("CREATE (:T {{{properties}}})"),
            Self::EdgeType => format!("CREATE (:Stop)-[:T {{{properties}}}]->(:Stop)"),
        }
    }

    fn alter(self, declaration: &str) -> String {
        let keyword = match self {
            Self::Label => "LABEL",
            Self::EdgeType => "EDGE TYPE",
        };
        format!("ALTER {keyword} T ADD PROPERTY {declaration}")
    }
}

/// `T` with the declared property `x`, and one row with an undeclared `z: 1`.
async fn seeded(db: &Uni, kind: Kind) -> Result<()> {
    let session = db.session();
    session.run("CREATE LABEL Stop (k INT)").await?;
    let declaration = match kind {
        Kind::Label => "CREATE LABEL T (x INT)",
        Kind::EdgeType => "CREATE EDGE TYPE T (x INT) FROM Stop TO Stop",
    };
    session.run(declaration).await?;
    session.run(&kind.row("x: 1, z: 1")).await?;
    db.flush().await?;
    Ok(())
}

/// Every `z`, by `x`: as a property and out of all of them, which must agree.
async fn values_of_z(session: &Session, kind: Kind) -> Result<Vec<Value>> {
    let query = format!(
        "MATCH {} RETURN n.z AS z, properties(n) AS all ORDER BY n.x",
        kind.pattern()
    );
    let found = session.query(&query).await?;
    let mut values = Vec::new();
    for row in found.rows() {
        let z = row.value("z").cloned().unwrap_or(Value::Null);
        let Some(Value::Map(all)) = row.value("all") else {
            anyhow::bail!("properties(n) is no map: {row:?}");
        };
        let among_all = all.get("z").cloned().unwrap_or(Value::Null);
        ensure!(
            z == among_all,
            "n.z is {z:?}, properties(n).z {among_all:?}"
        );
        values.push(z);
    }
    Ok(values)
}

fn text(value: &str) -> Value {
    Value::String(value.to_string())
}

async fn count(session: &Session, kind: Kind, condition: &str) -> Result<i64> {
    let query = format!(
        "MATCH {} WHERE {condition} RETURN count(*) AS c",
        kind.pattern()
    );
    Ok(session.query(&query).await?.rows()[0].get::<i64>("c")?)
}

/// What takes the number away, and what `z` is afterwards.
fn replacements(kind: Kind) -> Vec<(String, Vec<Value>)> {
    let pattern = kind.pattern();
    vec![
        (format!("MATCH {pattern} DELETE n"), vec![]),
        (format!("MATCH {pattern} SET n.z = 'a'"), vec![text("a")]),
        (format!("MATCH {pattern} REMOVE n.z"), vec![Value::Null]),
    ]
}

/// Deleted, overwritten or removed, flushed or not: the number is not in the
/// way of a text, by `ALTER` or by the schema builder, and does not come back.
#[tokio::test(flavor = "multi_thread")]
async fn a_value_that_was_replaced_is_not_in_the_way() -> Result<()> {
    for kind in KINDS {
        for (statement, left) in replacements(kind) {
            for flushed in [true, false] {
                for builder in [false, true] {
                    let case = format!("{statement}, flushed {flushed}, builder {builder}");
                    let dir = tempfile::tempdir()?;
                    let path = dir.path().to_str().context("utf8")?;
                    let db = open(path).await?;
                    seeded(&db, kind).await?;
                    db.session().run(&statement).await?;
                    if flushed {
                        db.flush().await?;
                    }
                    if !builder {
                        db.session()
                            .run(&kind.alter("z STRING"))
                            .await
                            .context(case.clone())?;
                    } else if kind == Kind::Label {
                        db.schema()
                            .label("T")
                            .property_nullable("z", DataType::String)
                            .apply()
                            .await
                            .context(case.clone())?;
                    } else {
                        db.schema()
                            .edge_type("T", &["Stop"], &["Stop"])
                            .property_nullable("z", DataType::String)
                            .apply()
                            .await
                            .context(case.clone())?;
                    }
                    assert_eq!(values_of_z(&db.session(), kind).await?, left, "{case}");

                    db.session().run(&kind.row("x: 2, z: 'new'")).await?;
                    let mut all = left.clone();
                    all.push(text("new"));
                    assert_eq!(values_of_z(&db.session(), kind).await?, all, "{case}");
                    db.shutdown().await?;

                    let db = open(path).await?;
                    assert_eq!(values_of_z(&db.session(), kind).await?, all, "{case}");
                    assert_eq!(count(&db.session(), kind, "n.z = 'new'").await?, 1);
                    db.shutdown().await?;
                }
            }
        }
    }
    Ok(())
}

/// The value that a row has now counts, whatever it had before, and the
/// refusal changes nothing.
#[tokio::test(flavor = "multi_thread")]
async fn the_value_a_row_has_now_is_in_the_way() -> Result<()> {
    for kind in KINDS {
        let db = Uni::in_memory().config(config()).build().await?;
        seeded(&db, kind).await?;
        let pattern = kind.pattern();
        for value in ["'a'", "2"] {
            db.session()
                .run(&format!("MATCH {pattern} SET n.z = {value}"))
                .await?;
            db.flush().await?;
        }
        let refused = db.session().run(&kind.alter("z STRING")).await;
        let Err(UniError::DeclaredTypeConflict { detail }) = refused else {
            panic!("{kind:?} is not refused: {refused:?}");
        };
        assert_eq!((detail.count, detail.example_value.as_str()), (1, "2"));
        assert_eq!(values_of_z(&db.session(), kind).await?, [Value::Int(2)]);
        // The two numbers fit, the text between them does not.
        db.session().run(&kind.alter("z INT")).await?;
        assert_eq!(values_of_z(&db.session(), kind).await?, [Value::Int(2)]);
        assert_eq!(count(&db.session(), kind, "n.z = 2").await?, 1);
        db.shutdown().await?;
    }
    Ok(())
}

/// A name that was dropped with deleted rows is declared again with another
/// type for what those rows had undeclared.
#[tokio::test(flavor = "multi_thread")]
async fn a_name_declared_again_is_not_held_to_deleted_rows() -> Result<()> {
    for kind in KINDS {
        let db = Uni::in_memory().config(config()).build().await?;
        seeded(&db, kind).await?;
        let session = db.session();
        let pattern = kind.pattern();
        session.run(&format!("MATCH {pattern} DELETE n")).await?;
        let (drop, create) = match kind {
            Kind::Label => ("DROP LABEL T", "CREATE LABEL T (x INT, z STRING)"),
            Kind::EdgeType => (
                "DROP EDGE TYPE T",
                "CREATE EDGE TYPE T (x INT, z STRING) FROM Stop TO Stop",
            ),
        };
        session.run(drop).await?;
        session.run(create).await?;
        session.run(&kind.row("x: 2, z: 'new'")).await?;
        db.flush().await?;
        assert_eq!(values_of_z(&session, kind).await?, [text("new")]);
        db.shutdown().await?;
    }
    Ok(())
}

/// A named snapshot reads the value that was replaced, with the type it had,
/// next to the declaration, and can be restored.
#[tokio::test(flavor = "multi_thread")]
async fn a_named_snapshot_keeps_the_value() -> Result<()> {
    for kind in KINDS {
        for (statement, left) in replacements(kind) {
            let db = Uni::in_memory().config(config()).build().await?;
            seeded(&db, kind).await?;
            let snapshot = db.create_snapshot("before").await?;
            db.session().run(&statement).await?;
            db.session().run(&kind.alter("z STRING")).await?;

            let mut pinned = db.session();
            pinned.pin_to_version(&snapshot).await?;
            assert_eq!(values_of_z(&pinned, kind).await?, [Value::Int(1)]);
            assert_eq!(count(&pinned, kind, "n.z = 1").await?, 1, "{statement}");
            assert_eq!(values_of_z(&db.session(), kind).await?, left, "{statement}");
            drop(pinned);

            db.restore_snapshot(&snapshot).await?;
            assert_eq!(values_of_z(&db.session(), kind).await?, [Value::Int(1)]);
            db.shutdown().await?;
        }
    }
    Ok(())
}

/// A snapshot shows what it had undeclared when the names are declared later,
/// also with a type that fits: the rows of the label were not found, and
/// reading the property failed.
#[tokio::test(flavor = "multi_thread")]
async fn a_named_snapshot_is_read_as_before_a_later_declaration() -> Result<()> {
    let db = Uni::in_memory().config(config()).build().await?;
    let session = db.session();
    session
        .run("CREATE (:Stop {k: 1})-[:T {x: 1, z: 1}]->(:Stop {k: 2})")
        .await?;
    db.flush().await?;
    let snapshot = db.create_snapshot("before").await?;
    session.run("CREATE LABEL Stop (k INT)").await?;
    session
        .run("CREATE EDGE TYPE T (x INT) FROM Stop TO Stop")
        .await?;
    session.run(&Kind::EdgeType.alter("z INT")).await?;

    let mut pinned = db.session();
    pinned.pin_to_version(&snapshot).await?;
    for session in [&pinned, &session] {
        let nodes = session.query("MATCH (n:Stop) RETURN n.k AS k").await?;
        assert_eq!(nodes.len(), 2);
        assert_eq!(values_of_z(session, Kind::EdgeType).await?, [Value::Int(1)]);
    }
    drop(pinned);
    db.shutdown().await?;
    Ok(())
}

/// A transaction that still reads the replaced value is in the way, and named
/// as the reason; it reads on, and once it ends the property is declared.
#[tokio::test(flavor = "multi_thread")]
async fn a_transaction_that_reads_the_value_is_in_the_way() -> Result<()> {
    for kind in KINDS {
        let db = Uni::in_memory().config(config()).build().await?;
        seeded(&db, kind).await?;
        let reader_session = db.session();
        let reader = reader_session.tx().await?;
        let query = format!("MATCH {} RETURN n.z AS z", kind.pattern());
        assert_eq!(reader.query(&query).await?.rows()[0].get::<i64>("z")?, 1);

        let pattern = kind.pattern();
        db.session()
            .run(&format!("MATCH {pattern} SET n.z = 'a'"))
            .await?;
        db.flush().await?;
        let refused = db.session().run(&kind.alter("z STRING")).await;
        let Err(UniError::PropertyChangeBlocked {
            property,
            change,
            blockers,
            ..
        }) = refused
        else {
            panic!("{kind:?} is not refused: {refused:?}");
        };
        assert_eq!((property.as_str(), change), ("z", "declare"));
        assert!(blockers[0].contains("still open"), "{blockers:?}");
        assert_eq!(reader.query(&query).await?.rows()[0].get::<i64>("z")?, 1);

        reader.rollback();
        db.session().run(&kind.alter("z STRING")).await?;
        assert_eq!(values_of_z(&db.session(), kind).await?, [text("a")]);
        db.shutdown().await?;
    }
    Ok(())
}

/// What a flush recorded is read from the live tables: once a value of it is
/// given up, a session is refused there rather than shown a null.
#[tokio::test(flavor = "multi_thread")]
async fn a_flush_manifest_with_the_value_is_refused_afterwards() -> Result<()> {
    let db = Uni::in_memory().config(config()).build().await?;
    seeded(&db, Kind::Label).await?;
    let manifests = db.list_snapshots().await?;
    let newest = manifests
        .iter()
        .max_by_key(|m| m.version_high_water_mark)
        .context("a manifest")?
        .snapshot_id
        .clone();
    db.session().run("MATCH (n:T) SET n.z = 'a'").await?;
    db.flush().await?;
    let mut before = db.session();
    before.pin_to_version(&newest).await?;
    assert_eq!(values_of_z(&before, Kind::Label).await?, [Value::Int(1)]);
    drop(before);

    db.session().run(&Kind::Label.alter("z STRING")).await?;
    let refused = db.session().pin_to_version(&newest).await;
    assert!(
        matches!(&refused, Err(UniError::InvalidArgument { message, .. })
            if message.contains("declaration of a property")),
        "{refused:?}"
    );
    db.shutdown().await?;
    Ok(())
}

/// A fork made before the declaration has its own values of the property once
/// it is opened again. Neither its deleted rows nor its replaced values count.
#[tokio::test(flavor = "multi_thread")]
async fn a_fork_opened_again_has_its_values() -> Result<()> {
    for kind in KINDS {
        let dir = tempfile::tempdir()?;
        let path = dir.path().to_str().context("utf8")?;
        let db = open(path).await?;
        seeded(&db, kind).await?;
        let pattern = kind.pattern();
        let fork = db.session().fork("f").await?;
        for statement in [
            kind.row("x: 2, z: 2, w: 'kept'"),
            kind.row("x: 3, z: 'gone'"),
            kind.row("x: 4, z: 'old'"),
        ] {
            fork.run(&statement).await?;
        }
        fork.flush().await?;
        for change in [
            format!("MATCH {pattern} WHERE n.x = 3 DELETE n"),
            format!("MATCH {pattern} WHERE n.x = 4 SET n.z = 4"),
        ] {
            fork.run(&change).await?;
        }
        fork.flush().await?;
        db.session().run(&kind.alter("z INT")).await?;
        let expected = [Value::Int(1), Value::Int(2), Value::Int(4)];
        assert_eq!(values_of_z(&fork, kind).await?, expected, "{kind:?}, open");
        drop(fork);
        db.shutdown().await?;

        for round in 0..2 {
            let db = open(path).await?;
            let fork = db.session().fork("f").await?;
            assert_eq!(
                values_of_z(&fork, kind).await?,
                expected,
                "{kind:?} {round}"
            );
            assert_eq!(count(&fork, kind, "n.z = 2").await?, 1);
            assert_eq!(count(&fork, kind, "n.w = 'kept'").await?, 1);
            assert_eq!(values_of_z(&db.session(), kind).await?, [Value::Int(1)]);
            drop(fork);
            db.shutdown().await?;
        }
    }
    Ok(())
}

/// A fork with a value that the type cannot hold goes on without the
/// declaration: it reads and writes the property as before.
#[tokio::test(flavor = "multi_thread")]
async fn a_fork_with_another_type_of_value_keeps_it() -> Result<()> {
    for kind in KINDS {
        for flushed in [true, false] {
            let dir = tempfile::tempdir()?;
            let path = dir.path().to_str().context("utf8")?;
            let db = open(path).await?;
            seeded(&db, kind).await?;
            let fork = db.session().fork("f").await?;
            fork.run(&kind.row("x: 2, z: 'own'")).await?;
            if flushed {
                fork.flush().await?;
            }
            db.session().run(&kind.alter("z INT")).await?;
            drop(fork);
            db.shutdown().await?;

            let db = open(path).await?;
            let fork = db.session().fork("f").await?;
            let case = format!("{kind:?}, flushed {flushed}");
            let mut expected = vec![Value::Int(1), text("own")];
            assert_eq!(values_of_z(&fork, kind).await?, expected, "{case}");
            assert_eq!(count(&fork, kind, "n.z = 1").await?, 1, "{case}");
            fork.run(&kind.row("x: 3, z: 'more'")).await?;
            fork.flush().await?;
            expected.push(text("more"));
            assert_eq!(values_of_z(&fork, kind).await?, expected, "{case}");
            drop(fork);
            db.shutdown().await?;
        }
    }
    Ok(())
}

/// The same where all of the name is declared after the fork was made: the fork
/// opens. It did not once the values were flushed, and lost them otherwise.
#[tokio::test(flavor = "multi_thread")]
async fn a_fork_with_another_type_of_value_opens_after_the_name_is_declared() -> Result<()> {
    for kind in KINDS {
        for flushed in [true, false] {
            let case = format!("{kind:?}, flushed {flushed}");
            let dir = tempfile::tempdir()?;
            let path = dir.path().to_str().context("utf8")?;
            let db = open(path).await?;
            db.session().run("CREATE LABEL Stop (k INT)").await?;
            db.session().run(&kind.row("x: 1, z: 1")).await?;
            db.flush().await?;
            let fork = db.session().fork("f").await?;
            fork.run(&kind.row("x: 2, z: 'own'")).await?;
            if flushed {
                fork.flush().await?;
            }
            let [(_, declaration), _] = declarations(kind);
            db.session().run(&declaration).await?;
            drop(fork);
            db.shutdown().await?;

            let mut expected = vec![Value::Int(1), text("own")];
            for x in 3..5 {
                let db = open(path).await?;
                let fork = db.session().fork("f").await.context(case.clone())?;
                assert_eq!(values_of_z(&fork, kind).await?, expected, "{case}, {x}");
                fork.run(&kind.row(&format!("x: {x}, z: 'more'"))).await?;
                fork.flush().await?;
                expected.push(text("more"));
                assert_eq!(values_of_z(&fork, kind).await?, expected, "{case}, {x}");
                assert_eq!(values_of_z(&db.session(), kind).await?, [Value::Int(1)]);
                drop(fork);
                db.shutdown().await?;
            }
        }
    }
    Ok(())
}

/// A read-only handle cannot move a fork's values to their typed column, and
/// reads them all the same: flushed or only in the log, moved by an earlier
/// open or not. It leaves them for a writable open to move.
#[tokio::test(flavor = "multi_thread")]
async fn a_fork_opened_read_only_has_its_values() -> Result<()> {
    for kind in KINDS {
        for flushed in [true, false] {
            for opened_before in [true, false] {
                let case = format!("{kind:?}, flushed {flushed}, before {opened_before}");
                let dir = tempfile::tempdir()?;
                let path = dir.path().to_str().context("utf8")?;
                let db = open(path).await?;
                seeded(&db, kind).await?;
                let fork = db.session().fork("f").await?;
                fork.run(&kind.row("x: 2, z: 2, w: 'kept'")).await?;
                if flushed {
                    fork.flush().await?;
                }
                db.session().run(&kind.alter("z INT")).await?;
                drop(fork);
                db.shutdown().await?;
                if opened_before {
                    let db = open(path).await?;
                    drop(db.session().fork("f").await?);
                    db.shutdown().await?;
                }

                for read_only in [true, true, false] {
                    let builder = Uni::open(path).config(config());
                    let db = if read_only {
                        builder.read_only().build().await?
                    } else {
                        builder.build().await?
                    };
                    let fork = db.session().fork("f").await?;
                    let case = format!("{case}, read-only {read_only}");
                    let expected = [Value::Int(1), Value::Int(2)];
                    assert_eq!(values_of_z(&fork, kind).await?, expected, "{case}");
                    for condition in ["n.z = 1", "n.z = 2", "n.w = 'kept'"] {
                        let found = count(&fork, kind, condition).await?;
                        assert_eq!(found, 1, "{case}: {condition}");
                    }
                    assert_eq!(values_of_z(&db.session(), kind).await?, [Value::Int(1)]);
                    drop(fork);
                    db.shutdown().await?;
                }
            }
        }
    }
    Ok(())
}

/// `(x, z)` of every `T` that `tx` sees, by the name and without it, which must
/// agree.
async fn pairs(tx: &Transaction, kind: Kind) -> Result<Vec<(i64, i64)>> {
    let unnamed = match kind {
        Kind::Label => "(n) WHERE 'T' IN labels(n)",
        Kind::EdgeType => "()-[n]->()",
    };
    let mut answers = Vec::new();
    for pattern in [kind.pattern(), unnamed] {
        let query = format!("MATCH {pattern} RETURN n.x AS x, n.z AS z ORDER BY x");
        let found = tx.query(&query).await?;
        let rows = found.rows().iter();
        let read: Result<Vec<(i64, i64)>> = rows.map(|r| Ok((r.get("x")?, r.get("z")?))).collect();
        answers.push(read?);
    }
    ensure!(
        answers[0] == answers[1],
        "by name {:?}, without it {:?}",
        answers[0],
        answers[1]
    );
    Ok(answers.swap_remove(0))
}

/// The declaration of all of `T`, or of `z` alone on a declared one.
fn declarations(kind: Kind) -> [(Option<&'static str>, String); 2] {
    let (whole, without_z) = match kind {
        Kind::Label => ("CREATE LABEL T (x INT, z INT)", "CREATE LABEL T (x INT)"),
        Kind::EdgeType => (
            "CREATE EDGE TYPE T (x INT, z INT) FROM Stop TO Stop",
            "CREATE EDGE TYPE T (x INT) FROM Stop TO Stop",
        ),
    };
    [
        (None, whole.to_string()),
        (Some(without_z), kind.alter("z INT")),
    ]
}

/// A transaction that is open while a name is declared goes on seeing what it
/// saw: rows that others changed or deleted since it began, and its own.
#[tokio::test(flavor = "multi_thread")]
async fn an_open_transaction_keeps_its_rows_through_a_declaration() -> Result<()> {
    for kind in KINDS {
        for (before, declaration) in declarations(kind) {
            for (seed_flushed, changes_flushed) in
                [(true, true), (true, false), (false, true), (false, false)]
            {
                let case = format!("{declaration}, {seed_flushed}, {changes_flushed}");
                let dir = tempfile::tempdir()?;
                let path = dir.path().to_str().context("utf8")?;
                let db = open(path).await?;
                db.session().run("CREATE LABEL Stop (k INT)").await?;
                if let Some(before) = before {
                    db.session().run(before).await?;
                }
                for x in 1..=4 {
                    db.session()
                        .run(&kind.row(&format!("x: {x}, z: {x}")))
                        .await?;
                }
                if seed_flushed {
                    db.flush().await?;
                }

                let session = db.session();
                let tx = session.tx().await?;
                tx.execute(&kind.row("x: 5, z: 5")).await?;
                let mut expected: Vec<(i64, i64)> = (1..=5).map(|x| (x, x)).collect();
                assert_eq!(pairs(&tx, kind).await?, expected, "{case}, before");

                let pattern = kind.pattern();
                for change in [
                    format!("MATCH {pattern} WHERE n.x = 2 SET n.z = 20"),
                    format!("MATCH {pattern} WHERE n.x = 3 DELETE n"),
                    format!("MATCH {pattern} WHERE n.x = 2 SET n.z = 21"),
                    kind.row("x: 9, z: 9"),
                ] {
                    db.session().run(&change).await?;
                    if changes_flushed {
                        db.flush().await?;
                    }
                }
                db.session().run(&declaration).await?;
                assert_eq!(pairs(&tx, kind).await?, expected, "{case}, declared");
                tx.execute(&kind.row("x: 6, z: 6")).await?;
                expected.push((6, 6));
                assert_eq!(pairs(&tx, kind).await?, expected, "{case}, own");
                db.flush().await?;
                assert_eq!(pairs(&tx, kind).await?, expected, "{case}, flushed");
                tx.rollback();
                drop(session);

                // What was kept for the transaction shows up nowhere else.
                let left = [1, 21, 4, 9].map(Value::Int);
                assert_eq!(values_of_z(&db.session(), kind).await?, left, "{case}");
                db.shutdown().await?;
                let db = open(path).await?;
                assert_eq!(values_of_z(&db.session(), kind).await?, left, "{case}");
                let session = db.session();
                let tx = session.tx().await?;
                let left = [(1, 1), (2, 21), (4, 4), (9, 9)];
                assert_eq!(pairs(&tx, kind).await?, left, "{case}, opened again");
                tx.rollback();
                db.shutdown().await?;
            }
        }
    }
    Ok(())
}

/// What such a transaction wrote before the declaration and after it is
/// committed as rows of the declared name, each found once.
#[tokio::test(flavor = "multi_thread")]
async fn an_open_transaction_commits_its_rows_after_a_declaration() -> Result<()> {
    for kind in KINDS {
        for (before, declaration) in declarations(kind) {
            for flushed in [true, false] {
                let case = format!("{declaration}, flushed {flushed}");
                let dir = tempfile::tempdir()?;
                let path = dir.path().to_str().context("utf8")?;
                let db = open(path).await?;
                db.session().run("CREATE LABEL Stop (k INT)").await?;
                if let Some(before) = before {
                    db.session().run(before).await?;
                }
                for x in 1..=2 {
                    db.session()
                        .run(&kind.row(&format!("x: {x}, z: {x}")))
                        .await?;
                }
                if flushed {
                    db.flush().await?;
                }

                let session = db.session();
                let tx = session.tx().await?;
                let pattern = kind.pattern();
                tx.execute(&kind.row("x: 3, z: 3")).await?;
                tx.execute(&format!("MATCH {pattern} WHERE n.x = 1 DELETE n"))
                    .await?;
                db.session().run(&declaration).await?;
                assert_eq!(pairs(&tx, kind).await?, [(2, 2), (3, 3)], "{case}");
                tx.execute(&kind.row("x: 4, z: 4")).await?;
                tx.execute(&format!("MATCH {pattern} WHERE n.x = 3 SET n.z = 30"))
                    .await?;
                let expected = [(2, 2), (3, 30), (4, 4)];
                assert_eq!(pairs(&tx, kind).await?, expected, "{case}, own");
                tx.commit().await.context(case.clone())?;

                let committed = session.tx().await?;
                assert_eq!(pairs(&committed, kind).await?, expected, "{case}, live");
                committed.rollback();
                db.flush().await?;
                let flushed = session.tx().await?;
                assert_eq!(pairs(&flushed, kind).await?, expected, "{case}, stored");
                flushed.rollback();
                drop(session);
                db.shutdown().await?;

                let db = open(path).await?;
                let session = db.session();
                let tx = session.tx().await?;
                assert_eq!(pairs(&tx, kind).await?, expected, "{case}, opened again");
                tx.rollback();
                drop(session);
                db.shutdown().await?;
            }
        }
    }
    Ok(())
}

/// A transaction that reads a value the declared type cannot hold is in the way
/// of declaring the whole name too, and the refusal changes nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_transaction_that_reads_the_value_is_in_the_way_of_the_name() -> Result<()> {
    for kind in KINDS {
        let db = Uni::in_memory().config(config()).build().await?;
        db.session().run("CREATE LABEL Stop (k INT)").await?;
        db.session().run(&kind.row("x: 1, z: 'a'")).await?;
        db.flush().await?;
        let session = db.session();
        let reader = session.tx().await?;
        let query = format!("MATCH {} RETURN n.z AS z", kind.pattern());
        let read = reader.query(&query).await?;
        assert_eq!(read.rows()[0].get::<String>("z")?, "a");

        db.session()
            .run(&format!("MATCH {} SET n.z = 1", kind.pattern()))
            .await?;
        db.flush().await?;
        let [(_, declaration), _] = declarations(kind);
        let refused = db.session().run(&declaration).await;
        assert!(
            matches!(&refused, Err(UniError::PropertyChangeBlocked { property, .. })
                if property == "z"),
            "{kind:?}: {refused:?}"
        );
        let read = reader.query(&query).await?;
        assert_eq!(read.rows()[0].get::<String>("z")?, "a", "{kind:?}");

        reader.rollback();
        db.session().run(&declaration).await?;
        assert_eq!(values_of_z(&db.session(), kind).await?, [Value::Int(1)]);
        db.shutdown().await?;
    }
    Ok(())
}
