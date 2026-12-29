// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A label or an edge type that was dropped can be declared again, as a new one.
//!
//! The catalog keeps a record of what was dropped, and that record was taken for
//! a declaration: `CREATE EDGE TYPE T` after `DROP EDGE TYPE T` failed with
//! "already exists", and `IF NOT EXISTS` and the schema builder succeeded and
//! left the name dropped. Its constraints and properties went on to refuse
//! writes.

// Rust guideline compliant

use std::collections::BTreeMap;

use anyhow::{Context, Result};
use uni_common::core::schema::{PropertyMeta, SchemaElementState};
use uni_db::{DataType, Uni, UniConfig, UniError};

fn config() -> UniConfig {
    let mut config = UniConfig {
        auto_flush_threshold: usize::MAX,
        auto_flush_interval: None,
        disable_fork_index_builder: true,
        disable_fork_sweeper: true,
        ..Default::default()
    };
    config.compaction.enabled = false;
    config
}

/// Which of the two is dropped and declared again.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Kind {
    Label,
    EdgeType,
}

const KINDS: [Kind; 2] = [Kind::Label, Kind::EdgeType];

impl Kind {
    /// The Cypher keyword of its DDL.
    fn keyword(self) -> &'static str {
        match self {
            Self::Label => "LABEL",
            Self::EdgeType => "EDGE TYPE",
        }
    }

    /// `CREATE` of `T`, with `properties` as Cypher declares them.
    fn declaration(self, properties: &str) -> String {
        match self {
            Self::Label => format!("CREATE LABEL T ({properties})"),
            Self::EdgeType => format!("CREATE EDGE TYPE T ({properties}) FROM Stop TO Stop"),
        }
    }

    /// Creates one node or relationship with `properties`.
    fn row(self, properties: &str) -> String {
        match self {
            Self::Label => format!("CREATE (:T {{{properties}}})"),
            Self::EdgeType => format!("CREATE (:Stop)-[:T {{{properties}}}]->(:Stop)"),
        }
    }

    /// A pattern that binds each of them to `n`.
    fn pattern(self) -> &'static str {
        match self {
            Self::Label => "(n:T)",
            Self::EdgeType => "()-[n:T]->()",
        }
    }
}

/// Every way to declare the name again, with `x` a text and `y` a number.
const ROUTES: [&str; 6] = [
    "cypher",
    "cypher, if not exists",
    "procedure",
    "builder",
    "schema file",
    "schema file of a store without the name",
];

async fn declare_again(db: &Uni, kind: Kind, route: &str) -> Result<()> {
    match route {
        "cypher" => {
            let declaration = kind.declaration("x STRING, y INT");
            db.session().run(&declaration).await?;
        }
        "cypher, if not exists" => {
            let keyword = kind.keyword();
            let declaration = kind.declaration("x STRING, y INT").replace(
                &format!("CREATE {keyword}"),
                &format!("CREATE {keyword} IF NOT EXISTS"),
            );
            db.session().run(&declaration).await?;
        }
        "procedure" => {
            let config = "{properties: {x: {type: 'STRING', nullable: true}, \
                                        y: {type: 'INT', nullable: true}}}";
            let call = match kind {
                Kind::Label => format!("CALL uni.schema.createLabel('T', {config})"),
                Kind::EdgeType => {
                    format!("CALL uni.schema.createEdgeType('T', ['Stop'], ['Stop'], {config})")
                }
            };
            db.session().run(&call).await?;
        }
        "builder" => match kind {
            Kind::Label => {
                db.schema()
                    .label("T")
                    .property_nullable("x", DataType::String)
                    .property_nullable("y", DataType::Int64)
                    .apply()
                    .await?;
            }
            Kind::EdgeType => {
                db.schema()
                    .edge_type("T", &["Stop"], &["Stop"])
                    .property_nullable("x", DataType::String)
                    .property_nullable("y", DataType::Int64)
                    .apply()
                    .await?;
            }
        },
        _ => {
            let source = Uni::in_memory().config(config()).build().await?;
            source.session().run("CREATE LABEL Stop (k INT)").await?;
            source
                .session()
                .run(&kind.declaration("x STRING, y INT"))
                .await?;
            let mut file = source.schema().current().as_ref().clone();
            if route == "schema file" {
                // As this store saves it, with the name declared again by hand.
                let declared = file.properties.remove("T").context("declared")?;
                file = db.schema().current().as_ref().clone();
                file.properties.insert("T".to_string(), declared);
                file.constraints.clear();
                file.indexes.clear();
                if let Some(label) = file.labels.get_mut("T") {
                    label.state = SchemaElementState::Active;
                }
                if let Some(edge_type) = file.edge_types.get_mut("T") {
                    edge_type.state = SchemaElementState::Active;
                }
            }
            let dir = tempfile::tempdir()?;
            let path = dir.path().join("schema.json");
            std::fs::write(&path, serde_json::to_string(&file)?)?;
            db.load_schema(&path).await?;
        }
    }
    Ok(())
}

/// The declared properties of `T`, with their types.
fn properties(db: &Uni) -> BTreeMap<String, DataType> {
    let schema = db.schema().current();
    let declared = schema.properties.get("T").into_iter().flatten();
    declared
        .map(|(name, meta): (&String, &PropertyMeta)| (name.clone(), meta.r#type.clone()))
        .collect()
}

/// The values of `n.x`, as text.
async fn values_of_x(db: &Uni, kind: Kind) -> Result<Vec<String>> {
    let query = format!("MATCH {} RETURN n.x AS x ORDER BY x", kind.pattern());
    let found = db.session().query(&query).await.context(query)?;
    let rows = found.rows().iter();
    Ok(rows.map(|row| row.get("x")).collect::<Result<_, _>>()?)
}

/// Declares `T` with rules, writes one of it, deletes that and drops `T`.
async fn dropped(db: &Uni, kind: Kind, flushed: bool) -> Result<()> {
    let session = db.session();
    session.run("CREATE LABEL Stop (k INT)").await?;
    session
        .run(&kind.declaration("x INT NOT NULL DEFAULT 7, u INT UNIQUE"))
        .await?;
    if kind == Kind::Label {
        session.run("CREATE INDEX of_x FOR (n:T) ON (n.x)").await?;
    }
    session.run(&kind.row("x: 1, u: 1")).await?;
    if flushed {
        db.flush().await?;
    }
    let deleted = match kind {
        Kind::Label => "MATCH (n:T) DETACH DELETE n",
        Kind::EdgeType => "MATCH ()-[n:T]->() DELETE n",
    };
    session.run(deleted).await?;
    if flushed {
        db.flush().await?;
    }
    session.run(&format!("DROP {} T", kind.keyword())).await?;
    Ok(())
}

/// On every route the name gets the new declaration and nothing of the old one,
/// and keeps it when the store is opened again.
#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_name_is_declared_as_a_new_one() -> Result<()> {
    for kind in KINDS {
        for flushed in [false, true] {
            for route in ROUTES {
                let case = format!("{kind:?}, flushed: {flushed}, {route}");
                let dir = tempfile::tempdir()?;
                let path = dir.path().to_str().context("utf8")?;
                let db = Uni::open(path).config(config()).build().await?;
                dropped(&db, kind, flushed).await.context(case.clone())?;
                declare_again(&db, kind, route)
                    .await
                    .with_context(|| case.clone())?;

                let new = BTreeMap::from([
                    ("x".to_string(), DataType::String),
                    ("y".to_string(), DataType::Int64),
                ]);
                assert_eq!(properties(&db), new, "{case}");
                let schema = db.schema().current();
                assert!(schema.constraints.is_empty(), "{case}");
                assert!(schema.indexes.is_empty(), "{case}");
                let exists = match kind {
                    Kind::Label => db.label_exists("T").await?,
                    Kind::EdgeType => db.edge_type_exists("T").await?,
                };
                assert!(exists, "{case}");

                // `x` is a text now, may be missing and has no default; `u` is
                // not unique any more.
                let session = db.session();
                for row in ["x: 'a', y: 1, u: 1", "x: 'b', u: 1"] {
                    session.run(&kind.row(row)).await.context(case.clone())?;
                }
                assert_eq!(values_of_x(&db, kind).await?, ["a", "b"], "{case}");
                db.flush().await.context(case.clone())?;
                assert_eq!(values_of_x(&db, kind).await?, ["a", "b"], "{case}");
                drop(session);
                db.shutdown().await?;

                let db = Uni::open(path).config(config()).build().await?;
                assert_eq!(properties(&db), new, "{case}, reopened");
                assert_eq!(values_of_x(&db, kind).await?, ["a", "b"], "{case}");
                db.shutdown().await?;
            }
        }
    }
    Ok(())
}

/// Declared twice, it is there: an error, or nothing to do with `IF NOT EXISTS`.
#[tokio::test(flavor = "multi_thread")]
async fn a_name_declared_again_exists() -> Result<()> {
    for kind in KINDS {
        let db = Uni::in_memory().config(config()).build().await?;
        dropped(&db, kind, true).await?;
        declare_again(&db, kind, "cypher, if not exists").await?;
        db.session().run(&kind.row("x: 'a', y: 1")).await?;
        declare_again(&db, kind, "cypher, if not exists").await?;
        assert_eq!(values_of_x(&db, kind).await?, ["a"]);
        let error = declare_again(&db, kind, "cypher")
            .await
            .expect_err("it exists")
            .to_string();
        assert!(error.contains("already exists"), "{error}");
        db.shutdown().await?;
    }
    Ok(())
}

/// A dropped name has no declaration to alter.
#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_name_is_not_altered() -> Result<()> {
    for kind in KINDS {
        let db = Uni::in_memory().config(config()).build().await?;
        dropped(&db, kind, false).await?;
        let alter = format!("ALTER {} T ADD PROPERTY z INT", kind.keyword());
        let refused = db.session().run(&alter).await;
        assert!(
            matches!(
                refused,
                Err(UniError::LabelNotFound { .. } | UniError::EdgeTypeNotFound { .. })
            ),
            "{refused:?}"
        );
        db.shutdown().await?;
    }
    Ok(())
}

/// What was written under the name since the drop stays: with a property that
/// keeps its type, and in the way of a declaration that would lose its value.
#[tokio::test(flavor = "multi_thread")]
async fn rows_written_since_the_drop_keep_their_values() -> Result<()> {
    for kind in KINDS {
        for flushed in [false, true] {
            let db = Uni::in_memory().config(config()).build().await?;
            dropped(&db, kind, true).await?;
            db.session().run(&kind.row("x: 5, w: 'free'")).await?;
            if flushed {
                db.flush().await?;
            }
            for lossy in ["x STRING", "y INT"] {
                let refused = db.session().run(&kind.declaration(lossy)).await;
                let Err(UniError::PropertyChangeBlocked {
                    property, blockers, ..
                }) = refused
                else {
                    panic!("{kind:?}, {lossy} is not refused: {refused:?}");
                };
                assert_eq!(property, "x");
                assert!(
                    blockers[0].contains("since 'T' was dropped"),
                    "{blockers:?}"
                );
            }
            db.session()
                .run(&kind.declaration("x INT NOT NULL, w STRING"))
                .await?;
            let query = format!("MATCH {} RETURN n.x AS x, n.w AS w", kind.pattern());
            let found = db.session().query(&query).await?;
            assert_eq!(found.len(), 1, "{kind:?}");
            assert_eq!(found.rows()[0].get::<i64>("x")?, 5);
            assert_eq!(found.rows()[0].get::<String>("w")?, "free");
            // Without the default of the dropped one.
            let missing = db.session().run(&kind.row("w: 'more'")).await;
            assert!(
                matches!(missing, Err(UniError::Constraint { .. })),
                "{missing:?}"
            );
            db.shutdown().await?;
        }
    }
    Ok(())
}

/// A fork keeps the columns it was made with: a declaration that goes on with
/// them is taken, one that would change them is refused and names the fork.
#[tokio::test(flavor = "multi_thread")]
async fn a_fork_is_in_the_way_of_other_columns_only() -> Result<()> {
    for kind in KINDS {
        let db = Uni::in_memory().config(config()).build().await?;
        dropped(&db, kind, true).await?;
        let fork = db.session().fork("f").await?;

        let refused = db.session().run(&kind.declaration("x STRING")).await;
        let Err(UniError::PropertyChangeBlocked { blockers, .. }) = refused else {
            panic!("{kind:?} is not refused: {refused:?}");
        };
        assert!(
            blockers.iter().any(|b| b.contains("fork 'f'")),
            "{blockers:?}"
        );

        // The fork cannot declare it either: its tables have the columns.
        let on_fork = match kind {
            Kind::Label => fork.fork_schema().label("T").apply().await,
            Kind::EdgeType => {
                let builder = fork.fork_schema();
                builder.edge_type("T", &["Stop"], &["Stop"]).apply().await
            }
        };
        let error = on_fork.expect_err("refused on the fork").to_string();
        assert!(error.contains("dropped on the primary"), "{error}");

        let same = "x INT NOT NULL, u INT, y STRING";
        db.session().run(&kind.declaration(same)).await?;
        db.session().run(&kind.row("x: 3, y: 'new'")).await?;
        let query = format!("MATCH {} RETURN n.x AS x, n.y AS y", kind.pattern());
        assert_eq!(db.session().query(&query).await?.len(), 1);
        assert_eq!(fork.query(&query).await?.len(), 0);
        drop(fork);
        db.drop_fork("f").await?;
        db.shutdown().await?;
    }
    Ok(())
}

/// A fork declares a name that was dropped without properties, also when it is
/// opened again, and is not held to the constraints of the dropped one.
#[tokio::test(flavor = "multi_thread")]
async fn a_fork_declares_a_dropped_name_without_properties() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().to_str().context("utf8")?;
    let db = Uni::open(path).config(config()).build().await?;
    for ddl in [
        "CALL uni.schema.createLabel('T', {})",
        "CREATE CONSTRAINT has_k ON (n:T) ASSERT EXISTS(n.k)",
        "DROP LABEL T",
    ] {
        db.session().run(ddl).await?;
    }
    let fork = db.session().fork("f").await?;
    fork.fork_schema().label("T").apply().await?;
    let tx = fork.tx().await?;
    tx.execute("CREATE (:T {q: 1})").await?;
    tx.commit().await?;
    drop(fork);
    db.shutdown().await?;

    let db = Uni::open(path).config(config()).build().await?;
    assert!(!db.label_exists("T").await?, "primary stays as it was");
    let fork = db.session().fork("f").await?;
    let tx = fork.tx().await?;
    tx.execute("CREATE (:T {q: 2})").await?;
    tx.commit().await?;
    assert_eq!(fork.query("MATCH (n:T) RETURN n").await?.len(), 2);
    drop(fork);
    db.shutdown().await?;
    Ok(())
}

/// A snapshot from before the drop shows the nodes it had, with the types they
/// had, next to a declaration with other ones.
#[tokio::test(flavor = "multi_thread")]
async fn a_snapshot_from_before_the_drop_reads_as_it_was() -> Result<()> {
    let db = Uni::in_memory().config(config()).build().await?;
    let session = db.session();
    session.run("CREATE LABEL T (x INT)").await?;
    session.run("CREATE (:T {x: 1})").await?;
    db.flush().await?;
    let snapshot = db.create_snapshot("before").await?;
    session.run("MATCH (n:T) DELETE n").await?;
    session.run("DROP LABEL T").await?;
    session.run("CREATE LABEL T (x STRING)").await?;
    session.run("CREATE (:T {x: 'new'})").await?;
    db.flush().await?;

    let mut pinned = db.session();
    pinned.pin_to_version(&snapshot).await?;
    let found = pinned.query("MATCH (n:T) RETURN n.x AS x").await?;
    assert_eq!(found.len(), 1);
    assert_eq!(found.rows()[0].get::<i64>("x")?, 1);
    assert_eq!(values_of_x(&db, Kind::Label).await?, ["new"]);
    drop(pinned);
    db.shutdown().await?;
    Ok(())
}

/// The name of a label and an edge type: the properties are those of the one
/// that stays, and dropping both frees them.
#[tokio::test(flavor = "multi_thread")]
async fn the_other_kind_of_the_name_keeps_the_properties() -> Result<()> {
    let db = Uni::in_memory().config(config()).build().await?;
    let session = db.session();
    session.run("CREATE LABEL Stop (k INT)").await?;
    session.run("CREATE LABEL T (x INT)").await?;
    session
        .run("CREATE EDGE TYPE T FROM Stop TO Stop")
        .await
        .context("the type")?;
    session.run("CREATE (:Stop)-[:T {x: 1}]->(:Stop)").await?;
    session.run("DROP LABEL T").await?;
    session.run("CALL uni.schema.createLabel('T', {})").await?;
    assert_eq!(
        properties(&db),
        BTreeMap::from([("x".to_string(), DataType::Int64)])
    );
    let query = "MATCH ()-[n:T]->() RETURN n.x AS x";
    let found = session.query(query).await?;
    assert_eq!(found.rows()[0].get::<i64>("x")?, 1);

    session.run("MATCH ()-[n:T]->() DELETE n").await?;
    session.run("DROP LABEL T").await?;
    session.run("DROP EDGE TYPE T").await?;
    session.run("CREATE LABEL T (x STRING)").await?;
    assert_eq!(
        properties(&db),
        BTreeMap::from([("x".to_string(), DataType::String)])
    );
    db.shutdown().await?;
    Ok(())
}
