// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! `ALTER ... RENAME PROPERTY` and `DROP PROPERTY` change the rows too.
//!
//! They used to change the catalog only. A flushed label became unreadable by a
//! rename, for its column kept the old name; a dropped value stayed in the
//! main table, where a fork, a promote and a later declaration of the name
//! found it again; and rows not flushed yet kept the old name in both cases.

// Rust guideline compliant

use std::collections::HashMap;
use std::path::Path;
use std::time::Duration;

use anyhow::Result;
use uni_db::api::fork_diff::PromotePattern;
use uni_db::api::schema::{IndexType, ScalarType, VectorAlgo, VectorIndexCfg, VectorMetric};
use uni_db::{DataType, Session, Uni, UniConfig, UniError, Value};

type Props = HashMap<String, Value>;

const RENAME: &str = "RENAME PROPERTY a TO c";
const DROP: &str = "DROP PROPERTY a";

/// What the change under test leaves of `{k, a: 'x'}`.
fn changed(change: &str, k: i64) -> Props {
    match change {
        RENAME => props(&[("k", Value::Int(k)), ("c", text("x"))]),
        DROP => props(&[("k", Value::Int(k))]),
        other => panic!("{other}"),
    }
}

fn props(of: &[(&str, Value)]) -> Props {
    of.iter()
        .map(|(name, value)| ((*name).to_string(), value.clone()))
        .collect()
}

fn text(s: &str) -> Value {
    Value::String(s.to_string())
}

fn quiet() -> UniConfig {
    UniConfig {
        auto_flush_interval: None,
        auto_flush_threshold: 1_000_000,
        read_cut_refresh: Some(Duration::ZERO),
        disable_fork_sweeper: true,
        ..Default::default()
    }
}

async fn open(path: &Path) -> Result<Uni> {
    let uri = path.to_str().unwrap();
    Ok(Uni::open(uri).config(quiet()).build().await?)
}

async fn open_reader(path: &Path) -> Result<Uni> {
    let uri = path.to_str().unwrap();
    let builder = Uni::open(uri).config(quiet()).read_only();
    Ok(builder.build().await?)
}

/// Declares `Doc` and the relationship `REL`, both with `k`, `a` and `b`, and
/// the label `Tag`, with `t`.
async fn declare(db: &Uni) -> Result<()> {
    db.schema()
        .label("Doc")
        .property("k", DataType::Int64)
        .property_nullable("a", DataType::String)
        .property_nullable("b", DataType::String)
        .label("Tag")
        .property_nullable("t", DataType::Int64)
        .edge_type("REL", &["Doc"], &["Doc"])
        .property("k", DataType::Int64)
        .property_nullable("a", DataType::String)
        .property_nullable("b", DataType::String)
        .apply()
        .await?;
    Ok(())
}

/// The properties of whatever `x` is in `pattern`, by `k`, without the nulls.
async fn read(session: &Session, pattern: &str) -> Result<Vec<Props>> {
    let statement = format!("MATCH {pattern} RETURN properties(x) AS p ORDER BY x.k");
    let result = session.query(&statement).await?;
    let rows = result.rows().iter().map(|row| match row.value("p") {
        Some(Value::Map(props)) => Ok(props
            .iter()
            .filter(|(_, v)| !v.is_null())
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect()),
        other => anyhow::bail!("not a map: {other:?}"),
    });
    rows.collect()
}

const NODES: &str = "(x:Doc)";
const EDGES: &str = "(:Doc)-[x:REL]->(:Doc)";

/// Asserts what every way to a property gives: the whole row, each name by
/// itself, a filter, and the node reached by a traversal.
async fn assert_rows(session: &Session, change: &str, ks: &[i64], at: &str) -> Result<()> {
    let expected: Vec<Props> = ks.iter().map(|k| changed(change, *k)).collect();
    assert_eq!(read(session, NODES).await?, expected, "{at}");
    // Without a label it is read from the main table.
    assert_eq!(read(session, "(x) WHERE x.k > 0").await?, expected, "{at}");
    let kept = if change == RENAME { ks.len() as i64 } else { 0 };
    for (name, hits) in [("a", 0), ("c", kept)] {
        for pattern in [
            format!("(x:Doc) WHERE x.{name} = 'x'"),
            format!("(x:Doc) WHERE x.{name} IS NOT NULL"),
            format!("(x) WHERE x.{name} IS NOT NULL AND x.k > 0"),
        ] {
            let statement = format!("MATCH {pattern} RETURN count(x) AS c");
            let found = session.query(&statement).await?.rows()[0].get::<i64>("c")?;
            assert_eq!(found, hits, "{at}: {pattern}");
        }
    }
    Ok(())
}

/// Every place a row can be in when its property changes, and every way it is
/// read again afterwards.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_change_reaches_every_node_and_relationship() -> Result<()> {
    for change in [RENAME, DROP] {
        for flushed in [true, false] {
            let at = format!("{change}, flushed: {flushed}");
            let dir = tempfile::tempdir()?;
            let db = open(dir.path()).await?;
            declare(&db).await?;
            let session = db.session();
            session
                .run("CREATE (d:Doc {k: 1, a: 'x'})-[:REL {k: 1, a: 'x'}]->(d)")
                .await?;
            if flushed {
                db.flush().await?;
                // A second version of each, and one row that is not flushed.
                session
                    .run("MATCH (d:Doc)-[r:REL]->() SET d.b = 'y', r.b = 'y' REMOVE d.b, r.b")
                    .await?;
                db.flush().await?;
            }
            session
                .run("CREATE (d:Doc {k: 2, a: 'x'})-[:REL {k: 2, a: 'x'}]->(d)")
                .await?;

            session.run(&format!("ALTER LABEL Doc {change}")).await?;
            session
                .run(&format!("ALTER EDGE TYPE REL {change}"))
                .await?;

            let expected = vec![changed(change, 1), changed(change, 2)];
            assert_rows(&session, change, &[1, 2], &at).await?;
            assert_eq!(read(&session, EDGES).await?, expected, "{at}: edges");

            db.flush().await?;
            db.compaction().compact("Doc").await?;
            db.compaction().compact("REL").await?;
            assert_rows(&session, change, &[1, 2], &format!("{at}, compacted")).await?;
            assert_eq!(read(&session, EDGES).await?, expected, "{at}: compacted");

            // Written after the change, and in the WAL only at the next open.
            session.run("CREATE (:Doc {k: 3})").await?;
            drop(session);
            db.shutdown().await?;
            let db = open(dir.path()).await?;
            let session = db.session();
            session.run("MATCH (x:Doc {k: 3}) DELETE x").await?;
            assert_rows(&session, change, &[1, 2], &format!("{at}, reopened")).await?;
            assert_eq!(read(&session, EDGES).await?, expected, "{at}: reopened");
            db.shutdown().await?;
        }
    }
    Ok(())
}

/// The name of a dropped property can be declared again, with another type, and
/// has no value anywhere. The old one was promoted into the new column.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_name_declared_again_after_a_drop_has_no_values() -> Result<()> {
    for flushed in [true, false] {
        let dir = tempfile::tempdir()?;
        let db = open(dir.path()).await?;
        declare(&db).await?;
        let session = db.session();
        session.run("CREATE (:Doc {k: 1, a: 'x'})").await?;
        if flushed {
            db.flush().await?;
        }
        session.run("ALTER LABEL Doc DROP PROPERTY a").await?;
        session.run("ALTER LABEL Doc ADD PROPERTY a INT").await?;
        assert_eq!(read(&session, NODES).await?, [changed(DROP, 1)]);
        session.run("MATCH (d:Doc) SET d.a = 7").await?;
        db.flush().await?;
        let seven = props(&[("k", Value::Int(1)), ("a", Value::Int(7))]);
        assert_eq!(read(&session, NODES).await?, [seven]);
        db.shutdown().await?;
    }
    Ok(())
}

/// A node with a second label keeps a property of the first in the overflow of
/// the second's table.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_change_reaches_the_table_of_a_second_label() -> Result<()> {
    for change in [RENAME, DROP] {
        let dir = tempfile::tempdir()?;
        let db = open(dir.path()).await?;
        declare(&db).await?;
        let session = db.session();
        session.run("CREATE (:Doc:Tag {k: 1, a: 'x'})").await?;
        // Undeclared on `Tag`, and not the property of `Doc`.
        session.run("CREATE (:Tag {k: 2, a: 'other'})").await?;
        db.flush().await?;
        session.run(&format!("ALTER LABEL Doc {change}")).await?;
        let other = props(&[("k", Value::Int(2)), ("a", text("other"))]);
        let expected = [changed(change, 1), other];
        assert_eq!(read(&session, "(x:Tag)").await?, expected, "{change}");
        session.run("MATCH (x:Doc) REMOVE x:Doc").await?;
        db.flush().await?;
        assert_eq!(read(&session, "(x:Tag)").await?, expected, "{change}");
        db.shutdown().await?;
    }
    Ok(())
}

/// `NOT NULL` and `DEFAULT` belong to the property and follow its name.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_declaration_follows_a_rename() -> Result<()> {
    let db = Uni::in_memory().config(quiet()).build().await?;
    let session = db.session();
    session
        .run("CREATE LABEL Doc (k INT NOT NULL, a STRING DEFAULT 'x')")
        .await?;
    session.run("CREATE (:Doc {k: 1})").await?;
    session
        .run("ALTER LABEL Doc RENAME PROPERTY a TO c")
        .await?;
    session
        .run("ALTER LABEL Doc RENAME PROPERTY k TO n")
        .await?;
    session.run("CREATE (:Doc {n: 2})").await?;
    let row = |n| props(&[("n", Value::Int(n)), ("c", text("x"))]);
    let statement = "(x:Doc) WITH x ORDER BY x.n";
    let mut found = read(&session, statement).await?;
    found.sort_by_key(|p| format!("{:?}", p["n"]));
    assert_eq!(found, [row(1), row(2)]);
    let refused = session.run("CREATE (:Doc {c: 'y'})").await;
    let message = refused.expect_err("n is NOT NULL").to_string();
    assert!(message.contains('n'), "{message}");
    db.shutdown().await?;
    Ok(())
}

/// The transaction that changes a property goes on with what it wrote before,
/// under the new name; another ends with an error that says to begin again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_transaction_that_changes_a_property_goes_on() -> Result<()> {
    for change in [RENAME, DROP] {
        let dir = tempfile::tempdir()?;
        let db = open(dir.path()).await?;
        declare(&db).await?;
        let session = db.session();
        session.run("CREATE (:Doc {k: 1, a: 'was'})").await?;
        session
            .run("MATCH (d:Doc) CREATE (d)-[:REL {k: 1, a: 'was'}]->(d)")
            .await?;

        let tx = session.tx().await?;
        tx.execute("MATCH (d:Doc)-[r:REL]->() SET d.a = 'x', r.a = 'x'")
            .await?;
        tx.execute("CREATE (:Doc {k: 2, a: 'x'})").await?;
        let other = db.session().tx().await?;
        other.execute("CREATE (:Doc {k: 9})").await?;

        tx.execute(&format!("ALTER LABEL Doc {change}")).await?;
        tx.execute(&format!("ALTER EDGE TYPE REL {change}")).await?;
        let seen = tx
            .query("MATCH (x:Doc) RETURN x.a AS a, properties(x) AS p ORDER BY x.k")
            .await?;
        assert_eq!(seen.rows().len(), 2, "{change}");
        for row in seen.rows() {
            assert_eq!(row.value("a"), Some(&Value::Null), "{change}");
        }
        let read_late = other.query("MATCH (x:Doc) RETURN x.k AS k").await;
        assert!(
            matches!(read_late, Err(UniError::StoreRestored)),
            "{change}"
        );
        // For the reason the statement gave, which says to begin again.
        let committed = other.commit().await;
        assert!(
            matches!(committed, Err(UniError::StoreRestored)),
            "{change}"
        );
        tx.commit().await?;

        let at = format!("{change}, after the commit");
        assert_rows(&session, change, &[1, 2], &at).await?;
        assert_eq!(read(&session, EDGES).await?, [changed(change, 1)], "{at}");
        db.flush().await?;
        assert_rows(&session, change, &[1, 2], &at).await?;
        assert_eq!(read(&session, EDGES).await?, [changed(change, 1)], "{at}");
        db.shutdown().await?;
    }
    Ok(())
}

/// The names in the way of a change, or a panic.
fn blockers(refused: std::result::Result<uni_db::QueryResult, UniError>) -> Vec<String> {
    match refused {
        Err(UniError::PropertyChangeBlocked { blockers, .. }) => blockers,
        other => panic!("not refused: {other:?}"),
    }
}

/// A change is refused while something else is declared on the property, with a
/// typed error that names it, and nothing has changed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_is_declared_on_a_property_is_in_the_way() -> Result<()> {
    let cases = [
        (
            "CREATE INDEX by_a FOR (d:Doc) ON (d.a)",
            "DROP INDEX by_a",
            "index 'by_a'",
        ),
        (
            "CREATE FULLTEXT INDEX words FOR (d:Doc) ON EACH [d.a]",
            "DROP INDEX words",
            "index 'words'",
        ),
        (
            "CREATE CONSTRAINT one ON (d:Doc) ASSERT d.a IS UNIQUE",
            "DROP CONSTRAINT one",
            "constraint 'one'",
        ),
        (
            "CREATE CONSTRAINT given ON (d:Doc) ASSERT EXISTS(d.a)",
            "DROP CONSTRAINT given",
            "constraint 'given'",
        ),
    ];
    for (declare_it, drop_it, named) in cases {
        let db = Uni::in_memory().config(quiet()).build().await?;
        declare(&db).await?;
        let session = db.session();
        session.run("CREATE (:Doc {k: 1, a: 'x'})").await?;
        session.run(declare_it).await?;
        for change in [RENAME, DROP] {
            let refused = session.run(&format!("ALTER LABEL Doc {change}")).await;
            assert_eq!(blockers(refused), [named], "{change}");
        }
        let row = props(&[("k", Value::Int(1)), ("a", text("x"))]);
        assert_eq!(read(&session, NODES).await?, [row]);
        session.run(drop_it).await?;
        session.run(&format!("ALTER LABEL Doc {RENAME}")).await?;
        assert_eq!(
            read(&session, NODES).await?,
            [changed(RENAME, 1)],
            "{named}"
        );
        db.shutdown().await?;
    }
    Ok(())
}

/// Rows that have the new name already, flushed or not, committed or not, and
/// nodes whose other label declares the property, are in the way.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rows_can_be_in_the_way() -> Result<()> {
    let db = Uni::in_memory().config(quiet()).build().await?;
    declare(&db).await?;
    let session = db.session();
    session
        .run("CREATE (:Doc {k: 1, a: 'x', c: 'mine'})")
        .await?;
    let rename = "ALTER LABEL Doc RENAME PROPERTY a TO c";
    let found = blockers(session.run(rename).await);
    assert!(
        found[0].contains("1 node with a value for 'c'"),
        "{found:?}"
    );
    db.flush().await?;
    let found = blockers(session.run(rename).await);
    assert!(
        found[0].contains("1 node with a value for 'c'"),
        "{found:?}"
    );
    session.run("MATCH (d:Doc) REMOVE d.c").await?;

    let tx = session.tx().await?;
    tx.execute("MATCH (d:Doc) SET d.c = 'mine'").await?;
    let refused = tx.execute(rename).await;
    let Err(UniError::PropertyChangeBlocked {
        blockers: found, ..
    }) = refused
    else {
        panic!("not refused: {refused:?}");
    };
    assert!(found[0].contains("in this transaction"), "{found:?}");
    tx.rollback();

    // `Tag` declares `t`, and a node may have both labels.
    session.run("CREATE (:Doc:Tag {k: 2, t: 5})").await?;
    let taken = "ALTER LABEL Doc RENAME PROPERTY a TO t";
    let found = blockers(session.run(taken).await);
    assert!(found.iter().any(|b| b.contains("on 1 node")), "{found:?}");

    session.run(rename).await?;
    db.shutdown().await?;
    Ok(())
}

/// A transaction holds the new labels of a node it relabeled and none of its
/// properties, and the stored rows go by the old ones. The value stayed under
/// the old name, or was taken from the other label.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_relabeled_in_the_transaction_is_in_the_way() -> Result<()> {
    let undeclared = props(&[("k", Value::Int(1)), ("a", text("x"))]);
    for change in [RENAME, DROP] {
        // What is left once the new labels are committed; `Note` declares `a`.
        let cases = [
            (":Tag", "SET n:Doc", Some(changed(change, 1))),
            (":Doc:Tag", "REMOVE n:Doc", Some(undeclared.clone())),
            (":Doc", "SET n:Note", None),
            (":Doc:Note", "REMOVE n:Doc", Some(undeclared.clone())),
        ];
        for ((labels, relabel, after), flushed) in
            cases.iter().flat_map(|case| [(case, true), (case, false)])
        {
            let at = format!("{labels}, {relabel}, {change}, flushed: {flushed}");
            let db = Uni::in_memory().config(quiet()).build().await?;
            declare(&db).await?;
            let session = db.session();
            session.run("CREATE LABEL Note (k INT, a STRING)").await?;
            session
                .run(&format!("CREATE ({labels} {{k: 1, a: 'x'}})"))
                .await?;
            if flushed {
                db.flush().await?;
            }
            let relabel = format!("MATCH (n) WHERE n.k = 1 {relabel}");
            let alter = format!("ALTER LABEL Doc {change}");

            let tx = session.tx().await?;
            tx.execute(&relabel).await?;
            let found = blockers(tx.query(&alter).await);
            let relabeled = found
                .iter()
                .filter(|b| b.contains("in this transaction, 1 node that gained or lost a label"));
            assert_eq!(relabeled.count(), 1, "{at}: {found:?}");
            tx.rollback();
            let was = read(&session, "(x) WHERE x.k = 1").await?;
            assert_eq!(
                was,
                std::slice::from_ref(&undeclared),
                "{at}: nothing changed"
            );

            session.run(&relabel).await?;
            let altered = session.run(&alter).await;
            if let Some(after) = after {
                altered?;
                let found = read(&session, "(x) WHERE x.k = 1").await?;
                assert_eq!(found, std::slice::from_ref(after), "{at}");
            } else {
                let found = blockers(altered);
                assert!(found[0].contains("'Note'"), "{at}: {found:?}");
            }
            db.shutdown().await?;
        }
    }
    Ok(())
}

/// A node that a transaction created is all in its buffer, and one that never
/// had the label has nothing to change, whatever became of their labels.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn other_relabeled_nodes_are_not_in_the_way() -> Result<()> {
    for change in [RENAME, DROP] {
        let db = Uni::in_memory().config(quiet()).build().await?;
        declare(&db).await?;
        let session = db.session();
        session.run("CREATE (:Tag {k: 2, a: 'other'})").await?;
        let tx = session.tx().await?;
        tx.execute("CREATE (:Tag {k: 1, a: 'x'})").await?;
        tx.execute("MATCH (n:Tag {k: 1}) SET n:Doc").await?;
        tx.execute("MATCH (n:Tag {k: 2}) SET n:Seen").await?;
        tx.execute(&format!("ALTER LABEL Doc {change}")).await?;
        tx.commit().await?;
        let other = props(&[("k", Value::Int(2)), ("a", text("other"))]);
        for at in ["committed", "flushed"] {
            let found = read(&session, "(x:Tag)").await?;
            assert_eq!(found, [changed(change, 1), other.clone()], "{change}, {at}");
            db.flush().await?;
        }
        db.shutdown().await?;
    }
    Ok(())
}

/// What a node had while another of its labels declared the property, or the
/// new name, was that label's value too, and a view of that time still has it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_earlier_version_keeps_what_another_label_declares() -> Result<()> {
    for (change, declared) in [(DROP, "a"), (RENAME, "a"), (RENAME, "c")] {
        let at = format!("{change}, Note.{declared}");
        let dir = tempfile::tempdir()?;
        let db = open(dir.path()).await?;
        declare(&db).await?;
        let session = db.session();
        session
            .run(&format!("CREATE LABEL Note (k INT, {declared} STRING)"))
            .await?;
        let mut was = props(&[("k", Value::Int(1)), ("a", text("x"))]);
        was.insert(declared.to_string(), text("mine"));
        let values = if declared == "a" {
            "a: 'mine'"
        } else {
            "a: 'x', c: 'mine'"
        };
        session
            .run(&format!("CREATE (:Doc:Note:Tag {{k: 1, {values}}})"))
            .await?;
        db.flush().await?;
        let flush = latest_flush(&db).await?;
        session.run("MATCH (n:Doc) REMOVE n:Doc").await?;
        session.run(&format!("ALTER LABEL Doc {change}")).await?;

        let mut pinned = db.session();
        pinned.pin_to_version(&flush).await?;
        for pattern in ["(x) WHERE x.k = 1", "(x:Note)", "(x:Tag)"] {
            for (view, of) in [(&pinned, "then"), (&session, "now")] {
                let found = read(view, pattern).await?;
                assert_eq!(found, [was.clone()], "{at}: {pattern} {of}");
            }
        }
        db.shutdown().await?;
    }
    Ok(())
}

/// How many nodes the test of the indexes has.
const INDEXED: usize = 400;

/// The `k` of what each index of `label` finds, and whether an index was asked.
async fn indexed(session: &Session, label: &str) -> Result<[(Vec<i64>, bool); 3]> {
    let near = Value::Vector(vec![37.2, 1.0]);
    let scalar = session
        .query(&format!(
            "MATCH (n:{label}) WHERE n.s = 's7' RETURN n.k AS k"
        ))
        .await?;
    let vector = session
        .query_with(&format!(
            "CALL uni.vector.query('{label}', 'emb', $near, 4, null, null, {{}}) \
             YIELD node, score RETURN node.k AS k"
        ))
        .param("near", near)
        .fetch_all()
        .await?;
    let text = session
        .query(&format!(
            "CALL uni.fts.query('{label}', 'body', 'word37', 4, null, null, {{}}) \
             YIELD node RETURN node.k AS k"
        ))
        .await?;
    let ks = |result: &uni_db::QueryResult| -> Result<Vec<i64>> {
        let ks = result.rows().iter().map(|row| row.get::<i64>("k"));
        let mut ks = ks.collect::<std::result::Result<Vec<_>, _>>()?;
        ks.sort_unstable();
        Ok(ks)
    };
    Ok([
        (ks(&scalar)?, scalar.metrics().index_scans > 0),
        (ks(&vector)?, vector.metrics().vector_index_scans > 0),
        (ks(&text)?, text.metrics().fts_index_scans > 0),
    ])
}

/// The indexes on the other columns find what they found before: in the table
/// whose column changed, and in that of a second label, where the property is in
/// the map of the undeclared ones and the rows are written again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn indexes_on_other_properties_stay_right() -> Result<()> {
    for change in [RENAME, DROP] {
        let dir = tempfile::tempdir()?;
        let db = open(dir.path()).await?;
        let session = db.session();
        let shared = "k INT, s STRING, body STRING, emb VECTOR(2)";
        session
            .run(&format!("CREATE LABEL Doc ({shared}, a STRING)"))
            .await?;
        session.run(&format!("CREATE LABEL Tag ({shared})")).await?;
        let tx = session.tx().await?;
        for k in 0..INDEXED {
            // The map of every other row changes.
            let a = if k % 2 == 1 { ", a: 'x'" } else { "" };
            let body = format!("common word{k}");
            tx.execute(&format!(
                "CREATE (:Doc:Tag {{k: {k}, s: 's{}', body: '{body}', emb: [{k}.0, 1.0]{a}}})",
                k % 40
            ))
            .await?;
        }
        tx.commit().await?;
        db.flush().await?;
        for label in ["Doc", "Tag"] {
            let ivf = VectorIndexCfg {
                algorithm: VectorAlgo::IvfFlat { partitions: 2 },
                metric: VectorMetric::L2,
                embedding: None,
            };
            db.schema()
                .label(label)
                .index("s", IndexType::Scalar(ScalarType::BTree))
                .index("emb", IndexType::Vector(ivf))
                .index("body", IndexType::FullText)
                .apply()
                .await?;
        }
        db.flush().await?;

        let expected = [
            (0..INDEXED as i64).filter(|k| k % 40 == 7).collect(),
            vec![36, 37, 38, 39],
            vec![37],
        ];
        for label in ["Doc", "Tag"] {
            let found = indexed(&session, label).await?;
            assert!(found.iter().all(|(_, asked)| *asked), "{label}: {found:?}");
            assert_eq!(found.map(|(ks, _)| ks), expected, "{label}: premise");
        }
        session.run(&format!("ALTER LABEL Doc {change}")).await?;
        for label in ["Doc", "Tag"] {
            let found = indexed(&session, label).await?;
            // The rows of `Doc` did not move, so its indexes still cover them.
            let covered = label == "Tag" || found.iter().all(|(_, asked)| *asked);
            assert!(covered, "{change}, {label}: {found:?}");
            let ks = found.map(|(ks, _)| ks);
            assert_eq!(ks, expected, "{change}, {label}");
        }

        // Rows written afterwards, and the tables as a new handle opens them.
        session
            .run("MATCH (n:Doc {k: 37}) SET n.s = 's8', n.body = 'common word36'")
            .await?;
        drop(session);
        db.shutdown().await?;
        let db = open(dir.path()).await?;
        let mut expected = expected;
        expected[0].retain(|k| *k != 37);
        expected[2].clear();
        for label in ["Doc", "Tag"] {
            let found = indexed(&db.session(), label).await?;
            let ks = found.map(|(ks, _)| ks);
            assert_eq!(ks, expected, "{change}, {label}: reopened");
        }
        db.shutdown().await?;
    }
    Ok(())
}

/// A fork keeps the columns it was made with, so the change waits until it is
/// dropped.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_live_fork_is_in_the_way() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = open(dir.path()).await?;
    declare(&db).await?;
    let session = db.session();
    session.run("CREATE (:Doc {k: 1, a: 'x'})").await?;
    let fork = session.fork("live").await?;
    for change in [RENAME, DROP] {
        let refused = session.run(&format!("ALTER LABEL Doc {change}")).await;
        assert_eq!(blockers(refused), ["fork 'live'"], "{change}");
        let on_fork = fork.run(&format!("ALTER LABEL Doc {change}")).await;
        assert!(
            on_fork.is_err(),
            "{change}: a fork has no schema of its own"
        );
    }
    let row = props(&[("k", Value::Int(1)), ("a", text("x"))]);
    assert_eq!(read(&fork, NODES).await?, [row]);
    drop(fork);
    db.drop_fork("live").await?;
    session.run(&format!("ALTER LABEL Doc {RENAME}")).await?;
    assert_eq!(read(&session, NODES).await?, [changed(RENAME, 1)]);
    db.shutdown().await?;
    Ok(())
}

/// A fork made after the change holds the rows as they are now, and promoting
/// it inserts what is new in it only.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_promote_finds_the_changed_rows() -> Result<()> {
    for change in [RENAME, DROP] {
        for flushed in [true, false] {
            let at = format!("{change}, flushed: {flushed}");
            let dir = tempfile::tempdir()?;
            let db = open(dir.path()).await?;
            declare(&db).await?;
            let session = db.session();
            session
                .run("CREATE (d:Doc {k: 1, a: 'x'})-[:REL {k: 1, a: 'x'}]->(d)")
                .await?;
            if flushed {
                db.flush().await?;
            }
            session.run(&format!("ALTER LABEL Doc {change}")).await?;
            session
                .run(&format!("ALTER EDGE TYPE REL {change}"))
                .await?;
            db.flush().await?;

            let fork = session.fork("work").await?;
            fork.run("CREATE (:Doc {k: 2})").await?;
            drop(fork);
            let patterns = [
                PromotePattern::label("Doc"),
                PromotePattern::edge_type("REL"),
            ];
            let report = db.promote_from_fork("work", &patterns).await?;
            assert_eq!(report.vertices_inserted, 1, "{at}: {report:?}");
            assert_eq!(report.edges_inserted, 0, "{at}: {report:?}");
            assert_eq!(read(&session, NODES).await?.len(), 2, "{at}");
            assert_eq!(read(&session, EDGES).await?.len(), 1, "{at}");
            db.shutdown().await?;
        }
    }
    Ok(())
}

/// A handle that only reads takes the new names with the changed rows, and
/// forgets the rows it had read from the WAL.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_only_handle_follows_a_change() -> Result<()> {
    for change in [RENAME, DROP] {
        for flushed in [true, false] {
            let at = format!("{change}, flushed: {flushed}");
            let dir = tempfile::tempdir()?;
            let db = open(dir.path()).await?;
            declare(&db).await?;
            let session = db.session();
            session.run("CREATE (:Doc {k: 1, a: 'x'})").await?;
            if flushed {
                db.flush().await?;
            }
            let reader = open_reader(dir.path()).await?;
            let reads = reader.session();
            let before = props(&[("k", Value::Int(1)), ("a", text("x"))]);
            assert_eq!(read(&reads, NODES).await?, [before], "{at}: premise");
            session.run(&format!("ALTER LABEL Doc {change}")).await?;
            assert_rows(&reads, change, &[1], &format!("{at}, followed")).await?;
            let refused = reads.run(&format!("ALTER LABEL Doc {DROP}")).await;
            assert!(refused.is_err(), "{at}: a reader changes nothing");

            let second = open_reader(dir.path()).await?;
            let at = format!("{at}, opened after");
            assert_rows(&second.session(), change, &[1], &at).await?;
            for handle in [db, reader, second] {
                handle.shutdown().await?;
            }
        }
    }
    Ok(())
}

/// A handle that only reads forgets what it had read from the WAL when a
/// snapshot from before it is restored.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_only_handle_forgets_replayed_rows_at_a_restore() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = open(dir.path()).await?;
    declare(&db).await?;
    let session = db.session();
    session.run("CREATE (:Doc {k: 1})").await?;
    let snapshot = db.create_snapshot("before").await?;
    session
        .run("CREATE (d:Doc {k: 2})-[:REL {k: 2}]->(d)")
        .await?;
    let reader = open_reader(dir.path()).await?;
    let reads = reader.session();
    assert_eq!(read(&reads, NODES).await?.len(), 2, "premise");
    assert_eq!(read(&reads, EDGES).await?.len(), 1, "premise");
    db.restore_snapshot(&snapshot).await?;
    assert_eq!(read(&reads, NODES).await?, [changed(DROP, 1)]);
    assert!(read(&reads, EDGES).await?.is_empty());
    reader.shutdown().await?;
    db.shutdown().await?;
    Ok(())
}

/// A snapshot from before a change reads as it was, by time travel and once it
/// is restored.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_snapshot_from_before_a_change_is_as_it_was() -> Result<()> {
    for change in [RENAME, DROP] {
        let dir = tempfile::tempdir()?;
        let db = open(dir.path()).await?;
        declare(&db).await?;
        let session = db.session();
        session
            .run("CREATE (d:Doc {k: 1, a: 'x'})-[:REL {k: 1, a: 'x'}]->(d)")
            .await?;
        let snapshot = db.create_snapshot("before").await?;
        let mut pinned_before = db.session();
        pinned_before.pin_to_version(&snapshot).await?;
        session.run(&format!("ALTER LABEL Doc {change}")).await?;
        session
            .run(&format!("ALTER EDGE TYPE REL {change}"))
            .await?;
        session.run("CREATE (:Doc {k: 2})").await?;
        db.flush().await?;

        let mut pinned_after = db.session();
        pinned_after.pin_to_version(&snapshot).await?;
        let was = [props(&[("k", Value::Int(1)), ("a", text("x"))])];
        for (view, at) in [(&pinned_before, "before"), (&pinned_after, "after")] {
            let at = format!("{change}: pinned {at} it");
            assert_eq!(read(view, NODES).await?, was, "{at}");
            assert_eq!(read(view, EDGES).await?, was, "{at}");
            let by_value = read(view, "(x:Doc) WHERE x.a = 'x'").await?;
            assert_eq!(by_value, was, "{at}");
        }

        db.restore_snapshot(&snapshot).await?;
        assert_eq!(read(&session, NODES).await?, was, "{change}: restored");
        assert_eq!(read(&session, EDGES).await?, was, "{change}: restored");
        session.run(&format!("ALTER LABEL Doc {change}")).await?;
        assert_eq!(read(&session, NODES).await?, [changed(change, 1)]);
        db.shutdown().await?;
    }
    Ok(())
}

/// The id of the manifest that the last flush wrote.
async fn latest_flush(db: &Uni) -> Result<String> {
    let manifests = db.list_snapshots().await?;
    let latest = manifests
        .iter()
        .max_by_key(|m| (m.version_high_water_mark, m.created_at));
    Ok(latest.expect("the manifest of a flush").snapshot_id.clone())
}

/// A session pinned to a flush reads the live tables. Pinned before a change it
/// has the old names, so it ends; pinned after it, it reads the new ones.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_session_pinned_to_a_flush_ends_at_a_change() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = open(dir.path()).await?;
    declare(&db).await?;
    let session = db.session();
    session.run("CREATE (:Doc {k: 1, a: 'x'})").await?;
    db.flush().await?;
    let flush = latest_flush(&db).await?;
    let mut pinned = db.session();
    pinned.pin_to_version(&flush).await?;
    let was = props(&[("k", Value::Int(1)), ("a", text("x"))]);
    assert_eq!(read(&pinned, NODES).await?, [was], "premise");
    session.run(&format!("ALTER LABEL Doc {RENAME}")).await?;
    let ended = pinned.query("MATCH (x:Doc) RETURN x.a AS a").await;
    assert!(matches!(ended, Err(UniError::StoreRestored)), "{ended:?}");
    pinned.pin_to_version(&flush).await?;
    assert_eq!(read(&pinned, NODES).await?, [changed(RENAME, 1)]);
    db.shutdown().await?;
    Ok(())
}

/// A bulk load begun before a change would write the old columns, so its commit
/// is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bulk_load_begun_before_a_change_is_refused() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = open(dir.path()).await?;
    declare(&db).await?;
    let session = db.session();
    session.run("CREATE (:Doc {k: 1, a: 'x'})").await?;
    let tx = db.session().tx().await?;
    let mut bulk = tx.bulk_writer().build()?;
    let row = props(&[("k", Value::Int(5)), ("a", text("x"))]);
    bulk.insert_vertices("Doc", vec![row]).await?;
    session.run(&format!("ALTER LABEL Doc {RENAME}")).await?;
    assert!(bulk.commit().await.is_err());
    drop(tx);
    assert_rows(&session, RENAME, &[1], "without the load").await?;
    db.shutdown().await?;
    Ok(())
}

/// Renaming a property to its own name, or one that does not exist, changes
/// nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rename_that_is_none_changes_nothing() -> Result<()> {
    let db = Uni::in_memory().config(quiet()).build().await?;
    declare(&db).await?;
    let session = db.session();
    session.run("CREATE (:Doc {k: 1, a: 'x'})").await?;
    db.flush().await?;
    session
        .run("ALTER LABEL Doc RENAME PROPERTY a TO a")
        .await?;
    for refused in [
        "ALTER LABEL Doc RENAME PROPERTY a TO b",
        "ALTER LABEL Doc RENAME PROPERTY a TO _x",
        "ALTER LABEL Doc RENAME PROPERTY none TO c",
        "ALTER LABEL Doc DROP PROPERTY none",
        "ALTER LABEL Nothing DROP PROPERTY a",
    ] {
        assert!(session.run(refused).await.is_err(), "{refused}");
    }
    let row = props(&[("k", Value::Int(1)), ("a", text("x"))]);
    assert_eq!(read(&session, NODES).await?, [row]);
    db.shutdown().await?;
    Ok(())
}

const SAME_NODES: &str = "(x:Same)";
const SAME_EDGES: &str = "(:Same)-[x:Same]->(:Same)";

/// Either statement, for a name that is a label and a relationship type.
const OF_SAME: [&str; 2] = ["ALTER LABEL Same", "ALTER EDGE TYPE Same"];

/// Declares `Same` as a label and as a relationship type with `k` and `a`,
/// which the two share.
async fn declare_same(db: &Uni) -> Result<()> {
    db.schema()
        .label("Same")
        .property("k", DataType::Int64)
        .property_nullable("a", DataType::String)
        .edge_type("Same", &["Same"], &["Same"])
        .apply()
        .await?;
    Ok(())
}

/// Asserts that the nodes and the relationships `Same` hold `expected`, as a
/// whole and by the name of each property.
async fn assert_same(session: &Session, expected: &[Props], at: &str) -> Result<()> {
    for pattern in [SAME_NODES, SAME_EDGES] {
        assert_eq!(read(session, pattern).await?, expected, "{at}: {pattern}");
        for name in ["a", "c"] {
            let statement =
                format!("MATCH {pattern} WHERE x.{name} IS NOT NULL RETURN count(x) AS n");
            let found = session.query(&statement).await?.rows()[0].get::<i64>("n")?;
            let held = expected.iter().filter(|p| p.contains_key(name)).count();
            assert_eq!(found, held as i64, "{at}: {pattern}, {name}");
        }
    }
    Ok(())
}

/// A label and a relationship type of one name have one set of properties, so
/// a change of either changes the rows of both. Those of the one that was not
/// named could not be read any more.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_change_reaches_nodes_and_relationships_of_one_name() -> Result<()> {
    for alter in OF_SAME {
        for change in [RENAME, DROP] {
            for flushed in [true, false] {
                let at = format!("{alter} {change}, flushed: {flushed}");
                let dir = tempfile::tempdir()?;
                let db = open(dir.path()).await?;
                declare_same(&db).await?;
                let session = db.session();
                session
                    .run("CREATE (d:Same {k: 1, a: 'x'})-[:Same {k: 1, a: 'x'}]->(d)")
                    .await?;
                if flushed {
                    db.flush().await?;
                }
                session
                    .run("CREATE (d:Same {k: 2, a: 'x'})-[:Same {k: 2, a: 'x'}]->(d)")
                    .await?;
                session.run(&format!("{alter} {change}")).await?;
                let expected = [changed(change, 1), changed(change, 2)];
                assert_same(&session, &expected, &at).await?;

                // Written with the new names, into the changed tables.
                session.run("MATCH (d:Same {k: 1}) SET d.k = 1").await?;
                db.flush().await?;
                assert_same(&session, &expected, &format!("{at}, flushed")).await?;
                drop(session);
                db.shutdown().await?;
                let db = open(dir.path()).await?;
                assert_same(&db.session(), &expected, &format!("{at}, reopened")).await?;
                db.shutdown().await?;
            }
        }
    }
    Ok(())
}

/// The same for what the transaction that runs the change wrote before.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transaction_goes_on_with_nodes_and_relationships_of_one_name() -> Result<()> {
    for alter in OF_SAME {
        for change in [RENAME, DROP] {
            let at = format!("{alter} {change}");
            let dir = tempfile::tempdir()?;
            let db = open(dir.path()).await?;
            declare_same(&db).await?;
            let session = db.session();
            session
                .run("CREATE (d:Same {k: 1, a: 'was'})-[:Same {k: 1, a: 'was'}]->(d)")
                .await?;
            let tx = session.tx().await?;
            tx.execute("MATCH (d:Same)-[r:Same]->() SET d.a = 'x', r.a = 'x'")
                .await?;
            tx.execute("CREATE (d:Same {k: 2, a: 'x'})-[:Same {k: 2, a: 'x'}]->(d)")
                .await?;
            tx.execute(&at).await?;
            tx.commit().await?;
            let expected = [changed(change, 1), changed(change, 2)];
            assert_same(&session, &expected, &at).await?;
            db.flush().await?;
            assert_same(&session, &expected, &format!("{at}, flushed")).await?;
            db.shutdown().await?;
        }
    }
    Ok(())
}

/// Rows of either kind are in the way, and so is a constraint on either.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rows_of_either_kind_of_one_name_can_be_in_the_way() -> Result<()> {
    let db = Uni::in_memory().config(quiet()).build().await?;
    declare_same(&db).await?;
    let session = db.session();
    session
        .run("CREATE (d:Same {k: 1, a: 'x'})-[:Same {k: 1, a: 'x'}]->(d)")
        .await?;
    let cases = [
        (
            "MATCH (d:Same) SET d.c = 'mine'",
            "MATCH (d:Same) REMOVE d.c",
            "1 node with a value for 'c'",
        ),
        (
            "MATCH ()-[r:Same]->() SET r.c = 'mine'",
            "MATCH ()-[r:Same]->() REMOVE r.c",
            "1 relationship with a value for 'c'",
        ),
    ];
    for alter in OF_SAME {
        let rename = format!("{alter} {RENAME}");
        for (set, remove, named) in cases {
            for flushed in [false, true] {
                session.run(set).await?;
                if flushed {
                    db.flush().await?;
                }
                let found = blockers(session.run(&rename).await);
                assert_eq!(found.len(), 1, "{rename}: {found:?}");
                assert!(found[0].starts_with(named), "{rename}: {found:?}");
                session.run(remove).await?;
            }
            let tx = session.tx().await?;
            tx.execute(set).await?;
            let refused = tx.execute(&rename).await;
            let Err(UniError::PropertyChangeBlocked {
                blockers: found, ..
            }) = refused
            else {
                panic!("not refused: {refused:?}");
            };
            assert!(found[0].contains(named), "{rename}: {found:?}");
            tx.rollback();
        }
    }
    session
        .run("CREATE CONSTRAINT one ON (d:Same) ASSERT d.a IS UNIQUE")
        .await?;
    let refused = session.run("ALTER EDGE TYPE Same DROP PROPERTY a").await;
    assert_eq!(blockers(refused), ["constraint 'one'"]);
    session.run("DROP CONSTRAINT one").await?;
    session
        .run("ALTER EDGE TYPE Same RENAME PROPERTY a TO c")
        .await?;
    assert_same(&session, &[changed(RENAME, 1)], "nothing in the way").await?;
    db.shutdown().await?;
    Ok(())
}

/// Relationships whose type is not declared have the columns of the label of
/// the same name, so a change of the label reaches them. Nodes whose label is
/// not declared have no table, and keep what a relationship type declares.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_change_where_one_kind_is_not_declared() -> Result<()> {
    for change in [RENAME, DROP] {
        for flushed in [true, false] {
            let at = format!("{change}, flushed: {flushed}");
            let dir = tempfile::tempdir()?;
            let db = open(dir.path()).await?;
            let session = db.session();
            session.run("CREATE LABEL Lab (k INT, a STRING)").await?;
            session.run("CREATE LABEL End (k INT)").await?;
            session
                .run("CREATE EDGE TYPE Typ (k INT, a STRING) FROM End TO End")
                .await?;
            session
                .run("CREATE (d:Lab {k: 1, a: 'x'})-[:Lab {k: 1, a: 'x'}]->(d)")
                .await?;
            session.run("CREATE (:Typ {k: 1, a: 'x'})").await?;
            session
                .run("CREATE (e:End {k: 1})-[:Typ {k: 1, a: 'x'}]->(e)")
                .await?;
            if flushed {
                db.flush().await?;
            }
            session.run(&format!("ALTER LABEL Lab {change}")).await?;
            session
                .run(&format!("ALTER EDGE TYPE Typ {change}"))
                .await?;
            let kept = props(&[("k", Value::Int(1)), ("a", text("x"))]);
            for (pattern, expected) in [
                ("(x:Lab)", changed(change, 1)),
                ("(:Lab)-[x:Lab]->(:Lab)", changed(change, 1)),
                ("(:End)-[x:Typ]->(:End)", changed(change, 1)),
                ("(x:Typ)", kept),
            ] {
                assert_eq!(
                    read(&session, pattern).await?,
                    [expected],
                    "{at}: {pattern}"
                );
            }
            db.shutdown().await?;
        }
    }
    Ok(())
}

/// A property added to a name reaches the tables of the label and of the
/// relationship type, with the values either held for it undeclared.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_added_property_reaches_both_kinds_of_one_name() -> Result<()> {
    for alter in OF_SAME {
        for flushed in [true, false] {
            let at = format!("{alter}, flushed: {flushed}");
            let dir = tempfile::tempdir()?;
            let db = open(dir.path()).await?;
            declare_same(&db).await?;
            let session = db.session();
            session
                .run("CREATE (d:Same {k: 1, c: 'x'})-[:Same {k: 1, c: 'x', n: 'text'}]->(d)")
                .await?;
            if flushed {
                db.flush().await?;
            }
            // The relationship has a value that is no number.
            let refused = session.run(&format!("{alter} ADD PROPERTY n INT")).await;
            assert!(
                matches!(refused, Err(UniError::DeclaredTypeConflict { .. })),
                "{at}: {refused:?}"
            );
            session.run("MATCH ()-[r:Same]->() REMOVE r.n").await?;
            session
                .run(&format!("{alter} ADD PROPERTY c STRING"))
                .await?;
            session.run(&format!("{alter} ADD PROPERTY d INT")).await?;
            let first = changed(RENAME, 1);
            assert_same(&session, &[first.clone()], &at).await?;
            session
                .run("CREATE (d:Same {k: 2, d: 5})-[:Same {k: 2, d: 5}]->(d)")
                .await?;
            db.flush().await?;
            let second = props(&[("k", Value::Int(2)), ("d", Value::Int(5))]);
            let expected = [first, second];
            assert_same(&session, &expected, &format!("{at}, flushed")).await?;
            drop(session);
            db.shutdown().await?;
            let db = open(dir.path()).await?;
            assert_same(&db.session(), &expected, &format!("{at}, reopened")).await?;
            db.shutdown().await?;
        }
    }
    Ok(())
}

/// `NOT NULL` counts the rows of both kinds, and `UNIQUE` is on the kind that
/// the statement names.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_an_added_property_requires_of_one_name() -> Result<()> {
    for (alter, unique) in [(OF_SAME[0], "label"), (OF_SAME[1], "type")] {
        let dir = tempfile::tempdir()?;
        let db = open(dir.path()).await?;
        let session = db.session();
        session.run("CREATE LABEL End (k INT)").await?;
        session.run("CREATE LABEL Same (k INT)").await?;
        session.run("CREATE EDGE TYPE Same FROM End TO End").await?;
        // Relationships only: the label has no row that lacks a value.
        session
            .run("CREATE (e:End {k: 1})-[:Same {k: 1}]->(e)")
            .await?;
        db.flush().await?;
        session
            .run(&format!("{alter} ADD PROPERTY req INT NOT NULL"))
            .await?;
        session
            .run("MATCH ()-[r:Same]->() SET r.k = 2, r.req = 7")
            .await?;
        db.flush().await?;
        let row = props(&[("k", Value::Int(2)), ("req", Value::Int(7))]);
        assert_eq!(read(&session, "()-[x:Same]->()").await?, [row], "{alter}");
        assert!(session.run("CREATE (:Same {k: 3})").await.is_err());

        session
            .run(&format!("{alter} ADD PROPERTY u INT UNIQUE"))
            .await?;
        let node = "CREATE (:Same {k: 4, req: 1, u: 1})";
        let relationship = "MATCH (e:End) CREATE (e)-[:Same {k: 4, req: 1, u: 1}]->(e)";
        for (statement, kind) in [(node, "label"), (relationship, "type")] {
            session.run(statement).await?;
            let again = session.run(statement).await;
            assert_eq!(again.is_err(), kind == unique, "{alter}: {statement}");
        }
        db.shutdown().await?;
    }
    Ok(())
}

/// A label declared after a relationship type of its name gets the properties
/// of that type, so its nodes must hold values that fit them. Until then the
/// type says nothing about them: they could not be read once it was declared.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_label_declared_later_shares_the_properties_of_a_type() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = open(dir.path()).await?;
    let session = db.session();
    session.run("CREATE LABEL End (k INT)").await?;
    session.run("CREATE (:Same {k: 1, n: 'text'})").await?;
    session
        .run("CREATE EDGE TYPE Same (k INT, n INT, req INT NOT NULL DEFAULT 1) FROM End TO End")
        .await?;
    session.run("CREATE (:Same {k: 2, n: 'more'})").await?;
    session
        .run("MATCH (x:Same {k: 2}) SET x.n = 'other'")
        .await?;
    let undeclared = |k, n| props(&[("k", Value::Int(k)), ("n", text(n))]);
    let expected = [undeclared(1, "text"), undeclared(2, "other")];
    for at in ["unflushed", "flushed"] {
        assert_eq!(read(&session, SAME_NODES).await?, expected, "{at}");
        let one = "(x:Same) WHERE x.n = 'other'";
        assert_eq!(read(&session, one).await?, expected[1..], "{at}");
        db.flush().await?;
    }
    session.run("MATCH (x:Same {k: 2}) DELETE x").await?;

    // `NOT NULL` is for writes after the label's declaration.
    session
        .run("CREATE EDGE TYPE Late (req INT NOT NULL) FROM End TO End")
        .await?;
    session.run("CREATE (:Late {k: 1})").await?;
    session.run("CREATE LABEL Late (k INT)").await?;
    let late = props(&[("k", Value::Int(1))]);
    assert_eq!(read(&session, "(x:Late)").await?, [late]);
    assert!(session.run("CREATE (:Late {k: 2})").await.is_err());

    let declare_it = "CREATE LABEL Same (b INT)";
    let refused = session.run(declare_it).await;
    assert!(
        matches!(refused, Err(UniError::DeclaredTypeConflict { .. })),
        "{refused:?}"
    );
    session.run("MATCH (x:Same) SET x.n = 7").await?;
    session.run(declare_it).await?;
    let row = props(&[("k", Value::Int(1)), ("n", Value::Int(7))]);
    assert_eq!(read(&session, SAME_NODES).await?, [row.clone()]);
    db.shutdown().await?;
    let db = open(dir.path()).await?;
    assert_eq!(read(&db.session(), SAME_NODES).await?, [row]);
    db.shutdown().await?;
    Ok(())
}
