// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A transaction that deletes a vertex and one that gives it a relationship
//! never both commit unless one saw the other.
//!
//! openCypher refuses to `DELETE` a node that has relationships, and `DETACH
//! DELETE` removes those the statement finds. Neither may take one along that
//! its transaction never saw.

// Rust guideline compliant

use std::collections::HashMap;
use std::path::Path;

use anyhow::Result;
use uni_db::{Session, Transaction, Uni, UniConfig, UniError, Vid};

use super::concurrent_load::{DELETES, pair, serialization};
use super::write;

/// How a transaction adds the edge.
#[derive(Debug, Clone, Copy)]
enum Add {
    Create,
    Merge,
    /// By vertex id: no statement reads the endpoints.
    Ids,
}

const ADDS: [Add; 3] = [Add::Create, Add::Merge, Add::Ids];

impl Add {
    async fn run(self, tx: &Transaction, src: (i64, Vid), dst: (i64, Vid)) -> Result<()> {
        let verb = match self {
            Add::Create => "CREATE",
            Add::Merge => "MERGE",
            Add::Ids => {
                tx.bulk_insert_edges("E", vec![(src.1, dst.1, HashMap::new())])
                    .await?;
                return Ok(());
            }
        };
        let (a, b) = (src.0, dst.0);
        tx.execute(&format!(
            "MATCH (a:P {{k: {a}}}), (b:P {{k: {b}}}) {verb} (a)-[:E]->(b)"
        ))
        .await?;
        Ok(())
    }
}

/// One combination of what must make no difference.
#[derive(Debug, Clone, Copy)]
struct Case {
    declared: bool,
    /// The vertices are flushed before either transaction begins.
    flushed: bool,
    /// The first commit is flushed before the second.
    flushed_between: bool,
    ssi: bool,
    forked: bool,
    /// The deleted vertex is the source of the edge.
    source: bool,
    delete: &'static str,
    add: Add,
}

impl Case {
    fn all(ssi: bool, forked: bool) -> impl Iterator<Item = Case> {
        (0..16_u32).flat_map(move |n| {
            let bit = move |i: u32| n >> i & 1 == 1;
            ADDS.into_iter().map(move |add| Case {
                declared: bit(0),
                flushed: bit(1),
                flushed_between: bit(2),
                ssi,
                forked,
                source: n.count_ones() % 2 == 1,
                delete: DELETES[usize::from(bit(3))],
                add,
            })
        })
    }

    fn detach(self) -> bool {
        self.delete == DELETES[1]
    }

    async fn open(self) -> Result<Stage> {
        let (db, one, two) = pair(self.declared, self.flushed, self.ssi).await?;
        let (first, second) = if self.forked {
            (db.session().fork("f").await?, db.session().fork("f").await?)
        } else {
            (db.session(), db.session())
        };
        let (mut src, mut dst) = ((1, one), (2, two));
        if self.source {
            std::mem::swap(&mut src, &mut dst);
        }
        Ok(Stage {
            _db: db,
            first,
            second,
            src,
            dst,
        })
    }
}

struct Stage {
    _db: Uni,
    first: Session,
    second: Session,
    src: (i64, Vid),
    dst: (i64, Vid),
}

impl Stage {
    async fn edge(&self, add: Add, tx: &Transaction) -> Result<()> {
        add.run(tx, self.src, self.dst).await
    }
}

/// `(:P vertices, edges)` as stored.
async fn stored(session: &Session) -> Result<(usize, usize)> {
    session.flush().await?;
    let count =
        async |query: &str| -> Result<usize> { Ok(session.query(query).await?.rows().len()) };
    Ok((
        count("MATCH (n:P) RETURN id(n)").await?,
        count("MATCH ()-[r:E]->() RETURN id(r)").await?,
    ))
}

fn report(wrong: &[String]) {
    assert!(
        wrong.is_empty(),
        "{} wrong\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

/// The edge is committed first: the delete, which did not see it, is refused
/// and keeps nothing; tried again, it answers what openCypher says.
async fn a_delete_does_not_take_along_an_edge_it_never_saw(ssi: bool, forked: bool) -> Result<()> {
    let mut wrong = Vec::new();
    for case in Case::all(ssi, forked) {
        let stage = case.open().await?;
        let deleting = stage.first.tx().await?;
        deleting.execute(case.delete).await?;
        let adding = stage.second.tx().await?;
        stage.edge(case.add, &adding).await?;
        adding.commit().await?;
        if case.flushed_between {
            stage.second.flush().await?;
        }
        let outcome = deleting.commit().await.map(|_| ());
        let found = stored(&stage.first).await?;
        if found != (2, 1) || !matches!(outcome, Err(UniError::SerializationConflict { .. })) {
            wrong.push(format!("{case:?}: {found:?} {outcome:?}"));
            continue;
        }
        let again = stage.first.tx().await?;
        let outcome = again.execute(case.delete).await.map(|_| ());
        if case.detach() {
            outcome?;
            again.commit().await?;
        } else if !outcome.as_ref().is_err_and(|e| !serialization(e)) {
            wrong.push(format!("{case:?}, again: {outcome:?}"));
        }
        let expected = if case.detach() { (1, 0) } else { (2, 1) };
        let found = stored(&stage.second).await?;
        if found != expected {
            wrong.push(format!("{case:?}, again: {found:?}"));
        }
    }
    report(&wrong);
    Ok(())
}

/// The delete is committed first: the edge is refused.
async fn an_edge_is_refused_a_vertex_deleted_meanwhile(ssi: bool, forked: bool) -> Result<()> {
    let mut wrong = Vec::new();
    for case in Case::all(ssi, forked) {
        let stage = case.open().await?;
        let adding = stage.first.tx().await?;
        stage.edge(case.add, &adding).await?;
        let deleting = stage.second.tx().await?;
        deleting.execute(case.delete).await?;
        deleting.commit().await?;
        if case.flushed_between {
            stage.second.flush().await?;
        }
        let outcome = adding.commit().await.map(|_| ());
        let found = stored(&stage.first).await?;
        if found != (1, 0) || !matches!(outcome, Err(UniError::SerializationConflict { .. })) {
            wrong.push(format!("{case:?}: {found:?} {outcome:?}"));
        }
    }
    report(&wrong);
    Ok(())
}

/// Each order with conflict detection on and off, on the database and on a fork.
macro_rules! settings {
    ($($name:ident($ssi:literal, $forked:literal);)*) => {$(
        mod $name {
            #[tokio::test]
            async fn a_delete_does_not_take_along_an_edge_it_never_saw() -> anyhow::Result<()> {
                super::a_delete_does_not_take_along_an_edge_it_never_saw($ssi, $forked).await
            }

            #[tokio::test]
            async fn an_edge_is_refused_a_vertex_deleted_meanwhile() -> anyhow::Result<()> {
                super::an_edge_is_refused_a_vertex_deleted_meanwhile($ssi, $forked).await
            }
        }
    )*};
}

settings! {
    detecting(true, false);
    not_detecting(false, false);
    fork_detecting(true, true);
    fork_not_detecting(false, true);
}

/// What the deleting transaction saw, or what is gone again, or what joins
/// another vertex, does not stand in its way.
#[tokio::test]
async fn a_delete_is_refused_only_for_an_edge_it_would_lose() -> Result<()> {
    let edge = "MATCH (a:P {k: 1}), (b:P {k: 2}) CREATE (a)-[:E]->(b)";
    for ssi in [false, true] {
        for delete in DELETES {
            let what = format!("ssi={ssi} {delete}");

            // Added and removed again while the delete was open.
            let (db, ..) = pair(true, true, ssi).await?;
            let tx = db.session().tx().await?;
            tx.execute(delete).await?;
            write(&db, &[edge, "MATCH ()-[r:E]->() DELETE r"]).await?;
            tx.commit().await?;
            assert_eq!(stored(&db.session()).await?, (1, 0), "removed: {what}");

            // An edge between other vertices, and a property of the vertex.
            let (db, ..) = pair(true, true, ssi).await?;
            write(&db, &["CREATE (:P {k: 3})"]).await?;
            let tx = db.session().tx().await?;
            tx.execute(delete).await?;
            write(
                &db,
                &["MATCH (a:P {k: 1}), (b:P {k: 3}) CREATE (a)-[:E]->(b)"],
            )
            .await?;
            tx.commit().await?;
            assert_eq!(stored(&db.session()).await?, (2, 1), "elsewhere: {what}");

            // Its own edge.
            let (db, ..) = pair(true, true, ssi).await?;
            let tx = db.session().tx().await?;
            tx.execute(edge).await?;
            tx.execute("MATCH ()-[r:E]->() DELETE r").await?;
            tx.execute(delete).await?;
            tx.commit().await?;
            assert_eq!(stored(&db.session()).await?, (1, 0), "own: {what}");
        }
    }

    // Without conflict detection a transaction reads what is committed: the
    // edge is younger than the transaction, and the statement found it.
    let (db, ..) = pair(true, true, false).await?;
    let tx = db.session().tx().await?;
    write(&db, &[edge]).await?;
    tx.execute(DELETES[1]).await?;
    tx.commit().await?;
    assert_eq!(stored(&db.session()).await?, (1, 0));
    Ok(())
}

/// Of many edges added meanwhile, one the delete did not see is enough.
#[tokio::test]
async fn a_delete_that_saw_only_some_edges_is_refused() -> Result<()> {
    let edge = "MATCH (a:P {k: 1}), (b:P {k: 2}) CREATE (a)-[:E]->(b)";
    let (db, ..) = pair(false, true, false).await?;
    let tx = db.session().tx().await?;
    write(&db, &[edge]).await?;
    tx.execute(DELETES[1]).await?;
    write(&db, &[edge]).await?;
    let outcome = tx.commit().await.map(|_| ());
    assert!(
        matches!(outcome, Err(UniError::SerializationConflict { .. })),
        "{outcome:?}"
    );
    assert_eq!(stored(&db.session()).await?, (2, 2));
    Ok(())
}

fn copy_dir(from: &Path, to: &Path) -> Result<()> {
    std::fs::create_dir_all(to)?;
    for entry in std::fs::read_dir(from)? {
        let entry = entry?;
        let to = to.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            copy_dir(&entry.path(), &to)?;
        } else {
            std::fs::copy(entry.path(), to)?;
        }
    }
    Ok(())
}

/// The files as a power loss leaves them, taken after each of the two commits,
/// replay to what the running database held.
#[tokio::test]
async fn a_refused_commit_is_not_replayed() -> Result<()> {
    let edge = "MATCH (a:P {k: 1}), (b:P {k: 2}) CREATE (a)-[:E]->(b)";
    let mut wrong = Vec::new();
    for case in 0..16_u32 {
        let bit = |i: u32| case >> i & 1 == 1;
        let (ssi, flushed, edge_first) = (bit(0), bit(1), bit(2));
        let delete = DELETES[usize::from(bit(3))];
        let config = UniConfig {
            ssi_enabled: ssi,
            ..Default::default()
        };
        let dir = tempfile::tempdir()?;
        let path = |name: &str| dir.path().join(name);
        let open = async |name: &str| {
            Uni::open(path(name).to_string_lossy())
                .config(config.clone())
                .build()
                .await
        };
        let db = open("db").await?;
        db.schema()
            .label("P")
            .property_nullable("k", uni_db::DataType::Int64)
            .done()
            .edge_type("E", &["P"], &["P"])
            .apply()
            .await?;
        write(&db, &["CREATE (:P {k: 1}), (:P {k: 2})"]).await?;
        if flushed {
            db.flush().await?;
        }
        let (first, second, expected) = if edge_first {
            (edge, delete, (2, 1))
        } else {
            (delete, edge, (1, 0))
        };
        let late = db.session().tx().await?;
        late.execute(second).await?;
        write(&db, &[first]).await?;
        copy_dir(&path("db"), &path("between"))?;
        let outcome = late.commit().await.map(|_| ());
        copy_dir(&path("db"), &path("after"))?;
        let mut found = vec![];
        for name in ["between", "after"] {
            let copy = open(name).await?;
            found.push(stored(&copy.session()).await?);
        }
        found.push(stored(&db.session()).await?);
        let refused = matches!(outcome, Err(UniError::SerializationConflict { .. }));
        if !refused || found.iter().any(|f| *f != expected) {
            wrong.push(format!(
                "ssi={ssi} flushed={flushed} edge first={edge_first} {delete}: {found:?} \
                 {outcome:?}"
            ));
        }
    }
    report(&wrong);
    Ok(())
}
