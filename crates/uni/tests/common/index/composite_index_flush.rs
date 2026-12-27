// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A scalar index declared on two properties.
//!
//! The storage engine builds a scalar index on exactly one column. A
//! declaration `ON (p.venue, p.year)` used to be accepted and recorded
//! `Online` (nothing built yet); the first flush then attempted the build, the
//! engine refused it, and the index was recorded `Stale` and retried by every
//! rebuild. A query on both properties scanned every row and reported no
//! warning. `test_composite_index_creation` never flushed, so it never reached
//! the build.
//!
//! A new composite declaration is now refused with the reason; one already in
//! a catalog is recorded `Failed`, which nothing retries.

use uni_db::core::schema::{IndexDefinition, IndexStatus, ScalarIndexConfig, ScalarIndexType};
use uni_db::{Uni, UniConfig};

/// A temporary database that flushes only when the test asks.
async fn db() -> Uni {
    Uni::temporary()
        .config(UniConfig {
            auto_flush_threshold: usize::MAX,
            auto_flush_interval: None,
            ..Default::default()
        })
        .build()
        .await
        .unwrap()
}

/// Run `stmt` in its own committed transaction.
async fn run(db: &Uni, stmt: &str) -> anyhow::Result<()> {
    let tx = db.session().tx().await?;
    tx.execute(stmt).await?;
    tx.commit().await?;
    Ok(())
}

/// 1000 papers over 10 venues and 20 years; 50 match `venue 'v3', year 2003`.
async fn insert_papers(db: &Uni) {
    run(
        db,
        "UNWIND range(0, 999) AS i CREATE (:Paper {venue: 'v' + toString(i % 10), \
         year: 2000 + i % 20, title: 't' + toString(i)})",
    )
    .await
    .unwrap();
}

/// Status of the scalar index `name`, if the catalog records it.
fn scalar_status(db: &Uni, name: &str) -> Option<IndexStatus> {
    db.schema()
        .current()
        .indexes
        .iter()
        .find_map(|idx| match idx {
            IndexDefinition::Scalar(cfg) if cfg.name == name => Some(cfg.metadata.status.clone()),
            _ => None,
        })
}

/// `(count, index_scans, scans_reported)` of the two-property filter.
async fn two_property_filter(db: &Uni) -> (i64, u64, u64) {
    let r = db
        .session()
        .query("MATCH (p:Paper) WHERE p.venue = 'v3' AND p.year = 2003 RETURN count(p) AS c")
        .await
        .unwrap();
    let m = r.metrics();
    (
        r.rows()[0].get::<i64>("c").unwrap(),
        m.index_scans,
        m.scans_reported,
    )
}

/// A composite declaration is refused with the reason, and nothing is recorded.
#[tokio::test]
async fn composite_scalar_index_declaration_is_refused() {
    let db = db().await;
    run(
        &db,
        "CREATE LABEL Paper (venue STRING, year INT, title STRING)",
    )
    .await
    .unwrap();
    let err = run(
        &db,
        "CREATE INDEX paper_venue_year FOR (p:Paper) ON (p.venue, p.year)",
    )
    .await
    .expect_err("a two-property scalar index can never be built and must be refused");
    let msg = format!("{err:#}");
    assert!(
        msg.contains("paper_venue_year")
            && msg.contains("exactly one property")
            && msg.contains("Paper(venue, year)"),
        "{msg}"
    );
    assert_eq!(scalar_status(&db, "paper_venue_year"), None);
}

/// The advice the refusal gives holds: one index per property, both built,
/// and a filter on both properties consults an index.
#[tokio::test]
async fn per_property_indexes_serve_a_two_property_filter() {
    let db = db().await;
    for ddl in [
        "CREATE LABEL Paper (venue STRING, year INT, title STRING)",
        "CREATE INDEX paper_venue FOR (p:Paper) ON (p.venue)",
        "CREATE INDEX paper_year FOR (p:Paper) ON (p.year)",
    ] {
        run(&db, ddl).await.unwrap();
    }
    insert_papers(&db).await;
    db.flush().await.unwrap();
    for idx in ["paper_venue", "paper_year"] {
        assert_eq!(scalar_status(&db, idx), Some(IndexStatus::Online), "{idx}");
    }
    let (count, index_scans, scans_reported) = two_property_filter(&db).await;
    assert_eq!(count, 50);
    assert!(scans_reported > 0, "no storage scan was reported");
    assert!(index_scans > 0, "the filter consulted no index");
}

/// A composite index a catalog already records (written before declarations
/// were checked) is recorded `Failed` at its build, not `Stale`, and queries
/// still answer correctly.
#[tokio::test]
async fn recorded_composite_scalar_index_is_failed_not_stale() {
    let db = db().await;
    run(
        &db,
        "CREATE LABEL Paper (venue STRING, year INT, title STRING)",
    )
    .await
    .unwrap();
    // Record the index as an earlier release did, past today's declaration check.
    let storage = db.storage();
    let sm = storage.schema_manager();
    let mut schema = (*sm.schema()).clone();
    schema
        .indexes
        .push(IndexDefinition::Scalar(ScalarIndexConfig {
            name: "paper_venue_year".into(),
            label: "Paper".into(),
            properties: vec!["venue".into(), "year".into()],
            index_type: ScalarIndexType::BTree,
            where_clause: None,
            metadata: Default::default(),
            key: None,
        }));
    sm.replace_schema(schema);

    insert_papers(&db).await;
    db.flush().await.unwrap();
    assert_eq!(
        scalar_status(&db, "paper_venue_year"),
        Some(IndexStatus::Failed)
    );
    // A later flush leaves it as it is.
    run(
        &db,
        "CREATE (:Paper {venue: 'v3', year: 2003, title: 'late'})",
    )
    .await
    .unwrap();
    db.flush().await.unwrap();
    assert_eq!(
        scalar_status(&db, "paper_venue_year"),
        Some(IndexStatus::Failed)
    );
    let (count, _, _) = two_property_filter(&db).await;
    assert_eq!(count, 51);
}
