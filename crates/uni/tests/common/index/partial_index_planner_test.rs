// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Partial indexes (`CREATE INDEX … WHERE <predicate>`) are refused.
//!
//! The predicate used to be stored on the index definition and never read: a
//! full index was built, and these tests passed whatever the index did,
//! because they check query answers only. A partial index is now refused at
//! plan time (scalar indexes cover every row of the label); each test checks
//! the refusal for its predicate shape and that the queries it ran still
//! answer correctly without the index.

use anyhow::Result;
use uni_db::Uni;

/// Asserts that `ddl`, a partial index, is refused naming the reason, and
/// declares nothing.
async fn assert_partial_index_refused(db: &Uni, ddl: &str) -> Result<()> {
    // A failed statement leaves its transaction rollback-only.
    let tx = db.session().tx().await?;
    let err = tx
        .execute(ddl)
        .await
        .expect_err("a partial index is refused");
    let msg = format!("{err:#}");
    assert!(msg.contains("partial") && msg.contains("WHERE"), "{msg}");
    tx.rollback();
    assert!(
        !db.schema_manager()
            .schema()
            .indexes
            .iter()
            .any(|i| ddl.contains(&format!("INDEX {} ", i.name()))),
        "a refused index is not declared"
    );
    Ok(())
}

/// A partial index over an equality is refused; the query it would have served answers.
#[tokio::test]
async fn test_partial_index_exact_match() -> Result<()> {
    let db = Uni::in_memory().build().await?;

    // Setup
    let tx = db.session().tx().await?;
    tx.execute("CREATE LABEL User (email STRING, active BOOL)")
        .await?;
    tx.execute("CREATE (:User {email: 'alice@example.com', active: true})")
        .await?;
    tx.execute("CREATE (:User {email: 'bob@example.com', active: false})")
        .await?;
    tx.commit().await?;
    assert_partial_index_refused(
        &db,
        "CREATE INDEX idx_active FOR (u:User) ON (u.email) WHERE u.active = true",
    )
    .await?;

    let result = db
        .session().query(
            "MATCH (u:User) WHERE u.active = true AND u.email = 'alice@example.com' RETURN u.email AS email",
        )
        .await?;

    assert_eq!(result.len(), 1);
    assert_eq!(
        result.rows()[0].get::<String>("email")?,
        "alice@example.com"
    );

    Ok(())
}

/// A query without the predicate answers (no index was ever declared).
#[tokio::test]
async fn test_partial_index_predicate_not_matching() -> Result<()> {
    let db = Uni::in_memory().build().await?;

    // Setup
    let tx = db.session().tx().await?;
    tx.execute("CREATE LABEL User (email STRING, active BOOL)")
        .await?;
    tx.execute("CREATE (:User {email: 'alice@example.com', active: true})")
        .await?;
    tx.execute("CREATE (:User {email: 'bob@example.com', active: false})")
        .await?;
    tx.commit().await?;
    assert_partial_index_refused(
        &db,
        "CREATE INDEX idx_active FOR (u:User) ON (u.email) WHERE u.active = true",
    )
    .await?;

    // Query WITHOUT the matching predicate - should NOT use partial index
    // But should still return correct results via full scan
    let result = db
        .session()
        .query("MATCH (u:User) WHERE u.email = 'bob@example.com' RETURN u.email AS email")
        .await?;

    assert_eq!(result.len(), 1);
    assert_eq!(result.rows()[0].get::<String>("email")?, "bob@example.com");

    Ok(())
}

/// The refusal does not depend on the query's variable name.
#[tokio::test]
async fn test_partial_index_with_different_variable_name() -> Result<()> {
    let db = Uni::in_memory().build().await?;

    // Setup - index uses 'u', query will use 'person'
    let tx = db.session().tx().await?;
    tx.execute("CREATE LABEL User (email STRING, active BOOL)")
        .await?;
    tx.execute("CREATE (:User {email: 'alice@example.com', active: true})")
        .await?;
    tx.commit().await?;
    assert_partial_index_refused(
        &db,
        "CREATE INDEX idx_active FOR (u:User) ON (u.email) WHERE u.active = true",
    )
    .await?;

    // Query with DIFFERENT variable name but same predicate semantics
    let result = db
        .session().query(
            "MATCH (person:User) WHERE person.active = true AND person.email = 'alice@example.com' RETURN person.email AS email",
        )
        .await?;

    assert_eq!(result.len(), 1);
    assert_eq!(
        result.rows()[0].get::<String>("email")?,
        "alice@example.com"
    );

    Ok(())
}

/// A composite partial index and a single-property one are both refused for
/// their WHERE (it is checked before the property count); the query answers
/// without an index.
#[tokio::test]
async fn test_partial_index_composite_with_partial() -> Result<()> {
    let db = Uni::in_memory().build().await?;

    let tx = db.session().tx().await?;
    tx.execute("CREATE LABEL Order (status STRING, customer_id STRING, total FLOAT)")
        .await?;
    tx.commit().await?;
    assert_partial_index_refused(
        &db,
        "CREATE INDEX idx_pending FOR (o:Order) ON (o.customer_id, o.total) WHERE o.status = 'pending'",
    )
    .await?;
    assert_partial_index_refused(
        &db,
        "CREATE INDEX idx_pending FOR (o:Order) ON (o.customer_id) WHERE o.status = 'pending'",
    )
    .await?;
    let tx = db.session().tx().await?;
    tx.execute("CREATE (:Order {status: 'pending', customer_id: 'C001', total: 100.0})")
        .await?;
    tx.execute("CREATE (:Order {status: 'completed', customer_id: 'C001', total: 200.0})")
        .await?;
    tx.commit().await?;

    // The query a partial index would have served
    let result = db
        .session().query(
            "MATCH (o:Order) WHERE o.status = 'pending' AND o.customer_id = 'C001' RETURN o.total AS total",
        )
        .await?;

    assert_eq!(result.len(), 1);

    Ok(())
}

/// A partial index over a conjunction is refused.
#[tokio::test]
async fn test_partial_index_multiple_conjuncts() -> Result<()> {
    let db = Uni::in_memory().build().await?;

    // Setup: partial index with multiple conditions
    let tx = db.session().tx().await?;
    tx.execute("CREATE LABEL Product (name STRING, in_stock BOOL, active BOOL)")
        .await?;
    tx.execute("CREATE (:Product {name: 'Widget', in_stock: true, active: true})")
        .await?;
    tx.execute("CREATE (:Product {name: 'Gadget', in_stock: false, active: true})")
        .await?;
    tx.commit().await?;
    assert_partial_index_refused(&db, "CREATE INDEX idx_available FOR (p:Product) ON (p.name) WHERE p.in_stock = true AND p.active = true").await?;

    // Query matching all index conditions
    let result = db
        .session().query(
            "MATCH (p:Product) WHERE p.in_stock = true AND p.active = true AND p.name = 'Widget' RETURN p.name AS name",
        )
        .await?;

    assert_eq!(result.len(), 1);
    assert_eq!(result.rows()[0].get::<String>("name")?, "Widget");

    Ok(())
}

/// A query with predicates beyond the refused index's answers.
#[tokio::test]
async fn test_partial_index_with_additional_predicates() -> Result<()> {
    let db = Uni::in_memory().build().await?;

    // Setup
    let tx = db.session().tx().await?;
    tx.execute("CREATE LABEL User (email STRING, active BOOL, age INT)")
        .await?;
    tx.execute("CREATE (:User {email: 'alice@example.com', active: true, age: 30})")
        .await?;
    tx.execute("CREATE (:User {email: 'bob@example.com', active: true, age: 25})")
        .await?;
    tx.commit().await?;
    assert_partial_index_refused(
        &db,
        "CREATE INDEX idx_active FOR (u:User) ON (u.email) WHERE u.active = true",
    )
    .await?;

    // Query with index predicate PLUS additional predicates
    let result = db
        .session()
        .query("MATCH (u:User) WHERE u.active = true AND u.age > 28 RETURN u.email AS email")
        .await?;

    assert_eq!(result.len(), 1);
    assert_eq!(
        result.rows()[0].get::<String>("email")?,
        "alice@example.com"
    );

    Ok(())
}

/// A query on another value of the refused predicate answers.
#[tokio::test]
async fn test_partial_index_different_value_no_match() -> Result<()> {
    let db = Uni::in_memory().build().await?;

    // Setup: index is for active = true
    let tx = db.session().tx().await?;
    tx.execute("CREATE LABEL User (email STRING, active BOOL)")
        .await?;
    tx.execute("CREATE (:User {email: 'alice@example.com', active: true})")
        .await?;
    tx.execute("CREATE (:User {email: 'bob@example.com', active: false})")
        .await?;
    tx.commit().await?;
    assert_partial_index_refused(
        &db,
        "CREATE INDEX idx_active FOR (u:User) ON (u.email) WHERE u.active = true",
    )
    .await?;

    // Query with active = false (different value than index)
    let result = db
        .session()
        .query("MATCH (u:User) WHERE u.active = false RETURN u.email AS email")
        .await?;

    assert_eq!(result.len(), 1);
    assert_eq!(result.rows()[0].get::<String>("email")?, "bob@example.com");

    Ok(())
}
