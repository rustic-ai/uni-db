// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

use anyhow::Result;
use uni_db::Uni;

#[tokio::test]
async fn test_composite_index_creation() -> Result<()> {
    let db = Uni::in_memory().build().await?;

    // 1. Create label. A composite index is refused: the storage engine
    // builds a scalar index on one column, so it could never be built.
    let tx = db.session().tx().await?;
    tx.execute("CREATE LABEL Person (firstName STRING, lastName STRING, age INT)")
        .await?;
    tx.commit().await?;
    // A failed statement leaves its transaction rollback-only.
    let tx = db.session().tx().await?;
    let err = tx
        .execute("CREATE INDEX idx_name FOR (p:Person) ON (p.lastName, p.firstName)")
        .await
        .expect_err("a composite scalar index is refused");
    assert!(
        format!("{err:#}").contains("exactly one property"),
        "{err:#}"
    );
    tx.rollback();
    let tx = db.session().tx().await?;
    tx.execute("CREATE INDEX idx_last FOR (p:Person) ON (p.lastName)")
        .await?;
    tx.execute("CREATE INDEX idx_first FOR (p:Person) ON (p.firstName)")
        .await?;
    tx.commit().await?;

    // 3. Verify schema: one index per property, and no composite entry.
    let schema = db.schema().current();
    let scalar = |name: &str| {
        schema.indexes.iter().find_map(|idx| match idx {
            uni_db::core::schema::IndexDefinition::Scalar(config) if config.name == name => {
                Some(config.properties.clone())
            }
            _ => None,
        })
    };
    assert_eq!(scalar("idx_name"), None);
    assert_eq!(scalar("idx_last"), Some(vec!["lastName".to_string()]));
    assert_eq!(scalar("idx_first"), Some(vec!["firstName".to_string()]));

    // 4. Insert data
    let tx = db.session().tx().await?;
    tx.execute("CREATE (:Person {firstName: 'Alice', lastName: 'Smith', age: 30})")
        .await?;
    tx.execute("CREATE (:Person {firstName: 'Bob', lastName: 'Smith', age: 40})")
        .await?;
    tx.commit().await?;

    // 5. Query using predicates on both indexed properties
    let result = db.session().query("MATCH (p:Person) WHERE p.lastName = 'Smith' AND p.firstName = 'Alice' RETURN p.age AS age").await?;
    assert_eq!(result.len(), 1);
    assert_eq!(result.rows()[0].get::<i64>("age")?, 30);

    // 6. Create Partial Index
    let tx = db.session().tx().await?;
    tx.execute("CREATE LABEL User (email STRING, active BOOL)")
        .await?;
    tx.execute("CREATE INDEX idx_active FOR (u:User) ON (u.email) WHERE u.active = true")
        .await?;
    tx.commit().await?;

    // Verify partial index metadata
    let schema = db.schema().current();
    let partial_idx = schema
        .indexes
        .iter()
        .find(|idx| {
            if let uni_db::core::schema::IndexDefinition::Scalar(config) = idx {
                config.name == "idx_active"
            } else {
                false
            }
        })
        .expect("Partial index not found");

    if let uni_db::core::schema::IndexDefinition::Scalar(config) = partial_idx {
        assert_eq!(config.properties, vec!["email".to_string()]);
        assert!(config.where_clause.is_some());
        assert!(config.where_clause.as_ref().unwrap().contains("active"));
    }

    Ok(())
}
