// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

use std::sync::Arc;
use tempfile::tempdir;
use uni_db::core::schema::{DataType, SchemaManager};
use uni_db::query::executor::Executor;
use uni_db::unival;

use uni_db::query::planner::QueryPlanner;
use uni_db::runtime::property_manager::PropertyManager;
use uni_db::runtime::writer::Writer;
use uni_db::storage::manager::StorageManager;

#[tokio::test]
async fn test_cypher_merge_relationship() -> anyhow::Result<()> {
    let temp_dir = tempdir()?;
    let path = temp_dir.path();

    // 1. Setup schema
    let schema_manager = SchemaManager::load(&path.join("schema.json")).await?;
    schema_manager.add_label("Person")?;
    schema_manager.add_property("Person", "name", DataType::String, false)?;
    schema_manager.add_edge_type(
        "KNOWS",
        vec!["Person".to_string()],
        vec!["Person".to_string()],
    )?;
    schema_manager.add_property("KNOWS", "since", DataType::Int64, true)?;
    schema_manager.save().await?;
    let schema = schema_manager.schema();
    let schema_manager = Arc::new(schema_manager);

    let storage_path = path.join("storage");
    let storage_str = storage_path.to_str().unwrap();

    let storage = Arc::new(StorageManager::new(storage_str, schema_manager.clone()).await?);

    let writer = Arc::new(
        Writer::new(storage.clone(), schema_manager.clone(), 0)
            .await
            .unwrap(),
    );

    let prop_manager = PropertyManager::new(storage.clone(), storage.schema_manager_arc(), 1024);
    let executor = Executor::root_with_writer(storage.clone(), writer.clone());
    let planner = uni_query::PlannerEnv::detached(schema).planner();
    let params = Default::default();

    // 2. Create nodes (Alice, Bob)
    let query = "CREATE (a:Person {name: 'Alice'}) CREATE (b:Person {name: 'Bob'})";
    let ast = uni_cypher::parse(query)?;
    let plan = planner.plan(ast)?;
    executor.execute(plan, &prop_manager, &params).await?;

    // 3. MERGE relationship (should create)
    let query = "MATCH (a:Person {name: 'Alice'}), (b:Person {name: 'Bob'}) MERGE (a)-[r:KNOWS]->(b) RETURN r";
    let ast = uni_cypher::parse(query)?;
    let plan = planner.plan(ast)?;
    let res = executor.execute(plan, &prop_manager, &params).await?;
    assert_eq!(res.len(), 1);

    // 4. Verify creation
    let query = "MATCH (a:Person {name: 'Alice'})-[r:KNOWS]->(b:Person {name: 'Bob'}) RETURN r";
    let ast = uni_cypher::parse(query)?;
    let plan = planner.plan(ast)?;
    let res = executor.execute(plan, &prop_manager, &params).await?;
    assert_eq!(res.len(), 1);

    // 5. MERGE again (should match existing)
    let query = "MATCH (a:Person {name: 'Alice'}), (b:Person {name: 'Bob'}) MERGE (a)-[r:KNOWS]->(b) RETURN r";
    let ast = uni_cypher::parse(query)?;
    let plan = planner.plan(ast)?;
    let res = executor.execute(plan, &prop_manager, &params).await?;
    assert_eq!(res.len(), 1);

    // 6. Verify count (still 1)
    let query =
        "MATCH (a:Person {name: 'Alice'})-[r:KNOWS]->(b:Person {name: 'Bob'}) RETURN count(r)";
    let ast = uni_cypher::parse(query)?;
    let plan = planner.plan(ast)?;
    let res = executor.execute(plan, &prop_manager, &params).await?;
    assert_eq!(res[0].get("count(r)"), Some(&unival!(1)));

    Ok(())
}

/// Merge5 \[3\]: `MERGE` gives a row for each relationship it matches, whether
/// or not the pattern names the relationship.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn merge_between_bound_nodes_matches_every_parallel_relationship() -> anyhow::Result<()> {
    use uni_db::{Transaction, Uni};

    async fn count(tx: &Transaction, cypher: &str) -> anyhow::Result<i64> {
        Ok(tx.query(cypher).await?.rows()[0].get("c")?)
    }

    let ends = "MATCH (a:A), (b:B)";
    let mut wrong = Vec::new();
    for (declared, flushed) in [(false, false), (false, true), (true, false), (true, true)] {
        let db = Uni::temporary().build().await?;
        if declared {
            db.schema()
                .label("A")
                .property_nullable("k", DataType::Int64)
                .label("B")
                .property_nullable("k", DataType::Int64)
                .label("C")
                .property_nullable("k", DataType::Int64)
                .edge_type("R", &["A"], &["B"])
                .property_nullable("w", DataType::Int64)
                .apply()
                .await?;
        }
        db.session()
            .run("CREATE (a:A {k: 1}), (b:B {k: 2}), (a)-[:R {w: 1}]->(b), (a)-[:R {w: 1}]->(b)")
            .await?;
        if flushed {
            db.flush().await?;
        }
        for name in ["", "r"] {
            for properties in ["", " {w: 1}"] {
                for pattern in [
                    format!("(a)-[{name}:R{properties}]->(b)"),
                    format!("(b)<-[{name}:R{properties}]-(a)"),
                    format!("(a)-[{name}:R{properties}]-(b)"),
                ] {
                    for action in ["", " ON CREATE SET a.k = 9", " ON MATCH SET a.k = 9"] {
                        let context = format!("{declared} {flushed} {pattern}{action}");
                        let tx = db.session().tx().await?;
                        let matched =
                            count(&tx, &format!("{ends} MATCH {pattern} RETURN count(*) AS c"))
                                .await?;
                        assert_eq!(matched, 2, "MATCH: {context}");
                        let merged = count(
                            &tx,
                            &format!("{ends} MERGE {pattern}{action} RETURN count(*) AS c"),
                        )
                        .await?;
                        // Each row of the MERGE writes once.
                        tx.execute(&format!("{ends} MERGE {pattern}{action} CREATE (:C)"))
                            .await?;
                        let written = count(&tx, "MATCH (c:C) RETURN count(*) AS c").await?;
                        let relationships =
                            count(&tx, "MATCH (:A)-[r:R]->(:B) RETURN count(r) AS c").await?;
                        if (merged, written, relationships) != (2, 2, 2) {
                            wrong.push(format!(
                                "{context}: {merged} rows, {written} nodes written, \
                                 {relationships} relationships"
                            ));
                        }
                        tx.rollback();
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}: {wrong:#?}", wrong.len());
    Ok(())
}
