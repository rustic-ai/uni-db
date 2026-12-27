// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A `CHECK` compares as a query does.

// Rust guideline compliant

use std::collections::HashMap;

use anyhow::Result;
use uni_db::{DataType, Uni, Value};

use super::*;

/// Whether a write of `x` passes `CHECK (x <op> 5)`: Comparison2 \[5\] and
/// Comparison1 \[8\] for NaN, exact numbers otherwise.
const CASES: &[(&str, f64, bool)] = &[
    (">=", f64::NAN, false),
    ("<=", f64::NAN, false),
    (">", f64::NAN, false),
    ("<", f64::NAN, false),
    ("=", f64::NAN, false),
    ("<>", f64::NAN, true),
    (">=", 5.0, true),
    ("<", 5.0, false),
    ("=", 5.0, true),
    ("<>", 5.0, false),
];

#[tokio::test]
async fn a_check_refuses_nan_on_every_write_path() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let mut schema = db.schema().label("X").done();
    for i in 0..CASES.len() {
        schema = schema
            .label(&format!("C{i}"))
            .property_nullable("x", DataType::Float64)
            .done();
    }
    schema.apply().await?;
    let mut wrong = Vec::new();
    for (i, (op, x, passes)) in CASES.iter().enumerate() {
        commit(
            &db,
            &format!("CREATE CONSTRAINT c{i} ON (n:C{i}) ASSERT n.x {op} 5"),
            &Params::new(),
        )
        .await?;
        let given = Params::from([("x".into(), Value::Float(*x))]);
        let created = commit(&db, &format!("CREATE (:C{i} {{x: $x}})"), &given).await;
        let set = async {
            commit(&db, &format!("CREATE (:C{i})"), &Params::new()).await?;
            commit(
                &db,
                &format!("MATCH (n:C{i}) WHERE n.x IS NULL SET n.x = $x"),
                &given,
            )
            .await
        }
        .await;
        let batch = async {
            let tx = db.session().tx().await?;
            let row = HashMap::from([("x".to_string(), Value::Float(*x))]);
            tx.bulk_insert_vertices(&format!("C{i}"), vec![row]).await?;
            tx.commit().await?;
            anyhow::Ok(())
        }
        .await;
        for (path, outcome) in [("CREATE", created), ("SET", set), ("batch", batch)] {
            if let Err(e) = &outcome {
                let text = format!("{e:#}");
                anyhow::ensure!(text.to_lowercase().contains("constraint"), "{text}");
            }
            if outcome.is_ok() != *passes {
                wrong.push(format!("{path}: {x} {op} 5, accepted {}", outcome.is_ok()));
            }
        }
    }
    anyhow::ensure!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}
