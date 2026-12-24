// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Recursive rules under a memory limit, and with a plugin's aggregate.

// Rust guideline compliant

use std::sync::Arc;

use anyhow::Result;
use uni_db::locy::LocyConfig;
use uni_db::{Uni, Value};
use uni_plugin::{Capability, CapabilitySet, PluginId, PluginRegistrar, QName};

async fn write(db: &Uni, statements: &[&str]) -> Result<()> {
    let session = db.session();
    let tx = session.tx().await?;
    for s in statements {
        tx.execute(s).await?;
    }
    tx.commit().await?;
    Ok(())
}

/// Column `column` of the last QUERY, sorted by debug form.
async fn query(db: &Uni, program: &str, column: &str) -> Result<Vec<String>> {
    let result = db.session().locy(program).await?;
    Ok(sorted(result.rows().map_or(&[][..], |r| &r[..]), column))
}

fn sorted(rows: &[uni_locy::FactRow], column: &str) -> Vec<String> {
    let mut out: Vec<String> = rows
        .iter()
        .map(|r| format!("{:?}", r.get(column).cloned().unwrap_or(Value::Null)))
        .collect();
    out.sort();
    out
}

/// A monotone aggregate registered on the database works in a recursive rule.
#[tokio::test]
async fn an_instance_aggregate_in_a_recursive_rule() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let caps = CapabilitySet::from_iter_of([Capability::LocyAggregate]);
    let mut r = PluginRegistrar::new(PluginId::new("inst"), &caps, db.plugin_registry());
    r.locy_aggregate(
        QName::new("inst", "MYSUM"),
        Arc::new(uni_plugin_builtin::locy_aggregates::MSumAgg),
    )?;
    r.commit_to_registry()?;
    write(
        &db,
        &["CREATE (:P {sku: 'a', cost: 0.0})-[:HAS {q: 2.0}]->(:P {sku: 'b', cost: 3.0})"],
    )
    .await?;
    let program = |agg: &str| {
        format!(
            "CREATE RULE assembly AS MATCH (p:P)-[:HAS]->(:P) YIELD KEY p\n\
             CREATE RULE roll AS MATCH (p:P) WHERE p IS NOT assembly YIELD KEY p, p.cost AS cost\n\
             CREATE RULE roll AS MATCH (p:P)-[e:HAS]->(c:P) WHERE c IS roll \
             FOLD cost = {agg}(cost * e.q) YIELD KEY p, cost\n\
             QUERY roll RETURN p.sku AS sku, cost"
        )
    };
    let want = query(&db, &program("MSUM"), "cost").await?;
    let session = query(&db, &program("inst.MYSUM"), "cost").await;
    assert_eq!(
        session.map_err(|e| e.to_string()),
        Ok(want.clone()),
        "session"
    );
    let tx = db.session().tx().await?;
    let in_tx = tx
        .locy(&program("inst.MYSUM"))
        .await
        .map_err(|e| e.to_string())
        .map(|r| sorted(r.rows().map_or(&[][..], |r| &r[..]), "cost"));
    assert_eq!(in_tx, Ok(want), "transaction");
    Ok(())
}

/// `max_derived_bytes` bounds a BEST BY relation as it does others.
#[tokio::test]
async fn best_by_honors_max_derived_bytes() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    write(
        &db,
        &[
            "UNWIND range(0, 1500) AS i CREATE (:N {k: i})",
            "MATCH (a:N), (b:N) WHERE b.k = a.k + 1 CREATE (a)-[:E {w: 1.0}]->(b)",
        ],
    )
    .await?;
    let run = async |best: &str| {
        let program = format!(
            "CREATE RULE c AS MATCH (a:N {{k: 0}})-[e:E]->(b:N) ALONG d = e.w {best} YIELD KEY b, d\n\
             CREATE RULE c AS MATCH (a:N)-[e:E]->(b:N) WHERE a IS c ALONG d = prev.d + e.w {best} YIELD KEY b, d\n\
             QUERY c RETURN count(*) AS n"
        );
        let config = LocyConfig {
            max_derived_bytes: 2_000,
            max_iterations: 3_000,
            ..LocyConfig::default()
        };
        db.session()
            .locy_with(&program)
            .with_config(config)
            .run()
            .await
            .map(|r| r.rows().map(|r| format!("{r:?}")))
            .map_err(|e| e.to_string())
    };
    let control = run("").await;
    assert!(
        control
            .as_ref()
            .is_err_and(|e| e.to_lowercase().contains("memory") || e.contains("bytes")),
        "control without BEST BY must hit the limit: {control:?}"
    );
    let best = run("BEST BY d ASC").await;
    assert!(best.is_err(), "the limit was ignored: {best:?}");
    Ok(())
}
