//! What a `HostQuery` grant's scopes let a graph projection read.
//!
//! The grant is written in its serialized form, and every case names what the
//! projection may see, so "no scope" and "every scope" cannot trade places.

// Rust guideline compliant

use uni_db::{DataType, Uni};
use uni_plugin::CapabilitySet;
use uni_plugin::traits::algorithm::{AlgorithmHost, GraphProjectionSpec};
use uni_plugin_builtin::algorithms::bridge::AlgorithmHostBridge;

use super::projection_contract::l0_aware_bridge;

/// `(:Person)-[:PersonKnows]->(:Person)` and `(:Person)-[:Holds]->(:Secret)`.
async fn store() -> anyhow::Result<Uni> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("Person")
        .property_nullable("name", DataType::String)
        .done()
        .label("Secret")
        .property_nullable("name", DataType::String)
        .done()
        .edge_type("PersonKnows", &["Person"], &["Person"])
        .done()
        .edge_type("Holds", &["Person"], &["Secret"])
        .done()
        .apply()
        .await?;
    let tx = db.session().tx().await?;
    tx.execute("CREATE (a:Person)-[:PersonKnows]->(b:Person), (a)-[:Holds]->(:Secret)")
        .await?;
    tx.commit().await?;
    db.flush().await?;
    Ok(db)
}

/// A bridge holding `scopes`, as negotiated by a guest that asked for `asked`.
fn bridge(db: &Uni, asked: &[&str], scopes: &[&str]) -> anyhow::Result<AlgorithmHostBridge> {
    let set = |scopes: &[&str]| {
        serde_json::from_value::<CapabilitySet>(serde_json::json!([
            {"kind": "graph-compute"},
            {"kind": "host-query", "read_only": true, "scopes": scopes},
        ]))
    };
    let caps = set(asked)?.intersect(&set(scopes)?);
    l0_aware_bridge(db, caps)
}

fn spec(labels: &[&str], types: &[&str]) -> GraphProjectionSpec {
    GraphProjectionSpec {
        node_labels: labels.iter().map(|s| (*s).to_owned()).collect(),
        edge_types: types.iter().map(|s| (*s).to_owned()).collect(),
        ..GraphProjectionSpec::default()
    }
}

/// Vertices each projection entry point yields, or its error code.
async fn vertices(
    bridge: &AlgorithmHostBridge,
    spec: &GraphProjectionSpec,
) -> [Result<usize, u32>; 2] {
    [
        bridge
            .project_for_graph_compute(spec)
            .await
            .map(|p| p.vertex_count())
            .map_err(|e| e.code),
        bridge
            .project(spec)
            .await
            .map(|v| v.vertices().count())
            .map_err(|e| e.code),
    ]
}

/// A guest naming a scope the host does not offer got the whole graph.
#[tokio::test]
async fn disjoint_scopes_read_nothing() -> anyhow::Result<()> {
    let db = store().await?;
    let bridge = bridge(&db, &["Zzz"], &["Person"])?;
    for spec in [
        spec(&["Secret"], &["Holds"]),
        spec(&["Person"], &["PersonKnows"]),
        spec(&["Zzz"], &["Zzz"]),
    ] {
        let read = vertices(&bridge, &spec).await;
        assert_eq!(read, [Err(0x804), Err(0x804)], "{spec:?}");
    }
    Ok(())
}

/// An empty list in a projection means every label or type, so naming only the
/// other half read outside the scope.
#[tokio::test]
async fn a_half_named_projection_is_outside_a_scope() -> anyhow::Result<()> {
    let db = store().await?;
    let bridge = bridge(&db, &["**"], &["Person"])?;
    for spec in [
        spec(&[], &["PersonKnows"]),
        spec(&["Person"], &[]),
        spec(&[], &[]),
    ] {
        let read = vertices(&bridge, &spec).await;
        assert_eq!(read, [Err(0x804), Err(0x804)], "{spec:?}");
    }
    Ok(())
}

/// What the scope covers is still readable, and everything is under `**`.
#[tokio::test]
async fn a_scope_admits_what_it_covers() -> anyhow::Result<()> {
    let db = store().await?;
    let person = spec(&["Person"], &["PersonKnows"]);
    let scoped = bridge(&db, &["**"], &["Person"])?;
    assert_eq!(vertices(&scoped, &person).await, [Ok(2), Ok(2)]);
    assert_eq!(
        vertices(&scoped, &spec(&["Secret"], &["Holds"])).await,
        [Err(0x804), Err(0x804)]
    );
    let open = bridge(&db, &["**"], &["**"])?;
    assert_eq!(
        vertices(&open, &spec(&["Person", "Secret"], &["Holds"])).await,
        [Ok(3), Ok(3)]
    );
    Ok(())
}
