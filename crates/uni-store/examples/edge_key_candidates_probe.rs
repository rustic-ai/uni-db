// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! What the key candidates of a constrained edge type cost.
//!
//! Compacted edges keep their properties in one encoded blob, so which edge
//! holds a UNIQUE key is answered by an in-memory map built at open
//! (`uni_store::runtime::constraints::KeyCandidates`). This measures the build
//! time, the map's heap bytes per edge, and a probe of a free and of a held
//! key, for edges with one short text key and four other properties.
//!
//!   cargo run --release -p uni-store --example edge_key_candidates_probe -- 1000000

// Rust guideline compliant

use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

use uni_common::Value;
use uni_common::core::id::{Eid, Vid};
use uni_common::core::schema::{
    Constraint, ConstraintTarget, ConstraintType, DataType, SchemaManager,
};
use uni_store::runtime::constraints::{Owner, row_keys};
use uni_store::runtime::writer::Writer;
use uni_store::storage::main_edge::MainEdgeDataset;
use uni_store::storage::manager::StorageManager;

/// Counts live heap bytes.
struct Counting;

static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

// SAFETY: every call is forwarded unchanged to `System`, which upholds the
// allocator contract; the counters do not touch the memory.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let live = LIVE.fetch_add(layout.size(), Ordering::Relaxed) + layout.size();
        PEAK.fetch_max(live, Ordering::Relaxed);
        // SAFETY: the caller's contract is `System`'s.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size(), Ordering::Relaxed);
        // SAFETY: `ptr` came from `System.alloc` with this layout.
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

const MIB: f64 = 1024.0 * 1024.0;

fn props(i: u64) -> HashMap<String, Value> {
    HashMap::from([
        ("id".to_string(), Value::String(format!("order-{i:012}"))),
        ("qty".to_string(), Value::Int(i as i64 % 100)),
        ("price".to_string(), Value::Float(i as f64 * 0.25)),
        (
            "note".to_string(),
            Value::String("standard delivery".into()),
        ),
        ("open".to_string(), Value::Bool(i.is_multiple_of(2))),
    ])
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let edges: u64 = std::env::args()
        .nth(1)
        .map_or(Ok(1_000_000), |n| n.parse())?;
    let dir = tempfile::tempdir()?;
    let uri = dir.path().to_str().expect("utf-8 path").to_string();
    let store: Arc<dyn object_store::ObjectStore> = Arc::new(
        object_store::local::LocalFileSystem::new_with_prefix(dir.path())?,
    );
    let schema = Arc::new(
        SchemaManager::load_from_store(store, &object_store::path::Path::from("schema.json"))
            .await?,
    );
    schema.add_label("N")?;
    schema.add_edge_type("R", vec!["N".into()], vec!["N".into()])?;
    schema.add_property("R", "id", DataType::String, true)?;
    schema.add_constraint(Constraint {
        name: "rid".into(),
        constraint_type: ConstraintType::Unique {
            properties: vec!["id".into()],
        },
        target: ConstraintTarget::EdgeType("R".into()),
        enabled: true,
    })?;
    schema.save().await?;
    let storage = Arc::new(StorageManager::new(&uri, schema.clone()).await?);
    const BATCH: u64 = 100_000;
    for from in (0..edges).step_by(BATCH as usize) {
        let rows: Vec<_> = (from..(from + BATCH).min(edges))
            .map(|i| {
                let ends = (Vid::new(i), Vid::new(i + 1));
                (
                    Eid::new(i),
                    ends.0,
                    ends.1,
                    "R".to_string(),
                    props(i),
                    false,
                    i + 1,
                )
            })
            .collect();
        let batch = MainEdgeDataset::build_record_batch(&rows, None, None)?;
        MainEdgeDataset::write_batch(storage.head_backend(), batch).await?;
    }
    storage.publish_cut().await?;
    let writer = Writer::new(storage, schema.clone(), edges + 1).await?;

    let before = LIVE.load(Ordering::Relaxed);
    PEAK.store(before, Ordering::Relaxed);
    let started = Instant::now();
    writer.prepare_edge_keys().await?;
    let build = started.elapsed();
    let held = LIVE.load(Ordering::Relaxed).saturating_sub(before);
    let peak = PEAK.load(Ordering::Relaxed).saturating_sub(before);
    let entries = writer.l0_manager.key_candidates().len();
    println!(
        "edges {edges}: entries {entries}, build {:.0} ms, retained {:.1} MiB ({:.1} B/edge), \
         peak while building {:.0} MiB",
        build.as_secs_f64() * 1e3,
        held as f64 / MIB,
        held as f64 / edges as f64,
        peak as f64 / MIB,
    );
    let schema = schema.schema();
    let owner = Owner::EdgeType("R");
    for (what, i) in [("free", edges + 1), ("held", edges / 2)] {
        let keys = row_keys(&schema, owner, &props(i));
        let keys: Vec<_> = keys.iter().collect();
        let probe = writer.horizon_probe(None);
        let started = Instant::now();
        let holder = probe
            .first_held_key(owner, &keys, &Default::default())
            .await?;
        println!(
            "probe of a {what} key: {holder:?} in {:.2} ms",
            started.elapsed().as_secs_f64() * 1e3
        );
        let expected = (what == "held").then_some((0, i));
        anyhow::ensure!(holder == expected, "expected {expected:?}");
    }
    Ok(())
}
