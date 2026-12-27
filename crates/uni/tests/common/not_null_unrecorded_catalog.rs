// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A catalog saved before `PropertyMeta::required_for_writes` existed warns
//! once, at its first open, about the `NOT NULL` declarations it may have
//! lost.
//!
//! Older binaries recorded a `NOT NULL` declared over existing rows as a
//! plain nullable property (with a `warn!` at declaration time and nothing
//! in the catalog). Such a catalog cannot tell those properties from ones
//! declared nullable, so nothing can enforce them; re-applying the schema
//! records the declaration again. The first open of such a catalog (one
//! whose `writer_features` lack `not_null_declarations_recorded`) says so,
//! naming every nullable property as a candidate, and stamps the catalog so
//! later opens are quiet.
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration -E 'test(not_null_unrecorded_catalog)'

// Rust guideline compliant

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use anyhow::{Context as _, Result, anyhow};
use tracing::Subscriber;
use tracing::field::{Field, Visit};
use tracing_subscriber::layer::{Context, SubscriberExt};
use tracing_subscriber::registry::LookupSpan;
use tracing_subscriber::{Layer, Registry};
use uni_db::{DataType, Uni};

const FEATURE: &str = "not_null_declarations_recorded";

/// Every WARN event's fields, as `name=value` text.
#[derive(Default)]
struct Warnings(Mutex<Vec<String>>);

struct Capture(Arc<Warnings>);

impl<S> Layer<S> for Capture
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    fn on_event(&self, event: &tracing::Event<'_>, _ctx: Context<'_, S>) {
        if *event.metadata().level() == tracing::Level::WARN {
            let mut text = Fields(String::new());
            event.record(&mut text);
            self.0.0.lock().expect("capture").push(text.0);
        }
    }
}

struct Fields(String);

impl Visit for Fields {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.0.push_str(&format!("{}={value:?} ", field.name()));
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.push_str(&format!("{}={value} ", field.name()));
    }
}

/// The warnings about unrecorded `NOT NULL` declarations logged while
/// opening the database at `path`. The capture is this thread's default
/// subscriber, so the test runs on the current-thread runtime.
async fn open_and_capture(path: &Path) -> Result<Vec<String>> {
    let warnings = Arc::new(Warnings::default());
    let subscriber = Registry::default().with(Capture(Arc::clone(&warnings)));
    let guard = tracing::subscriber::set_default(subscriber);
    let db = Uni::open(path.to_str().context("utf8 path")?)
        .build()
        .await?;
    drop(guard);
    db.shutdown().await?;
    let all = warnings.0.lock().expect("capture").clone();
    Ok(all.into_iter().filter(|w| w.contains(FEATURE)).collect())
}

fn find_file(root: &Path, name: &str) -> Option<PathBuf> {
    for entry in std::fs::read_dir(root).ok()?.flatten() {
        let path = entry.path();
        if path.is_dir() {
            if let Some(found) = find_file(&path, name) {
                return Some(found);
            }
        } else if path.file_name().is_some_and(|n| n == name) {
            return Some(path);
        }
    }
    None
}

/// Rewrites the catalog as an older binary saved it: without the writer
/// feature that says `NOT NULL` declarations over existing rows are recorded.
fn strip_feature(path: &Path) -> Result<()> {
    let catalog = find_file(path, "schema.json").ok_or_else(|| anyhow!("no catalog"))?;
    let mut body: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(&catalog)?)?;
    let features = body
        .get_mut("writer_features")
        .and_then(serde_json::Value::as_array_mut)
        .ok_or_else(|| anyhow!("catalog has no writer_features"))?;
    features.retain(|f| f.as_str() != Some(FEATURE));
    std::fs::write(&catalog, serde_json::to_string_pretty(&body)?)?;
    Ok(())
}

#[tokio::test]
async fn not_null_unrecorded_catalog_warns_once_listing_candidates() -> Result<()> {
    let dir = tempfile::tempdir()?;
    {
        let db = Uni::open(dir.path().to_str().context("utf8 path")?)
            .build()
            .await?;
        db.schema()
            .label("Person")
            .property("name", DataType::String)
            .property_nullable("nickname", DataType::String)
            .edge_type("KNOWS", &["Person"], &["Person"])
            .property_nullable("since", DataType::Int64)
            .apply()
            .await?;
        db.shutdown().await?;
    }
    strip_feature(dir.path())?;

    let first = open_and_capture(dir.path()).await?;
    assert_eq!(first.len(), 1, "one warning at the first open: {first:?}");
    let warning = &first[0];
    for candidate in ["Person.nickname", "KNOWS.since"] {
        assert!(warning.contains(candidate), "names {candidate}: {warning}");
    }
    assert!(
        !warning.contains("Person.name"),
        "a stored NOT NULL property is not a candidate: {warning}"
    );
    assert!(warning.contains("re-apply"), "says what to do: {warning}");

    let second = open_and_capture(dir.path()).await?;
    assert!(
        second.is_empty(),
        "the first open stamped the catalog: {second:?}"
    );
    Ok(())
}

/// A catalog with no nullable property has nothing it could have lost: no
/// warning.
#[tokio::test]
async fn not_null_unrecorded_catalog_without_candidates_is_quiet() -> Result<()> {
    let dir = tempfile::tempdir()?;
    {
        let db = Uni::open(dir.path().to_str().context("utf8 path")?)
            .build()
            .await?;
        db.schema()
            .label("Person")
            .property("name", DataType::String)
            .apply()
            .await?;
        db.shutdown().await?;
    }
    strip_feature(dir.path())?;
    let warnings = open_and_capture(dir.path()).await?;
    assert!(warnings.is_empty(), "{warnings:?}");
    Ok(())
}
