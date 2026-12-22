#![allow(dead_code, unused_imports, clippy::all)]
// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Workstream E acceptance — `TriggerSubscription.predicate_source`
//! is compiled at router build and evaluated per-row in `filter_for`.
//!
//! Tests:
//! 1. **`predicate_filters_to_subset`** — `event_kind = 1` keeps only
//!    CREATEs, drops UPDATEs from the same commit.
//! 2. **`predicate_rejects_invalid_at_commit`** — malformed Cypher
//!    surfaces as a `TriggerRejected` error from `commit()` for a trigger
//!    committed through a raw `PluginRegistrar` (the host's install paths
//!    refuse it at install: `add_plugin_refuses_a_trigger_predicate_that_does_not_compile`).
//! 3. **`predicate_unknown_column_rejected`** — references to columns
//!    outside the event-row schema (e.g. property refs) error
//!    cleanly. Confirms node-property projection is genuinely deferred
//!    to v1.1.

// Rust guideline compliant

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::Result;
use smol_str::SmolStr;
use uni_db::{DataType, Uni, UniError};
use uni_plugin::traits::trigger::{
    FireMode, MutationBatch, TriggerContext, TriggerEventMask, TriggerOutcome, TriggerPhase,
    TriggerPlugin, TriggerSubscription,
};
use uni_plugin::{
    AbiRange, Capability, CapabilitySet, Determinism, FnError, PluginId, PluginManifest,
    PluginRegistrar, ProvidedSurfaces, Scope, SideEffects as PluginSideEffects,
};

/// Counting trigger with an optional `predicate_source`.
struct PredicateTrigger {
    sub: TriggerSubscription,
    counter: Arc<AtomicU64>,
}

impl PredicateTrigger {
    fn new(predicate_source: Option<&str>) -> (Self, Arc<AtomicU64>) {
        let counter = Arc::new(AtomicU64::new(0));
        let sub = TriggerSubscription {
            phase: TriggerPhase::AfterCommit,
            events: TriggerEventMask::NODE_CREATE.union(TriggerEventMask::NODE_UPDATE),
            labels: Some(vec![SmolStr::new("_AuditMe")]),
            edge_types: None,
            properties: None,
            predicate_source: predicate_source.map(str::to_owned),
            fire_mode: FireMode::Synchronous,
            docs: "predicate-test-trigger".to_owned(),
        };
        (
            Self {
                sub,
                counter: counter.clone(),
            },
            counter,
        )
    }
}

impl TriggerPlugin for PredicateTrigger {
    fn subscription(&self) -> &TriggerSubscription {
        &self.sub
    }

    fn fire(
        &self,
        _ctx: TriggerContext<'_>,
        events: &MutationBatch,
    ) -> Result<TriggerOutcome, FnError> {
        let n = events.events.num_rows() as u64;
        self.counter.fetch_add(n, Ordering::SeqCst);
        Ok(TriggerOutcome::Continue)
    }
}

fn register_trigger(
    uni: &Uni,
    plugin_id: &str,
    trigger: Arc<dyn TriggerPlugin>,
) -> std::result::Result<(), uni_plugin::PluginError> {
    let registry = uni.plugin_registry();
    let caps = CapabilitySet::from_iter_of([Capability::Trigger]);
    let _manifest = PluginManifest {
        id: PluginId::new(plugin_id),
        version: "1.0.0".parse().expect("static version parses"),
        abi: AbiRange::parse("^1").expect("ABI range valid"),
        depends_on: vec![],
        capabilities: caps.clone(),
        determinism: Determinism::Pure,
        side_effects: PluginSideEffects::ReadOnly,
        scope: Scope::Instance,
        hash: None,
        signature: None,
        provides: ProvidedSurfaces::default(),
        docs: format!("Test predicate trigger '{plugin_id}'."),
        metadata: std::collections::BTreeMap::new(),
    };
    let mut r = PluginRegistrar::new(PluginId::new(plugin_id), &caps, registry);
    r.trigger(trigger)?;
    r.commit_to_registry()?;
    Ok(())
}

async fn db_with_audit_schema() -> Result<Uni> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("_AuditMe")
        .property("x", DataType::Int64)
        .apply()
        .await?;
    Ok(db)
}

#[tokio::test]
async fn predicate_filters_to_subset() -> Result<()> {
    let db = db_with_audit_schema().await?;
    // event_kind == 1 is NODE_CREATE per mask_to_discriminant.
    let (trigger, counter) = PredicateTrigger::new(Some("event_kind = 1"));
    register_trigger(&db, "test-predicate-subset", Arc::new(trigger))?;

    // Two CREATEs in tx 1.
    let tx = db.session().tx().await?;
    tx.execute("CREATE (:_AuditMe {x: 1})").await?;
    tx.execute("CREATE (:_AuditMe {x: 2})").await?;
    tx.commit().await?;

    let after_creates = counter.load(Ordering::SeqCst);
    assert!(
        after_creates >= 2,
        "predicate matching CREATE should fire on the two new vertices (got {after_creates})"
    );

    // tx 2: update existing vertex — predicate should reject NODE_UPDATE.
    let tx = db.session().tx().await?;
    tx.execute("MATCH (n:_AuditMe {x: 1}) SET n.x = 99").await?;
    tx.commit().await?;

    let after_updates = counter.load(Ordering::SeqCst);
    assert_eq!(
        after_updates, after_creates,
        "UPDATE must be filtered out by `event_kind = 1` predicate"
    );
    Ok(())
}

#[tokio::test]
async fn predicate_rejects_invalid_at_commit() -> Result<()> {
    let db = db_with_audit_schema().await?;
    // Garbage Cypher.
    let (trigger, _counter) = PredicateTrigger::new(Some("@@@ not a predicate @@@"));
    register_trigger(&db, "test-predicate-bad", Arc::new(trigger))?;

    let tx = db.session().tx().await?;
    tx.execute("CREATE (:_AuditMe {x: 1})").await?;
    let err = tx
        .commit()
        .await
        .expect_err("commit must reject an unparseable predicate");

    match err {
        UniError::TriggerRejected { reason, .. } => {
            assert!(
                reason.contains("predicate_source compile failed"),
                "error should be predicate-source compile failure: {reason}"
            );
        }
        other => panic!("expected TriggerRejected, got {other:?}"),
    }
    Ok(())
}

#[tokio::test]
async fn predicate_unknown_column_rejected() -> Result<()> {
    let db = db_with_audit_schema().await?;
    // Property reference is out of scope in v1 — the event-row schema
    // has no `x` column. Compile must reject with a clear message.
    let (trigger, _counter) = PredicateTrigger::new(Some("x > 5"));
    register_trigger(&db, "test-predicate-prop", Arc::new(trigger))?;

    let tx = db.session().tx().await?;
    tx.execute("CREATE (:_AuditMe {x: 1})").await?;
    let err = tx
        .commit()
        .await
        .expect_err("commit must reject a predicate referencing unknown columns");

    match err {
        UniError::TriggerRejected { reason, .. } => {
            assert!(
                reason.contains("predicate_source compile failed"),
                "error should be a compile failure: {reason}"
            );
        }
        other => panic!("expected TriggerRejected, got {other:?}"),
    }
    Ok(())
}

/// A predicate calling a function nothing registers is refused when the
/// commit path compiles it, naming the function. The placeholder used to
/// survive compilation and fail only when an event reached it, after the
/// commit had succeeded.
#[tokio::test]
async fn predicate_unknown_function_rejected_at_commit() -> Result<()> {
    let db = db_with_audit_schema().await?;
    let (trigger, _counter) = PredicateTrigger::new(Some("nosuch.fn(event_kind) = 1"));
    register_trigger(&db, "test-predicate-unknown-fn", Arc::new(trigger))?;

    let tx = db.session().tx().await?;
    tx.execute("CREATE (:_AuditMe {x: 1})").await?;
    let err = tx
        .commit()
        .await
        .expect_err("commit must reject a predicate calling an unknown function");
    match err {
        UniError::TriggerRejected { reason, .. } => {
            assert!(reason.contains("Unknown function 'nosuch.fn'"), "{reason}");
        }
        other => panic!("expected TriggerRejected, got {other:?}"),
    }
    Ok(())
}

/// `ns.twice(x)`: doubles an integer.
struct Twice;

impl uni_plugin::traits::scalar::ScalarPluginFn for Twice {
    fn signature(&self) -> &uni_plugin::traits::scalar::FnSignature {
        use uni_plugin::traits::scalar::{ArgType, FnSignature, NullHandling};
        static SIG: std::sync::OnceLock<FnSignature> = std::sync::OnceLock::new();
        SIG.get_or_init(|| FnSignature {
            args: vec![ArgType::Primitive(arrow_schema::DataType::Int64)],
            returns: ArgType::Primitive(arrow_schema::DataType::Int64),
            volatility: datafusion::logical_expr::Volatility::Immutable,
            null_handling: NullHandling::PropagateNulls,
        })
    }

    fn invoke(
        &self,
        args: &[datafusion::logical_expr::ColumnarValue],
        rows: usize,
    ) -> Result<datafusion::logical_expr::ColumnarValue, FnError> {
        let arr = args[0]
            .clone()
            .into_array(rows)
            .map_err(|e| FnError::new(0x600, e.to_string()))?;
        let ints = arr
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .ok_or_else(|| FnError::new(0x600, "twice: expected Int64"))?;
        let out: arrow_array::Int64Array = ints.iter().map(|v| v.map(|v| v * 2)).collect();
        Ok(datafusion::logical_expr::ColumnarValue::Array(Arc::new(
            out,
        )))
    }
}

/// A plugin installed with `Uni::add_plugin` providing a trigger with
/// `predicate`, and, when `with_scalar`, the scalar `<id>.twice` it may call.
struct TriggerPluginWithPredicate {
    id: &'static str,
    predicate: &'static str,
    with_scalar: bool,
    counter: Arc<AtomicU64>,
    manifest: std::sync::OnceLock<PluginManifest>,
}

impl TriggerPluginWithPredicate {
    fn new(id: &'static str, predicate: &'static str, with_scalar: bool) -> Self {
        Self {
            id,
            predicate,
            with_scalar,
            counter: Arc::new(AtomicU64::new(0)),
            manifest: std::sync::OnceLock::new(),
        }
    }
}

impl uni_plugin::Plugin for TriggerPluginWithPredicate {
    fn manifest(&self) -> &PluginManifest {
        self.manifest.get_or_init(|| {
            let mut caps = vec![Capability::Trigger];
            let mut provides = ProvidedSurfaces {
                triggers: true,
                ..ProvidedSurfaces::default()
            };
            if self.with_scalar {
                caps.push(Capability::ScalarFn);
                provides.scalar_fns = vec![SmolStr::new("twice")];
            }
            PluginManifest {
                id: PluginId::new(self.id),
                version: "1.0.0".parse().expect("static version parses"),
                abi: AbiRange::parse("^1").expect("ABI range valid"),
                depends_on: vec![],
                capabilities: CapabilitySet::from_iter_of(caps),
                determinism: Determinism::Pure,
                side_effects: PluginSideEffects::ReadOnly,
                scope: Scope::Instance,
                hash: None,
                signature: None,
                provides,
                docs: "trigger predicate install check".to_owned(),
                metadata: std::collections::BTreeMap::new(),
            }
        })
    }

    fn register(&self, r: &mut PluginRegistrar<'_>) -> Result<(), uni_plugin::PluginError> {
        if self.with_scalar {
            r.scalar_fn(
                uni_plugin::QName::new(self.id, "twice"),
                uni_plugin::traits::scalar::ScalarPluginFn::signature(&Twice).clone(),
                Arc::new(Twice),
            )?;
        }
        let (mut trigger, _) = PredicateTrigger::new(Some(self.predicate));
        trigger.counter = Arc::clone(&self.counter);
        r.trigger(Arc::new(trigger))?;
        Ok(())
    }
}

/// `Uni::add_plugin` compiles a trigger's predicate at install: one calling an
/// unknown function refuses the plugin (`PluginRefused`, reason
/// `TriggerPredicate`), and nothing of it stays installed, so later commits
/// are unaffected.
#[tokio::test]
async fn add_plugin_refuses_a_trigger_predicate_that_does_not_compile() -> Result<()> {
    let db = db_with_audit_schema().await?;
    let baseline = db.plugin_registry().triggers().len();
    let err = db
        .add_plugin(TriggerPluginWithPredicate::new(
            "tp.bad",
            "nosuch.fn(event_kind) = 1",
            false,
        ))
        .expect_err("a trigger predicate calling an unknown function must be refused");
    match err {
        UniError::PluginRefused {
            plugin,
            reason,
            message,
        } => {
            assert_eq!(plugin, "tp.bad");
            assert_eq!(reason, uni_db::PluginRefusal::TriggerPredicate);
            assert!(
                message.contains("Unknown function 'nosuch.fn'"),
                "{message}"
            );
        }
        other => panic!("expected PluginRefused, got {other:?}"),
    }
    assert!(db.plugin(&PluginId::new("tp.bad")).is_none());
    assert_eq!(db.plugin_registry().triggers().len(), baseline);

    let tx = db.session().tx().await?;
    tx.execute("CREATE (:_AuditMe {x: 1})").await?;
    tx.commit().await?;
    Ok(())
}

/// A trigger predicate may call a scalar function its own plugin registers in
/// the same install.
#[tokio::test]
async fn a_trigger_predicate_calls_its_plugins_own_scalar() -> Result<()> {
    let db = db_with_audit_schema().await?;
    let plugin = TriggerPluginWithPredicate::new(
        "tp.own",
        "tp.own.twice(vid_or_eid) = vid_or_eid * 2 AND event_kind = 1",
        true,
    );
    let counter = Arc::clone(&plugin.counter);
    db.add_plugin(plugin)?;

    let tx = db.session().tx().await?;
    tx.execute("CREATE (:_AuditMe {x: 1})").await?;
    tx.commit().await?;
    let tx = db.session().tx().await?;
    tx.execute("MATCH (n:_AuditMe {x: 1}) SET n.x = 2").await?;
    tx.commit().await?;
    assert_eq!(
        counter.load(Ordering::SeqCst),
        1,
        "the create (event_kind 1) fires; the update does not"
    );
    Ok(())
}

/// A trigger predicate passing the `UInt8` column `event_kind` to a scalar
/// declaring `Int64` fires: the argument widens to the declared type. It was
/// handed over as `UInt8`, the function's downcast failed, and the
/// after-commit trigger silently never fired.
#[tokio::test]
async fn a_trigger_predicate_widens_event_kind_to_the_declared_type() -> Result<()> {
    let db = db_with_audit_schema().await?;
    let plugin = TriggerPluginWithPredicate::new("tp.wide", "tp.wide.twice(event_kind) = 2", true);
    let counter = Arc::clone(&plugin.counter);
    db.add_plugin(plugin)?;

    let tx = db.session().tx().await?;
    tx.execute("CREATE (:_AuditMe {x: 1})").await?;
    tx.commit().await?;
    let tx = db.session().tx().await?;
    tx.execute("MATCH (n:_AuditMe {x: 1}) SET n.x = 2").await?;
    tx.commit().await?;
    assert_eq!(
        counter.load(Ordering::SeqCst),
        1,
        "the create (event_kind 1, doubled to 2) fires; the update does not"
    );
    Ok(())
}

/// A trigger predicate passing a column whose type never converts to the
/// scalar's declared type is refused at install, naming the argument.
#[tokio::test]
async fn add_plugin_refuses_a_predicate_argument_of_an_inconvertible_type() -> Result<()> {
    let db = db_with_audit_schema().await?;
    let err = db
        .add_plugin(TriggerPluginWithPredicate::new(
            "tp.mistyped",
            "tp.mistyped.twice(label) = 2",
            true,
        ))
        .expect_err("a Utf8 column passed where Int64 is declared must be refused");
    match err {
        UniError::PluginRefused {
            reason, message, ..
        } => {
            assert_eq!(reason, uni_db::PluginRefusal::TriggerPredicate);
            assert!(
                message.contains("InvalidArgumentType") && message.contains("argument 1"),
                "{message}"
            );
        }
        other => panic!("expected PluginRefused, got {other:?}"),
    }
    Ok(())
}
