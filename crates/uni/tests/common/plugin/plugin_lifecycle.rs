// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! The native plugin lifecycle: `Uni::add_plugin` checks the manifest
//! (ABI, scope, duplicate id, dependencies), stages `register()`, runs
//! `init()`, and only then commits; `reload` follows the same order and
//! restores the old plugin on every failure; `shutdown()` runs once per
//! successful `init()`, in reverse install order, at removal, reload or
//! database teardown (primary handle only).

// Rust guideline compliant

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use arrow_schema::DataType;
use datafusion::logical_expr::{ColumnarValue, Volatility};
use datafusion::scalar::ScalarValue;
use uni_db::{DataType as UDt, PluginRefusal, Uni, UniError};
use uni_plugin::lifecycle::LifecycleState;
use uni_plugin::traits::scalar::{ArgType, FnSignature, NullHandling, ScalarPluginFn};
use uni_plugin::{
    AbiRange, Capability, CapabilitySet, Determinism, FnError, Plugin, PluginDep, PluginError,
    PluginId, PluginInitContext, PluginManifest, PluginRegistrar, PluginRegistry, ProvidedSurfaces,
    QName, Scope, SideEffects,
};

/// Shared event log: `"init:<id>"`, `"shutdown:<id>"`.
type Log = Arc<Mutex<Vec<String>>>;

fn new_log() -> Log {
    Arc::new(Mutex::new(Vec::new()))
}

fn events(log: &Log) -> Vec<String> {
    log.lock().expect("log mutex").clone()
}

fn count(log: &Log, event: &str) -> usize {
    events(log).iter().filter(|e| e.as_str() == event).count()
}

struct ConstFn(i64);

impl ScalarPluginFn for ConstFn {
    fn signature(&self) -> &FnSignature {
        static SIG: std::sync::OnceLock<FnSignature> = std::sync::OnceLock::new();
        SIG.get_or_init(sig)
    }
    fn invoke(&self, _args: &[ColumnarValue], _rows: usize) -> Result<ColumnarValue, FnError> {
        Ok(ColumnarValue::Scalar(ScalarValue::Int64(Some(self.0))))
    }
}

fn sig() -> FnSignature {
    FnSignature {
        args: vec![],
        returns: ArgType::Primitive(DataType::Int64),
        volatility: Volatility::Immutable,
        null_handling: NullHandling::PropagateNulls,
    }
}

/// Probe run inside `init()`; records what it observed.
type InitProbe = Box<dyn Fn(&PluginInitContext<'_>) + Send + Sync>;

/// A configurable native test plugin.
struct TestPlugin {
    manifest: PluginManifest,
    /// Local names of the scalar functions it registers under its id.
    fns: Vec<&'static str>,
    /// Qualified names registered verbatim (for collision tests).
    extra_qnames: Vec<QName>,
    value: i64,
    log: Log,
    fail_register: bool,
    fail_init: bool,
    init_probe: Option<InitProbe>,
}

impl TestPlugin {
    fn new(id: &str, log: &Log) -> Self {
        Self {
            manifest: PluginManifest {
                id: PluginId::new(id),
                version: "1.2.0".parse().expect("static version"),
                abi: AbiRange::parse("^1").expect("static abi"),
                depends_on: vec![],
                capabilities: CapabilitySet::from_iter_of([Capability::ScalarFn]),
                determinism: Determinism::Pure,
                side_effects: SideEffects::ReadOnly,
                scope: Scope::Instance,
                hash: None,
                signature: None,
                provides: ProvidedSurfaces::default(),
                docs: String::new(),
                metadata: BTreeMap::new(),
            },
            fns: vec!["f"],
            extra_qnames: vec![],
            value: 1,
            log: Arc::clone(log),
            fail_register: false,
            fail_init: false,
            init_probe: None,
        }
    }

    fn fns(mut self, fns: Vec<&'static str>) -> Self {
        self.fns = fns;
        self
    }

    fn value(mut self, v: i64) -> Self {
        self.value = v;
        self
    }

    fn depends_on(mut self, id: &str, req: &str) -> Self {
        self.manifest
            .depends_on
            .push(PluginDep::new(PluginId::new(id), req));
        self
    }

    fn abi(mut self, abi: &str) -> Self {
        self.manifest.abi = AbiRange::parse(abi).expect("abi range");
        self
    }

    fn scope(mut self, scope: Scope) -> Self {
        self.manifest.scope = scope;
        self
    }

    fn fail_register(mut self) -> Self {
        self.fail_register = true;
        self
    }

    fn fail_init(mut self) -> Self {
        self.fail_init = true;
        self
    }

    fn extra_qname(mut self, q: QName) -> Self {
        self.extra_qnames.push(q);
        self
    }

    fn init_probe(mut self, p: InitProbe) -> Self {
        self.init_probe = Some(p);
        self
    }
}

impl Plugin for TestPlugin {
    fn manifest(&self) -> &PluginManifest {
        &self.manifest
    }

    fn register(&self, r: &mut PluginRegistrar<'_>) -> Result<(), PluginError> {
        if self.fail_register {
            return Err(PluginError::internal("register refused by test"));
        }
        let id = self.manifest.id.as_str().to_owned();
        for f in &self.fns {
            r.scalar_fn(
                QName::new(id.clone(), *f),
                sig(),
                Arc::new(ConstFn(self.value)),
            )?;
        }
        for q in &self.extra_qnames {
            r.scalar_fn(q.clone(), sig(), Arc::new(ConstFn(self.value)))?;
        }
        Ok(())
    }

    fn init(&self, cx: &PluginInitContext<'_>) -> Result<(), PluginError> {
        if let Some(p) = &self.init_probe {
            p(cx);
        }
        self.log
            .lock()
            .expect("log mutex")
            .push(format!("init:{}", self.manifest.id));
        if self.fail_init {
            return Err(PluginError::internal("init refused by test"));
        }
        Ok(())
    }

    fn shutdown(&self) {
        self.log
            .lock()
            .expect("log mutex")
            .push(format!("shutdown:{}", self.manifest.id));
    }
}

fn registered(db: &Uni, ns: &str, local: &str) -> bool {
    db.plugin_registry()
        .scalar_fn(&QName::new(ns, local))
        .is_some()
}

async fn call_value(db: &Uni, expr: &str) -> anyhow::Result<i64> {
    let rows = db.session().query(&format!("RETURN {expr} AS v")).await?;
    Ok(rows.rows()[0].get::<i64>("v")?)
}

fn refusal(err: &UniError) -> Option<PluginRefusal> {
    match err {
        UniError::PluginRefused { reason, .. } => Some(*reason),
        _ => None,
    }
}

// ── verify-first repros ─────────────────────────────────────────────────

/// A second `add_plugin` with an id already installed is refused, and the
/// first plugin stays installed and serving.
#[tokio::test]
async fn add_plugin_refuses_duplicate_plugin_id() -> anyhow::Result<()> {
    let db = Uni::in_memory().build().await?;
    let log = new_log();
    db.add_plugin(TestPlugin::new("lcdup", &log).fns(vec!["a"]))?;
    let err = db
        .add_plugin(TestPlugin::new("lcdup", &log).fns(vec!["b"]))
        .expect_err("a second plugin under an installed id must be refused");
    assert_eq!(
        refusal(&err),
        Some(PluginRefusal::AlreadyInstalled),
        "got {err:?}"
    );
    assert!(
        registered(&db, "lcdup", "a"),
        "the first plugin keeps serving"
    );
    assert!(
        !registered(&db, "lcdup", "b"),
        "nothing from the refused plugin is registered"
    );
    assert_eq!(db.plugins().len(), 1);
    Ok(())
}

/// A reload whose new `register()` fails leaves the old plugin registered
/// and `Active`, under its old generation.
#[tokio::test]
async fn reload_register_failure_restores_old_plugin() -> anyhow::Result<()> {
    let db = Uni::in_memory().build().await?;
    let log = new_log();
    db.add_plugin(TestPlugin::new("lcrel", &log).value(7))?;
    let handle = db.plugin(&PluginId::new("lcrel")).expect("installed");

    let err = db.reload(&handle, TestPlugin::new("lcrel", &log).fail_register());
    assert!(err.is_err(), "a failing register() refuses the reload");

    assert!(registered(&db, "lcrel", "f"), "old registrations restored");
    assert_eq!(call_value(&db, "lcrel.f()").await?, 7);
    let (_, h, state) = db
        .plugins()
        .into_iter()
        .find(|(id, _, _)| id.as_str() == "lcrel")
        .expect("still listed");
    assert_eq!(state, LifecycleState::Active);
    assert_eq!(h.generation, handle.generation);
    assert_eq!(count(&log, "shutdown:lcrel"), 0, "old plugin not shut down");
    Ok(())
}

// ── init ────────────────────────────────────────────────────────────────

#[tokio::test]
async fn add_plugin_runs_init_once_with_effective_caps() -> anyhow::Result<()> {
    let db = Uni::in_memory().build().await?;
    let log = new_log();
    let seen: Arc<Mutex<Option<(String, bool)>>> = Arc::new(Mutex::new(None));
    let seen2 = Arc::clone(&seen);
    db.add_plugin(
        TestPlugin::new("lcinit", &log).init_probe(Box::new(move |cx| {
            *seen2.lock().expect("mutex") = Some((
                cx.plugin_id.as_str().to_owned(),
                cx.effective_caps.contains_variant(&Capability::ScalarFn),
            ));
        })),
    )?;
    assert_eq!(count(&log, "init:lcinit"), 1);
    assert_eq!(
        seen.lock().expect("mutex").clone(),
        Some(("lcinit".to_owned(), true))
    );
    Ok(())
}

#[tokio::test]
async fn failing_init_refuses_load_and_registers_nothing() -> anyhow::Result<()> {
    let db = Uni::in_memory().build().await?;
    let log = new_log();
    let err = db
        .add_plugin(TestPlugin::new("lcfail", &log).fail_init())
        .expect_err("a failing init() refuses the install");
    assert_eq!(
        refusal(&err),
        Some(PluginRefusal::InitFailed),
        "got {err:?}"
    );
    assert!(err.to_string().contains("init refused by test"), "{err}");
    assert!(db.plugin(&PluginId::new("lcfail")).is_none());
    assert!(!registered(&db, "lcfail", "f"));
    assert!(
        db.session().query("RETURN lcfail.f() AS v").await.is_err(),
        "the function must not resolve"
    );
    assert_eq!(count(&log, "shutdown:lcfail"), 0, "no init succeeded");
    // The id is free again.
    db.add_plugin(TestPlugin::new("lcfail", &log))?;
    assert!(registered(&db, "lcfail", "f"));
    Ok(())
}

/// `init()` runs before the plugin's registrations become visible.
#[tokio::test]
async fn init_runs_before_registrations_are_visible() -> anyhow::Result<()> {
    let db = Uni::in_memory().build().await?;
    let log = new_log();
    let registry: Arc<PluginRegistry> = Arc::clone(db.plugin_registry());
    let observed: Arc<Mutex<Vec<bool>>> = Arc::new(Mutex::new(Vec::new()));
    let obs2 = Arc::clone(&observed);
    db.add_plugin(
        TestPlugin::new("lcvis", &log).init_probe(Box::new(move |_| {
            obs2.lock()
                .expect("mutex")
                .push(registry.scalar_fn(&QName::new("lcvis", "f")).is_some());
        })),
    )?;
    assert_eq!(*observed.lock().expect("mutex"), vec![false]);
    assert!(registered(&db, "lcvis", "f"));
    Ok(())
}

/// A commit failure after a successful `init()` pairs it with `shutdown()`.
#[tokio::test]
async fn commit_failure_after_init_runs_shutdown() -> anyhow::Result<()> {
    let db = Uni::in_memory().build().await?;
    let log = new_log();
    let shared = QName::new(QName::BUILTIN_NS, "lc_collide_probe");
    db.add_plugin(TestPlugin::new("lccol1", &log).extra_qname(shared.clone()))?;
    let err = db
        .add_plugin(TestPlugin::new("lccol2", &log).extra_qname(shared))
        .expect_err("a qname collision refuses the install");
    assert!(err.to_string().contains("duplicate"), "{err}");
    assert_eq!(count(&log, "init:lccol2"), 1);
    assert_eq!(
        count(&log, "shutdown:lccol2"),
        1,
        "init paired with shutdown"
    );
    assert!(db.plugin(&PluginId::new("lccol2")).is_none());
    assert!(!registered(&db, "lccol2", "f"));
    Ok(())
}

#[tokio::test]
async fn reload_runs_new_init_and_rolls_back_on_init_failure() -> anyhow::Result<()> {
    let db = Uni::in_memory().build().await?;
    let log = new_log();
    db.add_plugin(TestPlugin::new("lcri", &log).value(1))?;
    let handle = db.plugin(&PluginId::new("lcri")).expect("installed");

    let err = db
        .reload(&handle, TestPlugin::new("lcri", &log).value(2).fail_init())
        .expect_err("a failing init() refuses the reload");
    assert_eq!(
        refusal(&err),
        Some(PluginRefusal::InitFailed),
        "got {err:?}"
    );
    assert_eq!(call_value(&db, "lcri.f()").await?, 1, "old plugin serves");
    let h = db.plugin(&PluginId::new("lcri")).expect("still installed");
    assert_eq!(h.generation, handle.generation);
    assert_eq!(count(&log, "shutdown:lcri"), 0);

    // A good reload runs the new init and shuts the old instance down.
    let h2 = db.reload(&h, TestPlugin::new("lcri", &log).value(3))?;
    assert_eq!(h2.generation, handle.generation + 1);
    assert_eq!(call_value(&db, "lcri.f()").await?, 3);
    assert_eq!(count(&log, "init:lcri"), 3);
    assert_eq!(count(&log, "shutdown:lcri"), 1);
    Ok(())
}

// ── teardown ────────────────────────────────────────────────────────────

#[tokio::test]
async fn shutdown_runs_on_db_shutdown_in_reverse_install_order() -> anyhow::Result<()> {
    let db = Uni::in_memory().build().await?;
    let log = new_log();
    db.add_plugin(TestPlugin::new("lcorda", &log))?;
    db.add_plugin(TestPlugin::new("lcordb", &log).depends_on("lcorda", "^1"))?;
    db.add_plugin(TestPlugin::new("lcordc", &log))?;
    db.shutdown().await?;
    let shutdowns: Vec<String> = events(&log)
        .into_iter()
        .filter(|e| e.starts_with("shutdown:"))
        .collect();
    assert_eq!(
        shutdowns,
        vec!["shutdown:lcordc", "shutdown:lcordb", "shutdown:lcorda"]
    );
    Ok(())
}

#[tokio::test]
async fn shutdown_runs_exactly_once_after_shutdown_in_place_then_drop() -> anyhow::Result<()> {
    let log = new_log();
    {
        let db = Uni::in_memory().build().await?;
        db.add_plugin(TestPlugin::new("lconce", &log))?;
        db.shutdown_in_place().await?;
        assert_eq!(count(&log, "shutdown:lconce"), 1);
        assert!(db.plugins().is_empty(), "teardown unlists the plugins");
    }
    assert_eq!(count(&log, "shutdown:lconce"), 1, "drop does not repeat it");
    Ok(())
}

#[tokio::test]
async fn shutdown_runs_when_the_database_is_dropped() -> anyhow::Result<()> {
    let log = new_log();
    {
        let db = Uni::in_memory().build().await?;
        db.add_plugin(TestPlugin::new("lcdrop", &log))?;
    }
    assert_eq!(count(&log, "shutdown:lcdrop"), 1);
    Ok(())
}

/// A panicking `shutdown()` does not stop the others from running.
#[tokio::test]
async fn panicking_shutdown_is_contained() -> anyhow::Result<()> {
    struct Panicky(PluginManifest);
    impl Plugin for Panicky {
        fn manifest(&self) -> &PluginManifest {
            &self.0
        }
        fn register(&self, _r: &mut PluginRegistrar<'_>) -> Result<(), PluginError> {
            Ok(())
        }
        fn shutdown(&self) {
            panic!("shutdown panic from test");
        }
    }
    let log = new_log();
    let db = Uni::in_memory().build().await?;
    db.add_plugin(TestPlugin::new("lcpa", &log))?;
    let mut m = TestPlugin::new("lcpb", &log).manifest;
    m.capabilities = CapabilitySet::new();
    db.add_plugin(Panicky(m))?;
    db.shutdown_in_place().await?;
    assert_eq!(count(&log, "shutdown:lcpa"), 1);
    Ok(())
}

#[tokio::test]
async fn dropping_fork_session_does_not_shut_down_plugins() -> anyhow::Result<()> {
    let log = new_log();
    {
        let db = Uni::temporary().build().await?;
        db.schema()
            .label("P")
            .property("name", UDt::String)
            .apply()
            .await?;
        let s = db.session();
        let tx = s.tx().await?;
        tx.execute("CREATE (:P {name: 'x'})").await?;
        tx.commit().await?;
        db.flush().await?;
        db.add_plugin(TestPlugin::new("lcfork", &log).value(5))?;
        {
            let fork = s.fork("lc_f").await?;
            let rows = fork.query("RETURN lcfork.f() AS v").await?;
            assert_eq!(rows.rows()[0].get::<i64>("v")?, 5);
        }
        assert_eq!(count(&log, "shutdown:lcfork"), 0, "fork drop keeps plugins");
        assert_eq!(call_value(&db, "lcfork.f()").await?, 5);
    }
    assert_eq!(count(&log, "shutdown:lcfork"), 1);
    Ok(())
}

// ── manifest checks ─────────────────────────────────────────────────────

#[tokio::test]
async fn add_plugin_refuses_missing_dependency() -> anyhow::Result<()> {
    let db = Uni::in_memory().build().await?;
    let log = new_log();
    let err = db
        .add_plugin(TestPlugin::new("lcdepb", &log).depends_on("lcdepa", "^1"))
        .expect_err("a missing dependency refuses the install");
    assert_eq!(
        refusal(&err),
        Some(PluginRefusal::DependencyMissing),
        "got {err:?}"
    );
    assert!(err.to_string().contains("lcdepa"), "{err}");
    assert_eq!(count(&log, "init:lcdepb"), 0);

    // Installed but at a version outside the requirement.
    db.add_plugin(TestPlugin::new("lcdepa", &log))?;
    let err = db
        .add_plugin(TestPlugin::new("lcdepb", &log).depends_on("lcdepa", "^2"))
        .expect_err("an unsatisfied version requirement refuses the install");
    assert_eq!(refusal(&err), Some(PluginRefusal::DependencyMissing));

    db.add_plugin(TestPlugin::new("lcdepb", &log).depends_on("lcdepa", "^1"))?;
    Ok(())
}

#[tokio::test]
async fn optional_dependency_may_be_absent() -> anyhow::Result<()> {
    let db = Uni::in_memory().build().await?;
    let log = new_log();
    let mut p = TestPlugin::new("lcopt", &log);
    let mut dep = PluginDep::new(PluginId::new("lcnothere"), "^1");
    dep.optional = true;
    p.manifest.depends_on.push(dep);
    db.add_plugin(p)?;
    Ok(())
}

#[tokio::test]
async fn remove_plugin_refuses_while_dependents_installed() -> anyhow::Result<()> {
    let db = Uni::in_memory().build().await?;
    let log = new_log();
    db.add_plugin(TestPlugin::new("lcrma", &log))?;
    db.add_plugin(TestPlugin::new("lcrmb", &log).depends_on("lcrma", "^1"))?;
    let ha = db.plugin(&PluginId::new("lcrma")).expect("installed");
    let err = db
        .remove_plugin(&ha)
        .expect_err("removal refused while a dependent is installed");
    assert_eq!(refusal(&err), Some(PluginRefusal::InUse), "got {err:?}");
    assert!(err.to_string().contains("lcrmb"), "{err}");
    assert!(registered(&db, "lcrma", "f"));
    assert_eq!(count(&log, "shutdown:lcrma"), 0);

    let hb = db.plugin(&PluginId::new("lcrmb")).expect("installed");
    db.remove_plugin(&hb)?;
    db.remove_plugin(&ha)?;
    assert_eq!(count(&log, "shutdown:lcrma"), 1);
    Ok(())
}

#[tokio::test]
async fn add_plugin_refuses_unsupported_abi() -> anyhow::Result<()> {
    let db = Uni::in_memory().build().await?;
    let log = new_log();
    let err = db
        .add_plugin(TestPlugin::new("lcabi", &log).abi("^99"))
        .expect_err("an unsupported ABI refuses the install");
    assert_eq!(
        refusal(&err),
        Some(PluginRefusal::AbiUnsupported),
        "got {err:?}"
    );
    assert!(!registered(&db, "lcabi", "f"));
    Ok(())
}

#[tokio::test]
async fn add_plugin_refuses_session_scope() -> anyhow::Result<()> {
    let db = Uni::in_memory().build().await?;
    let log = new_log();
    let err = db
        .add_plugin(TestPlugin::new("lcscope", &log).scope(Scope::Session))
        .expect_err("a session-scoped manifest cannot be installed instance-wide");
    assert_eq!(
        refusal(&err),
        Some(PluginRefusal::ScopeUnsupported),
        "got {err:?}"
    );
    assert!(!registered(&db, "lcscope", "f"));
    Ok(())
}

// ── guest loads are tracked ─────────────────────────────────────────────

#[cfg(feature = "rhai-plugins")]
#[tokio::test]
async fn remove_plugin_unloads_rhai_plugin() -> anyhow::Result<()> {
    let db = Uni::in_memory().build().await?;
    let script = r#"
        fn uni_manifest() {
            #{
                id: "lcrhai",
                version: "0.1.0",
                determinism: "pure",
                scalar_fns: [ #{ name: "twice", args: ["int"], returns: "int" } ],
            }
        }
        fn twice(x) { x * 2 }
    "#;
    let loader = uni_plugin_rhai::RhaiLoader::new();
    let caps = CapabilitySet::from_iter_of([Capability::ScalarFn]);
    db.load_rhai_plugin(&loader, script, &caps)?;
    let h = db
        .plugin(&PluginId::new("lcrhai"))
        .expect("a guest load is listed");
    assert!(
        db.plugins()
            .iter()
            .any(|(id, _, _)| id.as_str() == "lcrhai")
    );
    assert_eq!(call_value(&db, "lcrhai.twice(4)").await?, 8);

    // A second load of the same id is refused like a native duplicate.
    let err = db
        .load_rhai_plugin(&loader, script, &caps)
        .expect_err("duplicate guest id refused");
    assert_eq!(refusal(&err), Some(PluginRefusal::AlreadyInstalled));

    db.remove_plugin(&h)?;
    assert!(db.plugin(&PluginId::new("lcrhai")).is_none());
    assert!(!registered(&db, "lcrhai", "twice"));

    // A guest cannot be reloaded with a native object.
    db.load_rhai_plugin(&loader, script, &caps)?;
    let h = db.plugin(&PluginId::new("lcrhai")).expect("listed");
    let log = new_log();
    let err = db
        .reload(&h, TestPlugin::new("lcrhai", &log))
        .expect_err("guest reload refused");
    assert_eq!(refusal(&err), Some(PluginRefusal::GuestReload), "{err:?}");
    assert!(registered(&db, "lcrhai", "twice"));
    Ok(())
}
