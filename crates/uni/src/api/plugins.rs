// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Database-level plugin install, reload, and dynamic-language loading.
//!
//! Holds the registrar plumbing shared by every loader, the built-in
//! plugin bootstrap run at `Uni::build()` time, the [`UniPluginEntry`]
//! record `UniInner.plugins` tracks, and the `Uni` methods that install,
//! enumerate, reload, remove, and dynamically load plugins.

use std::sync::Arc;

use uni_common::{PluginRefusal, Result, UniError};

use crate::api::Uni;

/// Map a [`uni_plugin::PluginError`] to a [`UniError`] for user-facing
/// surfaces (`Uni::add_plugin` and the loaders).
///
/// Refusals with a [`PluginRefusal`] of their own (an unsupported surface, a
/// manifest that disagrees with its registrations, an unsupported ABI, an
/// unmet dependency) become [`UniError::PluginRefused`]; every other variant
/// is [`UniError::InvalidArgument`], whose `Display` keeps the plugin id and
/// capability detail.
pub(crate) fn plugin_err_to_uni(e: uni_plugin::PluginError) -> UniError {
    use uni_plugin::PluginError as E;
    let refused = |plugin: &str, reason, e: &E| UniError::PluginRefused {
        plugin: plugin.to_owned(),
        reason,
        message: e.to_string(),
    };
    match &e {
        E::SurfaceUnsupported { plugin, .. } => {
            refused(plugin, PluginRefusal::SurfaceUnsupported, &e)
        }
        E::ManifestMismatch { plugin, .. } => refused(plugin, PluginRefusal::ManifestMismatch, &e),
        E::AbiUnsupported { plugin, .. } => refused(plugin, PluginRefusal::AbiUnsupported, &e),
        E::DependencyMissing { dependent, .. } => {
            refused(dependent, PluginRefusal::DependencyMissing, &e)
        }
        _ => UniError::InvalidArgument {
            arg: "plugin".to_string(),
            message: e.to_string(),
        },
    }
}

/// A [`UniError::PluginRefused`].
fn refused(plugin: &uni_plugin::PluginId, reason: PluginRefusal, message: String) -> UniError {
    UniError::PluginRefused {
        plugin: plugin.to_string(),
        reason,
        message,
    }
}

/// Map a [`uni_plugin_pyo3::PyPluginError`] to a [`UniError`] for the
/// Python loader surfaces (`Uni::load_python_plugin` /
/// `Session::add_python_plugin`). `arg` names the offending input so the
/// [`UniError::InvalidArgument`] payload points at the caller's parameter.
#[cfg(feature = "pyo3-plugins")]
pub(crate) fn py_plugin_err_to_uni(
    arg: &'static str,
    e: uni_plugin_pyo3::PyPluginError,
) -> UniError {
    match e {
        uni_plugin_pyo3::PyPluginError::PythonException {
            qname,
            message,
            traceback,
        } => UniError::InvalidArgument {
            arg: arg.to_owned(),
            message: format!("python exception in {qname}: {message}\n{traceback}"),
        },
        uni_plugin_pyo3::PyPluginError::ManifestInvalid(m) => UniError::InvalidArgument {
            arg: arg.to_owned(),
            message: format!("python plugin manifest: {m}"),
        },
        uni_plugin_pyo3::PyPluginError::ArrowConversion(m) => UniError::InvalidArgument {
            arg: arg.to_owned(),
            message: format!("python plugin arrow conversion: {m}"),
        },
        other => UniError::Internal(anyhow::anyhow!(other.to_string())),
    }
}

/// Run a plugin-loader pass under a freshly-built placeholder registrar.
///
/// Every loader (`load_wasm_extism` / `load_wasm_component` /
/// `load_rhai_plugin` / `load_python_plugin`, plus the session-scoped
/// Python add/finalize paths) follows the same dance: construct a
/// [`uni_plugin::PluginRegistrar`] under a placeholder plugin id (the loader
/// rewrites the real id from the manifest), run the loader's `load*` call,
/// let `before_commit` refuse the load by its real id, then atomically
/// commit the staged registrations into `registry`.
///
/// `f` performs the loader-specific `load*` call and maps the loader's
/// error enum to a [`UniError`] — that mapping stays at the call site so
/// each loader preserves its exact error-variant handling. This helper
/// only owns the placeholder/registrar construction and the final commit.
/// Returns the loader's outcome and the id the registrations committed
/// under.
pub(crate) fn with_loading_registrar<T>(
    registry: &Arc<uni_plugin::PluginRegistry>,
    custom: &std::sync::RwLock<uni_query::CustomFunctionRegistry>,
    placeholder: &str,
    caps: &uni_plugin::CapabilitySet,
    f: impl FnOnce(&mut uni_plugin::PluginRegistrar) -> Result<T>,
    before_commit: impl FnOnce(&uni_plugin::PluginId) -> Result<()>,
) -> Result<(T, uni_plugin::PluginId)> {
    use uni_plugin::{PluginId, PluginRegistrar};
    let mut r = PluginRegistrar::new(PluginId::new(placeholder), caps, registry);
    let outcome = f(&mut r)?;
    let plugin_id = r.plugin_id().clone();
    before_commit(&plugin_id)?;
    let triggers = r.staged_triggers().to_vec();
    r.commit_to_registry().map_err(plugin_err_to_uni)?;
    if let Err(e) = check_committed_triggers(&plugin_id, &triggers, registry, custom) {
        registry.remove_plugin(&plugin_id);
        return Err(e);
    }
    Ok((outcome, plugin_id))
}

/// Compile the predicate of every trigger in `triggers` (those a registrar
/// staged for `plugin`, now committed) against `registry` and the
/// `db.functions()` registry `custom`, as the commit path's trigger router
/// will.
///
/// Every install path (the dynamic loaders and native `add_plugin` /
/// `reload`) calls this right after its commit and takes the plugin back out
/// when it fails, so a trigger whose predicate does not compile (a syntax
/// error, a reference outside the event row, a call to a function nothing
/// registers) refuses the install with `PluginRefused`
/// ([`PluginRefusal::TriggerPredicate`]) instead of failing every later commit
/// with `TriggerRejected`, or, for an unknown function, failing only when an
/// event reaches it. It runs after the commit so a predicate may call a scalar
/// function the same plugin registers.
fn check_committed_triggers(
    plugin: &uni_plugin::PluginId,
    triggers: &[Arc<dyn uni_plugin::traits::trigger::TriggerPlugin>],
    registry: &uni_plugin::PluginRegistry,
    custom: &std::sync::RwLock<uni_query::CustomFunctionRegistry>,
) -> Result<()> {
    if triggers
        .iter()
        .all(|t| t.subscription().predicate_source.is_none())
    {
        return Ok(());
    }
    let custom = custom.read().map_err(|_| {
        UniError::Internal(anyhow::anyhow!("custom function registry lock poisoned"))
    })?;
    for trigger in triggers {
        let subscription = trigger.subscription();
        let Some(source) = subscription.predicate_source.as_deref() else {
            continue;
        };
        uni_plugin_host::triggers::check_predicate(source, registry, &custom).map_err(
            |reason| {
                let trigger = subscription.docs.lines().next().unwrap_or_default();
                UniError::PluginRefused {
                    plugin: plugin.to_string(),
                    reason: PluginRefusal::TriggerPredicate,
                    message: format!(
                        "plugin `{plugin}` was not installed: its trigger `{trigger}` has a \
                     predicate_source `{source}` that does not compile: {reason}. Fix the \
                     predicate, or register the function it calls first"
                    ),
                }
            },
        )?;
    }
    Ok(())
}

/// The mode the procedure `name` is registered with in `registry`, or `None`
/// when it is not registered there.
///
/// Resolved as dispatch resolves it (`ProcedureRegistry::resolve_user_procedure`):
/// every namespace split ([`uni_plugin::QName::candidate_splits`]), then the
/// name without its `uni.` prefix under each built-in plugin's namespace.
/// The built-in plugins register first-dot names (`uni` + `nlp.extract`) or
/// names reached only through that prefix (`custom` + `plugin.declareTrigger`,
/// called as `uni.plugin.declareTrigger`), and a last-dot `QName::parse`
/// finds none of them. The read-only gate and the authorization verbs used
/// `parse`, so they classified every such procedure as unregistered, and a
/// read-only query ran the write ones.
pub(crate) fn registered_procedure_mode(
    registry: &uni_plugin::PluginRegistry,
    name: &str,
) -> Option<uni_plugin::traits::procedure::ProcedureMode> {
    uni_query::user_procedure_in(registry, name).map(|e| e.signature.mode)
}

/// The mode of `name` for a statement run with `plugins`: its session
/// registry's, unless that is `Read` (or absent) and the instance registry
/// holds a more privileged one ([`effective_procedure_mode`]); `None` when
/// neither holds it.
///
/// Every gate that classifies a procedure (the read-only gate, the
/// authorization verbs, the Locy refusals) reads modes through this.
pub(crate) fn procedure_mode(
    plugins: &uni_query::PluginContext,
    name: &str,
) -> Option<uni_plugin::traits::procedure::ProcedureMode> {
    effective_procedure_mode(
        plugins
            .session
            .as_deref()
            .and_then(|r| registered_procedure_mode(r, name)),
        plugins
            .instance
            .as_deref()
            .and_then(|r| registered_procedure_mode(r, name)),
    )
}

/// Whether `name` resolves, for a statement run with `plugins`, to a
/// procedure whose mode is not `Read` ([`procedure_mode`]).
pub(crate) fn procedure_is_write(plugins: &uni_query::PluginContext, name: &str) -> bool {
    use uni_plugin::traits::procedure::ProcedureMode;
    procedure_mode(plugins, name).is_some_and(|mode| !matches!(mode, ProcedureMode::Read))
}

/// The side effects declared by the procedure `name` resolves to for a
/// statement run with `plugins`: the session registry's entry first, then
/// the instance registry's ([`uni_query::resolve_plugin`]), the procedure
/// dispatch would run. `None` when neither holds it.
pub(crate) fn procedure_side_effects(
    plugins: &uni_query::PluginContext,
    name: &str,
) -> Option<uni_plugin::SideEffects> {
    uni_query::resolve_plugin(plugins.session.clone(), plugins.instance.clone(), |r| {
        uni_query::user_procedure_in(r, name)
    })
    .map(|e| e.signature.side_effects)
}

/// The mode of a procedure registered in a session's registry (`session`)
/// and/or the instance registry (`instance`), as one statement on that
/// session sees it: the session's, unless that is `Read` and the instance
/// registry holds a more privileged one; `None` when neither holds it.
pub(crate) fn effective_procedure_mode(
    session: Option<uni_plugin::traits::procedure::ProcedureMode>,
    instance: Option<uni_plugin::traits::procedure::ProcedureMode>,
) -> Option<uni_plugin::traits::procedure::ProcedureMode> {
    use uni_plugin::traits::procedure::ProcedureMode;
    match (session, instance) {
        (Some(ProcedureMode::Read), Some(other)) => Some(other),
        (Some(mode), _) => Some(mode),
        (None, other) => other,
    }
}

/// The mode of `name` for the statement running now: [`procedure_mode`] over
/// the registries in scope (the task-locals its entry point installed), with
/// `instance` as the fallback when none is installed.
///
/// The Locy gates (the session-level refusal of schema and administrative
/// procedures, the authorization verbs) use it, so a procedure registered on
/// the session is classified as `session.query` would classify it.
pub(crate) fn scoped_procedure_mode(
    instance: &Arc<uni_plugin::PluginRegistry>,
    name: &str,
) -> Option<uni_plugin::traits::procedure::ProcedureMode> {
    let mut plugins = uni_query::PluginContext::current();
    if plugins.instance.is_none() {
        plugins.instance = Some(Arc::clone(instance));
    }
    procedure_mode(&plugins, name)
}

/// Register the framework-wide built-in plugins into a fresh
/// `PluginRegistry`. Called once at `Uni::build()` time.
///
/// - `BuiltinPlugin` is always registered (closed-enum replacement
///   infrastructure: Locy aggregates, storage backends, CRDTs, collations,
///   hooks, logical types, plus a handful of system procedures).
/// - `ApocCorePlugin` is registered when the `apoc-core` cargo feature is
///   on (default). Library embedders who don't want APOC content disable
///   the feature.
///
/// The `Plugin`-typed built-ins go through the same stage → check manifest →
/// init → commit order as `Uni::add_plugin`; they are returned so teardown
/// pairs each `init` with a `shutdown`.
pub(crate) fn register_builtin_plugins(
    registry: &Arc<uni_plugin::PluginRegistry>,
    data_path: Option<&std::path::Path>,
    custom_functions: &Arc<std::sync::RwLock<uni_query::CustomFunctionRegistry>>,
) -> std::result::Result<BuiltinInstall, uni_plugin::PluginError> {
    use uni_plugin::{Plugin, PluginRegistrar};

    let mut installed: Vec<Arc<dyn Plugin>> = Vec::new();

    // BuiltinPlugin — always.
    installed.push(install_builtin(
        Arc::new(uni_plugin_builtin::BuiltinPlugin::new()),
        registry,
    )?);

    // ApocCorePlugin — feature-gated, default-on.
    #[cfg(feature = "apoc-core")]
    installed.push(install_builtin(
        Arc::new(uni_plugin_apoc_core::ApocCorePlugin::new()),
        registry,
    )?);

    // Host-coupled built-in procedures (uni.schema.*, uni.vector.query,
    // uni.fts.query, uni.search, uni.algo.*). These live in `uni-query`
    // rather than `uni-plugin-builtin` because they depend on
    // `uni-store` / `uni-algo` types that the latter cannot reach
    // without inverting the crate layering.
    {
        use uni_plugin::{Capability, CapabilitySet, PluginId};

        let plugin_id = PluginId::new("uni");
        let caps = CapabilitySet::from_iter_of([
            Capability::Procedure,
            Capability::ProcedureSchema,
            // M11: background-job registration gate. The three built-in
            // maintenance jobs (`uni.system.ttl_sweep` /
            // `statistics_refresh` / `compaction`) register through
            // this plugin id; the registrar's variant-match treats any
            // `BackgroundJob` cap as sufficient regardless of
            // `max_concurrent`.
            Capability::BackgroundJob { max_concurrent: 0 },
        ]);
        let mut caps = caps;
        // M5c.1: this block also registers `AlgorithmProvider`s so the
        // `Capability::Algorithm` must be in scope. The host's "uni"
        // plugin owns both procedure registrations (`uni.algo.*`
        // adapters) and the AlgorithmProvider chain.
        caps.insert(Capability::Algorithm);
        // GraphView (P0): the first-party `uni.algo.reachability`
        // provider reaches topology through `AlgorithmHost::project`,
        // which is gated on `HostQuery`. Grant it read-only, unscoped so
        // the built-in provider passes its own gate; third-party plugins
        // must declare `HostQuery` in their manifest to earn the same.
        caps.insert(Capability::HostQuery {
            read_only: true,
            scopes: Vec::new(),
        });
        // GraphCompute (Phase 1): the first-party `uni.algo.gcpagerank`
        // provider drives the coarse kernel catalog, gated on
        // `Capability::GraphCompute` (orthogonal to the `HostQuery` gate on
        // `project`). Third-party plugins must declare `graph-compute` in
        // their manifest to earn the same.
        caps.insert(Capability::GraphCompute);
        let mut r = PluginRegistrar::new(plugin_id, &caps, registry);
        let algo_registry: Arc<uni_algo::algo::AlgorithmRegistry> =
            Arc::new(uni_algo::algo::AlgorithmRegistry::new());
        uni_query::procedures_plugin::register_into(&mut r, Some(&algo_registry))?;
        // M5c.1: register each algorithm as a phased `AlgorithmProvider`
        // so consumers can `registry.iter_algorithms()` /
        // `registry.algorithm(qname)`. The static `AlgorithmRegistry`
        // path above is the M4 adapter and stays in place during M5c.1
        // — both surfaces resolve to the same underlying `AlgoProcedure`
        // impls.
        uni_plugin_builtin::algorithms::register_into(&mut r)?;
        // M11: the three built-in maintenance jobs (`ttl_sweep`,
        // `statistics_refresh`, `compaction`). The host scheduler
        // driver in `crates/uni/src/scheduler.rs` looks each up by
        // qname and dispatches per its `Schedule::Periodic` interval.
        uni_plugin_builtin::background_jobs::register_into(&mut r)?;
        r.commit_to_registry()?;
    }

    // CustomPlugin — apoc.custom-style meta-plugin always-on. Exposes
    // `uni.plugin.declareFunction/Procedure/Aggregate/Trigger` plus
    // `listDeclared` / `dropDeclared`. The plugin holds a shared
    // `Arc<PluginRegistry>` so its declare* procedures can register
    // new scalar functions at runtime; persistence rides through
    // `SystemLabelPersistence` (M11 A.2) when the instance has a
    // local data directory, else `NullPersistence` (in-memory /
    // object-store-backed instances).
    let (persistence, cypher_sink) = crate::persistence::persistence_for_data_path(data_path);
    {
        let synthesizer: Arc<dyn uni_plugin_custom::ProcedureBodySynthesizer> =
            Arc::new(crate::synthetic_procedure::CypherProcedureSynthesizer::new());
        // WS-A — trigger synthesizer so `declareTrigger` installs a real
        // `TriggerPlugin` that fires on the commit path.
        let trigger_synthesizer: Arc<dyn uni_plugin_custom::TriggerBodySynthesizer> = Arc::new(
            crate::synthetic_trigger::CypherTriggerSynthesizer::new()
                .with_custom_functions(Arc::clone(custom_functions)),
        );
        let plugin = uni_plugin_custom::CustomPlugin::new(Arc::clone(registry), persistence)
            .map_err(|e| uni_plugin::PluginError::internal(format!("uni-plugin-custom: {e}")))?
            .with_procedure_synthesizer(synthesizer)
            .with_trigger_synthesizer(trigger_synthesizer);
        plugin.reactivate_into_registry().map_err(|e| {
            uni_plugin::PluginError::internal(format!("uni-plugin-custom reactivate: {e}"))
        })?;
        installed.push(install_builtin(Arc::new(plugin), registry)?);
    }

    Ok(BuiltinInstall {
        cypher_sink,
        plugins: installed,
    })
}

/// What [`register_builtin_plugins`] installed.
pub(crate) struct BuiltinInstall {
    /// The declared-plugin persistence sink, when the instance has a local
    /// data directory.
    pub(crate) cypher_sink: Option<Arc<crate::persistence::LazyCypherSink>>,
    /// The `Plugin`-typed built-ins, in install order, for teardown.
    pub(crate) plugins: Vec<Arc<dyn uni_plugin::Plugin>>,
}

/// Install one built-in: stage `register()`, check the manifest against the
/// staged registrations, `init()`, commit.
fn install_builtin(
    plugin: Arc<dyn uni_plugin::Plugin>,
    registry: &Arc<uni_plugin::PluginRegistry>,
) -> std::result::Result<Arc<dyn uni_plugin::Plugin>, uni_plugin::PluginError> {
    use uni_plugin::{PluginInitContext, PluginRegistrar};
    let manifest = plugin.manifest();
    let caps = manifest.capabilities.clone();
    let mut r = PluginRegistrar::new(manifest.id.clone(), &caps, registry);
    plugin.register(&mut r)?;
    r.check_manifest(manifest)?;
    let host_abi_major =
        matched_abi_major(manifest).ok_or_else(|| uni_plugin::PluginError::AbiUnsupported {
            plugin: manifest.id.to_string(),
            required: manifest.abi.as_str().to_owned(),
            supported: uni_plugin::HOST_ABI_MAJORS.to_vec(),
        })?;
    plugin.init(&PluginInitContext::new(&caps, &manifest.id, host_abi_major))?;
    if let Err(e) = r.commit_to_registry() {
        shutdown_contained(plugin.as_ref());
        return Err(e);
    }
    Ok(plugin)
}

/// The host ABI major `manifest.abi` matches, or `None`.
fn matched_abi_major(manifest: &uni_plugin::PluginManifest) -> Option<u64> {
    uni_plugin::HOST_ABI_MAJORS
        .iter()
        .copied()
        .find(|m| manifest.abi.matches(*m))
}

/// Run `plugin.shutdown()`, containing a panic so one plugin cannot stop
/// the others from shutting down.
pub(crate) fn shutdown_contained(plugin: &dyn uni_plugin::Plugin) {
    let id = plugin.manifest().id.clone();
    if let Err(panic) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| plugin.shutdown()))
    {
        let what = panic
            .downcast_ref::<&str>()
            .map(|s| (*s).to_owned())
            .or_else(|| panic.downcast_ref::<String>().cloned())
            .unwrap_or_default();
        tracing::warn!(plugin_id = %id, panic = %what, "plugin shutdown() panicked");
    }
}

/// A live plugin entry tracked by `UniInner.plugins`.
///
/// Holds the installed plugin object, the lifecycle handle the reload
/// driver advances through `Active → Draining → Removed`, and the
/// monotonic `generation` exposed via [`uni_plugin::PluginHandle`]. The
/// `generation` is bumped on every successful reload so handles handed
/// to callers identify the *epoch* of the plugin, not just its id.
#[derive(Clone)]
pub struct UniPluginEntry {
    /// The installed plugin object (Arc-shared so `shutdown()` can run
    /// after the registry has dropped its references). For a plugin loaded
    /// through a guest loader this is a placeholder carrying its manifest.
    pub plugin: Arc<dyn uni_plugin::Plugin>,
    /// Shared lifecycle handle the `EpochFencedReload` driver advances.
    pub lifecycle: Arc<uni_plugin::lifecycle::PluginLifecycle>,
    /// Monotonic generation counter; bumped per successful reload.
    pub generation: u64,
    /// Install order across this database; teardown shuts plugins down in
    /// descending order. A reload keeps the slot of the plugin it replaced.
    pub install_seq: u64,
    /// Whether the plugin came through a guest loader (Rhai, PyO3, WASM,
    /// Extism) rather than `Uni::add_plugin`. A guest cannot be reloaded
    /// with a native plugin object.
    pub guest: bool,
}

impl std::fmt::Debug for UniPluginEntry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UniPluginEntry")
            .field("plugin_id", &self.lifecycle.plugin())
            .field("state", &self.lifecycle.state())
            .field("generation", &self.generation)
            .field("install_seq", &self.install_seq)
            .field("guest", &self.guest)
            .finish()
    }
}

/// Plugin bookkeeping a primary database shares with its fork and snapshot
/// views.
#[derive(Default)]
pub(crate) struct PluginAdmin {
    /// Serializes install, reload, removal and teardown, so the duplicate-id
    /// and dependency checks hold until the change they guard is in place.
    lock: parking_lot::Mutex<()>,
    /// Next `install_seq`.
    next_seq: std::sync::atomic::AtomicU64,
    /// The `Plugin`-typed built-ins, in install order: initialized at build,
    /// shut down after every user plugin at teardown.
    builtins: parking_lot::Mutex<Vec<Arc<dyn uni_plugin::Plugin>>>,
}

impl PluginAdmin {
    /// Bookkeeping for a database whose built-ins `builtins` were installed.
    pub(crate) fn new(builtins: Vec<Arc<dyn uni_plugin::Plugin>>) -> Self {
        Self {
            builtins: parking_lot::Mutex::new(builtins),
            ..Self::default()
        }
    }

    fn next_seq(&self) -> u64 {
        self.next_seq
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    }
}

impl std::fmt::Debug for PluginAdmin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PluginAdmin").finish_non_exhaustive()
    }
}

/// A [`uni_plugin::Plugin`] standing in for a plugin loaded through a guest
/// loader, so `Uni::plugins()`, `Uni::plugin` and `Uni::remove_plugin` see
/// it. Guests export no `init` / `shutdown`, and their registrations cannot
/// be replayed from here.
struct GuestPlugin {
    manifest: uni_plugin::PluginManifest,
}

impl GuestPlugin {
    fn new(id: uni_plugin::PluginId, version: &str, caps: &uni_plugin::CapabilitySet) -> Self {
        let version = semver::Version::parse(version).unwrap_or_else(|_| {
            tracing::warn!(plugin_id = %id, version, "guest plugin version is not semver; listing it as 0.0.0");
            semver::Version::new(0, 0, 0)
        });
        Self {
            manifest: uni_plugin::PluginManifest {
                id,
                version,
                abi: uni_plugin::AbiRange::parse("^1").expect("static ABI range parses"),
                depends_on: Vec::new(),
                capabilities: caps.clone(),
                determinism: uni_plugin::Determinism::default(),
                side_effects: uni_plugin::SideEffects::default(),
                scope: uni_plugin::Scope::Instance,
                hash: None,
                signature: None,
                provides: uni_plugin::ProvidedSurfaces::default(),
                docs: String::new(),
                metadata: std::collections::BTreeMap::new(),
            },
        }
    }
}

impl uni_plugin::Plugin for GuestPlugin {
    fn manifest(&self) -> &uni_plugin::PluginManifest {
        &self.manifest
    }

    fn register(
        &self,
        _r: &mut uni_plugin::PluginRegistrar<'_>,
    ) -> std::result::Result<(), uni_plugin::PluginError> {
        Err(uni_plugin::PluginError::internal(format!(
            "guest plugin {} cannot be re-registered from its placeholder; load the artifact again",
            self.manifest.id
        )))
    }
}

/// A reload's new plugin, staged and initialized but not yet committed.
struct StagedReload<'r> {
    registrar: uni_plugin::PluginRegistrar<'r>,
}

impl crate::api::UniInner {
    /// Shut every installed plugin down, newest first, then the built-ins.
    ///
    /// Unregisters each plugin and calls its `shutdown()` with panics
    /// contained. Idempotent: the plugin list is drained, so a second call
    /// (a `Drop` after `Uni::shutdown`) finds nothing. Only the primary
    /// database owns its plugins; a fork or snapshot view does nothing.
    pub(crate) fn shutdown_plugins(&self) {
        if !self.owns_plugins {
            return;
        }
        let _admin = self.plugin_admin.lock.lock();
        let mut entries: Vec<UniPluginEntry> = std::mem::take(&mut *self.plugins.write())
            .into_values()
            .collect();
        entries.sort_by_key(|e| std::cmp::Reverse(e.install_seq));
        for entry in entries {
            let id = entry.lifecycle.plugin().clone();
            self.plugin_registry.remove_plugin(&id);
            let driver =
                uni_plugin::lifecycle::EpochFencedReload::new(Arc::clone(&entry.lifecycle));
            driver.finalize();
            shutdown_contained(entry.plugin.as_ref());
        }
        let builtins = std::mem::take(&mut *self.plugin_admin.builtins.lock());
        for plugin in builtins.iter().rev() {
            shutdown_contained(plugin.as_ref());
        }
    }
}

impl Uni {
    /// Install a native plugin into this database's [`uni_plugin::PluginRegistry`].
    ///
    /// In order:
    ///
    /// 1. the host trust policy (signature) is enforced;
    /// 2. the manifest's `abi` range must match a host ABI major
    ///    ([`uni_plugin::HOST_ABI_MAJORS`]);
    /// 3. its `scope` must be `instance` (this installs instance-wide);
    /// 4. no plugin with its id may be installed already;
    /// 5. every non-optional `depends_on` entry must be installed at a
    ///    version satisfying its requirement;
    /// 6. `register()` stages the plugin's registrations, which must agree
    ///    with the manifest's `side_effects`, `determinism` and `provides`;
    /// 7. `init()` runs, with nothing of the plugin visible yet;
    /// 8. the staged registrations are committed atomically. If that fails,
    ///    the plugin's `shutdown()` runs, pairing the successful `init()`.
    ///
    /// A refusal at any step leaves nothing of the plugin registered.
    ///
    /// This is the recommended replacement for the deprecated
    /// `Session::add_hook` / `Uni::add_hook` legacy API: callers wrap
    /// their legacy [`crate::api::hooks::SessionHook`] in a
    /// [`crate::api::hooks::BuiltinHookPlugin`] and pass it here.
    ///
    /// # Errors
    ///
    /// - [`UniError::PluginRefused`] for an unsupported ABI
    ///   (`AbiUnsupported`), a session scope (`ScopeUnsupported`), an id
    ///   already installed (`AlreadyInstalled`), an unmet dependency
    ///   (`DependencyMissing`), a manifest that disagrees with the
    ///   registrations (`ManifestMismatch`), a surface the engine never
    ///   consults (`SurfaceUnsupported`), or a failing `init()`
    ///   (`InitFailed`).
    /// - [`UniError::InvalidArgument`] if `register()` fails otherwise or a
    ///   registration collides with an existing qname.
    pub fn add_plugin<P: uni_plugin::Plugin>(&self, plugin: P) -> Result<()> {
        use uni_plugin::lifecycle::{LifecycleState, PluginLifecycle};

        let plugin: Arc<dyn uni_plugin::Plugin> = Arc::new(plugin);
        let manifest = plugin.manifest();
        self.inner
            .plugin_trust
            .enforce(manifest)
            .map_err(plugin_err_to_uni)?;
        let host_abi_major = self.check_installable(manifest)?;

        let _admin = self.inner.plugin_admin.lock.lock();
        self.check_id_free(&manifest.id)?;
        self.check_dependencies(manifest, None)?;

        let lifecycle = Arc::new(PluginLifecycle::new(manifest.id.clone()));
        self.stage_init_commit(&plugin, host_abi_major, &lifecycle)?;
        lifecycle.set(LifecycleState::Active);
        self.inner.plugins.write().insert(
            manifest.id.clone(),
            UniPluginEntry {
                plugin: Arc::clone(&plugin),
                lifecycle,
                generation: 0,
                install_seq: self.inner.plugin_admin.next_seq(),
                guest: false,
            },
        );
        Ok(())
    }

    /// The manifest checks that need no installed state: ABI and scope.
    /// Returns the matched host ABI major.
    fn check_installable(&self, manifest: &uni_plugin::PluginManifest) -> Result<u64> {
        let major = matched_abi_major(manifest).ok_or_else(|| {
            plugin_err_to_uni(uni_plugin::PluginError::AbiUnsupported {
                plugin: manifest.id.to_string(),
                required: manifest.abi.as_str().to_owned(),
                supported: uni_plugin::HOST_ABI_MAJORS.to_vec(),
            })
        })?;
        if manifest.scope != uni_plugin::Scope::Instance {
            return Err(refused(
                &manifest.id,
                PluginRefusal::ScopeUnsupported,
                format!(
                    "the manifest declares scope = {:?}, but Uni::add_plugin installs a plugin \
                     for every session of the database; declare scope = instance (a Python \
                     plugin can be loaded for one session with Session::add_python_plugin)",
                    manifest.scope
                ),
            ));
        }
        Ok(major)
    }

    /// Refuse `id` when a plugin, or any registration, already holds it.
    fn check_id_free(&self, id: &uni_plugin::PluginId) -> Result<()> {
        if self.inner.plugins.read().contains_key(id) {
            return Err(refused(
                id,
                PluginRefusal::AlreadyInstalled,
                "a plugin with this id is already installed; replace it with \
                 Uni::reload(handle, plugin), or remove it with Uni::remove_plugin first"
                    .to_owned(),
            ));
        }
        if self.inner.plugin_registry.iter_for_plugin(id).is_some() {
            return Err(refused(
                id,
                PluginRefusal::AlreadyInstalled,
                "registrations under this id already exist (a built-in or declared plugin); \
                 choose another plugin id"
                    .to_owned(),
            ));
        }
        Ok(())
    }

    /// Every non-optional dependency of `manifest` must be installed at a
    /// satisfying version. `replacing` is the id being reloaded, whose own
    /// entry does not count.
    fn check_dependencies(
        &self,
        manifest: &uni_plugin::PluginManifest,
        replacing: Option<&uni_plugin::PluginId>,
    ) -> Result<()> {
        let map = self.inner.plugins.read();
        for dep in manifest.depends_on.iter().filter(|d| !d.optional) {
            let installed = map
                .get(&dep.id)
                .filter(|_| Some(&dep.id) != replacing)
                .map(|e| e.plugin.manifest().version.clone());
            let satisfied = installed.as_ref().is_some_and(|v| dep.satisfied_by(v));
            if !satisfied {
                let found = installed.map_or_else(
                    || "it is not installed".to_owned(),
                    |v| format!("version {v} is installed"),
                );
                return Err(refused(
                    &manifest.id,
                    PluginRefusal::DependencyMissing,
                    format!(
                        "depends on {} ({}), but {found}; install a satisfying version first, \
                         or mark the dependency optional",
                        dep.id, dep.version_req
                    ),
                ));
            }
        }
        Ok(())
    }

    /// Installed plugins that list `id` as a non-optional dependency, with
    /// the version requirement each states.
    fn dependents_of(&self, id: &uni_plugin::PluginId) -> Vec<(uni_plugin::PluginId, String)> {
        let mut out: Vec<_> = self
            .inner
            .plugins
            .read()
            .iter()
            .filter(|(other, _)| *other != id)
            .flat_map(|(other, e)| {
                e.plugin
                    .manifest()
                    .depends_on
                    .iter()
                    .filter(|d| !d.optional && &d.id == id)
                    .map(|d| (other.clone(), d.version_req.clone()))
                    .collect::<Vec<_>>()
            })
            .collect();
        out.sort();
        out
    }

    /// Stage `register()`, check the manifest, run `init()`, commit. On a
    /// commit failure the successful `init()` is paired with `shutdown()`.
    fn stage_init_commit(
        &self,
        plugin: &Arc<dyn uni_plugin::Plugin>,
        host_abi_major: u64,
        lifecycle: &uni_plugin::lifecycle::PluginLifecycle,
    ) -> Result<()> {
        use uni_plugin::lifecycle::LifecycleState;
        use uni_plugin::{PluginInitContext, PluginRegistrar};
        let manifest = plugin.manifest();
        let caps = manifest.capabilities.clone();
        let mut r = PluginRegistrar::new(manifest.id.clone(), &caps, &self.inner.plugin_registry);
        plugin.register(&mut r).map_err(plugin_err_to_uni)?;
        r.check_manifest(manifest).map_err(plugin_err_to_uni)?;
        lifecycle.set(LifecycleState::Linked);
        plugin
            .init(&PluginInitContext::new(&caps, &manifest.id, host_abi_major))
            .map_err(|e| {
                refused(
                    &manifest.id,
                    PluginRefusal::InitFailed,
                    format!("init() failed, so nothing of the plugin was installed: {e}"),
                )
            })?;
        lifecycle.set(LifecycleState::Initialized);
        let triggers = r.staged_triggers().to_vec();
        if let Err(e) = r.commit_to_registry() {
            shutdown_contained(plugin.as_ref());
            return Err(plugin_err_to_uni(e));
        }
        if let Err(e) = check_committed_triggers(
            &manifest.id,
            &triggers,
            &self.inner.plugin_registry,
            &self.inner.custom_functions,
        ) {
            self.inner.plugin_registry.remove_plugin(&manifest.id);
            shutdown_contained(plugin.as_ref());
            return Err(e);
        }
        Ok(())
    }

    /// Snapshot every installed plugin's id, handle, and current state.
    ///
    /// Lists plugins installed with [`Self::add_plugin`] and plugins loaded
    /// through the guest loaders (`load_rhai_plugin`, `load_python_plugin`,
    /// `load_wasm_component`, `load_wasm_extism`), in install order. The
    /// built-in plugins are not listed. Empty after [`Self::shutdown`].
    pub fn plugins(
        &self,
    ) -> Vec<(
        uni_plugin::PluginId,
        uni_plugin::PluginHandle,
        uni_plugin::lifecycle::LifecycleState,
    )> {
        let map = self.inner.plugins.read();
        let mut entries: Vec<_> = map.iter().collect();
        entries.sort_by_key(|(_, e)| e.install_seq);
        entries
            .into_iter()
            .map(|(id, entry)| {
                let handle = uni_plugin::PluginHandle::new(id.clone(), entry.generation);
                (id.clone(), handle, entry.lifecycle.state())
            })
            .collect()
    }

    /// Look up a plugin handle by id.
    ///
    /// Returns `None` when the id is not installed (or has been removed
    /// via [`Self::remove_plugin`]).
    #[must_use]
    pub fn plugin(&self, id: &uni_plugin::PluginId) -> Option<uni_plugin::PluginHandle> {
        self.inner
            .plugins
            .read()
            .get(id)
            .map(|entry| uni_plugin::PluginHandle::new(id.clone(), entry.generation))
    }

    /// Remove an installed plugin, draining in-flight references first.
    ///
    /// Works for plugins installed with [`Self::add_plugin`] and for those
    /// loaded through a guest loader. Evicts the plugin's registry
    /// footprint, drives `EpochFencedReload::begin_drain → wait_for_drain
    /// → finalize`, then runs the plugin's `shutdown()` (panics contained)
    /// and drops the entry.
    ///
    /// # Errors
    ///
    /// - [`UniError::PluginRefused`] (`NotInstalled`) if the handle's id is
    ///   not installed, or (`InUse`) while another installed plugin depends
    ///   on it.
    /// - [`UniError::InvalidArgument`] if the generation does not match
    ///   (stale handle).
    /// - [`UniError::Internal`] if the drain cannot begin.
    pub fn remove_plugin(&self, handle: &uni_plugin::PluginHandle) -> Result<()> {
        let _outcome = self.reload_internal(handle, None)?;
        Ok(())
    }

    /// Reload a plugin, swapping in a new instance under the same id.
    ///
    /// Implements the §11.2 epoch-fenced cutover. The new plugin passes the
    /// same checks as [`Self::add_plugin`] (ABI, scope, dependencies, the
    /// manifest against its registrations), its `register()` is staged and
    /// its `init()` runs while the old instance still serves. Then the old
    /// registry footprint is evicted, the new registrations are committed,
    /// the per-kind reload discipline runs (CRDT schema-compat check), in-
    /// flight references to the old instance drain, the old instance's
    /// `shutdown()` runs, and the handle's generation is bumped.
    ///
    /// # Errors
    ///
    /// Every refusal leaves the old plugin installed, registered and
    /// `Active` under its old generation; a new instance whose `init()`
    /// succeeded is shut down.
    ///
    /// - [`UniError::InvalidArgument`] if the handle is stale or the new
    ///   plugin's id differs, if the new `register()` fails or collides, or
    ///   if a per-kind compat check rejects the swap.
    /// - [`UniError::PluginRefused`] for an id that is not installed
    ///   (`NotInstalled`), a guest-loaded plugin (`GuestReload`), the
    ///   [`Self::add_plugin`] manifest checks, a new version an installed
    ///   dependent does not accept (`InUse`), or a failing `init()`
    ///   (`InitFailed`).
    pub fn reload<P: uni_plugin::Plugin>(
        &self,
        handle: &uni_plugin::PluginHandle,
        new_plugin: P,
    ) -> Result<uni_plugin::PluginHandle> {
        let new_arc: Arc<dyn uni_plugin::Plugin> = Arc::new(new_plugin);
        self.reload_internal(handle, Some(new_arc))
    }

    fn reload_internal(
        &self,
        handle: &uni_plugin::PluginHandle,
        new_plugin: Option<Arc<dyn uni_plugin::Plugin>>,
    ) -> Result<uni_plugin::PluginHandle> {
        use uni_plugin::lifecycle::{EpochFencedReload, LifecycleState, PluginLifecycle};
        use uni_plugin::reload::{OldProviders, ReloadDispatcher};

        let plugin_id = handle.id.clone();
        let _admin = self.inner.plugin_admin.lock.lock();

        // Step 1: validate handle + extract the live plugin / lifecycle /
        // generation. We do **not** keep a clone of the entry around —
        // the only `Arc<PluginLifecycle>` clones we want at drain time
        // are (a) the driver's and (b) whichever in-flight captures
        // still hold one. Holding extra clones here would inflate the
        // strong-count and force the drain wait to time out.
        let (old_plugin, old_lifecycle, old_generation, install_seq, guest) = {
            let map = self.inner.plugins.read();
            let entry = map.get(&plugin_id).ok_or_else(|| {
                refused(
                    &plugin_id,
                    PluginRefusal::NotInstalled,
                    "no plugin with this id is installed; see Uni::plugins()".to_owned(),
                )
            })?;
            if entry.generation != handle.generation {
                return Err(UniError::InvalidArgument {
                    arg: "handle".to_owned(),
                    message: format!(
                        "stale handle for plugin {plugin_id}: expected generation {}, got {}",
                        entry.generation, handle.generation
                    ),
                });
            }
            (
                Arc::clone(&entry.plugin),
                Arc::clone(&entry.lifecycle),
                entry.generation,
                entry.install_seq,
                entry.guest,
            )
        };

        // Step 2: everything about the new plugin that can be decided while
        // the old one still serves: manifest checks, staged registration,
        // init. A failure here has touched nothing of the old plugin.
        let staged = match new_plugin.as_ref() {
            None => {
                let dependents = self.dependents_of(&plugin_id);
                if !dependents.is_empty() {
                    let names: Vec<String> =
                        dependents.iter().map(|(d, _)| d.to_string()).collect();
                    return Err(refused(
                        &plugin_id,
                        PluginRefusal::InUse,
                        format!(
                            "installed plugins depend on it: {}; remove them first",
                            names.join(", ")
                        ),
                    ));
                }
                None
            }
            Some(new) => Some(self.stage_reload(&plugin_id, new, guest)?),
        };

        // Step 3: snapshot the per-kind providers the old plugin owned
        // for the dispatcher's schema-compat check.
        let snapshot = self
            .inner
            .plugin_registry
            .iter_for_plugin(&plugin_id)
            .unwrap_or_default();
        let mut old_providers = OldProviders::default();
        for kind in &snapshot.crdt_kinds {
            if let Some(p) = self.inner.plugin_registry.crdt_kind(kind) {
                old_providers.crdt_kinds.insert(kind.clone(), p);
            }
        }

        // Step 4: begin drain on the old lifecycle.
        let driver = EpochFencedReload::new(Arc::clone(&old_lifecycle));
        if let Err(e) = driver.begin_drain() {
            if let (Some(new), Some(_)) = (new_plugin.as_ref(), staged.as_ref()) {
                shutdown_contained(new.as_ref());
            }
            return Err(UniError::Internal(anyhow::anyhow!(
                "reload drain begin: {e}"
            )));
        }

        // Step 5: evict the old footprint and commit the new one. Every
        // failure from here restores the old plugin's registrations.
        self.inner.plugin_registry.remove_plugin(&plugin_id);
        if let (Some(new), Some(StagedReload { registrar })) = (new_plugin.as_ref(), staged) {
            let restore = |new_committed: bool| {
                if new_committed {
                    self.inner.plugin_registry.remove_plugin(&plugin_id);
                }
                shutdown_contained(new.as_ref());
                if let Err(e) = self.replay_register_for(&old_plugin) {
                    tracing::error!(
                        plugin_id = %plugin_id,
                        error = %e,
                        "could not restore the old plugin's registrations after a refused reload"
                    );
                }
                old_lifecycle.set(LifecycleState::Active);
            };
            let triggers = registrar.staged_triggers().to_vec();
            if let Err(e) = registrar.commit_to_registry() {
                restore(false);
                return Err(plugin_err_to_uni(e));
            }
            if let Err(e) = check_committed_triggers(
                &plugin_id,
                &triggers,
                &self.inner.plugin_registry,
                &self.inner.custom_functions,
            ) {
                restore(true);
                return Err(e);
            }
            // Step 6: per-kind compat checks on the now-committed new
            // registry.
            let dispatcher = ReloadDispatcher::new(&snapshot, &self.inner.plugin_registry);
            if let Err(e) = dispatcher.check_compat(&old_providers) {
                restore(true);
                return Err(UniError::InvalidArgument {
                    arg: "new_plugin".to_owned(),
                    message: format!("reload compat-check rejected: {e}"),
                });
            }
        }

        // Step 7: replace (or remove) the host's `plugins` map entry
        // **before** the drain wait so the map's `Arc<PluginLifecycle>`
        // is no longer counted. After this, the only lifecycle Arcs
        // outstanding from the host should be: (a) the driver's `old`
        // ref, (b) our local `old_lifecycle`, plus any in-flight
        // captures. Threshold=2 lets the wait succeed as soon as no
        // in-flight capture survives.
        let new_handle = {
            let mut map = self.inner.plugins.write();
            if let Some(new) = new_plugin.clone() {
                let new_lifecycle = Arc::new(PluginLifecycle::new(plugin_id.clone()));
                new_lifecycle.set(LifecycleState::Active);
                let new_generation = old_generation.wrapping_add(1);
                map.insert(
                    plugin_id.clone(),
                    UniPluginEntry {
                        plugin: new,
                        lifecycle: new_lifecycle,
                        generation: new_generation,
                        install_seq,
                        guest: false,
                    },
                );
                uni_plugin::PluginHandle::new(plugin_id.clone(), new_generation)
            } else {
                map.remove(&plugin_id);
                uni_plugin::PluginHandle::new(plugin_id.clone(), old_generation)
            }
        };

        // Step 8: wait for in-flight references to drain. Threshold 2
        // accounts for the driver's own `old` Arc plus our local
        // `old_lifecycle`. If captures outlast the wait, surface a
        // warning but proceed — the new plugin is already live in the
        // registry.
        if let Err(e) = driver.wait_for_drain(
            2,
            std::time::Duration::from_millis(10),
            std::time::Duration::from_secs(30),
        ) {
            tracing::warn!(
                plugin_id = %plugin_id,
                error = %e,
                "reload drain wait timed out; proceeding with cutover"
            );
        }
        driver.finalize();

        // Step 9: run shutdown on the old plugin object after the
        // drain. Safe to call even if other Arcs outlive us because
        // shutdown is on `&self` and `Plugin: Send + Sync`.
        shutdown_contained(old_plugin.as_ref());

        Ok(new_handle)
    }

    /// The checks, staged registration and `init()` of a reload's new
    /// plugin, run while the old instance still serves.
    fn stage_reload<'r>(
        &'r self,
        plugin_id: &uni_plugin::PluginId,
        new: &'r Arc<dyn uni_plugin::Plugin>,
        guest: bool,
    ) -> Result<StagedReload<'r>> {
        use uni_plugin::{PluginInitContext, PluginRegistrar};
        if guest {
            return Err(refused(
                plugin_id,
                PluginRefusal::GuestReload,
                "the plugin was loaded through a guest loader; remove it with \
                 Uni::remove_plugin and load the new artifact with the same loader"
                    .to_owned(),
            ));
        }
        let manifest = new.manifest();
        if &manifest.id != plugin_id {
            return Err(UniError::InvalidArgument {
                arg: "new_plugin".to_owned(),
                message: format!(
                    "reload plugin id mismatch: handle is {plugin_id}, new plugin id is {}",
                    manifest.id
                ),
            });
        }
        self.inner
            .plugin_trust
            .enforce(manifest)
            .map_err(plugin_err_to_uni)?;
        let host_abi_major = self.check_installable(manifest)?;
        self.check_dependencies(manifest, Some(plugin_id))?;
        let rejecting: Vec<String> = self
            .dependents_of(plugin_id)
            .into_iter()
            .filter(|(_, req)| {
                !uni_plugin::PluginDep::new(plugin_id.clone(), req.clone())
                    .satisfied_by(&manifest.version)
            })
            .map(|(d, req)| format!("{d} (requires {req})"))
            .collect();
        if !rejecting.is_empty() {
            return Err(refused(
                plugin_id,
                PluginRefusal::InUse,
                format!(
                    "new version {} does not satisfy installed dependents: {}",
                    manifest.version,
                    rejecting.join(", ")
                ),
            ));
        }
        let caps = &manifest.capabilities;
        let mut r = PluginRegistrar::new(plugin_id.clone(), caps, &self.inner.plugin_registry);
        new.register(&mut r).map_err(plugin_err_to_uni)?;
        r.check_manifest(manifest).map_err(plugin_err_to_uni)?;
        new.init(&PluginInitContext::new(caps, plugin_id, host_abi_major))
            .map_err(|e| {
                refused(
                    plugin_id,
                    PluginRefusal::InitFailed,
                    format!("init() of the new instance failed; the old one stays installed: {e}"),
                )
            })?;
        Ok(StagedReload { registrar: r })
    }

    /// Re-run the registrar dance for the given plugin object.
    ///
    /// Restores the old plugin's registrations when [`Self::reload_internal`]
    /// refuses a reload after evicting them.
    fn replay_register_for(
        &self,
        plugin: &Arc<dyn uni_plugin::Plugin>,
    ) -> std::result::Result<(), UniError> {
        use uni_plugin::PluginRegistrar;
        let manifest = plugin.manifest();
        let caps = manifest.capabilities.clone();
        let mut r = PluginRegistrar::new(manifest.id.clone(), &caps, &self.inner.plugin_registry);
        plugin.register(&mut r).map_err(plugin_err_to_uni)?;
        r.commit_to_registry().map_err(plugin_err_to_uni)?;
        Ok(())
    }

    /// Run a guest loader and track what it loaded like an installed plugin.
    ///
    /// The load is refused before anything is committed when its id is
    /// already installed. On success the plugin is listed by
    /// [`Self::plugins`] and can be removed with [`Self::remove_plugin`].
    fn load_guest<T>(
        &self,
        placeholder: &str,
        caps: &uni_plugin::CapabilitySet,
        load: impl FnOnce(&mut uni_plugin::PluginRegistrar) -> Result<T>,
        version_of: impl FnOnce(&T) -> String,
    ) -> Result<T> {
        use uni_plugin::lifecycle::{LifecycleState, PluginLifecycle};
        let _admin = self.inner.plugin_admin.lock.lock();
        let (outcome, plugin_id) = with_loading_registrar(
            &self.inner.plugin_registry,
            &self.inner.custom_functions,
            placeholder,
            caps,
            load,
            |id| self.check_id_free(id),
        )?;
        let plugin: Arc<dyn uni_plugin::Plugin> = Arc::new(GuestPlugin::new(
            plugin_id.clone(),
            &version_of(&outcome),
            caps,
        ));
        let lifecycle = Arc::new(PluginLifecycle::new(plugin_id.clone()));
        lifecycle.set(LifecycleState::Active);
        self.inner.plugins.write().insert(
            plugin_id,
            UniPluginEntry {
                plugin,
                lifecycle,
                generation: 0,
                install_seq: self.inner.plugin_admin.next_seq(),
                guest: true,
            },
        );
        Ok(outcome)
    }

    /// Load an Extism-shaped WASM plugin from raw bytes.
    ///
    /// The two-pass dance defined by
    /// [`uni_plugin_extism::ExtismLoader::load`] is executed against the
    /// database's plugin registry: the plugin's `manifest` export is
    /// read, declared capabilities are intersected with `host_grants`,
    /// and the plugin's `register` export is consulted to surface every
    /// qname through an Extism-backed adapter.
    ///
    /// `registrar_caps` is the [`uni_plugin::CapabilitySet`] the
    /// inner [`uni_plugin::PluginRegistrar`] runs under — it gates
    /// **which surfaces** the plugin may register (e.g.,
    /// [`uni_plugin::Capability::ScalarFn`]). It must include every
    /// surface kind a plugin entry will use, or registration will
    /// fail with [`uni_plugin::PluginError::CapabilityRequired`].
    ///
    /// `host_grants` is the [`uni_plugin::CapabilitySet`] the host grants the
    /// plugin for **host-fn access** (e.g. `Capability::Network { allow }` with
    /// an attenuation allow-list). It is intersected with the plugin manifest's
    /// declared capabilities to compute the effective grant set; only host fns
    /// whose `required_capability` variant is in that set become part of the
    /// plugin's
    /// import table.
    ///
    /// # Errors
    ///
    /// Wraps [`uni_plugin_extism::ExtismError`] in
    /// [`UniError::InvalidArgument`] for plugin-side faults and for a
    /// registration the registrar refuses (a surface `registrar_caps` does
    /// not grant, a taken qname), and [`UniError::Internal`] for host-side
    /// faults.
    ///
    /// Returns [`UniError::PluginRefused`] (`AlreadyInstalled`) when a
    /// plugin with the loaded id is already installed.
    ///
    /// # Feature
    ///
    /// Requires the `extism-plugins` feature.
    #[cfg(feature = "extism-plugins")]
    pub fn load_wasm_extism(
        &self,
        loader: &uni_plugin_extism::ExtismLoader,
        bytes: &[u8],
        host_grants: &uni_plugin::CapabilitySet,
        registrar_caps: &uni_plugin::CapabilitySet,
    ) -> Result<uni_plugin_extism::loader::LoadOutcome> {
        // Enforce the host artifact hash-pin allowlist before the payload is
        // instantiated. Default (empty allowlist) is a no-op.
        self.inner
            .plugin_trust
            .enforce_artifact_pin(bytes)
            .map_err(plugin_err_to_uni)?;

        // The placeholder plugin id is rewritten by the loader with the
        // real id from the manifest into the returned LoadOutcome. We
        // need a non-empty placeholder because QName::namespace()
        // comparisons in `validate_qname` require a non-builtin
        // namespace; we let the registrar accept any qname by leaning on
        // `validate_qname`'s `is_builtin` short-circuit (M6a.2 expands
        // this with a per-plugin namespace gate).
        self.load_guest(
            "extism.loading",
            registrar_caps,
            |r| {
                loader.load(bytes, host_grants, r).map_err(|e| match e {
                    uni_plugin_extism::ExtismError::Instantiate(m)
                    | uni_plugin_extism::ExtismError::InvalidPlugin(m)
                    | uni_plugin_extism::ExtismError::ManifestInvalid(m)
                    | uni_plugin_extism::ExtismError::OutputDecode(m) => {
                        UniError::InvalidArgument {
                            arg: "bytes".to_owned(),
                            message: format!("extism plugin: {m}"),
                        }
                    }
                    // The registrar's own refusal (a surface the grants do not
                    // cover, a taken qname): reported as every loader does.
                    uni_plugin_extism::ExtismError::Registration(e) => plugin_err_to_uni(e),
                    other => UniError::Internal(anyhow::anyhow!(other.to_string())),
                })
            },
            |outcome| outcome.version.clone(),
        )
    }

    /// Load a Component Model WASM plugin from raw bytes.
    ///
    /// The two-pass dance defined by
    /// [`uni_plugin_wasm::WasmLoader::load`] is executed against the
    /// database's plugin registry: the plugin's `manifest` export is
    /// called, declared capabilities are intersected with `host_grants`,
    /// and the plugin's `register` export is consulted to surface every
    /// qname through a Component Model-backed adapter.
    ///
    /// `registrar_caps` gates which **surfaces** the plugin may
    /// register; `host_grants` gates which **host fns** become part of
    /// the plugin's import table (per-major Linker absence for
    /// capabilities outside the grant set — structural enforcement,
    /// proposal §5.6.2).
    ///
    /// # Errors
    ///
    /// Wraps [`uni_plugin_wasm::WasmError`] in
    /// [`UniError::InvalidArgument`] for plugin-side faults
    /// (invalid wasm, missing required exports, manifest parse) and for a
    /// registration the registrar refuses (a surface `registrar_caps` does
    /// not grant, a taken qname), and [`UniError::Internal`] for host-side
    /// faults.
    ///
    /// Returns [`UniError::PluginRefused`] (`AlreadyInstalled`) when a
    /// plugin with the loaded id is already installed.
    ///
    /// # Feature
    ///
    /// Requires the `wasm-plugins` feature.
    #[cfg(feature = "wasm-plugins")]
    pub fn load_wasm_component(
        &self,
        loader: &uni_plugin_wasm::WasmLoader,
        bytes: &[u8],
        host_grants: &uni_plugin::CapabilitySet,
        registrar_caps: &uni_plugin::CapabilitySet,
    ) -> Result<uni_plugin_wasm::loader::LoadOutcome> {
        // Enforce the host artifact hash-pin allowlist before the payload is
        // instantiated. Default (empty allowlist) is a no-op.
        self.inner
            .plugin_trust
            .enforce_artifact_pin(bytes)
            .map_err(plugin_err_to_uni)?;
        self.load_guest(
            "wasm.loading",
            registrar_caps,
            |r| {
                loader.load(bytes, host_grants, r).map_err(|e| match e {
                    uni_plugin_wasm::WasmError::Instantiate(m)
                    | uni_plugin_wasm::WasmError::Invoke(m)
                    | uni_plugin_wasm::WasmError::InvalidWasm(m)
                    | uni_plugin_wasm::WasmError::ResourceLimit(m) => UniError::InvalidArgument {
                        arg: "bytes".to_owned(),
                        message: format!("wasm component: {m}"),
                    },
                    // A declared world the component does not export.
                    missing @ uni_plugin_wasm::WasmError::MissingExport { .. } => {
                        UniError::InvalidArgument {
                            arg: "bytes".to_owned(),
                            message: format!("wasm component: {missing}"),
                        }
                    }
                    // The registrar's own refusal (a surface the grants do not
                    // cover, a taken qname): reported as every loader does.
                    uni_plugin_wasm::WasmError::Registration(e) => plugin_err_to_uni(e),
                    other => UniError::Internal(anyhow::anyhow!(other.to_string())),
                })
            },
            |outcome| outcome.version.clone(),
        )
    }

    /// Load a Rhai-script plugin from source text.
    ///
    /// Rhai is a pure-Rust embedded scripting language; no WASM wrapper,
    /// no C toolchain. The Rhai engine is sandboxed by language design —
    /// scripts have no built-in I/O, every effectful operation comes
    /// from a host-registered function. The loader's three-phase shape
    /// mirrors `Self::load_wasm_extism`: read the script's
    /// `uni_manifest()` to discover declared entries, intersect declared
    /// capabilities with `registrar_caps`, then register each entry on
    /// the inner [`uni_plugin::PluginRegistrar`] as a Rhai-backed
    /// adapter.
    ///
    /// `registrar_caps` is **both** the registration gate (it must
    /// include `Capability::ScalarFn`/`AggregateFn`/`Procedure` matching
    /// the script's entries) **and** the host-fn grant set (host fns
    /// like `uni_fs_read` are only registered on the engine if the
    /// matching `Capability::Filesystem` etc. is present). Rhai's
    /// capability-enforcement layer 2 is *Engine-import absence* —
    /// ungranted host fns are not registered, so any call to them
    /// fails at parse-resolution with `ErrorFunctionNotFound`.
    ///
    /// # Errors
    ///
    /// Wraps [`uni_plugin_rhai::RhaiError`] in
    /// [`UniError::InvalidArgument`] for plugin-side faults and
    /// [`UniError::Internal`] for host-side faults, and
    /// [`UniError::PluginRefused`] (`AlreadyInstalled`) when a plugin with
    /// the loaded id is already installed.
    ///
    /// # Feature
    ///
    /// Requires the `rhai-plugins` feature (on by default).
    #[cfg(feature = "rhai-plugins")]
    pub fn load_rhai_plugin(
        &self,
        loader: &uni_plugin_rhai::RhaiLoader,
        script: &str,
        registrar_caps: &uni_plugin::CapabilitySet,
    ) -> Result<uni_plugin_rhai::LoadOutcome> {
        // Enforce the host artifact hash-pin allowlist before the payload is
        // instantiated. Default (empty allowlist) is a no-op.
        self.inner
            .plugin_trust
            .enforce_artifact_pin(script.as_bytes())
            .map_err(plugin_err_to_uni)?;
        self.load_guest(
            "rhai.loading",
            registrar_caps,
            |r| {
                loader.load(script, r, registrar_caps).map_err(|e| match e {
                    uni_plugin_rhai::RhaiError::ParseFailed(m) => UniError::InvalidArgument {
                        arg: "script".to_owned(),
                        message: format!("rhai parse: {m}"),
                    },
                    uni_plugin_rhai::RhaiError::InvalidPlugin(m)
                    | uni_plugin_rhai::RhaiError::ManifestInvalid(m)
                    | uni_plugin_rhai::RhaiError::Conversion(m)
                    | uni_plugin_rhai::RhaiError::RuntimeError(m) => UniError::InvalidArgument {
                        arg: "script".to_owned(),
                        message: format!("rhai plugin: {m}"),
                    },
                    other => UniError::Internal(anyhow::anyhow!(other.to_string())),
                })
            },
            |outcome| outcome.version.clone(),
        )
    }

    /// Load a PyO3 (Python source) plugin into this Uni instance.
    ///
    /// The supplied [`PyPluginLoader`](uni_plugin_pyo3::PythonPluginLoader)
    /// holds the loader's default plugin id (used when the module
    /// doesn't call `db.set_plugin_id(...)`). `module_src` is Python
    /// source code; `module_name` is the simulated `__name__`. The
    /// loader executes the source against a fresh module namespace
    /// that includes a `_uni_decorator_sink` / `db` global; each
    /// `@db.scalar_fn(...)` / `@db.aggregate_fn(...)` / `@db.procedure(...)`
    /// decorator records into a builder and the loader drains it on
    /// completion. Scalar / aggregate / procedure adapters are pushed
    /// onto a fresh [`PluginRegistrar`](uni_plugin::PluginRegistrar)
    /// and committed atomically.
    ///
    /// The plugin is added to the *instance* registry, for every session,
    /// and is listed by [`Self::plugins`]: unload it with
    /// [`Self::remove_plugin`]. To load a Python plugin for one session
    /// only, use [`crate::api::session::Session::add_python_plugin`], whose
    /// registrations are dropped with the session.
    ///
    /// # Errors
    ///
    /// - [`UniError::InvalidArgument`] for plugin-side faults (parse,
    ///   manifest, unknown type name).
    /// - [`UniError::Internal`] for host-side faults.
    /// - [`UniError::PluginRefused`] (`AlreadyInstalled`) when a plugin with
    ///   the loaded id is already installed.
    ///
    /// # Feature
    ///
    /// Requires the `pyo3-plugins` feature.
    #[cfg(feature = "pyo3-plugins")]
    pub fn load_python_plugin(
        &self,
        py: pyo3::Python<'_>,
        loader: &uni_plugin_pyo3::PythonPluginLoader,
        module_src: &str,
        module_name: &str,
        registrar_caps: &uni_plugin::CapabilitySet,
    ) -> Result<uni_plugin_pyo3::LoadOutcome> {
        // Enforce the host artifact hash-pin allowlist before the payload is
        // instantiated. Default (empty allowlist) is a no-op.
        self.inner
            .plugin_trust
            .enforce_artifact_pin(module_src.as_bytes())
            .map_err(plugin_err_to_uni)?;
        self.load_guest(
            "pyo3.loading",
            registrar_caps,
            |r| {
                loader
                    .load(py, module_src, module_name, r, registrar_caps)
                    .map_err(|e| py_plugin_err_to_uni("module_src", e))
            },
            |outcome| outcome.version.clone(),
        )
    }
}
