// Rust guideline compliant
//! Meta-plugin (`apoc.custom.declare*` analogue) for uni-db.
//!
//! This crate ships a built-in plugin whose procedures (`uni.plugin.declareFunction`,
//! `declareProcedure`, `declareAggregate`, `declareTrigger`) accept
//! Cypher source and persist new plugin registrations alongside the
//! framework's [`uni_plugin::PluginRegistry`].
//!
//! # M9 status (this commit)
//!
//! Completed M9 deliverables:
//!
//! * `uni.plugin.declareFunction` — fully wired. Parses the Cypher
//!   expression body at declare time, persists the [`DeclaredPlugin`]
//!   record via [`persistence::Persistence`], and registers a
//!   synthetic [`uni_plugin::traits::scalar::ScalarPluginFn`] into the
//!   shared [`PluginRegistry`].
//! * `uni.plugin.declareProcedure`, `declareAggregate`,
//!   `declareTrigger` — registered as Cypher-callable procedures.
//!   Their declarations are persisted and reachable via
//!   `uni.plugin.listDeclared`; full body execution rides on
//!   downstream host APIs (`ProcedureHost::execute_inner_query` for
//!   procedures; trigger/aggregate body invocation follows the M11
//!   capability work).
//! * `uni.plugin.listDeclared` / `dropDeclared` — extended for
//!   cascade-aware drops.
//! * Reactivation — declarations are reloaded into the registry on
//!   [`CustomPlugin::new`] when constructed with a non-empty
//!   persistence backend.
//! * Capability inheritance — declarations capture the declaring
//!   principal id; the registrar enforces capability gating at
//!   registration time via the synthetic plugin's manifest.
//!
//! # Persistence
//!
//! A declaration is an effect of the transaction that makes it
//! ([`uni_plugin::host::TransactionEffect`]): it is registered at once, its
//! sidecar entry ([`persistence::Persistence`]) and its `_DeclaredPlugin`
//! graph record are written as the transaction commits, and a rollback
//! restores what was declared before.

#![warn(missing_docs)]
#![warn(rust_2018_idioms)]
#![warn(missing_debug_implementations)]

mod aggregate;
mod declarations;
mod decode;
mod eval;
mod scalar;

pub mod persistence;

use std::sync::Arc;

use serde::{Deserialize, Serialize};
use thiserror::Error;
use uni_plugin::PluginRegistry;

pub use crate::aggregate::{DeclaredAggregateFn, install_aggregate_into_registry};
pub use crate::persistence::{JsonFilePersistence, NullPersistence, Persistence, PersistenceError};
pub use crate::scalar::DeclaredScalarFn;

/// Errors raised by the meta-plugin.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum CustomError {
    /// Declared body could not be parsed.
    #[error("declared plugin body parse failure: {0}")]
    BodyParse(String),

    /// Declared qname conflicts with an existing native registration.
    #[error(
        "`{0}` is the name of something built in or natively registered, which no declaration replaces"
    )]
    NativeShadow(String),

    /// The name is declared with another spelling, which names the same.
    #[error(
        "`{qname}` is already declared as `{declared}`: names that differ in case only are one name"
    )]
    OtherSpelling {
        /// The name of the new declaration.
        qname: String,
        /// The name it is declared under.
        declared: String,
    },

    /// Declared plugin depends on a missing or already-dropped qname.
    #[error("declared plugin `{dependent}` depends on missing `{dep}`")]
    DependencyMissing {
        /// The dependent's qname.
        dependent: String,
        /// The missing dependency's qname.
        dep: String,
    },

    /// Cyclic dependencies among declared plugins.
    #[error("dependency cycle in declared plugins: {0:?}")]
    DependencyCycle(Vec<String>),

    /// A persistence backend reported a failure.
    #[error("declared-plugin persistence: {0}")]
    Persistence(#[from] PersistenceError),

    /// Registration into the [`PluginRegistry`] failed.
    #[error("declared-plugin registration: {0}")]
    Registration(String),

    /// The principal lacks a capability required by the declaration.
    #[error("declared-plugin capability denied: caller is missing `{0}`")]
    CapabilityDenied(String),
}

/// Persistent record of a declared plugin: a row of the JSON sidecar.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeclaredPlugin {
    /// Qualified name claimed by the declaration.
    pub qname: String,
    /// Kind: `"function" | "procedure" | "aggregate" | "trigger"`.
    pub kind: String,
    /// Cypher / Locy source body.
    pub body: String,
    /// Serialized signature (JSON-encoded — schema depends on `kind`).
    pub signature_json: String,
    /// Qualified names of other declared plugins this depends on.
    pub dependencies: Vec<String>,
    /// Id of the principal that declared this plugin, `"anonymous"` for a
    /// session without one.
    ///
    /// Only that principal, or one with the `dbms` right, may replace or drop
    /// the declaration.
    pub declared_by: String,
    /// Whether this declaration is active (shadowed declarations are
    /// inactive until the shadowing native plugin is removed).
    pub active: bool,
}

/// Top-level meta-plugin handle.
///
/// Implements [`uni_plugin::Plugin`]. Construct via
/// [`CustomPlugin::new`] (with a shared [`PluginRegistry`] Arc and a
/// [`Persistence`] backend) and add to a `Uni` instance through the
/// host's `register_builtin_plugins` flow (`crates/uni/src/api/mod.rs`).
///
/// The plugin owns:
///
/// * `store` — an in-memory [`DeclaredPluginStore`] mirroring every
///   declaration, used for dependency analysis and read-side
///   procedures (`listDeclared`, `dropDeclared`).
/// * `registry` — a shared `Arc<PluginRegistry>` so the declare*
///   procedures can register synthetic [`uni_plugin::Plugin`] values
///   at runtime.
/// * `persistence` — the durable backend that replays declarations on
///   `CustomPlugin::new`.
pub struct CustomPlugin {
    store: Arc<DeclaredPluginStore>,
    registry: Arc<PluginRegistry>,
    persistence: Arc<dyn Persistence>,
    /// Optional synthesizer for declared-procedure and
    /// declared-trigger bodies. Set by the host (e.g., `uni-db`'s
    /// `Uni::build` flow) at construction time. When `None`, declared
    /// procedures/triggers are recorded + persisted but no executable
    /// plugin is registered (today's pre-M11 behavior).
    procedure_synthesizer: Option<Arc<dyn ProcedureBodySynthesizer>>,
    /// Optional synthesizer for declared-trigger bodies (WS-A). Set by
    /// the host alongside `procedure_synthesizer`. When `None`, declared
    /// triggers are recorded + persisted but no `TriggerPlugin` is
    /// registered (record-only, same as procedures without a synthesizer).
    trigger_synthesizer: Option<Arc<dyn TriggerBodySynthesizer>>,
    /// What the host knows about names and rights. Without it the names of
    /// the registry are still kept, and only a declarer replaces or drops
    /// its own.
    authority: Option<Arc<dyn DeclarationAuthority>>,
    manifest: std::sync::OnceLock<uni_plugin::PluginManifest>,
}

/// Host callback that says which names may be declared, and by whom.
///
/// A declared body runs for whoever calls it, with their rights. Were any
/// principal allowed to replace a declaration, the next caller would run a
/// body of that principal's under a name it trusts.
pub trait DeclarationAuthority: Send + Sync + std::fmt::Debug {
    /// Whether `qname` names something built in or natively registered.
    ///
    /// Asked for a name that has no active declaration, so whatever it finds
    /// in `registry` is not one.
    fn is_native(&self, qname: &str, registry: &PluginRegistry) -> bool;

    /// Whether the principal of `ctx` has the `dbms` right, with which it may
    /// replace or drop what others declared.
    fn administers(
        &self,
        qname: &str,
        ctx: &uni_plugin::traits::procedure::ProcedureContext<'_>,
        registry: &Arc<PluginRegistry>,
    ) -> bool;
}

/// Host callback that turns a declared-procedure record into an
/// executable [`uni_plugin::traits::procedure::ProcedurePlugin`].
///
/// `uni-plugin-custom` cannot reach the host's
/// `QueryProcedureHost::execute_inner_query` directly (no dep on
/// `uni-query`), so the M9 cutover for declared-procedure body
/// execution flows through this callback. `uni-db` implements
/// [`ProcedureBodySynthesizer`] using
/// `uni_query::QueryProcedureHost::execute_inner_query` and passes
/// the impl to [`CustomPlugin::with_procedure_synthesizer`].
pub trait ProcedureBodySynthesizer: Send + Sync + std::fmt::Debug {
    /// Build a `ProcedurePlugin` whose `invoke()` runs the Cypher /
    /// Locy body of `decl`. Returns the synthesized plugin (which the
    /// caller registers into the [`PluginRegistry`]) or a string
    /// reason for failure.
    ///
    /// # Errors
    ///
    /// Returns a free-form error string on synthesis failure (bad
    /// signature shape, body parse errors, capability gaps).
    fn synthesize(
        &self,
        decl: &DeclaredPlugin,
    ) -> Result<Arc<dyn uni_plugin::traits::procedure::ProcedurePlugin>, String>;

    /// Decide whether the principal of `ctx` may declare `decl`, before it is installed
    /// or persisted.
    ///
    /// The body runs later for whoever calls the procedure, without being judged again, so
    /// it is judged now: the declaring principal needs every right the body
    /// uses, from the policies in `registry`, and the body may do no more
    /// than its declared mode. A restart's replay does not call this.
    ///
    /// # Errors
    ///
    /// The refusal, whose cause is the typed error (a policy's denial, a body
    /// that does not parse or exceeds its bound).
    fn admit(
        &self,
        decl: &DeclaredPlugin,
        ctx: &uni_plugin::traits::procedure::ProcedureContext<'_>,
        registry: &Arc<PluginRegistry>,
    ) -> Result<(), uni_plugin::FnError>;
}

/// Host callback that turns a declared-trigger record into an executable
/// [`uni_plugin::traits::trigger::TriggerPlugin`] (WS-A).
///
/// Mirrors [`ProcedureBodySynthesizer`], but the produced plugin lands
/// in `PluginRegistry::triggers()` (via `PluginRegistrar::trigger`)
/// instead of as a callable procedure, so the transaction commit-path
/// router fires it on matching mutations. `uni-db`'s host implements
/// this using `uni_plugin_host::synthetic_trigger::CypherTriggerSynthesizer`.
pub trait TriggerBodySynthesizer: Send + Sync + std::fmt::Debug {
    /// Build a `TriggerPlugin` whose `fire()` runs the Cypher action
    /// body of `decl` on matching mutation events.
    ///
    /// # Errors
    ///
    /// Returns a free-form error string on synthesis failure — notably
    /// a `[SYNC]` event-filter marker, which v1 rejects at declare time
    /// (synchronous before-commit WRITE actions are unsafe).
    fn synthesize(
        &self,
        decl: &DeclaredPlugin,
    ) -> Result<Arc<dyn uni_plugin::traits::trigger::TriggerPlugin>, String>;

    /// Check a new declaration against the plugins it will run with, before
    /// it is installed or persisted: `declareTrigger` calls this, a restart's
    /// replay does not (plugins added after open are not registered yet then,
    /// and the commit path compiles every predicate again).
    ///
    /// # Errors
    ///
    /// Returns why `decl` cannot run against `registry` — for a `WHEN`
    /// predicate, that it does not compile (a syntax error, a reference
    /// outside the event row, an unknown function).
    fn check(&self, decl: &DeclaredPlugin, registry: &PluginRegistry) -> Result<(), String>;

    /// Decide whether the principal of `ctx` may declare `decl`, before it is installed
    /// or persisted.
    ///
    /// The body runs later for whoever fires the trigger, without being judged again, so
    /// it is judged now: the declaring principal needs every right the body
    /// uses, from the policies in `registry`, and the body may do no more
    /// than write. Its event filter subscribes the declaring principal to the
    /// rows of a label or edge type, which takes the right to read them. A
    /// restart's replay does not call this.
    ///
    /// # Errors
    ///
    /// The refusal, whose cause is the typed error (a policy's denial, a body
    /// that does not parse or exceeds its bound).
    fn admit(
        &self,
        decl: &DeclaredPlugin,
        ctx: &uni_plugin::traits::procedure::ProcedureContext<'_>,
        registry: &Arc<PluginRegistry>,
    ) -> Result<(), uni_plugin::FnError>;
}

impl std::fmt::Debug for CustomPlugin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CustomPlugin")
            .field("store", &self.store)
            .field("declared_count", &self.store.list().len())
            .finish_non_exhaustive()
    }
}

impl CustomPlugin {
    /// Reserved plugin id.
    pub const ID: &'static str = "custom";

    /// Construct with the given registry handle and persistence
    /// backend.
    ///
    /// On construction, the persistence backend is queried for every
    /// previously declared plugin and each one is re-installed into
    /// `store` (re-registration into `registry` happens lazily — the
    /// first time the plugin is invoked, or eagerly through
    /// [`Self::reactivate_into_registry`]).
    ///
    /// # Errors
    ///
    /// Returns [`CustomError::Persistence`] if the backend's
    /// `load_all` fails.
    pub fn new(
        registry: Arc<PluginRegistry>,
        persistence: Arc<dyn Persistence>,
    ) -> Result<Self, CustomError> {
        let store = Arc::new(DeclaredPluginStore::new());
        let initial = persistence.load_all()?;
        for plugin in initial {
            // Reinsert with relaxed validation — persisted records
            // may include forward references that the store's
            // dependency check would reject during one-by-one
            // insertion. We trust persisted data.
            store.declare_unchecked(plugin);
        }
        Ok(Self {
            store,
            registry,
            persistence,
            procedure_synthesizer: None,
            trigger_synthesizer: None,
            authority: None,
            manifest: std::sync::OnceLock::new(),
        })
    }

    /// Attach the host's [`DeclarationAuthority`], before
    /// [`Self::reactivate_into_registry`].
    #[must_use]
    pub fn with_authority(mut self, authority: Arc<dyn DeclarationAuthority>) -> Self {
        self.authority = Some(authority);
        self
    }

    /// Attach a host-side synthesizer so declared procedures (and
    /// triggers) can install executable plugins at declare time.
    ///
    /// The host (uni-db) calls this immediately after [`Self::new`].
    /// Synthesizer-less construction remains valid — declared
    /// procedures/triggers are recorded + persisted but not
    /// registered as invocable plugins.
    #[must_use]
    pub fn with_procedure_synthesizer(
        mut self,
        synthesizer: Arc<dyn ProcedureBodySynthesizer>,
    ) -> Self {
        self.procedure_synthesizer = Some(synthesizer);
        self
    }

    /// Attach a host-side trigger synthesizer so declared triggers
    /// install executable [`TriggerBodySynthesizer`]-produced
    /// `TriggerPlugin`s at declare time and on restart (WS-A). Without
    /// it, declared triggers are recorded + persisted but never fire.
    #[must_use]
    pub fn with_trigger_synthesizer(
        mut self,
        synthesizer: Arc<dyn TriggerBodySynthesizer>,
    ) -> Self {
        self.trigger_synthesizer = Some(synthesizer);
        self
    }

    /// Construct with no persistence (in-memory only) and a fresh
    /// [`PluginRegistry`] handle.
    ///
    /// Used by tests that exercise the meta-plugin in isolation.
    #[must_use]
    pub fn new_in_memory() -> Self {
        Self::new(Arc::new(PluginRegistry::new()), Arc::new(NullPersistence))
            .expect("NullPersistence cannot fail")
    }

    /// Access the underlying declared-plugin store.
    #[must_use]
    pub fn store(&self) -> &Arc<DeclaredPluginStore> {
        &self.store
    }

    /// Access the shared registry handle.
    #[must_use]
    pub fn registry(&self) -> &Arc<PluginRegistry> {
        &self.registry
    }

    /// Replay every persisted declaration into the registry.
    ///
    /// Called by the host immediately after [`Self::new`] so that
    /// declarations survive restart. Skips declarations whose qname
    /// is already registered as a native plugin (they remain marked
    /// `active=false` in the store).
    ///
    /// # Errors
    ///
    /// Returns [`CustomError::Registration`] on registrar errors
    /// other than `DuplicateRegistration` (which is expected for
    /// shadowed declarations and downgrades the record to inactive).
    pub fn reactivate_into_registry(&self) -> Result<(), CustomError> {
        let declarations = self.declarations();
        let mut records = self.store.list();
        // The active ones first: a record that was shadowed must not take the
        // place of the declaration it was shadowed by. An earlier release
        // recorded `lib.P` beside another principal's `lib.p`, which are one
        // name to the registry, and the order of the spellings decided.
        records.sort_by_key(|r| (!r.active, r.dependencies.len()));
        for record in records {
            let install_result = if declarations.is_native(&record.qname, &self.registry) {
                Err(CustomError::NativeShadow(record.qname.clone()))
            } else if declarations.installs(&record) {
                declarations.install_into(&self.registry, &record)
            } else {
                // Record-only: nothing installs its kind here.
                continue;
            };
            let mut record = record;
            match install_result {
                Ok(()) if !record.active => {
                    record.active = true;
                    self.store.replace(record.clone());
                    if let Err(e) = self.persistence.save(&record) {
                        tracing::error!(
                            error = %e,
                            "could not persist that a declaration is active again; it will be \
                             re-derived on the next restart",
                        );
                    }
                }
                Ok(()) => {}
                // A stored trigger declaration that no longer parses (an event
                // filter an earlier release accepted and ignored, such as a
                // misspelt verb) is not installed: it is marked inactive,
                // which `uni.plugin.listDeclared()` reports, and the open
                // continues. Failing the open would leave no way to drop it.
                Err(CustomError::BodyParse(reason)) if record.kind == "trigger" => {
                    tracing::error!(
                        trigger = %record.qname,
                        %reason,
                        "a declared trigger no longer parses and was not installed; it is \
                         listed as inactive by uni.plugin.listDeclared(). Drop it with \
                         uni.plugin.dropDeclared() and declare it again with a valid filter",
                    );
                    record.active = false;
                    self.store.replace(record.clone());
                    if let Err(e) = self.persistence.save(&record) {
                        tracing::error!(
                            error = %e,
                            "could not persist an inactive declared trigger during \
                             reactivation; it will be re-derived on the next restart",
                        );
                    }
                }
                Err(CustomError::NativeShadow(_)) => {
                    record.active = false;
                    self.store.replace(record.clone());
                    // #233 P3: recorded rather than propagated. This is the
                    // boot hydration path, and the downgrade is re-derived from
                    // persisted state on every restart, so a failed write here
                    // converges by itself — failing startup over it would be
                    // worse than the condition. Same reasoning as
                    // `SchedulerHost::spawn`'s degraded load.
                    if let Err(e) = self.persistence.save(&record) {
                        tracing::error!(
                            error = %e,
                            "could not persist a native-shadow downgrade during reactivation; \
                             it will be re-derived on the next restart",
                        );
                    }
                }
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    /// The declarations with everything that installs them.
    fn declarations(&self) -> declarations::Declarations {
        let mut declarations = declarations::Declarations::new(
            Arc::clone(&self.store),
            Arc::clone(&self.persistence),
            procedures::HomeRegistry::new(&self.registry),
        );
        declarations.procedures = self.procedure_synthesizer.clone();
        declarations.triggers = self.trigger_synthesizer.clone();
        declarations.authority = self.authority.clone();
        declarations
    }

    fn manifest_value() -> uni_plugin::PluginManifest {
        use semver::Version;
        use uni_plugin::{
            AbiRange, Capability, CapabilitySet, Determinism, PluginId, PluginManifest,
            ProvidedSurfaces, Scope, SideEffects,
        };
        PluginManifest {
            id: PluginId::new(Self::ID),
            version: env!("CARGO_PKG_VERSION")
                .parse::<Version>()
                .unwrap_or_else(|_| Version::new(0, 0, 0)),
            abi: AbiRange::parse("^1").expect("manifest ABI range is valid"),
            depends_on: vec![],
            capabilities: CapabilitySet::from_iter_of([
                Capability::Procedure,
                Capability::ProcedureWrites,
                Capability::PluginDeclare,
                // WS-A — declared triggers register into the trigger
                // surface, which the registrar gates on `Trigger`.
                Capability::Trigger,
            ]),
            determinism: Determinism::Nondeterministic,
            // The `uni.plugin.declare*` / `dropDeclared` procedures are
            // write-mode.
            side_effects: SideEffects::Writes,
            scope: Scope::Instance,
            hash: None,
            signature: None,
            provides: ProvidedSurfaces::default(),
            docs: "apoc.custom-style meta-plugin: declare procedures / functions / aggregates / triggers from Cypher."
                .to_owned(),
            metadata: std::collections::BTreeMap::new(),
        }
    }
}

impl uni_plugin::Plugin for CustomPlugin {
    fn manifest(&self) -> &uni_plugin::PluginManifest {
        self.manifest.get_or_init(Self::manifest_value)
    }

    fn register(
        &self,
        r: &mut uni_plugin::PluginRegistrar<'_>,
    ) -> Result<(), uni_plugin::PluginError> {
        use uni_plugin::QName;

        r.procedure(
            QName::new(Self::ID, "plugin.listDeclared"),
            procedures::list_declared_signature(),
            std::sync::Arc::new(procedures::ListDeclaredProcedure::new(Arc::clone(
                &self.store,
            ))),
        )?;
        let declarations = self.declarations();
        r.procedure(
            QName::new(Self::ID, "plugin.dropDeclared"),
            procedures::drop_declared_signature(),
            Arc::new(procedures::DropDeclaredProcedure(declarations.clone())),
        )?;
        r.procedure(
            QName::new(Self::ID, "plugin.declareFunction"),
            procedures::declare_function_signature(),
            Arc::new(procedures::DeclareFunctionProcedure(declarations.clone())),
        )?;
        r.procedure(
            QName::new(Self::ID, "plugin.declareProcedure"),
            procedures::declare_procedure_signature(),
            Arc::new(procedures::DeclareProcedureProcedure(declarations.clone())),
        )?;
        r.procedure(
            QName::new(Self::ID, "plugin.declareAggregate"),
            procedures::declare_aggregate_signature(),
            Arc::new(procedures::DeclareAggregateProcedure(declarations.clone())),
        )?;
        r.procedure(
            QName::new(Self::ID, "plugin.declareTrigger"),
            procedures::declare_trigger_signature(),
            Arc::new(procedures::DeclareTriggerProcedure(declarations)),
        )?;
        Ok(())
    }
}

pub mod procedures;

// -------------------------------------------------------------
// DeclaredPluginStore
// -------------------------------------------------------------

/// In-memory store for declared plugins.
///
/// The store is the source of truth for dependency analysis and
/// listing; persistence rides through [`Persistence`] and replays
/// the same records through this store on construction.
#[derive(Debug, Default)]
pub struct DeclaredPluginStore {
    by_qname: std::sync::RwLock<std::collections::BTreeMap<String, DeclaredPlugin>>,
    /// The qnames with an uncommitted change, in lower case, which is what the
    /// registry tells them apart by: which transaction made it, and how many
    /// it made.
    claims: std::sync::Mutex<std::collections::HashMap<String, (usize, usize)>>,
}

impl DeclaredPluginStore {
    /// Construct an empty store.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Reserves `qname`, in any spelling, for a change by `owner`, until
    /// [`Self::release`]. Owner `0`, a call outside a transaction, shares
    /// nothing with another one.
    ///
    /// # Errors
    ///
    /// The name, `qname` or one of `dependencies`, that another owner is
    /// changing: what it will be is not decided yet.
    pub(crate) fn claim(
        &self,
        owner: usize,
        qname: &str,
        dependencies: &[String],
    ) -> Result<(), String> {
        let mut claims = self.claims.lock().expect("declared-plugin lock poisoned");
        for name in std::iter::once(qname).chain(dependencies.iter().map(String::as_str)) {
            if claims
                .get(&name.to_lowercase())
                .is_some_and(|(by, _)| *by != owner || owner == 0)
            {
                return Err(name.to_owned());
            }
        }
        claims.entry(qname.to_lowercase()).or_insert((owner, 0)).1 += 1;
        Ok(())
    }

    /// Ends one change of `qname`.
    pub(crate) fn release(&self, qname: &str) {
        let mut claims = self.claims.lock().expect("declared-plugin lock poisoned");
        let qname = qname.to_lowercase();
        if let Some((_, changes)) = claims.get_mut(&qname) {
            *changes -= 1;
            if *changes == 0 {
                claims.remove(&qname);
            }
        }
    }

    /// Removes `qname` whatever depends on it, to undo its declaration.
    pub(crate) fn remove(&self, qname: &str) {
        self.by_qname
            .write()
            .expect("declared-plugin lock poisoned")
            .remove(qname);
    }

    /// Declare a new plugin or replace an existing declaration with
    /// dependency + cycle validation.
    ///
    /// # Errors
    ///
    /// Returns [`CustomError::DependencyMissing`] if any declared
    /// dependency is not present in the store. Returns
    /// [`CustomError::DependencyCycle`] if adding this plugin would
    /// introduce a cycle.
    pub fn declare(&self, plugin: DeclaredPlugin) -> Result<(), CustomError> {
        // Validate-and-insert atomically under a single write lock.
        // Splitting validation (read lock) from insertion (separate
        // write lock) opens a check-then-act (TOCTOU) window in which
        // two concurrent declares can each pass validation and then both
        // commit — persisting a dependency cycle the checks were meant
        // to reject. Holding the write lock across both steps closes it.
        let mut map = self
            .by_qname
            .write()
            .expect("declared-plugin lock poisoned");
        for dep in &plugin.dependencies {
            if !map.contains_key(dep) {
                return Err(CustomError::DependencyMissing {
                    dependent: plugin.qname.clone(),
                    dep: dep.clone(),
                });
            }
        }
        if would_introduce_cycle(&map, &plugin) {
            return Err(CustomError::DependencyCycle(chain_starting_at(
                &map, &plugin,
            )));
        }
        map.insert(plugin.qname.clone(), plugin);
        Ok(())
    }

    /// Insert / replace without dependency validation. Used by the
    /// reactivation path (records from persistence are trusted).
    pub fn declare_unchecked(&self, plugin: DeclaredPlugin) {
        self.by_qname
            .write()
            .expect("declared-plugin lock poisoned")
            .insert(plugin.qname.clone(), plugin);
    }

    /// Look up a declared plugin by qname.
    #[must_use]
    pub fn get(&self, qname: &str) -> Option<DeclaredPlugin> {
        self.by_qname
            .read()
            .expect("declared-plugin lock poisoned")
            .get(qname)
            .cloned()
    }

    /// The declarations of `qname` in any spelling.
    ///
    /// Names that differ in case only are one name to the registry.
    #[must_use]
    pub fn get_any_case(&self, qname: &str) -> Vec<DeclaredPlugin> {
        let map = self.by_qname.read().expect("declared-plugin lock poisoned");
        spelled(&map, qname).into_iter().cloned().collect()
    }

    /// Drop a declared plugin.
    ///
    /// Returns `true` if the plugin existed.
    ///
    /// # Errors
    ///
    /// Returns [`CustomError::DependencyMissing`] if the plugin is a
    /// dependency of another declared plugin (cascade mode lives at
    /// [`Self::drop_cascade`]).
    pub fn drop_declared(&self, qname: &str) -> Result<bool, CustomError> {
        let mut map = self
            .by_qname
            .write()
            .expect("declared-plugin lock poisoned");
        for other in map.values() {
            if other.dependencies.iter().any(|d| d == qname) {
                return Err(CustomError::DependencyMissing {
                    dependent: other.qname.clone(),
                    dep: qname.to_owned(),
                });
            }
        }
        Ok(map.remove(qname).is_some())
    }

    /// Drop a declared plugin together with every dependent.
    ///
    /// Returns the qnames removed in topological (leaves-first)
    /// order.
    pub fn drop_cascade(&self, qname: &str) -> Vec<String> {
        let mut removed = Vec::new();
        let mut map = self
            .by_qname
            .write()
            .expect("declared-plugin lock poisoned");
        let mut stack = vec![qname.to_owned()];
        while let Some(target) = stack.pop() {
            let dependents: Vec<String> = map
                .iter()
                .filter(|(_, p)| p.dependencies.iter().any(|d| d == &target))
                .map(|(k, _)| k.clone())
                .collect();
            if dependents.is_empty() {
                if map.remove(&target).is_some() {
                    removed.push(target);
                }
            } else {
                stack.push(target);
                for d in dependents {
                    stack.push(d);
                }
            }
        }
        removed
    }

    /// Replace an existing record (no validation). Used for
    /// shadow-flag updates.
    pub fn replace(&self, plugin: DeclaredPlugin) {
        self.declare_unchecked(plugin);
    }

    /// List every declared plugin.
    #[must_use]
    pub fn list(&self) -> Vec<DeclaredPlugin> {
        self.by_qname
            .read()
            .expect("declared-plugin lock poisoned")
            .values()
            .cloned()
            .collect()
    }
}

/// The records of `qname` in any spelling.
fn spelled<'a>(
    map: &'a std::collections::BTreeMap<String, DeclaredPlugin>,
    qname: &str,
) -> Vec<&'a DeclaredPlugin> {
    let lower = qname.to_lowercase();
    map.values()
        .filter(|p| p.qname.to_lowercase() == lower)
        .collect()
}

fn would_introduce_cycle(
    map: &std::collections::BTreeMap<String, DeclaredPlugin>,
    candidate: &DeclaredPlugin,
) -> bool {
    fn reachable(
        map: &std::collections::BTreeMap<String, DeclaredPlugin>,
        start: &str,
        target: &str,
        visited: &mut std::collections::BTreeSet<String>,
    ) -> bool {
        if start == target {
            return true;
        }
        if !visited.insert(start.to_owned()) {
            return false;
        }
        if let Some(node) = map.get(start) {
            for d in &node.dependencies {
                if reachable(map, d, target, visited) {
                    return true;
                }
            }
        }
        false
    }
    let mut visited = std::collections::BTreeSet::new();
    candidate
        .dependencies
        .iter()
        .any(|d| reachable(map, d, &candidate.qname, &mut visited))
}

/// Reconstruct the dependency cycle that would be introduced by adding
/// `candidate` to `map`.
///
/// Returned vector starts and ends with `candidate.qname`, with the
/// intermediate nodes naming the chain that closes the cycle (e.g.
/// `["a", "b", "c", "a"]`). If no cycle is reachable from any of
/// `candidate`'s dependencies, a single-element vector containing only
/// `candidate.qname` is returned as a defensive fallback.
fn chain_starting_at(
    map: &std::collections::BTreeMap<String, DeclaredPlugin>,
    candidate: &DeclaredPlugin,
) -> Vec<String> {
    fn dfs(
        map: &std::collections::BTreeMap<String, DeclaredPlugin>,
        node: &str,
        target: &str,
        stack: &mut Vec<String>,
        visited: &mut std::collections::BTreeSet<String>,
    ) -> bool {
        stack.push(node.to_owned());
        if node == target {
            return true;
        }
        if !visited.insert(node.to_owned()) {
            stack.pop();
            return false;
        }
        if let Some(declared) = map.get(node) {
            for dep in &declared.dependencies {
                if dfs(map, dep, target, stack, visited) {
                    return true;
                }
            }
        }
        stack.pop();
        false
    }

    let mut visited = std::collections::BTreeSet::new();
    for dep in &candidate.dependencies {
        let mut stack = vec![candidate.qname.clone()];
        if dfs(map, dep, &candidate.qname, &mut stack, &mut visited) {
            return stack;
        }
    }
    vec![candidate.qname.clone()]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn declared_plugin_round_trip_json() {
        let d = DeclaredPlugin {
            qname: "mycorp.fullName".to_owned(),
            kind: "function".to_owned(),
            body: "$first + ' ' + $last".to_owned(),
            signature_json: r#"{"args":["string","string"],"returns":"string"}"#.to_owned(),
            dependencies: vec![],
            declared_by: "alice".to_owned(),
            active: true,
        };
        let s = serde_json::to_string(&d).unwrap();
        let parsed: DeclaredPlugin = serde_json::from_str(&s).unwrap();
        assert_eq!(d, parsed);
    }

    #[test]
    fn custom_plugin_constructs_in_memory() {
        let _ = CustomPlugin::new_in_memory();
    }

    // M11 A.4: synthesizer integration tests.

    /// Mock synthesizer that produces a trivial ProcedurePlugin
    /// suitable for testing the registration path without depending
    /// on `uni-query`.
    #[derive(Debug)]
    struct StubSynthesizer {
        synthesized_count: std::sync::atomic::AtomicUsize,
    }

    impl StubSynthesizer {
        fn new() -> Self {
            Self {
                synthesized_count: std::sync::atomic::AtomicUsize::new(0),
            }
        }

        fn count(&self) -> usize {
            self.synthesized_count
                .load(std::sync::atomic::Ordering::SeqCst)
        }
    }

    impl crate::ProcedureBodySynthesizer for StubSynthesizer {
        fn synthesize(
            &self,
            _decl: &DeclaredPlugin,
        ) -> Result<Arc<dyn uni_plugin::traits::procedure::ProcedurePlugin>, String> {
            self.synthesized_count
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(Arc::new(StubProcedure {
                signature: stub_signature(),
            }))
        }

        fn admit(
            &self,
            _decl: &DeclaredPlugin,
            _ctx: &uni_plugin::traits::procedure::ProcedureContext<'_>,
            _registry: &Arc<PluginRegistry>,
        ) -> Result<(), uni_plugin::FnError> {
            Ok(())
        }
    }

    #[derive(Debug)]
    struct StubProcedure {
        signature: uni_plugin::traits::procedure::ProcedureSignature,
    }

    fn stub_signature() -> uni_plugin::traits::procedure::ProcedureSignature {
        use arrow_schema::{DataType, Field};
        uni_plugin::traits::procedure::ProcedureSignature {
            args: vec![],
            yields: vec![Field::new("ok", DataType::Boolean, false)],
            reads: uni_plugin::traits::procedure::GraphReads::Nothing,
            mode: uni_plugin::traits::procedure::ProcedureMode::Read,
            side_effects: uni_plugin::SideEffects::ReadOnly,
            null_handling: uni_plugin::traits::scalar::NullHandling::UserHandled,
            docs: "stub".to_owned(),
        }
    }

    impl uni_plugin::traits::procedure::ProcedurePlugin for StubProcedure {
        fn signature(&self) -> &uni_plugin::traits::procedure::ProcedureSignature {
            &self.signature
        }

        fn invoke(
            &self,
            _ctx: uni_plugin::traits::procedure::ProcedureContext<'_>,
            _args: &[datafusion::logical_expr::ColumnarValue],
        ) -> Result<datafusion::execution::SendableRecordBatchStream, uni_plugin::FnError> {
            unimplemented!(
                "StubProcedure does not execute; the synthesizer test only checks registration"
            )
        }
    }

    #[test]
    fn synthesizer_synthesize_called_on_reactivate() {
        let synth = Arc::new(StubSynthesizer::new());
        let store = Arc::new(DeclaredPluginStore::new());
        // Pre-populate a procedure-kind declaration.
        store
            .declare(DeclaredPlugin {
                qname: "mycorp.findFriends".to_owned(),
                kind: "procedure".to_owned(),
                body: "MATCH (p)-[:KNOWS]->(f) RETURN f".to_owned(),
                signature_json: "{}".to_owned(),
                dependencies: vec![],
                declared_by: "test".to_owned(),
                active: true,
            })
            .unwrap();

        let registry = Arc::new(uni_plugin::PluginRegistry::new());
        // We can't construct CustomPlugin with this pre-populated
        // store directly (its `new` reloads via persistence). Build
        // by hand and then call reactivate_into_registry.
        let plugin = CustomPlugin {
            store: Arc::clone(&store),
            registry: Arc::clone(&registry),
            persistence: Arc::new(NullPersistence),
            procedure_synthesizer: Some(synth.clone()),
            trigger_synthesizer: None,
            authority: None,
            manifest: std::sync::OnceLock::new(),
        };
        plugin
            .reactivate_into_registry()
            .expect("reactivate must call synthesizer for procedure-kind records");
        assert_eq!(
            synth.count(),
            1,
            "synthesizer should have been called for the one procedure declaration"
        );
    }

    #[test]
    fn reactivate_skips_procedure_when_no_synthesizer() {
        let store = Arc::new(DeclaredPluginStore::new());
        store
            .declare(DeclaredPlugin {
                qname: "mycorp.findFriends".to_owned(),
                kind: "procedure".to_owned(),
                body: "MATCH (p)-[:KNOWS]->(f) RETURN f".to_owned(),
                signature_json: "{}".to_owned(),
                dependencies: vec![],
                declared_by: "test".to_owned(),
                active: true,
            })
            .unwrap();

        let registry = Arc::new(uni_plugin::PluginRegistry::new());
        let plugin = CustomPlugin {
            store,
            registry,
            persistence: Arc::new(NullPersistence),
            procedure_synthesizer: None, // no synthesizer
            trigger_synthesizer: None,
            authority: None,
            manifest: std::sync::OnceLock::new(),
        };
        plugin
            .reactivate_into_registry()
            .expect("reactivate must succeed even with procedure records when no synthesizer");
        // No assertion needed — the absence of a panic is the
        // pre-M11 behavior we preserve.
    }

    // M11 A.1: capability-gate tests for `declareProcedure WRITE`.

    fn utf8_scalar(s: &str) -> datafusion::logical_expr::ColumnarValue {
        datafusion::logical_expr::ColumnarValue::Scalar(datafusion::scalar::ScalarValue::Utf8(
            Some(s.to_owned()),
        ))
    }

    fn drive_declare_procedure(
        args: &[datafusion::logical_expr::ColumnarValue],
        principal: Option<&uni_plugin::traits::connector::Principal>,
    ) -> Result<(), uni_plugin::FnError> {
        let store = Arc::new(DeclaredPluginStore::new());
        let decl = procedures::DeclareProcedureProcedure::new(store, Arc::new(NullPersistence));
        let mut ctx = uni_plugin::traits::procedure::ProcedureContext::new();
        if let Some(p) = principal {
            ctx = ctx.with_principal(p);
        }
        use uni_plugin::traits::procedure::ProcedurePlugin;
        decl.invoke(ctx, args).map(|_| ())
    }

    #[test]
    fn declare_procedure_write_rejected_without_procedure_writes() {
        let args = vec![
            utf8_scalar("mycorp.deleteAll"),
            utf8_scalar("MATCH (n) DETACH DELETE n"),
            utf8_scalar("WRITE"),
            utf8_scalar("[]"),
            utf8_scalar("[]"),
        ];
        let p = uni_plugin::traits::connector::Principal {
            id: "alice".to_owned(),
            groups: vec![],
            capabilities: uni_plugin::CapabilitySet::new(),
        };
        let err = drive_declare_procedure(&args, Some(&p))
            .expect_err("WRITE without ProcedureWrites must fail");
        assert_eq!(err.code, 0xB09, "expected capability-denied code 0xB09");
    }

    #[test]
    fn declare_procedure_write_allowed_with_procedure_writes() {
        let args = vec![
            utf8_scalar("mycorp.deleteAll"),
            utf8_scalar("MATCH (n) DETACH DELETE n"),
            utf8_scalar("WRITE"),
            utf8_scalar("[]"),
            utf8_scalar("[]"),
        ];
        let mut caps = uni_plugin::CapabilitySet::new();
        caps.insert(uni_plugin::Capability::ProcedureWrites);
        let p = uni_plugin::traits::connector::Principal {
            id: "admin".to_owned(),
            groups: vec!["admin".to_owned()],
            capabilities: caps,
        };
        drive_declare_procedure(&args, Some(&p)).expect("WRITE with ProcedureWrites must succeed");
    }

    #[test]
    fn declare_procedure_read_does_not_require_procedure_writes() {
        let args = vec![
            utf8_scalar("mycorp.findFriends"),
            utf8_scalar("MATCH (p)-[:KNOWS]->(f) RETURN f"),
            utf8_scalar("READ"),
            utf8_scalar("[]"),
            utf8_scalar("[]"),
        ];
        let p = uni_plugin::traits::connector::Principal::anonymous();
        drive_declare_procedure(&args, Some(&p))
            .expect("READ mode declaration must not require ProcedureWrites");
    }

    /// A declared body runs in the declared mode, so a mode that admits
    /// writes needs the capability naming it. Only `WRITE` was checked.
    #[test]
    fn declare_procedure_needs_the_capability_of_its_mode() {
        use uni_plugin::Capability;
        let declare = |mode: &str, capability: Option<Capability>| {
            let args =
                ["mycorp.wipe", "MATCH (n) DETACH DELETE n", mode, "[]", "[]"].map(utf8_scalar);
            let principal = uni_plugin::traits::connector::Principal {
                id: "alice".to_owned(),
                groups: vec![],
                capabilities: uni_plugin::CapabilitySet::from_iter_of(capability),
            };
            drive_declare_procedure(&args, Some(&principal)).map_err(|e| e.code)
        };
        for (mode, needed) in [
            ("WRITE", Capability::ProcedureWrites),
            ("schema", Capability::ProcedureSchema),
            ("DBMS", Capability::ProcedureDbms),
        ] {
            assert_eq!(
                declare(mode, None),
                Err(0xB09),
                "{mode} without its capability"
            );
            assert_eq!(declare(mode, Some(needed)), Ok(()), "{mode} with it");
        }
        assert_eq!(
            declare("DBMS", Some(Capability::ProcedureWrites)),
            Err(0xB09)
        );
        assert_eq!(
            declare("WIRTE", Some(Capability::ProcedureWrites)),
            Err(uni_plugin::FnError::CODE_TYPE_COERCION),
            "an unknown mode was stored and later read as READ"
        );
    }

    fn make(qname: &str, deps: &[&str]) -> DeclaredPlugin {
        DeclaredPlugin {
            qname: qname.to_owned(),
            kind: "function".to_owned(),
            body: String::new(),
            signature_json: "{}".to_owned(),
            dependencies: deps.iter().map(|s| s.to_string()).collect(),
            declared_by: "test".to_owned(),
            active: true,
        }
    }

    #[test]
    fn store_declare_and_get() {
        let s = DeclaredPluginStore::new();
        s.declare(make("a.foo", &[])).unwrap();
        assert_eq!(s.get("a.foo").unwrap().qname, "a.foo");
    }

    #[test]
    fn store_rejects_missing_dependency() {
        let s = DeclaredPluginStore::new();
        match s.declare(make("a.foo", &["a.bar"])) {
            Err(CustomError::DependencyMissing { dependent, dep }) => {
                assert_eq!(dependent, "a.foo");
                assert_eq!(dep, "a.bar");
            }
            other => panic!("expected DependencyMissing, got {other:?}"),
        }
    }

    #[test]
    fn store_detects_cycle() {
        let s = DeclaredPluginStore::new();
        s.declare(make("a", &[])).unwrap();
        s.declare(make("b", &["a"])).unwrap();
        match s.declare(make("a", &["b"])) {
            Err(CustomError::DependencyCycle(_)) => {}
            other => panic!("expected DependencyCycle, got {other:?}"),
        }
    }

    #[test]
    fn store_protects_against_drop_with_dependents() {
        let s = DeclaredPluginStore::new();
        s.declare(make("a", &[])).unwrap();
        s.declare(make("b", &["a"])).unwrap();
        assert!(s.drop_declared("a").is_err());
        assert!(s.drop_declared("b").unwrap());
        assert!(s.drop_declared("a").unwrap());
    }

    #[test]
    fn store_cascade_removes_dependents() {
        let s = DeclaredPluginStore::new();
        s.declare(make("a", &[])).unwrap();
        s.declare(make("b", &["a"])).unwrap();
        s.declare(make("c", &["b"])).unwrap();
        let removed = s.drop_cascade("a");
        assert_eq!(removed.len(), 3);
        assert!(removed.iter().any(|q| q == "a"));
        assert!(removed.iter().any(|q| q == "b"));
        assert!(removed.iter().any(|q| q == "c"));
        assert!(s.list().is_empty());
    }

    #[test]
    fn store_list_returns_all_declared() {
        let s = DeclaredPluginStore::new();
        s.declare(make("x", &[])).unwrap();
        s.declare(make("y", &[])).unwrap();
        assert_eq!(s.list().len(), 2);
    }
}
