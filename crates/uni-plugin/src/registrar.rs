//! The [`PluginRegistrar`] a plugin's `register()` method calls.
//!
//! Every registration method is capability-gated against the effective
//! capability set computed at load time (manifest-declared ∩ host-granted).
//! Registrations claiming a `QName` that is already taken fail with
//! [`crate::PluginError::DuplicateRegistration`].

use std::sync::Arc;

use smol_str::SmolStr;

use crate::capability::{Capability, CapabilitySet};
use crate::errors::PluginError;
use crate::plugin::PluginId;
use crate::qname::QName;
use crate::registry::PluginRegistry;
use crate::surfaces::{
    AggregateSurface, AlgorithmSurface, AppendReg, AuthSurface, AuthzSurface, BackgroundJobSurface,
    CatalogSurface, CdcSurface, CrdtSurface, DynPendingRegistration, HookSurface, KeyedUniqueReg,
    LabelStorageSurface, LocyAggregateSurface, LocyGeneratorSurface, LocyPredicateSurface,
    NamedUniqueReg, OptimizerRuleSurface, ProcedureSurface, ReplacementScanSurface, ScalarSurface,
    TriggerSurface, VersionedReg, WindowSurface,
};
use crate::traits::aggregate::{AggSignature, AggregatePluginFn};
use crate::traits::algorithm::AlgorithmProvider;
use crate::traits::background::BackgroundJobProvider;
use crate::traits::catalog::{CatalogProvider, ReplacementScanProvider};
use crate::traits::cdc::CdcOutputProvider;
use crate::traits::collation::CollationProvider;
use crate::traits::connector::{AuthProvider, AuthzPolicy};
use crate::traits::crdt::{CrdtKind, CrdtKindProvider};
use crate::traits::hook::SessionHook;
use crate::traits::index::{IndexKind, IndexKindProvider};
use crate::traits::locy::{
    GenSignature, LocyAggregate, LocyGenerator, LocyPredicate, PredSignature,
};
use crate::traits::operator::OptimizerRuleProvider;
use crate::traits::procedure::{ProcedurePlugin, ProcedureSignature};
use crate::traits::scalar::{FnSignature, ScalarPluginFn};
use crate::traits::trigger::{TriggerEventMask, TriggerPlugin};
use crate::traits::types::LogicalTypeProvider;
use crate::traits::window::{WindowPluginFn, WindowSignature};

/// The builder passed to [`crate::Plugin::register`].
///
/// Each registration method takes a [`QName`] and a trait-object
/// implementation. The registrar verifies the corresponding capability is
/// present in the effective set, rejects duplicate qnames, and forwards the
/// registration to the [`PluginRegistry`].
///
/// The registrar is short-lived: one is created per `register()` call;
/// changes flush to the [`PluginRegistry`] when `register()` returns
/// successfully. A failed `register()` rolls back any partial state.
pub struct PluginRegistrar<'a> {
    plugin_id: PluginId,
    effective_caps: &'a CapabilitySet,
    /// What registered algorithms may use when called, if less than
    /// `effective_caps`; see [`Self::limit_call_capabilities`].
    call_caps: Option<CapabilitySet>,
    registry: &'a PluginRegistry,
    pending: Vec<Box<dyn DynPendingRegistration>>,
    /// Triggers staged via [`Self::trigger`]. The pending registrations are
    /// type-erased, so they are kept here too, for the host to compile each
    /// one's predicate before the commit ([`Self::staged_triggers`]).
    triggers: Vec<Arc<dyn TriggerPlugin>>,
    /// What the staged registrations are, for [`Self::check_manifest`].
    staged: StagedSummary,
}

/// A summary of the staged registrations, compared against the manifest's
/// `provides`, `side_effects` and `determinism` by
/// [`PluginRegistrar::check_manifest`].
#[derive(Debug, Default)]
struct StagedSummary {
    scalar_fns: Vec<(SmolStr, datafusion::logical_expr::Volatility)>,
    aggregate_fns: Vec<(SmolStr, datafusion::logical_expr::Volatility)>,
    window_fns: Vec<(SmolStr, datafusion::logical_expr::Volatility)>,
    procedures: Vec<(
        SmolStr,
        crate::traits::procedure::ProcedureMode,
        crate::capability::SideEffects,
    )>,
    locy_aggregates: Vec<SmolStr>,
    locy_predicates: Vec<SmolStr>,
    algorithms: Vec<SmolStr>,
    crdt_kinds: Vec<SmolStr>,
    hooks: bool,
    triggers: bool,
    background_jobs: bool,
}

impl<'a> std::fmt::Debug for PluginRegistrar<'a> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PluginRegistrar")
            .field("plugin_id", &self.plugin_id)
            .field("pending", &self.pending.len())
            .finish_non_exhaustive()
    }
}

impl<'a> PluginRegistrar<'a> {
    /// Construct a registrar for the given plugin.
    ///
    /// Created by the host loader; plugin authors never construct these
    /// directly.
    #[must_use]
    pub fn new(
        plugin_id: PluginId,
        effective_caps: &'a CapabilitySet,
        registry: &'a PluginRegistry,
    ) -> Self {
        Self {
            plugin_id,
            effective_caps,
            call_caps: None,
            registry,
            pending: Vec::new(),
            triggers: Vec::new(),
            staged: StagedSummary::default(),
        }
    }

    /// The triggers staged on this registrar, in registration order.
    ///
    /// The host compiles each one's `predicate_source` before
    /// [`Self::commit_to_registry`], so a predicate that does not compile (an
    /// unknown function, a syntax error) refuses the registration instead of
    /// failing later commits. Empty until [`Self::trigger`] is called.
    #[must_use]
    pub fn staged_triggers(&self) -> &[Arc<dyn TriggerPlugin>] {
        &self.triggers
    }

    /// Returns the plugin id being registered.
    #[must_use]
    pub fn plugin_id(&self) -> &PluginId {
        &self.plugin_id
    }

    /// Override the plugin id mid-registration.
    ///
    /// Used by external loaders (`uni-plugin-extism`, `uni-plugin-wasm`)
    /// during their two-pass dance: pass 1 reads the plugin's
    /// `manifest` export to learn the canonical id, then sets it here
    /// so that `validate_qname` accepts qnames in the plugin's
    /// declared namespace.
    pub fn set_plugin_id(&mut self, plugin_id: PluginId) {
        self.plugin_id = plugin_id;
    }

    /// Limits what algorithms registered from here on may use when called.
    ///
    /// A loader is given two sets: the one of this registrar, which gates what
    /// may be registered, and the host's grants for the plugin, which it
    /// intersects with the plugin's declaration. An algorithm reads the graph
    /// through both, so a loader passes the intersection here before it
    /// registers entries. Without this call the registrar's own set holds.
    pub fn limit_call_capabilities(&mut self, effective: &CapabilitySet) {
        self.call_caps = Some(self.effective_caps.restrict(effective));
    }

    fn require(&self, cap: &Capability) -> Result<(), PluginError> {
        if self.effective_caps.contains_variant(cap) {
            Ok(())
        } else {
            Err(PluginError::CapabilityRequired(cap.clone()))
        }
    }

    fn validate_qname(&self, qname: &QName) -> Result<(), PluginError> {
        if !qname.is_builtin() && qname.namespace() != self.plugin_id.as_str() {
            return Err(PluginError::internal(format!(
                "plugin `{}` cannot register qname `{}` outside its namespace",
                self.plugin_id, qname
            )));
        }
        Ok(())
    }

    /// Register a Cypher scalar function.
    ///
    /// # Errors
    ///
    /// Returns [`PluginError::CapabilityRequired`] if [`Capability::ScalarFn`]
    /// is absent, or [`PluginError::DuplicateRegistration`] (raised at
    /// commit time) on qname collision.
    pub fn scalar_fn(
        &mut self,
        qname: QName,
        sig: FnSignature,
        f: Arc<dyn ScalarPluginFn>,
    ) -> Result<&mut Self, PluginError> {
        self.require(&Capability::ScalarFn)?;
        self.validate_qname(&qname)?;
        self.staged
            .scalar_fns
            .push((SmolStr::new(qname.local()), sig.volatility));
        self.pending.push(Box::new(NamedUniqueReg::<ScalarSurface> {
            q: qname,
            sig,
            provider: f,
        }));
        Ok(self)
    }

    /// Register a Cypher aggregate function.
    ///
    /// # Errors
    ///
    /// Returns [`PluginError::CapabilityRequired`] if [`Capability::AggregateFn`] is absent.
    pub fn aggregate_fn(
        &mut self,
        qname: QName,
        sig: AggSignature,
        f: Arc<dyn AggregatePluginFn>,
    ) -> Result<&mut Self, PluginError> {
        self.require(&Capability::AggregateFn)?;
        self.validate_qname(&qname)?;
        self.staged
            .aggregate_fns
            .push((SmolStr::new(qname.local()), sig.volatility));
        self.pending
            .push(Box::new(NamedUniqueReg::<AggregateSurface> {
                q: qname,
                sig,
                provider: f,
            }));
        Ok(self)
    }

    /// Register a Cypher window function.
    ///
    /// # Errors
    ///
    /// Returns [`PluginError::CapabilityRequired`] if [`Capability::WindowFn`] is absent.
    pub fn window_fn(
        &mut self,
        qname: QName,
        sig: WindowSignature,
        f: Arc<dyn WindowPluginFn>,
    ) -> Result<&mut Self, PluginError> {
        self.require(&Capability::WindowFn)?;
        self.validate_qname(&qname)?;
        self.staged
            .window_fns
            .push((SmolStr::new(qname.local()), sig.volatility));
        self.pending.push(Box::new(NamedUniqueReg::<WindowSurface> {
            q: qname,
            sig,
            provider: f,
        }));
        Ok(self)
    }

    /// Register a Cypher procedure.
    ///
    /// # Errors
    ///
    /// Returns [`PluginError::CapabilityRequired`] if the procedure's mode's
    /// required capability is absent, and
    /// [`PluginError::ProcedureSignatureInvalid`] for a `Read`-mode procedure
    /// declaring `SideEffects::Writes`: the mode decides whether a procedure
    /// gets a writer, so that declaration could not be honoured.
    pub fn procedure(
        &mut self,
        qname: QName,
        sig: ProcedureSignature,
        p: Arc<dyn ProcedurePlugin>,
    ) -> Result<&mut Self, PluginError> {
        use crate::traits::procedure::ProcedureMode;
        if sig.mode == ProcedureMode::Read
            && sig.side_effects == crate::capability::SideEffects::Writes
        {
            return Err(PluginError::ProcedureSignatureInvalid {
                procedure: qname.to_string(),
                reason: "declares side_effects Writes with ProcedureMode::Read; a Read-mode \
                         procedure runs without a writer and cannot write. Declare \
                         ProcedureMode::Write for a procedure that writes, or side_effects \
                         ReadOnly for one that does not"
                    .to_owned(),
            });
        }
        self.require(&Capability::Procedure)?;
        match sig.mode {
            ProcedureMode::Write => self.require(&Capability::ProcedureWrites)?,
            ProcedureMode::Schema => self.require(&Capability::ProcedureSchema)?,
            ProcedureMode::Dbms => self.require(&Capability::ProcedureDbms)?,
            ProcedureMode::Read => {}
        }
        self.validate_qname(&qname)?;
        self.staged
            .procedures
            .push((SmolStr::new(qname.local()), sig.mode, sig.side_effects));
        self.pending
            .push(Box::new(VersionedReg::<ProcedureSurface> {
                q: qname,
                sig,
                provider: p,
            }));
        Ok(self)
    }

    /// Register a Locy aggregate.
    ///
    /// # Errors
    ///
    /// Returns [`PluginError::CapabilityRequired`] if [`Capability::LocyAggregate`] is absent,
    /// and [`PluginError::SurfaceUnsupported`] for an aggregate that does not
    /// declare itself commutative and associative: a `FOLD` accumulates its
    /// rows in no particular order, so its answers would vary.
    pub fn locy_aggregate(
        &mut self,
        qname: QName,
        a: Arc<dyn LocyAggregate>,
    ) -> Result<&mut Self, PluginError> {
        self.require(&Capability::LocyAggregate)?;
        self.validate_qname(&qname)?;
        let lattice = a.semilattice();
        if !(lattice.commutative && lattice.associative) {
            return Err(self.unsupported(
                "locy_aggregate",
                format!(
                    "aggregate `{qname}` declares that its result depends on the order of its \
                     rows, and FOLD gives them in no particular order"
                ),
            ));
        }
        self.staged
            .locy_aggregates
            .push(SmolStr::new(qname.local()));
        self.pending
            .push(Box::new(NamedUniqueReg::<LocyAggregateSurface> {
                q: qname,
                sig: (),
                provider: a,
            }));
        Ok(self)
    }

    /// Register a Locy predicate.
    ///
    /// # Errors
    ///
    /// Returns [`PluginError::CapabilityRequired`] if [`Capability::LocyPredicate`] is absent.
    pub fn locy_predicate(
        &mut self,
        qname: QName,
        sig: PredSignature,
        p: Arc<dyn LocyPredicate>,
    ) -> Result<&mut Self, PluginError> {
        self.require(&Capability::LocyPredicate)?;
        self.validate_qname(&qname)?;
        self.staged
            .locy_predicates
            .push(SmolStr::new(qname.local()));
        self.pending
            .push(Box::new(NamedUniqueReg::<LocyPredicateSurface> {
                q: qname,
                sig,
                provider: p,
            }));
        Ok(self)
    }

    /// Register a Locy generator predicate (table-valued, binds 1:N variables).
    ///
    /// # Errors
    ///
    /// Returns [`PluginError::CapabilityRequired`] if [`Capability::LocyGenerator`] is absent.
    pub fn locy_generator(
        &mut self,
        qname: QName,
        sig: GenSignature,
        p: Arc<dyn LocyGenerator>,
    ) -> Result<&mut Self, PluginError> {
        self.require(&Capability::LocyGenerator)?;
        self.validate_qname(&qname)?;
        self.pending
            .push(Box::new(NamedUniqueReg::<LocyGeneratorSurface> {
                q: qname,
                sig,
                provider: p,
            }));
        Ok(self)
    }

    /// Register a physical optimizer rule.
    ///
    /// The host runs every registered physical rule on each finished
    /// physical plan (Cypher statements and sub-plans, Locy clause bodies,
    /// PROFILE, and EXPLAIN, which builds the physical plan to refuse what
    /// running would refuse and drops it, rendering the logical plan), in
    /// ascending
    /// [`OptimizerRuleProvider::precedence`], before deadline guards and
    /// fetch pushdown. A rule that changes the plan's schema fails the query.
    ///
    /// # Errors
    ///
    /// Returns [`PluginError::CapabilityRequired`] if [`Capability::Operator`]
    /// is absent, and [`PluginError::SurfaceUnsupported`] for a provider whose
    /// [`OptimizerRuleProvider::phase`] is not
    /// [`OptimizerPhase::Physical`](crate::traits::operator::OptimizerPhase::Physical)
    /// or whose [`OptimizerRuleProvider::physical_rule`] is `None`: uni plans
    /// Cypher and Locy into its own logical plan, so a DataFusion logical
    /// rule would never run.
    pub fn optimizer_rule(
        &mut self,
        r: Arc<dyn OptimizerRuleProvider>,
    ) -> Result<&mut Self, PluginError> {
        use crate::traits::operator::OptimizerPhase;
        self.require(&Capability::Operator)?;
        match r.phase() {
            OptimizerPhase::Physical => {
                if r.physical_rule().is_none() {
                    return Err(self.unsupported(
                        "optimizer rule",
                        "a Physical-phase provider returned no physical_rule(); return \
                         Some(rule) from OptimizerRuleProvider::physical_rule",
                    ));
                }
            }
            phase => {
                return Err(self.unsupported(
                    "optimizer rule",
                    format!(
                        "the provider's phase is {phase:?}; uni does not build DataFusion \
                         logical plans for Cypher or Locy, so a logical OptimizerRule would \
                         never run. Register a PhysicalOptimizerRule with \
                         OptimizerPhase::Physical instead"
                    ),
                ));
            }
        }
        self.pending
            .push(Box::new(AppendReg::<OptimizerRuleSurface> { provider: r }));
        Ok(self)
    }

    /// Build a [`PluginError::SurfaceUnsupported`] for this plugin.
    fn unsupported(&self, surface: &'static str, reason: impl Into<String>) -> PluginError {
        PluginError::SurfaceUnsupported {
            plugin: self.plugin_id.to_string(),
            surface,
            reason: reason.into(),
        }
    }

    /// Refused: index kinds are not consulted by the engine.
    ///
    /// No DDL path builds, probes or persists an index through an
    /// [`IndexKindProvider`], so a registered kind would have no effect.
    /// To serve a vector index through a plugin, register an
    /// [`IndexHandle`](crate::traits::index::IndexHandle) with
    /// [`PluginRegistry::register_index_handle`].
    ///
    /// # Errors
    ///
    /// Returns [`PluginError::CapabilityRequired`] if [`Capability::Index`] is
    /// absent, and otherwise always [`PluginError::SurfaceUnsupported`].
    pub fn index_kind(
        &mut self,
        kind: IndexKind,
        _p: Arc<dyn IndexKindProvider>,
    ) -> Result<&mut Self, PluginError> {
        self.require(&Capability::Index)?;
        Err(self.unsupported(
            "index kind",
            format!(
                "index kind `{}`: no DDL path builds or probes an index through an \
                 IndexKindProvider, so the registration would have no effect; register an \
                 IndexHandle with PluginRegistry::register_index_handle for an existing \
                 vector index instead",
                kind.0
            ),
        ))
    }

    /// Register a per-label plugin storage (M5h.2).
    ///
    /// Native-schema label scans for `label` will be routed through
    /// `storage` instead of the host's native backend.
    ///
    /// # Errors
    ///
    /// Returns [`PluginError::CapabilityRequired`] if
    /// [`Capability::Storage`] is absent.
    pub fn label_storage(
        &mut self,
        label: impl Into<SmolStr>,
        storage: Arc<dyn crate::traits::storage::Storage>,
    ) -> Result<&mut Self, PluginError> {
        self.require(&Capability::Storage)?;
        self.pending
            .push(Box::new(KeyedUniqueReg::<LabelStorageSurface> {
                key_override: Some(label.into()),
                provider: storage,
            }));
        Ok(self)
    }

    /// Register a graph algorithm.
    ///
    /// # Errors
    ///
    /// Returns [`PluginError::CapabilityRequired`] if [`Capability::Algorithm`] is absent.
    pub fn algorithm(
        &mut self,
        qname: QName,
        p: Arc<dyn AlgorithmProvider>,
    ) -> Result<&mut Self, PluginError> {
        self.require(&Capability::Algorithm)?;
        self.validate_qname(&qname)?;
        self.staged.algorithms.push(SmolStr::new(qname.local()));
        // Slice-version negotiation (proposal §4.3 / D6): refuse at load time if
        // the algorithm declares a capability slice/version the host does not
        // implement, rather than trapping later on an unknown kernel op.
        p.signature()
            .check_slices(crate::traits::algorithm::HOST_CAPABILITY_SLICES)
            .map_err(|e| PluginError::SliceUnavailable(e.message))?;
        // Snapshot the effective caps so the stored entry can gate host
        // graph access (e.g. `HostQuery`) at CALL time.
        let effective_caps = self
            .call_caps
            .as_ref()
            .unwrap_or(self.effective_caps)
            .clone();
        self.pending
            .push(Box::new(NamedUniqueReg::<AlgorithmSurface> {
                q: qname,
                sig: effective_caps,
                provider: p,
            }));
        Ok(self)
    }

    /// Register a CRDT kind.
    ///
    /// # Errors
    ///
    /// Returns [`PluginError::CapabilityRequired`] if [`Capability::Crdt`] is absent.
    pub fn crdt_kind(
        &mut self,
        kind: CrdtKind,
        p: Arc<dyn CrdtKindProvider>,
    ) -> Result<&mut Self, PluginError> {
        self.require(&Capability::Crdt)?;
        self.staged.crdt_kinds.push(SmolStr::new(kind.0.as_str()));
        self.pending.push(Box::new(KeyedUniqueReg::<CrdtSurface> {
            key_override: Some(kind),
            provider: p,
        }));
        Ok(self)
    }

    /// Register a session-lifecycle hook.
    ///
    /// # Errors
    ///
    /// Returns [`PluginError::CapabilityRequired`] if [`Capability::Hook`] is absent.
    pub fn hook(&mut self, h: Arc<dyn SessionHook>) -> Result<&mut Self, PluginError> {
        self.require(&Capability::Hook)?;
        self.staged.hooks = true;
        self.pending
            .push(Box::new(AppendReg::<HookSurface> { provider: h }));
        Ok(self)
    }

    /// Refused: logical types are not consulted by the engine.
    ///
    /// No schema type, cast, literal or display path resolves a
    /// [`LogicalTypeProvider`], so a registered type would have no effect.
    ///
    /// # Errors
    ///
    /// Returns [`PluginError::CapabilityRequired`] if [`Capability::Type`] is
    /// absent, and otherwise always [`PluginError::SurfaceUnsupported`].
    pub fn logical_type(
        &mut self,
        t: Arc<dyn LogicalTypeProvider>,
    ) -> Result<&mut Self, PluginError> {
        self.require(&Capability::Type)?;
        Err(self.unsupported(
            "logical type",
            format!(
                "logical type `{}`: no schema, cast, literal or display path resolves a \
                 LogicalTypeProvider, so the registration would have no effect; store the \
                 value in a native property type and convert it with a scalar function",
                t.name()
            ),
        ))
    }

    /// Register an authentication provider.
    ///
    /// # Errors
    ///
    /// Returns [`PluginError::CapabilityRequired`] if [`Capability::Auth`] is absent.
    pub fn auth_provider(&mut self, p: Arc<dyn AuthProvider>) -> Result<&mut Self, PluginError> {
        self.require(&Capability::Auth)?;
        self.pending
            .push(Box::new(AppendReg::<AuthSurface> { provider: p }));
        Ok(self)
    }

    /// Register an authorization policy.
    ///
    /// # Errors
    ///
    /// Returns [`PluginError::CapabilityRequired`] if [`Capability::Authz`] is absent.
    pub fn authz_policy(&mut self, p: Arc<dyn AuthzPolicy>) -> Result<&mut Self, PluginError> {
        self.require(&Capability::Authz)?;
        self.pending
            .push(Box::new(AppendReg::<AuthzSurface> { provider: p }));
        Ok(self)
    }

    /// Register a fine-grained trigger.
    ///
    /// # Errors
    ///
    /// Returns [`PluginError::CapabilityRequired`] if [`Capability::Trigger`] is absent,
    /// and [`PluginError::SurfaceUnsupported`] for a subscription to
    /// `PROPERTY_CHANGE` without `NODE_UPDATE` or `EDGE_UPDATE`: no event has that
    /// kind, so the trigger would never fire for it.
    pub fn trigger(&mut self, t: Arc<dyn TriggerPlugin>) -> Result<&mut Self, PluginError> {
        self.require(&Capability::Trigger)?;
        let sub = t.subscription();
        let updates = TriggerEventMask::NODE_UPDATE.union(TriggerEventMask::EDGE_UPDATE);
        if sub.events.contains(TriggerEventMask::PROPERTY_CHANGE) && sub.events.0 & updates.0 == 0 {
            let name = sub.docs.lines().next().unwrap_or_default().to_owned();
            return Err(self.unsupported(
                "trigger",
                format!(
                    "trigger `{name}`: a property change is reported as NODE_UPDATE or \
                     EDGE_UPDATE; subscribe to one of them and list the properties in \
                     `properties`"
                ),
            ));
        }
        self.staged.triggers = true;
        self.triggers.push(Arc::clone(&t));
        self.pending
            .push(Box::new(AppendReg::<TriggerSurface> { provider: t }));
        Ok(self)
    }

    /// Refused: collations are not consulted by the engine.
    ///
    /// No comparison, `ORDER BY` or index path asks for a collation (and
    /// openCypher has no collation syntax), so a registered collation would
    /// have no effect.
    ///
    /// # Errors
    ///
    /// Returns [`PluginError::CapabilityRequired`] if [`Capability::Collation`]
    /// is absent, and otherwise always [`PluginError::SurfaceUnsupported`].
    pub fn collation(&mut self, c: Arc<dyn CollationProvider>) -> Result<&mut Self, PluginError> {
        self.require(&Capability::Collation)?;
        Err(self.unsupported(
            "collation",
            format!(
                "collation `{}`: no comparison, ORDER BY or index path consults a \
                 CollationProvider, so the registration would have no effect; sort on a \
                 key computed by a scalar function instead",
                c.name()
            ),
        ))
    }

    /// Register a CDC output sink.
    ///
    /// # Errors
    ///
    /// Returns [`PluginError::CapabilityRequired`] if [`Capability::Cdc`] is absent.
    pub fn cdc_output(&mut self, c: Arc<dyn CdcOutputProvider>) -> Result<&mut Self, PluginError> {
        self.require(&Capability::Cdc)?;
        self.pending.push(Box::new(KeyedUniqueReg::<CdcSurface> {
            key_override: None,
            provider: c,
        }));
        Ok(self)
    }

    /// Register a catalog provider.
    ///
    /// Its labels and edge types must not be ones the graph declares, which
    /// [`Self::commit_to_registry`] checks. From then on no write and no
    /// declaration may use them.
    ///
    /// # Errors
    ///
    /// Returns [`PluginError::CapabilityRequired`] if [`Capability::Catalog`] is absent.
    pub fn catalog(&mut self, c: Arc<dyn CatalogProvider>) -> Result<&mut Self, PluginError> {
        self.require(&Capability::Catalog)?;
        self.pending
            .push(Box::new(KeyedUniqueReg::<CatalogSurface> {
                key_override: None,
                provider: c,
            }));
        Ok(self)
    }

    /// Register a replacement-scan provider.
    ///
    /// # Errors
    ///
    /// Returns [`PluginError::CapabilityRequired`] if [`Capability::Catalog`] is absent.
    pub fn replacement_scan(
        &mut self,
        r: Arc<dyn ReplacementScanProvider>,
    ) -> Result<&mut Self, PluginError> {
        self.require(&Capability::Catalog)?;
        self.pending
            .push(Box::new(AppendReg::<ReplacementScanSurface> {
                provider: r,
            }));
        Ok(self)
    }

    /// Register a background-job provider.
    ///
    /// # Errors
    ///
    /// Returns [`PluginError::CapabilityRequired`] if no `BackgroundJob`
    /// capability variant is present in the effective set.
    pub fn background_job(
        &mut self,
        j: Arc<dyn BackgroundJobProvider>,
    ) -> Result<&mut Self, PluginError> {
        self.require(&Capability::BackgroundJob { max_concurrent: 0 })?;
        self.staged.background_jobs = true;
        self.pending
            .push(Box::new(AppendReg::<BackgroundJobSurface> { provider: j }));
        Ok(self)
    }

    /// Check the manifest's `provides`, `side_effects` and `determinism`
    /// against the staged registrations.
    ///
    /// The host calls this after [`crate::Plugin::register`] and before
    /// [`Self::commit_to_registry`]. The rules:
    ///
    /// - `side_effects = read-only` admits only `Read`-mode procedures whose
    ///   own `side_effects` is read-only. `writes` admits procedures that
    ///   write the graph but not ones declaring external I/O;
    ///   `external-io` admits every procedure.
    /// - `determinism = pure` admits only `Immutable` scalar, aggregate and
    ///   window functions; `session-scoped` admits `Immutable` and `Stable`;
    ///   `nondeterministic` admits every volatility.
    /// - A non-empty `provides` must list exactly what was registered, per
    ///   surface (function and procedure names by local name). Entries for
    ///   surfaces no plugin can register (`storage_backends`, `connectors`,
    ///   `index_kinds`, `logical_types`) are refused.
    ///
    /// # Errors
    ///
    /// Returns [`PluginError::ManifestMismatch`] naming the first
    /// disagreement.
    pub fn check_manifest(&self, manifest: &crate::PluginManifest) -> Result<(), PluginError> {
        check_side_effects(manifest.side_effects, &self.staged)
            .and_then(|()| check_determinism(manifest.determinism, &self.staged))
            .and_then(|()| check_provides(&manifest.provides, &self.staged))
            .map_err(|message| PluginError::ManifestMismatch {
                plugin: manifest.id.to_string(),
                message,
            })
    }

    /// Commit batched registrations to the registry.
    ///
    /// Called by the host loader after the plugin's `register()` returns
    /// successfully; failures during `register()` are rolled back by simply
    /// dropping the registrar without committing.
    ///
    /// # Errors
    ///
    /// Returns [`PluginError::DuplicateRegistration`] if any pending qname
    /// is already taken in the registry, and [`PluginError::NameDeclared`] if a
    /// pending catalog resolves a label or edge type the graph declares.
    pub fn commit_to_registry(self) -> Result<(), PluginError> {
        self.registry.apply_pending(&self.plugin_id, self.pending)
    }
}

fn check_side_effects(
    declared: crate::capability::SideEffects,
    staged: &StagedSummary,
) -> Result<(), String> {
    use crate::capability::SideEffects;
    use crate::traits::procedure::ProcedureMode;
    for (local, mode, effects) in &staged.procedures {
        let writes = !matches!(mode, ProcedureMode::Read) || *effects == SideEffects::Writes;
        let external = *effects == SideEffects::ExternalIo;
        let allowed = match declared {
            SideEffects::ReadOnly => !writes && !external,
            SideEffects::Writes => !external,
            SideEffects::ExternalIo => true,
        };
        if !allowed {
            return Err(format!(
                "side_effects is {declared:?} but procedure `{local}` is {mode:?}-mode with \
                 side_effects {effects:?}; declare side_effects = {} in the manifest",
                if external { "external-io" } else { "writes" }
            ));
        }
    }
    Ok(())
}

fn check_determinism(
    declared: crate::capability::Determinism,
    staged: &StagedSummary,
) -> Result<(), String> {
    use crate::capability::Determinism;
    use datafusion::logical_expr::Volatility;
    let admits = |v: Volatility| match declared {
        Determinism::Pure => v == Volatility::Immutable,
        Determinism::SessionScoped => v != Volatility::Volatile,
        Determinism::Nondeterministic => true,
    };
    let fns = staged
        .scalar_fns
        .iter()
        .map(|f| ("scalar function", f))
        .chain(
            staged
                .aggregate_fns
                .iter()
                .map(|f| ("aggregate function", f)),
        )
        .chain(staged.window_fns.iter().map(|f| ("window function", f)));
    for (what, (local, volatility)) in fns {
        if !admits(*volatility) {
            return Err(format!(
                "determinism is {declared:?} but {what} `{local}` is {volatility:?}; declare \
                 the manifest's determinism as that of its most volatile function"
            ));
        }
    }
    Ok(())
}

fn check_provides(
    provides: &crate::manifest::ProvidedSurfaces,
    staged: &StagedSummary,
) -> Result<(), String> {
    if *provides == crate::manifest::ProvidedSurfaces::default() {
        return Ok(());
    }
    for (field, listed) in [
        ("storage_backends", &provides.storage_backends),
        ("connectors", &provides.connectors),
        ("index_kinds", &provides.index_kinds),
        ("logical_types", &provides.logical_types),
    ] {
        if let Some(first) = listed.first() {
            return Err(format!(
                "provides.{field} lists `{first}`, but no plugin can register that surface; \
                 remove the entry"
            ));
        }
    }
    fn names<T>(v: &[(SmolStr, T)]) -> Vec<SmolStr> {
        v.iter().map(|(n, _)| n.clone()).collect()
    }
    let procs: Vec<SmolStr> = staged
        .procedures
        .iter()
        .map(|(n, _, _)| n.clone())
        .collect();
    let lists: [(&str, &Vec<SmolStr>, Vec<SmolStr>); 8] = [
        (
            "scalar_fns",
            &provides.scalar_fns,
            names(&staged.scalar_fns),
        ),
        (
            "aggregate_fns",
            &provides.aggregate_fns,
            names(&staged.aggregate_fns),
        ),
        (
            "window_fns",
            &provides.window_fns,
            names(&staged.window_fns),
        ),
        ("procedures", &provides.procedures, procs),
        (
            "locy_aggregates",
            &provides.locy_aggregates,
            staged.locy_aggregates.clone(),
        ),
        (
            "locy_predicates",
            &provides.locy_predicates,
            staged.locy_predicates.clone(),
        ),
        (
            "algorithms",
            &provides.algorithms,
            staged.algorithms.clone(),
        ),
        (
            "crdt_kinds",
            &provides.crdt_kinds,
            staged.crdt_kinds.clone(),
        ),
    ];
    for (field, listed, registered) in lists {
        if let Some(missing) = registered.iter().find(|r| !listed.contains(r)) {
            return Err(format!(
                "`{missing}` is registered but not listed in provides.{field}; list it, or \
                 leave provides empty"
            ));
        }
        if let Some(extra) = listed.iter().find(|l| !registered.contains(l)) {
            return Err(format!(
                "provides.{field} lists `{extra}`, which register() did not register"
            ));
        }
    }
    for (field, listed, registered) in [
        ("hooks", provides.hooks, staged.hooks),
        ("triggers", provides.triggers, staged.triggers),
        (
            "background_jobs",
            provides.background_jobs,
            staged.background_jobs,
        ),
    ] {
        if listed != registered {
            return Err(format!(
                "provides.{field} is {listed} but register() {} one",
                if registered {
                    "registered"
                } else {
                    "did not register"
                }
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use datafusion::logical_expr::Volatility;
    use datafusion::physical_optimizer::PhysicalOptimizerRule;

    use super::*;
    use crate::capability::{Determinism, Scope, SideEffects};
    use crate::manifest::{AbiRange, PluginManifest, ProvidedSurfaces};
    use crate::traits::operator::OptimizerPhase;
    use crate::traits::scalar::{ArgType, NullHandling};

    struct Phased(OptimizerPhase, bool);

    #[derive(Debug)]
    struct Keep;

    impl PhysicalOptimizerRule for Keep {
        fn optimize(
            &self,
            plan: Arc<dyn datafusion::physical_plan::ExecutionPlan>,
            _c: &datafusion::common::config::ConfigOptions,
        ) -> datafusion::error::Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
            Ok(plan)
        }
        fn name(&self) -> &str {
            "keep"
        }
        fn schema_check(&self) -> bool {
            true
        }
    }

    impl OptimizerRuleProvider for Phased {
        fn physical_rule(&self) -> Option<Arc<dyn PhysicalOptimizerRule + Send + Sync>> {
            self.1.then(|| Arc::new(Keep) as _)
        }
        fn phase(&self) -> OptimizerPhase {
            self.0
        }
    }

    fn caps(c: Capability) -> CapabilitySet {
        CapabilitySet::from_iter_of([c])
    }

    fn is_unsupported(e: PluginError) -> bool {
        matches!(e, PluginError::SurfaceUnsupported { .. })
    }

    #[test]
    fn optimizer_rule_refuses_logical_and_both_phases() {
        let reg = PluginRegistry::default();
        let c = caps(Capability::Operator);
        let mut r = PluginRegistrar::new(PluginId::new("t"), &c, &reg);
        for (phase, has_physical) in [
            (OptimizerPhase::Logical, false),
            (OptimizerPhase::Both, true),
            (OptimizerPhase::Physical, false),
        ] {
            let err = r
                .optimizer_rule(Arc::new(Phased(phase, has_physical)))
                .expect_err("refused");
            assert!(is_unsupported(err), "{phase:?}");
        }
        r.optimizer_rule(Arc::new(Phased(OptimizerPhase::Physical, true)))
            .expect("a physical rule is accepted");
        r.commit_to_registry().expect("commit");
        assert_eq!(reg.optimizer_rules().len(), 1);
    }

    #[test]
    fn unconsulted_surfaces_are_refused() {
        #[derive(Debug)]
        struct Coll;
        impl CollationProvider for Coll {
            fn name(&self) -> &str {
                "c"
            }
            fn compare(&self, a: &str, b: &str) -> std::cmp::Ordering {
                a.cmp(b)
            }
        }
        let reg = PluginRegistry::default();
        let c = caps(Capability::Collation);
        let mut r = PluginRegistrar::new(PluginId::new("t"), &c, &reg);
        let err = r.collation(Arc::new(Coll)).expect_err("refused");
        assert!(err.to_string().contains("collation `c`"), "{err}");
        assert!(is_unsupported(err));
        // The capability gate still answers first.
        let none = CapabilitySet::new();
        let mut r = PluginRegistrar::new(PluginId::new("t"), &none, &reg);
        assert!(matches!(
            r.collation(Arc::new(Coll)),
            Err(PluginError::CapabilityRequired(_))
        ));
    }

    fn manifest() -> PluginManifest {
        PluginManifest {
            id: PluginId::new("t"),
            version: "1.0.0".parse().expect("version"),
            abi: AbiRange::parse("^1").expect("abi"),
            depends_on: vec![],
            capabilities: CapabilitySet::new(),
            determinism: Determinism::Pure,
            side_effects: SideEffects::ReadOnly,
            scope: Scope::Instance,
            hash: None,
            signature: None,
            provides: ProvidedSurfaces::default(),
            docs: String::new(),
            metadata: BTreeMap::new(),
        }
    }

    fn staged_scalar(volatility: Volatility) -> StagedSummary {
        StagedSummary {
            scalar_fns: vec![(SmolStr::new("f"), volatility)],
            ..StagedSummary::default()
        }
    }

    #[test]
    fn determinism_bounds_function_volatility() {
        assert!(
            check_determinism(Determinism::Pure, &staged_scalar(Volatility::Immutable)).is_ok()
        );
        assert!(check_determinism(Determinism::Pure, &staged_scalar(Volatility::Stable)).is_err());
        assert!(
            check_determinism(
                Determinism::SessionScoped,
                &staged_scalar(Volatility::Stable)
            )
            .is_ok()
        );
        assert!(
            check_determinism(
                Determinism::SessionScoped,
                &staged_scalar(Volatility::Volatile)
            )
            .is_err()
        );
        assert!(
            check_determinism(
                Determinism::Nondeterministic,
                &staged_scalar(Volatility::Volatile)
            )
            .is_ok()
        );
    }

    #[test]
    fn side_effects_bound_procedures() {
        use crate::traits::procedure::ProcedureMode;
        let staged = |mode, fx| StagedSummary {
            procedures: vec![(SmolStr::new("p"), mode, fx)],
            ..StagedSummary::default()
        };
        let read = staged(ProcedureMode::Read, SideEffects::ReadOnly);
        let write = staged(ProcedureMode::Write, SideEffects::ReadOnly);
        let io = staged(ProcedureMode::Read, SideEffects::ExternalIo);
        assert!(check_side_effects(SideEffects::ReadOnly, &read).is_ok());
        let msg = check_side_effects(SideEffects::ReadOnly, &write).expect_err("write");
        assert!(msg.contains("`p`") && msg.contains("writes"), "{msg}");
        assert!(check_side_effects(SideEffects::ReadOnly, &io).is_err());
        assert!(check_side_effects(SideEffects::Writes, &write).is_ok());
        assert!(check_side_effects(SideEffects::Writes, &io).is_err());
        assert!(check_side_effects(SideEffects::ExternalIo, &write).is_ok());
    }

    #[test]
    fn provides_must_match_registrations() {
        let staged = staged_scalar(Volatility::Immutable);
        let mut p = ProvidedSurfaces::default();
        assert!(
            check_provides(&p, &staged).is_ok(),
            "empty provides is not checked"
        );
        p.scalar_fns = vec![SmolStr::new("f")];
        assert!(check_provides(&p, &staged).is_ok());
        p.scalar_fns.push(SmolStr::new("g"));
        let msg = check_provides(&p, &staged).expect_err("extra entry");
        assert!(msg.contains("`g`"), "{msg}");
        p.scalar_fns = vec![SmolStr::new("other")];
        assert!(check_provides(&p, &staged).is_err(), "missing entry");
        let mut p = ProvidedSurfaces {
            scalar_fns: vec![SmolStr::new("f")],
            ..ProvidedSurfaces::default()
        };
        p.hooks = true;
        assert!(
            check_provides(&p, &staged).is_err(),
            "hooks flag without a hook"
        );
        let p = ProvidedSurfaces {
            scalar_fns: vec![SmolStr::new("f")],
            index_kinds: vec![SmolStr::new("ivf")],
            ..ProvidedSurfaces::default()
        };
        assert!(
            check_provides(&p, &staged).is_err(),
            "unregistrable surface"
        );
    }

    #[test]
    fn check_manifest_reads_the_staged_registrations() {
        struct F;
        impl crate::traits::scalar::ScalarPluginFn for F {
            fn signature(&self) -> &FnSignature {
                unreachable!("not invoked")
            }
            fn invoke(
                &self,
                _a: &[datafusion::logical_expr::ColumnarValue],
                _r: usize,
            ) -> Result<datafusion::logical_expr::ColumnarValue, crate::FnError> {
                unreachable!("not invoked")
            }
        }
        let reg = PluginRegistry::default();
        let c = caps(Capability::ScalarFn);
        let mut r = PluginRegistrar::new(PluginId::new("t"), &c, &reg);
        let sig = FnSignature {
            args: vec![],
            returns: ArgType::Primitive(arrow_schema::DataType::Int64),
            volatility: Volatility::Volatile,
            null_handling: NullHandling::PropagateNulls,
        };
        r.scalar_fn(QName::new("t", "rand"), sig, Arc::new(F))
            .expect("staged");
        let err = r.check_manifest(&manifest()).expect_err("pure manifest");
        assert!(matches!(err, PluginError::ManifestMismatch { .. }), "{err}");
        let mut m = manifest();
        m.determinism = Determinism::Nondeterministic;
        r.check_manifest(&m)
            .expect("nondeterministic admits volatile");
    }
}
