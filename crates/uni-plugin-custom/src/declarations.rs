// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Changing the declared plugins, as part of a transaction.
//!
//! A declaration lives in three places: the [`DeclaredPluginStore`], the
//! plugin registry and the [`Persistence`] backend. [`Declarations`] changes
//! the first two at once, so later statements of the transaction can call what
//! it declared, and leaves the third for the commit. A transaction that does
//! not commit gets the previous declaration back in all of them.
//!
//! It is also the one path that decides who may declare, replace and drop a
//! name. The decision holds until the transaction ends, because the name is
//! claimed for it, in every spelling.

// Rust guideline compliant

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use uni_common::Value;
use uni_plugin::host::{SystemRecord, TransactionEffect, TransactionEffects, current_effects};
use uni_plugin::traits::procedure::ProcedureContext;
use uni_plugin::{FnError, PluginRegistry, QName};

use crate::eval::check_calls;
use crate::procedures::{
    HomeRegistry, custom_to_fn_err, install_function_into_registry, install_synthesized_procedure,
    install_synthesized_trigger, principal_id, unregister_declared,
};
use crate::{
    CustomError, DeclarationAuthority, DeclaredPlugin, DeclaredPluginStore, Persistence,
    ProcedureBodySynthesizer, TriggerBodySynthesizer,
};

/// The label of a declaration's graph record.
const RECORD_LABEL: &str = "_DeclaredPlugin";

/// The declared plugins of one database, and what installs them.
#[derive(Clone, Debug)]
pub(crate) struct Declarations {
    pub(crate) store: Arc<DeclaredPluginStore>,
    pub(crate) persistence: Arc<dyn Persistence>,
    pub(crate) registry: HomeRegistry,
    pub(crate) procedures: Option<Arc<dyn ProcedureBodySynthesizer>>,
    pub(crate) triggers: Option<Arc<dyn TriggerBodySynthesizer>>,
    pub(crate) authority: Option<Arc<dyn DeclarationAuthority>>,
}

impl Declarations {
    pub(crate) fn new(
        store: Arc<DeclaredPluginStore>,
        persistence: Arc<dyn Persistence>,
        registry: HomeRegistry,
    ) -> Self {
        Self {
            store,
            persistence,
            registry,
            procedures: None,
            triggers: None,
            authority: None,
        }
    }

    /// Declares `record` for the principal of `ctx`, replacing the declaration
    /// the name has.
    ///
    /// Returns whether it is active.
    ///
    /// # Errors
    ///
    /// A name that is not the caller's to declare ([`Self::check`]), or
    /// whatever recording, installing or persisting reports, with the
    /// previous declaration back in place.
    pub(crate) fn declare(
        &self,
        mut record: DeclaredPlugin,
        ctx: &ProcedureContext<'_>,
    ) -> Result<bool, FnError> {
        if record.kind == "trigger"
            && let Some(synth) = &self.triggers
            // Checked before anything is installed: a predicate that does not
            // compile against the database's plugins is refused here, not at
            // the next commit or event.
            && let Err(reason) = synth.check(&record, &*self.registry.get()?)
        {
            return Err(FnError::new(
                0xB31,
                format!("declared trigger `{}` refused: {reason}", record.qname),
            ));
        }
        check_bodies(&record)?;
        let change = self.begin(&record.qname, &record.dependencies)?;
        // Judged once the name is claimed: nobody declares or drops it now
        // before this change is settled.
        let recorded = self
            .check(&record.qname, ctx)
            .and_then(|()| self.store.declare(record.clone()).map_err(custom_to_fn_err));
        if let Err(e) = recorded {
            // Nothing changed yet.
            change.commit();
            return Err(e);
        }
        // Only what the previous declaration installed: a native plugin that
        // shadows it keeps the name.
        let installed =
            change
                .uninstall(change.previous.as_ref())
                .and_then(|()| match self.install(&record) {
                    Ok(()) => Ok(()),
                    Err(e) => {
                        // Not installed, so undoing it must not remove what a
                        // native plugin has under the name.
                        record.active = false;
                        self.store.replace(record.clone());
                        Err(custom_to_fn_err(e))
                    }
                });
        if let Err(e) = installed {
            change.rollback();
            return Err(e);
        }
        let active = record.active;
        change.finish(Some(record))?;
        Ok(active)
    }

    /// Drops the declaration of `qname` for the principal of `ctx`; returns
    /// whether there was one.
    ///
    /// # Errors
    ///
    /// Refuses another principal's declaration ([`Self::check_declarer`]) and
    /// one that others depend on.
    pub(crate) fn drop_declared(
        &self,
        qname: &str,
        ctx: &ProcedureContext<'_>,
    ) -> Result<bool, FnError> {
        let change = self.begin(qname, &[])?;
        let dropped = self
            .check_declarer(qname, change.previous.as_slice(), ctx)
            .and_then(|()| {
                self.store
                    .drop_declared(qname)
                    .map_err(|e| FnError::new(0xB01, format!("dropDeclared: {e}")))
            });
        if !matches!(dropped, Ok(true)) {
            change.commit();
            return dropped;
        }
        if let Err(e) = change.uninstall(change.previous.as_ref()) {
            change.rollback();
            return Err(e);
        }
        change.finish(None)?;
        Ok(true)
    }

    /// Whether the principal of `ctx` may declare `qname`.
    ///
    /// # Errors
    ///
    /// A name built in or natively registered, one declared under another
    /// spelling, or one another principal declared.
    fn check(&self, qname: &str, ctx: &ProcedureContext<'_>) -> Result<(), FnError> {
        let previous = self.store.get_any_case(qname);
        // What an active declaration installed is not native.
        if !previous.iter().any(|p| p.active) {
            let native = match self.registry.get() {
                Ok(registry) => self.is_native(qname, &registry),
                // One that only records has no registry to compare with.
                Err(_) => is_reserved(qname),
            };
            if native {
                return Err(custom_to_fn_err(CustomError::NativeShadow(
                    qname.to_owned(),
                )));
            }
        }
        self.check_declarer(qname, &previous, ctx)?;
        match previous.first() {
            Some(other) if previous.iter().all(|p| p.qname != qname) => {
                Err(custom_to_fn_err(CustomError::OtherSpelling {
                    qname: qname.to_owned(),
                    declared: other.qname.clone(),
                }))
            }
            _ => Ok(()),
        }
    }

    /// Whether the principal of `ctx` declared all of `previous`, or has the
    /// `dbms` right.
    ///
    /// # Errors
    ///
    /// [`uni_common::UniError::AuthorizationDenied`], as the typed cause.
    fn check_declarer(
        &self,
        qname: &str,
        previous: &[DeclaredPlugin],
        ctx: &ProcedureContext<'_>,
    ) -> Result<(), FnError> {
        let caller = principal_id(ctx);
        if previous.iter().all(|p| p.declared_by == caller) {
            return Ok(());
        }
        if let (Some(authority), Ok(registry)) = (&self.authority, self.registry.get())
            && authority.administers(qname, ctx, &registry)
        {
            return Ok(());
        }
        let denied = uni_common::UniError::AuthorizationDenied {
            reason: format!(
                "`{qname}` was declared by another principal: replacing or dropping it needs \
                 the `dbms` right"
            ),
        };
        Err(FnError::new(0xB0D, denied.to_string()).with_cause(denied))
    }

    /// Whether `qname` names something built in or natively registered, given
    /// that no active declaration has it.
    ///
    /// The authority knows the names of the host; without one, the reserved
    /// `uni.` namespace and the names of `registry` are kept.
    pub(crate) fn is_native(&self, qname: &str, registry: &PluginRegistry) -> bool {
        is_reserved(qname)
            || QName::candidate_splits(qname)
                .chain(QName::candidate_splits(&qname.to_lowercase()))
                .any(|q| {
                    registry.scalar_fn(&q).is_some()
                        || registry.aggregate(&q).is_some()
                        || registry.window(&q).is_some()
                        || registry.procedure(&q).is_some()
                        || registry.algorithm(&q).is_some()
                        || registry.locy_aggregate(&q).is_some()
                        || registry.locy_predicate(&q).is_some()
                        || registry.locy_generator(&q).is_some()
                })
            || self
                .authority
                .as_ref()
                .is_some_and(|a| a.is_native(qname, registry))
    }

    /// Installs `record` into the registry; one no synthesizer is there for is
    /// only recorded.
    pub(crate) fn install_into(
        &self,
        registry: &Arc<PluginRegistry>,
        record: &DeclaredPlugin,
    ) -> Result<(), CustomError> {
        match (record.kind.as_str(), &self.procedures, &self.triggers) {
            ("function", ..) => install_function_into_registry(registry, record),
            ("aggregate", ..) => crate::install_aggregate_into_registry(registry, record),
            ("procedure", Some(synth), _) => {
                install_synthesized_procedure(registry, record, synth.as_ref())
            }
            ("trigger", _, Some(synth)) => {
                install_synthesized_trigger(registry, record, synth.as_ref())
            }
            _ => Ok(()),
        }
    }

    /// Whether something here installs the kind of `record`.
    pub(crate) fn installs(&self, record: &DeclaredPlugin) -> bool {
        match record.kind.as_str() {
            "procedure" => self.procedures.is_some(),
            "trigger" => self.triggers.is_some(),
            _ => true,
        }
    }

    fn install(&self, record: &DeclaredPlugin) -> Result<(), CustomError> {
        if !self.installs(record) {
            return Ok(());
        }
        let registry = self
            .registry
            .get()
            .map_err(|e| CustomError::Registration(e.to_string()))?;
        self.install_into(&registry, record)
    }

    /// Starts a change of `qname`, which nobody else may change until it is
    /// settled.
    fn begin(&self, qname: &str, dependencies: &[String]) -> Result<Change, FnError> {
        let effects = current_effects();
        let owner = effects.as_ref().map_or(0, |e| Arc::as_ptr(e).addr());
        self.store
            .claim(owner, qname, dependencies)
            .map_err(|name| {
                FnError::new(
                    0xB0B,
                    format!(
                        "`{name}` has an uncommitted declaration in another transaction; \
                         retry once that one has ended"
                    ),
                )
            })?;
        Ok(Change {
            declarations: self.clone(),
            effects,
            qname: qname.to_owned(),
            previous: self.store.get(qname),
            current: None,
            prepared: AtomicBool::new(false),
        })
    }
}

/// Refuses a call in the expressions of `record` that no call could answer.
///
/// Only a new declaration is held to it: one an earlier release recorded still
/// loads and fails where it is called. A body that does not parse is for the
/// installation to refuse.
fn check_bodies(record: &DeclaredPlugin) -> Result<(), FnError> {
    let signature;
    let bodies = match record.kind.as_str() {
        "function" => vec![record.body.as_str()],
        "aggregate" => {
            signature = serde_json::from_str::<serde_json::Value>(&record.signature_json)
                .unwrap_or_default();
            ["init", "update", "finalize"]
                .iter()
                .filter_map(|part| signature.get(part)?.as_str())
                .collect()
        }
        _ => return Ok(()),
    };
    for body in bodies {
        if let Ok(body) = uni_cypher::parse_expression(body) {
            check_calls(&body).map_err(|e| FnError::new(0xB06, e.to_string()).with_cause(e))?;
        }
    }
    Ok(())
}

/// Whether `qname` is in the namespace of the engine's own procedures.
fn is_reserved(qname: &str) -> bool {
    qname.to_lowercase().starts_with("uni.")
}

/// One declaration or drop, until its transaction ends.
#[derive(Debug)]
struct Change {
    declarations: Declarations,
    /// The transaction's, or `None` for a call outside of one.
    effects: Option<Arc<TransactionEffects>>,
    qname: String,
    previous: Option<DeclaredPlugin>,
    /// What replaced it; `None` for a drop.
    current: Option<DeclaredPlugin>,
    /// Whether the persistence backend may hold `current`.
    prepared: AtomicBool,
}

impl Change {
    /// Hands the applied change to the transaction, or settles it at once.
    fn finish(mut self, current: Option<DeclaredPlugin>) -> Result<(), FnError> {
        self.current = current;
        if let Some(effects) = self.effects.take() {
            effects.add(Arc::new(self));
            return Ok(());
        }
        if let Err(e) = self.prepare() {
            self.rollback();
            return Err(e);
        }
        self.publish();
        self.commit();
        Ok(())
    }

    fn uninstall(&self, record: Option<&DeclaredPlugin>) -> Result<(), FnError> {
        // A database gone meanwhile has nothing installed, and a store without
        // a registry never had.
        if record.is_some_and(|r| r.active)
            && let Ok(registry) = self.declarations.registry.get()
        {
            unregister_declared(&registry, &self.qname);
        }
        Ok(())
    }

    fn persist(&self, record: Option<&DeclaredPlugin>) -> Result<(), FnError> {
        let persistence = &self.declarations.persistence;
        match record {
            Some(record) => persistence.save(record),
            None => persistence.delete(&self.qname),
        }
        .map_err(|e| FnError::new(0xB30, format!("declare persist: {e}")))
    }
}

impl TransactionEffect for Change {
    fn record(&self) -> Option<SystemRecord> {
        if !self.declarations.persistence.has_graph_records() {
            return None;
        }
        let properties = self.current.as_ref().map(|r| {
            let text = |s: &str| Value::String(s.to_owned());
            HashMap::from([
                ("kind".to_owned(), text(&r.kind)),
                ("body".to_owned(), text(&r.body)),
                ("signature_json".to_owned(), text(&r.signature_json)),
                (
                    "dependencies".to_owned(),
                    Value::List(r.dependencies.iter().map(|d| text(d)).collect()),
                ),
                ("declared_by".to_owned(), text(&r.declared_by)),
                ("active".to_owned(), Value::Bool(r.active)),
            ])
        });
        Some(SystemRecord {
            label: RECORD_LABEL,
            key: self.qname.clone(),
            properties,
        })
    }

    fn publish(&self) {
        if let Some(record) = self.record() {
            self.declarations.persistence.publish(&record);
        }
    }

    fn prepare(&self) -> Result<(), FnError> {
        // Set first: a failed write may have reached the backend.
        self.prepared.store(true, Ordering::Release);
        self.persist(self.current.as_ref())
    }

    fn commit(&self) {
        self.declarations.store.release(&self.qname);
    }

    fn rollback(&self) {
        let store = &self.declarations.store;
        // As the store has it: a declaration that failed half-way has no
        // `current` yet.
        let _ = self.uninstall(store.get(&self.qname).as_ref());
        match &self.previous {
            Some(previous) => {
                store.replace(previous.clone());
                if previous.active
                    && let Err(e) = self.declarations.install(previous)
                {
                    tracing::error!(
                        qname = %self.qname,
                        error = %e,
                        "a rolled-back declaration could not be installed again; the next \
                         open installs it",
                    );
                }
            }
            None => store.remove(&self.qname),
        }
        if self.prepared.load(Ordering::Acquire)
            && let Err(e) = self.persist(self.previous.as_ref())
        {
            tracing::error!(
                qname = %self.qname,
                error = %e,
                "a rolled-back declaration is still in the declared-plugin file and will \
                 return at the next open; drop it then",
            );
        }
        store.release(&self.qname);
    }
}
