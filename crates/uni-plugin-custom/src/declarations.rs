// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Changing the declared plugins, as part of a transaction.
//!
//! A declaration lives in three places: the [`DeclaredPluginStore`], the
//! plugin registry and the [`Persistence`] backend. [`Declarations`] changes
//! the first two at once, so later statements of the transaction can call what
//! it declared, and leaves the third for the commit. A transaction that does
//! not commit gets the previous declaration back in all of them.

// Rust guideline compliant

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use uni_common::Value;
use uni_plugin::host::{SystemRecord, TransactionEffect, TransactionEffects, current_effects};
use uni_plugin::{FnError, PluginRegistry};

use crate::procedures::{
    HomeRegistry, custom_to_fn_err, install_function_into_registry, install_synthesized_procedure,
    install_synthesized_trigger, unregister_declared,
};
use crate::{
    CustomError, DeclaredPlugin, DeclaredPluginStore, Persistence, ProcedureBodySynthesizer,
    TriggerBodySynthesizer,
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
        }
    }

    /// Declares `record`, replacing this store's declaration of the name.
    ///
    /// Returns whether it is active: a name a native plugin holds is recorded
    /// but not installed.
    ///
    /// # Errors
    ///
    /// The reason, with the previous declaration back in place.
    pub(crate) fn declare(&self, mut record: DeclaredPlugin) -> Result<bool, FnError> {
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
        let change = self.begin(&record.qname, &record.dependencies)?;
        if let Err(e) = self.store.declare(record.clone()) {
            // Nothing changed yet.
            change.commit();
            return Err(custom_to_fn_err(e));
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
                        match e {
                            CustomError::NativeShadow(_) => Ok(()),
                            e => Err(custom_to_fn_err(e)),
                        }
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

    /// Drops the declaration of `qname`; returns whether there was one.
    ///
    /// # Errors
    ///
    /// Refuses a declaration another one depends on.
    pub(crate) fn drop_declared(&self, qname: &str) -> Result<bool, FnError> {
        let change = self.begin(qname, &[])?;
        match self.store.drop_declared(qname) {
            Ok(true) => {}
            unchanged => {
                change.commit();
                return unchanged.map_err(|e| FnError::new(0xB01, format!("dropDeclared: {e}")));
            }
        }
        if let Err(e) = change.uninstall(change.previous.as_ref()) {
            change.rollback();
            return Err(e);
        }
        change.finish(None)?;
        Ok(true)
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

    fn install(&self, record: &DeclaredPlugin) -> Result<(), CustomError> {
        let needs_registry = match record.kind.as_str() {
            "procedure" => self.procedures.is_some(),
            "trigger" => self.triggers.is_some(),
            _ => true,
        };
        if !needs_registry {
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
