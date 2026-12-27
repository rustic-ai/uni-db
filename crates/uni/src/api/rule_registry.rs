// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Rule registry facade for managing pre-compiled Locy rules.

use std::sync::Arc;
use uni_common::{Result, UniError};

use super::impl_locy::LocyRuleRegistry;
use super::locy_rule_catalog::{LocyRulePersister, RegisteredSource};

/// Metadata about a registered Locy rule.
#[derive(Debug, Clone)]
pub struct RuleInfo {
    /// Rule name.
    pub name: String,
    /// Number of clauses in the rule.
    pub clause_count: usize,
    /// Whether the rule is recursive.
    pub is_recursive: bool,
}

/// Facade for managing pre-compiled Locy rules.
///
/// Obtained via `db.rules()`, `session.rules()`, or `tx.rules()`. Rules
/// registered at the database level are cloned into every new session and,
/// when a persister is attached (database-level handle only), persisted to
/// `catalog/locy_rules.json` so they survive restarts. Session-, transaction-,
/// and fork-level handles carry no persister and stay ephemeral.
///
/// Registry state is a pure function of the registered source programs:
/// every mutation rebuilds the compiled rules from source, so strata ids stay
/// dense and re-registering an identical program is a no-op.
pub struct RuleRegistry<'a> {
    registry: &'a Arc<std::sync::RwLock<LocyRuleRegistry>>,
    persister: Option<&'a Arc<LocyRulePersister>>,
    /// Plugin registries backing the compile-time oracles (monotonicity,
    /// `REQUIRE` direction) used when compiling registered rules.
    ///
    /// `None` falls back to the builtin-only registry, which is what an
    /// external caller of [`RuleRegistry::new`] gets — preserving the public
    /// constructor. Every internal construction site chains
    /// [`RuleRegistry::with_plugin_registry`] (the database's registry) or
    /// [`RuleRegistry::with_plugin_context`] (a session's registry, then the
    /// database's), so a rule registered there sees the same aggregates its
    /// queries do.
    plugins: Option<uni_query::PluginContext>,
}

impl<'a> RuleRegistry<'a> {
    /// Creates an ephemeral facade with no durable persistence.
    pub fn new(registry: &'a Arc<std::sync::RwLock<LocyRuleRegistry>>) -> Self {
        Self {
            registry,
            persister: None,
            plugins: None,
        }
    }

    /// Creates a facade that persists mutations through `persister`.
    pub fn with_persister(
        registry: &'a Arc<std::sync::RwLock<LocyRuleRegistry>>,
        persister: &'a Arc<LocyRulePersister>,
    ) -> Self {
        Self {
            registry,
            persister: Some(persister),
            plugins: None,
        }
    }

    /// Compile registered rules against `plugin_registry`'s aggregates.
    ///
    /// Without this the rules are compiled against a builtin-only registry, so
    /// a plugin-registered monotone aggregate is rejected at registration even
    /// though the same program runs fine through `session.locy()`.
    #[must_use]
    pub fn with_plugin_registry(
        mut self,
        plugin_registry: &'a Arc<uni_plugin::PluginRegistry>,
    ) -> Self {
        self.plugins = Some(uni_query::PluginContext {
            instance: Some(Arc::clone(plugin_registry)),
            ..Default::default()
        });
        self
    }

    /// Compile registered rules against `plugins`: a session's registry
    /// first, then the database's, as that session's statements resolve
    /// plugins.
    ///
    /// `session.rules()` and `tx.rules()` carry their session's context, so a
    /// Locy aggregate registered on the session is accepted in a recursive
    /// rule registered there, as it is by `session.locy()`.
    #[must_use]
    pub fn with_plugin_context(mut self, plugins: uni_query::PluginContext) -> Self {
        self.plugins = Some(plugins);
        self
    }

    /// The plugin context this facade compiles against, if one was attached
    /// (for the Python bindings, which rebuild the facade per call).
    pub fn clone_plugin_context(&self) -> Option<uni_query::PluginContext> {
        self.plugins.clone()
    }

    /// The context to compile against, defaulting to builtins only.
    fn effective_plugins(&self) -> uni_query::PluginContext {
        self.plugins
            .clone()
            .unwrap_or_else(|| uni_query::PluginContext {
                instance: Some(
                    uni_query::query::df_graph::locy_fold::default_locy_plugin_registry(),
                ),
                ..Default::default()
            })
    }

    /// Makes a change, stored first if this handle carries a persister.
    async fn change<R>(
        &self,
        change: impl FnOnce(&LocyRuleRegistry) -> Result<(R, Option<LocyRuleRegistry>)>,
    ) -> Result<R> {
        if let Some(persister) = self.persister {
            return persister.transact(self.registry, change).await;
        }
        // Held from the read to the assignment, so concurrent changes cannot
        // lose one another.
        let mut registry = self.registry.write().unwrap();
        let (answer, next) = change(&registry)?;
        if let Some(next) = next {
            *registry = next;
        }
        Ok(answer)
    }

    /// Registers Locy rules from a program string.
    ///
    /// The program may contain multiple rule definitions; they are compiled
    /// and merged into the registry. Registering an exact-duplicate program is
    /// a no-op. When this handle carries a persister, a change is written to
    /// `catalog/locy_rules.json` before it takes effect.
    ///
    /// # Errors
    ///
    /// Returns a parse or compile error for an invalid program, or an I/O
    /// error if persistence fails. The rules are not registered then.
    pub async fn register(&self, program: &str) -> Result<()> {
        let plugins = self.effective_plugins();
        self.change(|registry| {
            super::impl_locy::with_registered_program(registry, program, &plugins)
                .map(|next| ((), next))
        })
        .await
    }

    /// Removes a rule by name.
    ///
    /// Returns `true` if the rule was found and removed, `false` if it did not
    /// exist. The registry is rebuilt from the remaining sources, and a
    /// persister, if attached, writes the new state first.
    ///
    /// Because registry state is a pure function of registered sources,
    /// removing a rule drops its entire source program. If that program also
    /// defined other rules, removal is rejected with an error rather than
    /// silently dropping the siblings; clear and re-register single-rule
    /// programs to remove one of them.
    ///
    /// # Errors
    ///
    /// Returns [`UniError::Query`] if `name` shares its source program with
    /// other rules or another registered rule depends on it, or an I/O error
    /// if persistence fails. The registry is left unchanged in each case.
    pub async fn remove(&self, name: &str) -> Result<bool> {
        let plugins = self.effective_plugins();
        self.change(|registry| {
            let next = without_rule(registry, name, &plugins)?;
            Ok((next.is_some(), next))
        })
        .await
    }

    /// Lists names of all registered rules, sorted.
    pub fn list(&self) -> Vec<String> {
        let registry = self.registry.read().unwrap();
        let mut names: Vec<String> = registry.rules.keys().cloned().collect();
        names.sort();
        names
    }

    /// Gets metadata about a registered rule.
    pub fn get(&self, name: &str) -> Option<RuleInfo> {
        let registry = self.registry.read().unwrap();
        registry.rules.get(name).map(|rule| {
            // Check if this rule appears in a recursive stratum
            let is_recursive = registry
                .strata
                .iter()
                .any(|s| s.is_recursive && s.rules.iter().any(|r| r.name == name));
            RuleInfo {
                name: name.to_string(),
                clause_count: rule.clauses.len(),
                is_recursive,
            }
        })
    }

    /// Clears all registered rules.
    ///
    /// When this handle carries a persister, the emptied registry is written
    /// to `catalog/locy_rules.json`.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if persistence fails; the rules stay then.
    pub async fn clear(&self) -> Result<()> {
        self.change(|_| Ok(((), Some(LocyRuleRegistry::default()))))
            .await
    }

    /// Gets the number of registered rules.
    pub fn count(&self) -> usize {
        let registry = self.registry.read().unwrap();
        registry.rules.len()
    }

    /// Clones the underlying registry Arc for use in Python bindings.
    ///
    /// This allows creating a `PyRuleRegistry` that outlives the borrow
    /// of `RuleRegistry<'a>`.
    pub fn clone_registry_arc(&self) -> Arc<std::sync::RwLock<LocyRuleRegistry>> {
        self.registry.clone()
    }

    /// Clones the attached persister Arc, if any, for use in Python bindings.
    ///
    /// Session-, transaction-, and fork-level handles return `None`.
    pub fn clone_persister_arc(&self) -> Option<Arc<LocyRulePersister>> {
        self.persister.cloned()
    }
}

/// The registry that `registry` becomes without the rule `name`; `None` if it
/// has no such rule.
///
/// # Errors
///
/// Returns [`UniError::Query`] if the source of `name` defines other rules, or
/// another rule depends on it.
fn without_rule(
    registry: &LocyRuleRegistry,
    name: &str,
    plugins: &uni_query::PluginContext,
) -> Result<Option<LocyRuleRegistry>> {
    let defines = |s: &RegisteredSource| s.rule_names.iter().any(|r| r == name);
    let Some(owning) = registry.sources.iter().find(|s| defines(s)) else {
        return Ok(None);
    };
    if owning.rule_names.len() > 1 {
        let siblings: Vec<&str> = owning
            .rule_names
            .iter()
            .filter(|r| r.as_str() != name)
            .map(String::as_str)
            .collect();
        return Err(UniError::Query {
            message: format!(
                "cannot remove rule '{name}': it shares its source program with \
                 {siblings:?}. Clear the registry and re-register single-rule programs \
                 to remove one of them."
            ),
            query: None,
        });
    }
    let remaining: Vec<RegisteredSource> = registry
        .sources
        .iter()
        .filter(|s| !defines(s))
        .cloned()
        .collect();
    // Every remaining source compiled before, so one that no longer does
    // needed the removed rule.
    super::impl_locy::rebuild_registry_reporting_source(&remaining, plugins)
        .map(Some)
        .map_err(|failed| UniError::Query {
            message: format!(
                "cannot remove rule '{name}': rule(s) {:?} depend on it. Remove \
                 them first. ({})",
                failed.rule_names, failed.error
            ),
            query: None,
        })
}
