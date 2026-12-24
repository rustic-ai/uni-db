// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Which names `uni.plugin.declare*` may take, and who may replace them.

// Rust guideline compliant

use std::sync::{Arc, RwLock};

use uni_plugin::PluginRegistry;
use uni_plugin::traits::procedure::ProcedureContext;
use uni_plugin_custom::DeclarationAuthority;
use uni_query::CustomFunctionRegistry;
use uni_query::authz::{AuthzFields, AuthzVerb};

use crate::synthetic_procedure::judge_of;

/// Answers from the engine's built-in names, the plugin registry and the
/// functions of `db.functions()`, and asks the policies for the `dbms` right.
///
/// With no policy registered every caller has that right, as for every other
/// statement.
#[derive(Debug)]
pub struct PolicyAuthority {
    custom_functions: Arc<RwLock<CustomFunctionRegistry>>,
}

impl PolicyAuthority {
    /// An authority that keeps the names in `custom_functions` too.
    #[must_use]
    pub fn new(custom_functions: Arc<RwLock<CustomFunctionRegistry>>) -> Self {
        Self { custom_functions }
    }
}

impl DeclarationAuthority for PolicyAuthority {
    fn is_native(&self, qname: &str, registry: &PluginRegistry) -> bool {
        uni_query::is_callable_name(registry, qname)
            || self
                .custom_functions
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .iter()
                .any(|(name, _)| name.eq_ignore_ascii_case(qname))
    }

    fn administers(
        &self,
        qname: &str,
        ctx: &ProcedureContext<'_>,
        registry: &Arc<PluginRegistry>,
    ) -> bool {
        judge_of(ctx, registry)
            .request(AuthzVerb::Dbms, qname, &AuthzFields::default())
            .is_ok()
    }
}
