//! The core `Plugin` trait and supporting types.
//!
//! Every uni-db extension implements [`Plugin`]. The trait is deliberately
//! tiny: a [`PluginManifest`] accessor, a `register` method that calls into a
//! `PluginRegistrar`, and optional `init` / `shutdown` hooks. The heavy
//! lifting lives in the per-surface capability traits in [`crate::traits`].

use std::sync::Arc;

use serde::{Deserialize, Serialize};
use smol_str::SmolStr;

use crate::errors::PluginError;
use crate::manifest::PluginManifest;
use crate::registrar::PluginRegistrar;

/// Reverse-DNS plugin identifier — e.g. `"ai.dragonscale.geo"`.
///
/// Used as the namespace component of every [`crate::QName`] the plugin
/// registers. Must be unique across all plugins loaded into one Uni
/// instance.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct PluginId(SmolStr);

impl PluginId {
    /// Construct a `PluginId` from a string.
    ///
    /// # Panics
    ///
    /// Panics if `s` is empty — a programming error, since plugin ids are
    /// determined at plugin-author time.
    #[must_use]
    pub fn new(s: impl Into<SmolStr>) -> Self {
        let s = s.into();
        assert!(!s.is_empty(), "PluginId must not be empty");
        Self(s)
    }

    /// Parse a plugin id from a string slice.
    ///
    /// Currently the same as [`PluginId::new`] but returns a `Result` to
    /// keep the API forward-compatible with future validation rules
    /// (reserved prefixes, character restrictions, length caps).
    ///
    /// # Errors
    ///
    /// Returns [`PluginError::Internal`] if the input is empty.
    pub fn parse(s: impl AsRef<str>) -> Result<Self, PluginError> {
        let s = s.as_ref();
        if s.is_empty() {
            return Err(PluginError::internal("PluginId must not be empty"));
        }
        Ok(Self(SmolStr::new(s)))
    }

    /// Returns the string representation.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for PluginId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// A handle returned by `Uni::add_plugin` and similar APIs.
///
/// Carries the plugin id plus a *generation* counter that bumps on every
/// hot-reload. Holding a `PluginHandle` does not keep the plugin alive
/// against `remove_plugin` — the handle simply identifies which plugin's
/// registrations are being targeted.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct PluginHandle {
    /// Plugin id at registration.
    pub id: PluginId,
    /// Hot-reload generation (`0` on initial load, increments on each
    /// successful reload).
    pub generation: u64,
}

impl PluginHandle {
    /// Construct a handle.
    #[must_use]
    pub fn new(id: PluginId, generation: u64) -> Self {
        Self { id, generation }
    }
}

/// The plugin ABI majors a native host accepts.
///
/// `Uni::add_plugin` refuses a manifest whose [`crate::AbiRange`] matches none
/// of these. The guest loaders keep their own lists (the WASM and Extism ABIs
/// version separately).
pub const HOST_ABI_MAJORS: &[u64] = &[1];

/// Init-time context provided to [`Plugin::init`].
///
/// Built by the host for each `init` call. It deliberately carries no
/// database handle: `init` runs before the plugin's registrations are
/// visible, so it must not run queries.
#[derive(Debug)]
#[non_exhaustive]
pub struct PluginInitContext<'a> {
    /// The capability set the plugin's registrations were gated against.
    pub effective_caps: &'a crate::CapabilitySet,
    /// The id of the plugin being initialized.
    pub plugin_id: &'a PluginId,
    /// The plugin ABI major the host matched the manifest's `abi` range to.
    pub host_abi_major: u64,
}

impl<'a> PluginInitContext<'a> {
    /// Build an init context.
    ///
    /// Called by the host loader; plugin authors receive one in
    /// [`Plugin::init`] and never construct it.
    #[must_use]
    pub fn new(
        effective_caps: &'a crate::CapabilitySet,
        plugin_id: &'a PluginId,
        host_abi_major: u64,
    ) -> Self {
        Self {
            effective_caps,
            plugin_id,
            host_abi_major,
        }
    }
}

/// Marker trait for plugin-side extension state.
///
/// Mostly an implementation hint: plugin-shared mutable state should be held
/// behind `Arc<…>` and `Send + Sync`. This trait does not enforce anything
/// but documents the expectation.
pub trait PluginState: Send + Sync + 'static {}

impl<T: Send + Sync + 'static> PluginState for T {}

/// The trait every uni-db extension implements.
///
/// A `Plugin` is a *bundle* of capability registrations: scalar functions,
/// aggregates, procedures, hooks, etc. The trait itself is small; all
/// per-surface detail lives in the capability traits in [`crate::traits`].
///
/// # Examples
///
/// ```no_run
/// use std::sync::Arc;
/// use uni_plugin::{Plugin, PluginManifest, PluginRegistrar, PluginError};
///
/// pub struct NoopPlugin {
///     manifest: PluginManifest,
/// }
///
/// impl Plugin for NoopPlugin {
///     fn manifest(&self) -> &PluginManifest { &self.manifest }
///     fn register(&self, _r: &mut PluginRegistrar<'_>) -> Result<(), PluginError> {
///         Ok(())
///     }
/// }
/// ```
pub trait Plugin: Send + Sync + 'static {
    /// Static plugin description.
    ///
    /// Implementations typically store the manifest in a field and return a
    /// borrow. The manifest is read at load time to compute the effective
    /// capability set before [`Plugin::register`] is invoked.
    fn manifest(&self) -> &PluginManifest;

    /// Register extension points with the host.
    ///
    /// Called once per install, after the host has checked the manifest
    /// (ABI, scope, duplicate id, dependencies). The plugin uses the
    /// registrar's typed builder methods to claim qualified names for each
    /// kind of extension. Registrations are staged: nothing is visible
    /// until [`Plugin::init`] has succeeded and the host commits them.
    ///
    /// # Errors
    ///
    /// Returns [`PluginError::DuplicateRegistration`] if two registrations
    /// claim the same `QName`, [`PluginError::CapabilityRequired`] if a
    /// registration requires a capability not in the effective set, or
    /// [`PluginError::SurfaceUnsupported`] for a surface the host refuses.
    fn register(&self, r: &mut PluginRegistrar<'_>) -> Result<(), PluginError>;

    /// Optional initialization callback.
    ///
    /// Called exactly once per install (and once for the new instance of a
    /// `Uni::reload`), after [`Plugin::register`] has staged the plugin's
    /// registrations and before any of them is committed. Every
    /// non-optional `depends_on` entry is already installed and
    /// initialized, so dependencies initialize before their dependents.
    /// The default does nothing.
    ///
    /// # Errors
    ///
    /// A plugin that fails initialization returns a [`PluginError`]; the
    /// host then commits nothing, installs nothing, and returns the error
    /// to the caller of `Uni::add_plugin` (or `Uni::reload`, which keeps
    /// the old instance). [`Plugin::shutdown`] is not called for a failed
    /// `init`.
    fn init(&self, _cx: &PluginInitContext<'_>) -> Result<(), PluginError> {
        Ok(())
    }

    /// Optional shutdown callback.
    ///
    /// Called exactly once for every successful [`Plugin::init`]: at
    /// `Uni::remove_plugin`, at `Uni::reload` (on the old instance), when
    /// the commit that follows `init` fails, or at database teardown
    /// (`Uni::shutdown`, or when the last handle to the primary database
    /// is dropped), in reverse install order. A panic here is contained
    /// and logged. Statements that resolved the plugin earlier may still be
    /// calling it, so release only what those calls can do without. The
    /// default does nothing; plugins holding external resources
    /// (open files, network connections) override this.
    fn shutdown(&self) {}
}

/// A type-erased plugin reference suitable for storing in collections.
pub type DynPlugin = Arc<dyn Plugin>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plugin_id_round_trip() {
        let id = PluginId::new("ai.dragonscale.geo");
        assert_eq!(id.as_str(), "ai.dragonscale.geo");
        assert_eq!(id.to_string(), "ai.dragonscale.geo");
    }

    #[test]
    #[should_panic(expected = "PluginId must not be empty")]
    fn plugin_id_empty_panics() {
        let _ = PluginId::new("");
    }

    #[test]
    fn plugin_id_parse_rejects_empty() {
        assert!(PluginId::parse("").is_err());
    }

    #[test]
    fn plugin_handle_construction() {
        let h = PluginHandle::new(PluginId::new("foo"), 0);
        assert_eq!(h.id.as_str(), "foo");
        assert_eq!(h.generation, 0);
    }
}
