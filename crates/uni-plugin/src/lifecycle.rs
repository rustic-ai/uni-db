//! Plugin lifecycle state machine.
//!
//! Each plugin moves through a defined lifecycle:
//!
//! ```text
//!   Loaded → Linked → Initialized → Active → Draining → Removed
//! ```
//!
//! The state machine is encapsulated here so hot reload (M10 cutover)
//! can move the old generation out of use while the operations that hold it
//! through `Arc::clone` finish.

use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};

use crate::plugin::PluginId;

/// Discrete lifecycle state.
///
/// The state machine is monotonic-forward: a plugin progresses from
/// `Loaded` through `Removed` and never moves backward. Hot reload
/// removes the old generation and starts a new one at `Loaded`.
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum LifecycleState {
    /// Bytes/source ingested, manifest parsed.
    Loaded = 0,
    /// Capabilities negotiated, WIT linker configured, `register()` called.
    Linked = 1,
    /// `init()` ran successfully in dependency order.
    Initialized = 2,
    /// In the registry; visible to query planning and execution.
    Active = 3,
    /// Removed from new operations; in-flight tx may still hold Arcs.
    Draining = 4,
    /// Out of the registry; operations still holding it may be finishing.
    Removed = 5,
}

impl LifecycleState {
    fn from_u8(v: u8) -> Self {
        match v {
            0 => Self::Loaded,
            1 => Self::Linked,
            2 => Self::Initialized,
            3 => Self::Active,
            4 => Self::Draining,
            _ => Self::Removed,
        }
    }
}

/// Per-plugin lifecycle handle.
///
/// Constructed at `Uni::add_plugin` time; advanced through the states
/// by the loader. The state is held in an `AtomicU8` so wait-free
/// reads work from the query path (e.g., to short-circuit dispatch
/// against a draining plugin).
#[derive(Debug)]
pub struct PluginLifecycle {
    plugin: PluginId,
    state: AtomicU8,
}

impl PluginLifecycle {
    /// Construct in [`LifecycleState::Loaded`].
    #[must_use]
    pub fn new(plugin: PluginId) -> Self {
        Self {
            plugin,
            state: AtomicU8::new(LifecycleState::Loaded as u8),
        }
    }

    /// Current state.
    #[must_use]
    pub fn state(&self) -> LifecycleState {
        LifecycleState::from_u8(self.state.load(Ordering::SeqCst))
    }

    /// Plugin id this handle tracks.
    #[must_use]
    pub fn plugin(&self) -> &PluginId {
        &self.plugin
    }

    /// Advance to the next state. Returns the new state.
    ///
    /// Forward-only: invocation when already at [`LifecycleState::Removed`]
    /// stays at `Removed`.
    pub fn advance(&self) -> LifecycleState {
        let cur = self.state.load(Ordering::SeqCst);
        let next = match LifecycleState::from_u8(cur) {
            LifecycleState::Loaded => LifecycleState::Linked,
            LifecycleState::Linked => LifecycleState::Initialized,
            LifecycleState::Initialized => LifecycleState::Active,
            LifecycleState::Active => LifecycleState::Draining,
            LifecycleState::Draining => LifecycleState::Removed,
            LifecycleState::Removed => LifecycleState::Removed,
        };
        self.state.store(next as u8, Ordering::SeqCst);
        next
    }

    /// Force-set the state. Useful for tests and for unwinding a failed
    /// `register()` back to `Loaded`.
    pub fn set(&self, s: LifecycleState) {
        self.state.store(s as u8, Ordering::SeqCst);
    }

    /// Returns `true` if the plugin is in the `Active` state.
    #[must_use]
    pub fn is_active(&self) -> bool {
        self.state() == LifecycleState::Active
    }

    /// Returns `true` if the plugin is in `Draining` or `Removed`.
    #[must_use]
    pub fn is_winding_down(&self) -> bool {
        matches!(
            self.state(),
            LifecycleState::Draining | LifecycleState::Removed
        )
    }
}

/// Shared lifecycle handle suitable for capturing in plan / query closures.
pub type SharedLifecycle = Arc<PluginLifecycle>;

// =========================================================================
// M10: Epoch-fenced reload driver
// =========================================================================

/// Orchestrator for an atomic plugin reload — implements the
/// proposal's §11.2 epoch-fenced cutover.
///
/// The reload protocol:
///
/// 1. The host calls [`EpochFencedReload::begin_drain`] on the **old**
///    plugin's lifecycle. The state advances `Active → Draining`. New
///    operations no longer capture the old plugin; in-flight ops that
///    already captured an `Arc<dyn ScalarPluginFn>` continue against
///    the old instance.
/// 2. The host invokes the load path for the **new** plugin and walks
///    its lifecycle `Loaded → Linked → Initialized → Active`.
/// 3. The host advances the old plugin's lifecycle to `Removed` via
///    [`EpochFencedReload::finalize`].
///
/// Nothing waits for the operations of step 1 to end: each holds its own
/// `Arc` of the old provider and finishes on it, and `Plugin::shutdown` takes
/// `&self`, so it may run while they do.
///
/// The driver is decoupled from per-kind reload discipline (per
/// proposal §11.2.1) — that lives in the host's storage / index /
/// background-job specific code. This driver provides the general
/// state-machine orchestration.
#[derive(Debug)]
pub struct EpochFencedReload {
    /// Lifecycle of the plugin being drained.
    old: Arc<PluginLifecycle>,
}

impl EpochFencedReload {
    /// Construct a driver for an old-plugin lifecycle.
    #[must_use]
    pub fn new(old: Arc<PluginLifecycle>) -> Self {
        Self { old }
    }

    /// Begin draining the old plugin. Advances state `Active → Draining`.
    ///
    /// # Errors
    ///
    /// Returns `Err` if the old plugin is not in `Active` state — the
    /// caller can choose to retry or bail out depending on policy.
    pub fn begin_drain(&self) -> Result<(), DrainError> {
        if !self.old.is_active() {
            return Err(DrainError::NotActive {
                current: self.old.state(),
            });
        }
        // Single atomic advance Active → Draining.
        let new = self.old.advance();
        if new != LifecycleState::Draining {
            return Err(DrainError::UnexpectedTransition { reached: new });
        }
        Ok(())
    }

    /// Finalize the drain — advance to `Removed`.
    ///
    /// Safe to call multiple times (idempotent at `Removed`).
    pub fn finalize(&self) {
        // Drive forward to Removed regardless of where we are.
        while self.old.state() != LifecycleState::Removed {
            self.old.advance();
        }
    }

    /// Shared access to the old plugin's lifecycle (e.g., for
    /// observability hooks reading the current state).
    #[must_use]
    pub fn old_lifecycle(&self) -> &Arc<PluginLifecycle> {
        &self.old
    }
}

/// Drain operation errors.
#[derive(Debug, thiserror::Error)]
pub enum DrainError {
    /// `begin_drain` called on a plugin not in `Active`.
    #[error("cannot drain: plugin is in {current:?}, not Active")]
    NotActive {
        /// The current lifecycle state.
        current: LifecycleState,
    },

    /// `advance()` from `Active` returned an unexpected state. Should
    /// never happen with the current state machine.
    #[error("unexpected lifecycle transition: reached {reached:?}")]
    UnexpectedTransition {
        /// State we landed in unexpectedly.
        reached: LifecycleState,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lifecycle_starts_at_loaded() {
        let l = PluginLifecycle::new(PluginId::new("x"));
        assert_eq!(l.state(), LifecycleState::Loaded);
    }

    #[test]
    fn advance_progresses_through_states() {
        let l = PluginLifecycle::new(PluginId::new("x"));
        assert_eq!(l.advance(), LifecycleState::Linked);
        assert_eq!(l.advance(), LifecycleState::Initialized);
        assert_eq!(l.advance(), LifecycleState::Active);
        assert!(l.is_active());
        assert_eq!(l.advance(), LifecycleState::Draining);
        assert!(l.is_winding_down());
        assert_eq!(l.advance(), LifecycleState::Removed);
        assert!(l.is_winding_down());
        // Already at Removed — stays put.
        assert_eq!(l.advance(), LifecycleState::Removed);
    }

    #[test]
    fn set_is_explicit_state_override() {
        let l = PluginLifecycle::new(PluginId::new("x"));
        l.set(LifecycleState::Active);
        assert!(l.is_active());
    }

    // ── EpochFencedReload tests ────────────────────────────────────

    #[test]
    fn epoch_drain_advances_state_from_active() {
        let l = Arc::new(PluginLifecycle::new(PluginId::new("x")));
        l.set(LifecycleState::Active);
        let driver = EpochFencedReload::new(Arc::clone(&l));
        driver.begin_drain().unwrap();
        assert_eq!(l.state(), LifecycleState::Draining);
    }

    #[test]
    fn epoch_drain_rejects_non_active_state() {
        let l = Arc::new(PluginLifecycle::new(PluginId::new("x")));
        // Default state is Loaded.
        let driver = EpochFencedReload::new(l);
        let err = driver.begin_drain().unwrap_err();
        match err {
            DrainError::NotActive { current } => {
                assert_eq!(current, LifecycleState::Loaded);
            }
            other => panic!("expected NotActive, got {other:?}"),
        }
    }

    #[test]
    fn finalize_advances_to_removed() {
        let l = Arc::new(PluginLifecycle::new(PluginId::new("x")));
        l.set(LifecycleState::Active);
        let driver = EpochFencedReload::new(Arc::clone(&l));
        driver.begin_drain().unwrap();
        driver.finalize();
        assert_eq!(l.state(), LifecycleState::Removed);
    }

    #[test]
    fn finalize_is_idempotent_at_removed() {
        let l = Arc::new(PluginLifecycle::new(PluginId::new("x")));
        l.set(LifecycleState::Removed);
        let driver = EpochFencedReload::new(Arc::clone(&l));
        driver.finalize();
        driver.finalize();
        assert_eq!(l.state(), LifecycleState::Removed);
    }

    #[test]
    fn epoch_fenced_reload_end_to_end() {
        // The host begins draining an Active plugin, swaps its registry
        // entries, and finalizes.
        let l = Arc::new(PluginLifecycle::new(PluginId::new("plugin.geo")));
        l.set(LifecycleState::Active);

        let driver = EpochFencedReload::new(Arc::clone(&l));
        driver.begin_drain().expect("drain begin");
        driver.finalize();
        assert_eq!(l.state(), LifecycleState::Removed);
    }
}
