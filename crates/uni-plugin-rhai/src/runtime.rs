//! Shared per-plugin runtime — the `Engine` + `AST` adapters hold by
//! reference.
//!
//! Each loaded Rhai plugin owns one [`RhaiPluginRuntime`]: a Send + Sync
//! handle wrapping the configured `rhai::Engine` and the compiled `AST`.
//! Adapters (`RhaiScalarFn`, `RhaiAggregateFn`, `RhaiProcedure`) hold
//! `Arc<RhaiPluginRuntime>` clones so the underlying state isn't
//! duplicated per registered function.
//!
//! Every script function runs through [`RhaiPluginRuntime::call`]. While it
//! runs, its [`StopCheck`] is on a stack of this thread, and the engine's
//! progress callback ([`watch_progress`]) asks it whether to go on.

#![cfg(feature = "rhai-runtime")]

// Rust guideline compliant

use std::cell::RefCell;
use std::sync::Arc;

use rhai::{AST, Dynamic, Engine, EvalAltResult, FuncArgs, Scope};

use uni_common::PluginLimit;
use uni_plugin::PluginId;
use uni_plugin::errors::FnError;
use uni_plugin::limits::{GuestCall, GuestLimits, GuestRuntime, StopCheck};

/// Operations between two looks at the clock. A power of two; an operation is
/// about as expensive as reading the clock, so this keeps the cost of looking
/// near one percent and the delay far below a millisecond.
const CHECK_EVERY: u64 = 64;

thread_local! {
    /// The script calls running on this thread, the innermost last: a script
    /// can run a query, and that query another script.
    static RUNNING: RefCell<Vec<StopCheck>> = const { RefCell::new(Vec::new()) };
}

/// Makes scripts of `engine` stop when the call they run in must.
pub(crate) fn watch_progress(engine: &mut Engine) {
    engine.on_progress(|operations| {
        if !operations.is_multiple_of(CHECK_EVERY) {
            return None;
        }
        RUNNING
            .with_borrow(|running| running.last().is_some_and(StopCheck::must_stop))
            .then_some(Dynamic::UNIT)
    });
}

/// Keeps a call on [`RUNNING`] until dropped, so also when it panics.
pub(crate) struct Running(());

impl Running {
    pub(crate) fn enter(guest: &GuestCall) -> Self {
        RUNNING.with_borrow_mut(|running| running.push(guest.stop_check()));
        Self(())
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        RUNNING.with_borrow_mut(Vec::pop);
    }
}

/// Per-plugin runtime state shared across every adapter the plugin
/// registers.
#[derive(Debug)]
pub struct RhaiPluginRuntime {
    /// The plugin's id (for error reporting).
    pub plugin_id: PluginId,
    /// The Rhai engine, configured for this plugin's effective
    /// capability set. `Send + Sync` via Rhai's `sync` feature.
    pub engine: Arc<Engine>,
    /// The compiled script AST. `Send + Sync` and cheaply `Clone`.
    pub ast: Arc<AST>,
    /// What each call may use.
    pub limits: Arc<GuestLimits>,
}

impl RhaiPluginRuntime {
    /// Construct a runtime handle with the default limits of Rhai plugins.
    #[must_use]
    pub fn new(plugin_id: PluginId, engine: Engine, ast: AST) -> Arc<Self> {
        let limits = GuestLimits::defaults(GuestRuntime::Rhai, plugin_id.as_str());
        Self::with_limits(plugin_id, engine, ast, limits)
    }

    /// Construct a runtime handle whose calls are held to `limits`.
    ///
    /// The operations, sizes and call depth among them are those of `engine`,
    /// which must have been built with the same numbers.
    #[must_use]
    pub fn with_limits(
        plugin_id: PluginId,
        engine: Engine,
        ast: AST,
        limits: Arc<GuestLimits>,
    ) -> Arc<Self> {
        Arc::new(Self {
            plugin_id,
            engine: Arc::new(engine),
            ast: Arc::new(ast),
            limits,
        })
    }

    /// Calls the script function `name` as part of `guest`.
    ///
    /// `failure` describes an error of the script. An error that a limit or
    /// the statement caused keeps the code `failure` gives it, with the typed
    /// error as its message and cause.
    pub(crate) fn call(
        &self,
        guest: &GuestCall,
        name: &str,
        args: impl FuncArgs,
        failure: impl FnOnce(&EvalAltResult) -> FnError,
    ) -> Result<Dynamic, FnError> {
        let _running = Running::enter(guest);
        let result = self
            .engine
            .call_fn::<Dynamic>(&mut Scope::new(), &self.ast, name, args)
            .map_err(|e| {
                let failed = failure(&e);
                match limit_reached(guest, &e) {
                    Some(mut limit) => {
                        limit.code = failed.code;
                        limit
                    }
                    None => failed,
                }
            })?;
        // A short function never reaches the callback's look at the clock,
        // however many rows it is called for, and a host function may block.
        guest.check()?;
        Ok(result)
    }
}

/// The error under the frames of the script functions it was raised in.
pub(crate) fn root_error(e: &EvalAltResult) -> &EvalAltResult {
    let mut root = e;
    while let EvalAltResult::ErrorInFunctionCall(_, _, inner, _)
    | EvalAltResult::ErrorInModule(_, inner, _) = root
    {
        root = inner;
    }
    root
}

/// The limit that made a script fail with `e`, if one did.
pub(crate) fn limit_reached(guest: &GuestCall, e: &EvalAltResult) -> Option<FnError> {
    let limit = match root_error(e) {
        EvalAltResult::ErrorTooManyOperations(_) => PluginLimit::Fuel,
        EvalAltResult::ErrorStackOverflow(_) => PluginLimit::CallDepth,
        EvalAltResult::ErrorDataTooLarge(..) => PluginLimit::Memory,
        EvalAltResult::ErrorTerminated(..) => return guest.check().err(),
        _ => return None,
    };
    Some(guest.limits().exceeded(limit))
}

/// About how many bytes `value` takes, strings and nested values included.
///
/// Nesting is followed as deep as a Cypher value may go; a deeper one is
/// refused when it is converted.
pub(crate) fn output_bytes(value: &Dynamic) -> usize {
    fn within(value: &Dynamic, levels: usize) -> usize {
        let nested = if levels == 0 {
            0
        } else if let Ok(s) = value.as_immutable_string_ref() {
            s.len()
        } else if let Ok(items) = value.as_array_ref() {
            items.iter().map(|v| within(v, levels - 1)).sum()
        } else if let Ok(entries) = value.as_map_ref() {
            entries
                .iter()
                .map(|(k, v)| k.len() + within(v, levels - 1))
                .sum()
        } else if let Ok(blob) = value.as_blob_ref() {
            blob.len()
        } else {
            0
        };
        nested + size_of::<Dynamic>()
    }
    within(value, uni_common::MAX_VALUE_DEPTH)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn output_counts_nested_values() {
        let flat = output_bytes(&Dynamic::from(1_i64));
        let text = Dynamic::from("x".repeat(100));
        assert_eq!(output_bytes(&text), flat + 100);
        let list: rhai::Array = vec![text.clone(), text];
        assert_eq!(output_bytes(&Dynamic::from(list)), 3 * flat + 200);
    }

    #[test]
    fn a_panicking_call_leaves_no_trace_on_its_thread() {
        let limits = GuestLimits::defaults(GuestRuntime::Rhai, "ai.test");
        let guest = limits.begin().unwrap();
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _running = Running::enter(&guest);
            panic!("in a host function");
        }));
        assert!(panicked.is_err());
        assert!(RUNNING.with_borrow(Vec::is_empty));
    }
}
