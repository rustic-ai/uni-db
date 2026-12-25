//! Helpers shared by the scalar / aggregate / procedure adapters.
//!
//! These are crate-local (the same names live in `uni-plugin-extism`, but the
//! two crates keep independent copies rather than coupling through the shared
//! `uni-plugin` crate): the IPC-error→[`FnError`] mapper, the guest-call
//! failure mapper and the call itself, under the plugin's limits, used
//! identically across
//! [`crate::adapter`], [`crate::adapter_aggregate`], and
//! [`crate::adapter_procedure`].

use std::sync::Arc;

use uni_common::PluginLimit;
use uni_plugin::errors::FnError;
use uni_plugin::limits::{GuestCall, GuestLimits, limit_error};
use uni_plugin_wasm_rt::IpcError;

use crate::error::WasmError;
use crate::loader::{GuestInstance, arm_call};
use crate::pool::{PooledInstance, WasmInstancePool};

/// Plugin error codes start here; `0..=0xFF` belongs to the framework.
const FIRST_PLUGIN_CODE: u32 = 0x100;

/// Map a failed guest export call to the [`FnError`] its caller sees.
///
/// A guest `fn-error` with a plugin-range code (`0x100` and above) keeps its
/// code, message and retry hint. A guest that returns a reserved code
/// (`0..=0xFF`), traps or cannot run gets [`FnError::CODE_GUEST_FAILED`]; a
/// call stopped by its fuel or wall-clock budget gets
/// [`FnError::CODE_RESOURCE_LIMIT`]. `call` names the export and the qname for
/// the message (e.g. ``invoke_scalar `a.b.c` ``).
pub(crate) fn guest_call_to_fn_err(call: &str, e: WasmError) -> FnError {
    match e {
        WasmError::Guest {
            code,
            message,
            retryable,
            ..
        } if code >= FIRST_PLUGIN_CODE => {
            let mut err = FnError::new(code, format!("wasm {call}: {message}"));
            err.retryable = retryable;
            err
        }
        WasmError::Guest { code, message, .. } => FnError::new(
            FnError::CODE_GUEST_FAILED,
            format!(
                "wasm {call}: returned reserved code {code:#x} (codes below 0x100 belong to \
                 the framework; return a plugin code of 0x100 or more): {message}"
            ),
        ),
        WasmError::ResourceLimit(m) => {
            FnError::new(FnError::CODE_RESOURCE_LIMIT, format!("wasm {call}: {m}"))
        }
        other => FnError::new(
            FnError::CODE_GUEST_FAILED,
            format!("wasm {call}: trapped or could not run: {other}"),
        ),
    }
}

/// Map an Arrow-IPC boundary error to a type-coercion [`FnError`].
pub(crate) fn ipc_to_fn_err(e: IpcError) -> FnError {
    FnError::new(FnError::CODE_TYPE_COERCION, format!("wasm IPC: {e}"))
}

/// The limit that made a guest fail with `e`, if one did.
///
/// `memory_refused` is whether the instance was denied memory: what a guest
/// makes of that is a trap of its own.
pub(crate) fn limit_reached(
    guest: &GuestCall,
    e: &WasmError,
    memory_refused: bool,
) -> Option<FnError> {
    if let WasmError::Limits(limit) = e {
        return Some(limit_error(limit.duplicate()));
    }
    // Before the guest's own words: a guest that waited past its deadline in a
    // host function may report anything.
    if let Err(stopped) = guest.check() {
        return Some(stopped);
    }
    let limits = guest.limits();
    match e {
        WasmError::ResourceLimit(_) if limits.fuel_per_call().is_some() => {
            Some(limits.exceeded(PluginLimit::Fuel))
        }
        WasmError::Invoke(_) | WasmError::Instantiate(_) if memory_refused => {
            Some(limits.exceeded(PluginLimit::Memory))
        }
        _ => None,
    }
}

/// Runs `export` on a fresh instance from `pool` as part of `guest`.
///
/// `call` names the export and the qname for the message of a failure.
pub(crate) fn run_guest<I: GuestInstance>(
    pool: &Arc<WasmInstancePool<I>>,
    guest: &GuestCall,
    call: &str,
    export: impl FnOnce(&mut I) -> Result<Vec<u8>, WasmError>,
) -> Result<Vec<u8>, FnError> {
    let failed = |e: WasmError, memory_refused| {
        limit_reached(guest, &e, memory_refused).unwrap_or_else(|| guest_call_to_fn_err(call, e))
    };
    let mut leased = PooledInstance::acquire(Arc::clone(pool)).map_err(|e| failed(e, false))?;
    let instance = leased.get_mut();
    arm_call(instance.store_mut(), guest);
    let result = export(instance);
    let memory_refused = instance.store_mut().data().memory.refused();
    drop(leased);
    let out = result.map_err(|e| failed(e, memory_refused))?;
    guest.check()?;
    guest.add_output(out.len())?;
    Ok(out)
}

/// [`run_guest`] as a call of its own under `limits`.
pub(crate) fn call_guest<I: GuestInstance>(
    pool: &Arc<WasmInstancePool<I>>,
    limits: &Arc<GuestLimits>,
    call: &str,
    export: impl FnOnce(&mut I) -> Result<Vec<u8>, WasmError>,
) -> Result<Vec<u8>, FnError> {
    run_guest(pool, &limits.begin()?, call, export)
}
