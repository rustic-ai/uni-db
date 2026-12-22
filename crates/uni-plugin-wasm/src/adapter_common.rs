//! Helpers shared by the scalar / aggregate / procedure adapters.
//!
//! These are crate-local (the same names live in `uni-plugin-extism`, but the
//! two crates keep independent copies rather than coupling through the shared
//! `uni-plugin` crate): the IPC-error→[`FnError`] mapper, the guest-call
//! failure mapper and the pool-acquire helper used identically across
//! [`crate::adapter`], [`crate::adapter_aggregate`], and
//! [`crate::adapter_procedure`].

use std::sync::Arc;

use uni_plugin::errors::FnError;
use uni_plugin_wasm_rt::IpcError;

use crate::error::WasmError;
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

/// Lease a warm instance from `pool`, mapping pool exhaustion to a
/// resource-limit [`FnError`]. `label` names the surface for diagnostics
/// (e.g. `"aggregate"`, `"procedure"`, `"plugin"`).
pub(crate) fn acquire<I: Send + 'static>(
    pool: &Arc<WasmInstancePool<I>>,
    label: &str,
) -> Result<PooledInstance<I>, FnError> {
    PooledInstance::acquire(Arc::clone(pool)).map_err(|e| {
        FnError::new(
            FnError::CODE_RESOURCE_LIMIT,
            format!("acquire {label} instance: {e}"),
        )
    })
}
