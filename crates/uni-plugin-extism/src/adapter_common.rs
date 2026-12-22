//! Shared helpers for the three Extism adapter modules.
//!
//! `acquire`, `extism_err_to_fn_err`, and the qname → export-symbol
//! sanitizer were copy-pasted across [`crate::adapter`],
//! [`crate::adapter_aggregate`], and [`crate::adapter_procedure`]. They
//! live here once so the lease/error/symbol conventions stay in lock-step
//! across the scalar, aggregate, and procedure adapters.

// Rust guideline compliant

use std::sync::Arc;

use uni_plugin::QName;
use uni_plugin::errors::FnError;
use uni_plugin_wasm_rt::IpcError;

use crate::pool::{ExtismInstancePool, PooledInstance};

/// Sanitize a qname into the `.`-free stem used in plugin export symbols.
///
/// Plugin authors expose `invoke_<stem>` / `agg_<stem>_*` /
/// `proc_<stem>_invoke` where every `.` in the qname is replaced by `_`,
/// because Rust identifiers cannot contain `.`. The mapping is
/// deterministic and shared by all three adapters so the host always
/// derives the same export symbol from a canonical qname.
///
/// # Examples
///
/// ```
/// use uni_plugin::QName;
/// use uni_plugin_extism::adapter_common::sanitize_qname;
///
/// let q = QName::parse("geo.haversine").unwrap();
/// assert_eq!(sanitize_qname(&q), "geo_haversine");
/// ```
#[must_use]
pub fn sanitize_qname(qname: &QName) -> String {
    qname.to_string().replace('.', "_")
}

/// Lease one warm instance from `pool`, mapping pool exhaustion to a
/// [`FnError`] carrying [`FnError::CODE_RESOURCE_LIMIT`].
///
/// # Errors
///
/// Returns [`FnError`] when the pool cannot hand out an instance (e.g.
/// `max_instances` reached).
pub fn acquire(
    pool: &Arc<ExtismInstancePool<extism::Plugin>>,
) -> Result<PooledInstance<extism::Plugin>, FnError> {
    PooledInstance::acquire(Arc::clone(pool)).map_err(|e| {
        FnError::new(
            FnError::CODE_RESOURCE_LIMIT,
            format!("acquire plugin instance: {e}"),
        )
    })
}

/// Call `export` on a leased guest and return its output bytes.
///
/// A guest signals failure the Extism PDK way: it sets an error message and
/// returns a non-zero code (`WithReturnCode::new(e, 0x101)`). A code in the
/// plugin range (`0x100` and above) becomes the [`FnError`]'s code, with the
/// guest's message; every other failure (a trap, exhausted fuel or time, a
/// missing export, or a guest returning a reserved code `1..=0xFF`) is
/// [`FnError::CODE_GUEST_FAILED`].
///
/// # Errors
///
/// Returns the [`FnError`] described above when the call fails.
pub fn call_export(
    plugin: &mut extism::Plugin,
    export: &str,
    input: &[u8],
) -> Result<Vec<u8>, FnError> {
    match plugin.call_get_error_code::<&[u8], &[u8]>(export, input) {
        Ok(out) => Ok(out.to_vec()),
        Err((e, rc)) => Err(guest_failure(export, &e, rc)),
    }
}

/// The [`FnError`] for a failed call of `export` that returned `rc`.
fn guest_failure(export: &str, e: &extism::Error, rc: i32) -> FnError {
    const PLUGIN_CODES: std::ops::RangeFrom<i64> = 0x100..;
    if PLUGIN_CODES.contains(&i64::from(rc)) {
        // `rc >= 0x100`, so the cast is lossless.
        return FnError::new(rc as u32, format!("extism call `{export}` failed: {e}"));
    }
    let detail = if (1..0x100).contains(&rc) {
        format!(
            "returned reserved code {rc:#x} (codes below 0x100 belong to the framework; \
             return a plugin code of 0x100 or more)"
        )
    } else {
        "trapped or could not run".to_string()
    };
    FnError::new(
        FnError::CODE_GUEST_FAILED,
        format!("extism call `{export}` failed: {detail}: {e:#}"),
    )
}

/// Map an Arrow-IPC boundary error to a [`FnError`] carrying
/// [`FnError::CODE_TYPE_COERCION`].
#[must_use]
pub fn extism_err_to_fn_err(e: IpcError) -> FnError {
    FnError::new(FnError::CODE_TYPE_COERCION, format!("extism IPC: {e}"))
}
