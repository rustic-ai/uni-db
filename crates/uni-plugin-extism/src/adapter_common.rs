//! Shared helpers for the three Extism adapter modules.
//!
//! The guest call under its limits, `extism_err_to_fn_err`, and the qname → export-symbol
//! sanitizer were copy-pasted across [`crate::adapter`],
//! [`crate::adapter_aggregate`], and [`crate::adapter_procedure`]. They
//! live here once so the lease/error/symbol conventions stay in lock-step
//! across the scalar, aggregate, and procedure adapters.

// Rust guideline compliant

use std::sync::Arc;

use uni_common::PluginLimit;
use uni_plugin::QName;
use uni_plugin::errors::FnError;
use uni_plugin::limits::{GuestCall, GuestLimits};
use uni_plugin::watchdog::Watchdog;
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

/// Interrupts guests: the runtime itself only knows a time limit, not a
/// statement that is cancelled.
static WATCHDOG: Watchdog = Watchdog::new("uni-extism-watchdog");

/// Opens a call under `limits` with a fresh instance from `pool`.
///
/// The clock of the call starts once the instance is built: compiling the
/// module is the host's work. The start code of the guest runs here, as part of
/// the call.
///
/// # Errors
///
/// Returns [`FnError`] when the plugin has no place for another call, when the
/// instance cannot be built, and when its start code fails.
pub fn lease(
    pool: &Arc<ExtismInstancePool<extism::Plugin>>,
    limits: &Arc<GuestLimits>,
) -> Result<(GuestCall, PooledInstance<extism::Plugin>), FnError> {
    let mut guest = limits.begin()?;
    let mut leased = PooledInstance::acquire(Arc::clone(pool)).map_err(|e| {
        FnError::new(
            FnError::CODE_RESOURCE_LIMIT,
            format!("acquire plugin instance: {e}"),
        )
    })?;
    guest.restart_clock();
    crate::start::run(leased.get_mut(), &guest)?;
    Ok((guest, leased))
}

/// Call `export` on a leased guest as part of `guest` and return its output
/// bytes.
///
/// A guest signals failure the Extism PDK way: it sets an error message and
/// returns a non-zero code (`WithReturnCode::new(e, 0x101)`). A code in the
/// plugin range (`0x100` and above) becomes the [`FnError`]'s code, with the
/// guest's message; a limit of the plugin or the statement is
/// [`FnError::CODE_RESOURCE_LIMIT`] with the typed error as its cause; every
/// other failure (a trap, a missing export, or a guest returning a reserved
/// code `1..=0xFF`) is [`FnError::CODE_GUEST_FAILED`].
///
/// # Errors
///
/// Returns the [`FnError`] described above when the call fails.
pub fn call_export(
    plugin: &mut extism::Plugin,
    guest: &GuestCall,
    export: &str,
    input: &[u8],
) -> Result<Vec<u8>, FnError> {
    let handle = plugin.cancel_handle();
    let watch = WATCHDOG
        .arm(guest.stop_check(), move || {
            // Fails only when the runtime's timer thread is gone, and then no
            // guest is running.
            if let Err(e) = handle.cancel() {
                tracing::warn!("could not interrupt an Extism guest: {e}");
            }
        })
        .map_err(|e| {
            FnError::new(
                FnError::CODE_GUEST_FAILED,
                format!("extism call `{export}`: starting the watchdog thread: {e}"),
            )
        })?;
    let result = plugin
        .call_get_error_code::<&[u8], &[u8]>(export, input)
        .map(<[u8]>::to_vec);
    drop(watch);
    match result {
        Ok(out) => {
            guest.check()?;
            guest.add_output(out.len())?;
            Ok(out)
        }
        Err((e, rc)) => {
            Err(limit_reached(guest, &e, rc).unwrap_or_else(|| guest_failure(export, &e, rc)))
        }
    }
}

/// [`call_export`] as a call of its own, on an instance of its own.
///
/// # Errors
///
/// As [`lease`] and [`call_export`].
pub fn call_guest(
    pool: &Arc<ExtismInstancePool<extism::Plugin>>,
    limits: &Arc<GuestLimits>,
    export: &str,
    input: &[u8],
) -> Result<Vec<u8>, FnError> {
    let (guest, mut leased) = lease(pool, limits)?;
    call_export(leased.get_mut(), &guest, export, input)
}

/// Codes a guest may return for errors of its own.
const PLUGIN_CODES: std::ops::RangeFrom<i64> = 0x100..;

/// The limit that made a guest fail with `e` and `rc`, if one did.
fn limit_reached(guest: &GuestCall, e: &extism::Error, rc: i32) -> Option<FnError> {
    // Before the guest's own words: a guest that waited past its deadline in a
    // host function may report anything.
    if let Err(stopped) = guest.check() {
        return Some(stopped);
    }
    if PLUGIN_CODES.contains(&i64::from(rc)) {
        return None;
    }
    // The runtime reports its limits by these texts alone.
    let limit = match e.root_cause().to_string().as_str() {
        "timeout" => PluginLimit::CallTimeout,
        "oom" => PluginLimit::Memory,
        "plugin ran out of fuel" => PluginLimit::Fuel,
        _ => return None,
    };
    Some(guest.limits().exceeded(limit))
}

/// The [`FnError`] for a failed call of `export` that returned `rc`.
fn guest_failure(export: &str, e: &extism::Error, rc: i32) -> FnError {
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
