// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! What one call into a guest plugin may use, decided once for every loader.
//!
//! The host sets the ceilings ([`uni_common::PluginLimits`] for the database,
//! resource-quota capabilities in the grants of one load), a plugin's manifest
//! may ask for less, and [`GuestLimits::resolve`] turns both into the limits in
//! force. A loader keeps that value and opens a [`GuestCall`] around every
//! piece of guest code it runs:
//!
//! - [`GuestLimits::begin`] waits for a place among `max_concurrent_calls` and
//!   starts the clock of the call;
//! - [`GuestCall::stop_check`] tells whatever can interrupt the guest (an
//!   epoch callback, a progress callback, the [`crate::watchdog`]) that it
//!   must, for its own deadline or for the statement's timeout or
//!   cancellation;
//! - [`GuestCall::check`] turns that into the error, and
//!   [`GuestCall::add_output`] and [`GuestCall::check_rows`] measure what comes
//!   back.
//!
//! Every error here is a [`FnError`] whose cause is
//! [`UniError::PluginLimitExceeded`], or the statement's own
//! [`UniError::Timeout`] or [`UniError::Cancelled`], which is what the API
//! reports.
//!
//! A limit a runtime cannot enforce ([`GuestRuntime::enforces`]) fails the load
//! that sets it. A native Rust plugin is not a guest: it runs in the process
//! like the rest of the engine, and no limit here applies to it.

// Rust guideline compliant

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use uni_common::statement_limits::{self, StatementLimits};
use uni_common::{
    PluginLimit, PluginLimits, PluginRefusal, PluginRuntimeLimits, RuntimeLimits, UniConfig,
    UniError,
};

use crate::capability::{Capability, CapabilitySet};
use crate::errors::FnError;

mod places;

use places::{NoPlace, Place, Places};

/// Wall-clock time of one call when nothing sets it.
///
/// The default of `UniConfig::query_timeout`: a plugin has as long as the
/// statement that calls it would by default.
pub const DEFAULT_CALL_TIMEOUT: Duration = Duration::from_secs(30);

/// Script operations of one Rhai function call when nothing sets it.
pub const DEFAULT_RHAI_OPERATIONS: u64 = 10_000_000;

/// Deepest nesting of Rhai script functions, and the default.
///
/// A script runs on the stack of the thread that evaluates the statement, so a
/// host cannot raise it: a deeper script would overflow that stack and end the
/// process.
pub const MAX_RHAI_CALL_DEPTH: u32 = 64;

/// Linear memory of one WebAssembly instance when nothing sets it: 1 GiB.
pub const DEFAULT_WASM_MEMORY_BYTES: u64 = 1 << 30;

/// Bytes one call may return when nothing sets it: 1 GiB, the default of
/// `UniConfig::max_query_memory`.
pub const DEFAULT_OUTPUT_BYTES: u64 = 1 << 30;

/// Fewest calls into one WebAssembly plugin at once when nothing sets it.
///
/// See [`default_wasm_concurrent_calls`].
pub const MIN_DEFAULT_WASM_CONCURRENT_CALLS: u32 = 16;

/// Calls into one WebAssembly plugin at once when nothing sets it: the number
/// of cores, and at least [`MIN_DEFAULT_WASM_CONCURRENT_CALLS`].
///
/// Each call has an instance of its own, so with [`DEFAULT_WASM_MEMORY_BYTES`]
/// this bounds the memory of the plugin. A query calls a function from one
/// thread per partition, of which there are as many as cores: more places would
/// not make it faster, and with fewer its partitions would wait for each other.
#[must_use]
pub fn default_wasm_concurrent_calls() -> u32 {
    let cores = std::thread::available_parallelism().map_or(1, std::num::NonZero::get);
    u32::try_from(cores)
        .unwrap_or(u32::MAX)
        .max(MIN_DEFAULT_WASM_CONCURRENT_CALLS)
}

/// Size of a WebAssembly memory page.
const WASM_PAGE_BYTES: u64 = 64 << 10;

/// A runtime that runs guest code.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum GuestRuntime {
    /// Rhai scripts.
    Rhai,
    /// WebAssembly components.
    Wasm,
    /// Extism WebAssembly modules.
    Extism,
    /// Python functions.
    Python,
}

impl fmt::Display for GuestRuntime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Rhai => "Rhai",
            Self::Wasm => "WebAssembly component",
            Self::Extism => "Extism",
            Self::Python => "Python",
        })
    }
}

impl GuestRuntime {
    /// Whether the runtime can enforce `limit`; if not, why.
    ///
    /// # Errors
    ///
    /// The reason, for the message of the refused load.
    pub fn enforces(self, limit: PluginLimit) -> Result<(), &'static str> {
        match (self, limit) {
            (Self::Python, PluginLimit::Fuel) => {
                Err("the interpreter does not count instructions; set call_timeout instead")
            }
            (Self::Python, PluginLimit::Memory) => {
                Err("its objects live in the memory of the whole process")
            }
            (Self::Python, PluginLimit::CallDepth) => {
                Err("the recursion limit belongs to the whole interpreter")
            }
            (Self::Wasm | Self::Extism, PluginLimit::CallDepth) => {
                Err("the runtime bounds the stack in bytes, not in calls")
            }
            _ => Ok(()),
        }
    }

    /// The runtime's part of `limits`.
    fn overrides(self, limits: &PluginRuntimeLimits) -> &RuntimeLimits {
        match self {
            Self::Rhai => &limits.rhai,
            Self::Wasm => &limits.wasm,
            Self::Extism => &limits.extism,
            Self::Python => &limits.python,
        }
    }

    /// The name of the runtime in `UniConfig::plugin_runtime_limits`.
    fn config_key(self) -> &'static str {
        match self {
            Self::Rhai => "rhai",
            Self::Wasm => "wasm",
            Self::Extism => "extism",
            Self::Python => "python",
        }
    }

    /// The limits in force when nothing sets them; `None` where the runtime
    /// has no single number for one.
    #[must_use]
    pub fn defaults(self) -> PluginLimits {
        let wasm = matches!(self, Self::Wasm | Self::Extism);
        let rhai = matches!(self, Self::Rhai);
        PluginLimits {
            call_timeout: Some(DEFAULT_CALL_TIMEOUT),
            fuel_per_call: rhai.then_some(DEFAULT_RHAI_OPERATIONS),
            max_memory_bytes: wasm.then_some(DEFAULT_WASM_MEMORY_BYTES),
            max_output_bytes: Some(DEFAULT_OUTPUT_BYTES),
            max_call_depth: rhai.then_some(MAX_RHAI_CALL_DEPTH),
            max_concurrent_calls: wasm.then(default_wasm_concurrent_calls),
        }
    }

    /// Whether a bare quota name in a list of grants asks for a default this
    /// runtime has.
    ///
    /// `"FuelPerCall"` without a number says "the plugin may use the usual
    /// budget": there is one for a Rhai script, and none for WebAssembly, where
    /// only a number would mean anything.
    #[must_use]
    pub fn has_default_quota(self, grant_name: &str) -> bool {
        let defaults = self.defaults();
        match grant_name {
            "WallClockMillisPerCall" => defaults.call_timeout.is_some(),
            "FuelPerCall" => defaults.fuel_per_call.is_some(),
            "MemoryBytes" => defaults.max_memory_bytes.is_some(),
            "MaxOutputBytes" => defaults.max_output_bytes.is_some(),
            "MaxCallDepth" => defaults.max_call_depth.is_some(),
            "ConcurrentInstances" => defaults.max_concurrent_calls.is_some(),
            _ => false,
        }
    }
}

/// Milliseconds of `time`, the unit a quota carries.
fn millis(time: Duration) -> u64 {
    u64::try_from(time.as_millis()).unwrap_or(u64::MAX)
}

/// Adds the limits that are set to `grants`, as the quotas they are.
///
/// A quota already there stays, and the lower of the two holds.
///
/// # Examples
///
/// ```
/// use uni_common::PluginLimits;
/// use uni_plugin::{Capability, CapabilitySet, limits::grant_limits};
///
/// let mut grants = CapabilitySet::from_iter_of([Capability::ScalarFn]);
/// let limits = PluginLimits { fuel_per_call: Some(50_000_000), ..PluginLimits::default() };
/// grant_limits(&mut grants, &limits);
/// assert!(grants.contains(&Capability::FuelPerCall(50_000_000)));
/// ```
pub fn grant_limits(grants: &mut CapabilitySet, limits: &PluginLimits) {
    // Every field, so that a new limit cannot be set and left out.
    let PluginLimits {
        call_timeout,
        fuel_per_call,
        max_memory_bytes,
        max_output_bytes,
        max_call_depth,
        max_concurrent_calls,
    } = limits;
    let quotas = [
        call_timeout.map(|t| Capability::WallClockMillisPerCall(millis(t))),
        fuel_per_call.map(Capability::FuelPerCall),
        max_memory_bytes.map(Capability::MemoryBytes),
        max_output_bytes.map(Capability::MaxOutputBytes),
        max_call_depth.map(Capability::MaxCallDepth),
        max_concurrent_calls.map(Capability::ConcurrentInstances),
    ];
    for quota in quotas.into_iter().flatten() {
        grants.insert(quota);
    }
}

/// Holds the grants of one load by `runtime` to the ceilings of the database.
///
/// The ceilings are `config.plugin_limits`, except for what
/// `config.plugin_runtime_limits` says of `runtime`. Returns `grants` with every
/// one of them that the load does not lower.
///
/// # Errors
///
/// [`UniError::InvalidArgument`] when the load asks for more than a ceiling
/// allows, or when `runtime` cannot enforce one: the message says how to lift it
/// for the runtime.
pub fn within_policy(
    runtime: GuestRuntime,
    grants: &CapabilitySet,
    config: &UniConfig,
) -> Result<CapabilitySet, UniError> {
    let policy = runtime
        .overrides(&config.plugin_runtime_limits)
        .over(&config.plugin_limits);
    let asked = Quotas::of(grants);
    let ceiling = Quotas::of_limits(&policy);
    for ((limit, asked), (_, ceiling)) in asked.each().into_iter().zip(ceiling.each()) {
        let Some(ceiling) = ceiling else { continue };
        runtime.enforces(limit).map_err(|why| {
            let key = runtime.config_key();
            invalid(format!(
                "the database limits {limit}, and a {runtime} plugin cannot be held to it: {why}. \
                 To load {runtime} plugins without this limit, lift it for them: \
                 plugin_runtime_limits.{key}.{limit} = LimitOverride::Lift, in Python \
                 {{\"plugin_runtime_limits\": {{\"{key}\": {{\"{limit}\": None}}}}}}"
            ))
        })?;
        if let Some(asked) = asked
            && asked > ceiling
        {
            return Err(invalid(format!(
                "the load asks for {limit} = {}, and the database's plugin limits allow at most {}",
                shown(limit, asked),
                shown(limit, ceiling)
            )));
        }
    }
    let mut out = grants.clone();
    grant_limits(&mut out, &policy);
    Ok(out)
}

/// The quotas of a capability set that limit a guest call, the lowest of each.
#[derive(Clone, Copy, Debug, Default)]
struct Quotas {
    millis: Option<u64>,
    fuel: Option<u64>,
    memory: Option<u64>,
    output: Option<u64>,
    depth: Option<u64>,
    calls: Option<u64>,
    rows: Option<u64>,
    total_memory: Option<u64>,
}

impl Quotas {
    fn of(caps: &CapabilitySet) -> Self {
        let mut out = Self::default();
        for cap in caps.iter() {
            let (slot, value) = match cap {
                Capability::WallClockMillisPerCall(n) => (&mut out.millis, *n),
                Capability::FuelPerCall(n) => (&mut out.fuel, *n),
                Capability::MemoryBytes(n) => (&mut out.memory, *n),
                Capability::MaxOutputBytes(n) => (&mut out.output, *n),
                Capability::MaxCallDepth(n) => (&mut out.depth, u64::from(*n)),
                Capability::ConcurrentInstances(n) => (&mut out.calls, u64::from(*n)),
                Capability::MaxResultRows(n) => (&mut out.rows, *n),
                Capability::TotalMemoryBytes(n) => (&mut out.total_memory, *n),
                _ => continue,
            };
            *slot = Some(slot.map_or(value, |v| v.min(value)));
        }
        out
    }

    fn of_limits(limits: &PluginLimits) -> Self {
        let mut caps = CapabilitySet::new();
        grant_limits(&mut caps, limits);
        Self::of(&caps)
    }

    /// The lower of each quota of both.
    fn lower(self, other: Self) -> Self {
        fn low(a: Option<u64>, b: Option<u64>) -> Option<u64> {
            a.into_iter().chain(b).min()
        }
        Self {
            millis: low(self.millis, other.millis),
            fuel: low(self.fuel, other.fuel),
            memory: low(self.memory, other.memory),
            output: low(self.output, other.output),
            depth: low(self.depth, other.depth),
            calls: low(self.calls, other.calls),
            rows: low(self.rows, other.rows),
            total_memory: low(self.total_memory, other.total_memory),
        }
    }

    /// Each limit a host or a manifest can set, by the name it is set under.
    fn each(&self) -> [(PluginLimit, Option<u64>); 7] {
        [
            (PluginLimit::CallTimeout, self.millis),
            (PluginLimit::Fuel, self.fuel),
            (PluginLimit::Memory, self.memory),
            (PluginLimit::OutputBytes, self.output),
            (PluginLimit::CallDepth, self.depth),
            (PluginLimit::ConcurrentCalls, self.calls),
            (PluginLimit::ResultRows, self.rows),
        ]
    }
}

fn invalid(message: String) -> UniError {
    UniError::InvalidArgument {
        arg: "plugin_limits".to_owned(),
        message,
    }
}

/// `value` with the unit of `limit`.
fn shown(limit: PluginLimit, value: u64) -> String {
    match limit {
        PluginLimit::CallTimeout => format!("{value} ms"),
        PluginLimit::Memory | PluginLimit::OutputBytes => format!("{value} bytes"),
        _ => value.to_string(),
    }
}

/// The limits in force for one loaded plugin.
///
/// Shared by everything the plugin registers, so that `max_concurrent_calls`
/// counts the calls of the plugin and not those of one function.
#[derive(Debug)]
pub struct GuestLimits {
    plugin: String,
    runtime: GuestRuntime,
    millis: u64,
    fuel: Option<u64>,
    memory: Option<u64>,
    output: u64,
    depth: Option<u32>,
    calls: Option<u32>,
    rows: Option<u64>,
    /// `None` when the number of calls is not limited.
    places: Option<Arc<Places>>,
}

impl GuestLimits {
    /// The limits of `plugin`: what the host grants, lowered by what the plugin
    /// declares.
    ///
    /// `grants` are the host's and `declared_caps` the plugin's capabilities,
    /// of which only the quotas are read; `declared` are the limits a manifest
    /// states in its own fields. A quota the host grants replaces the runtime's
    /// default, whether lower or higher.
    ///
    /// # Errors
    ///
    /// - [`UniError::InvalidArgument`] when the host sets a limit that `runtime`
    ///   cannot enforce, sets one to zero, or sets a call depth above
    ///   [`MAX_RHAI_CALL_DEPTH`].
    /// - [`UniError::PluginRefused`] ([`PluginRefusal::LimitAboveHost`]) when the
    ///   plugin declares more than the host allows, and
    ///   [`PluginRefusal::ManifestMismatch`] when it declares a limit of zero or
    ///   one that `runtime` cannot enforce.
    pub fn resolve(
        runtime: GuestRuntime,
        plugin: impl Into<String>,
        grants: &CapabilitySet,
        declared: &PluginLimits,
        declared_caps: &CapabilitySet,
    ) -> Result<Arc<Self>, UniError> {
        let plugin = plugin.into();
        let host = Quotas::of(grants);
        let guest = Quotas::of_limits(declared).lower(Quotas::of(declared_caps));

        let refused = |reason, message| UniError::PluginRefused {
            plugin: plugin.clone(),
            reason,
            message,
        };
        for (limit, value) in host.each() {
            let Some(value) = value else { continue };
            if value == 0 {
                return Err(invalid(format!("{limit} must be greater than zero")));
            }
            runtime.enforces(limit).map_err(|why| {
                invalid(format!(
                    "a {runtime} plugin cannot be held to {limit}: {why}. Plugin '{plugin}' is \
                     not loaded; set {limit} only on loads of runtimes that enforce it"
                ))
            })?;
        }
        for (limit, value) in guest.each() {
            let Some(value) = value else { continue };
            if value == 0 {
                return Err(refused(
                    PluginRefusal::ManifestMismatch,
                    format!("the manifest declares {limit} = 0; a limit must be greater than zero"),
                ));
            }
            runtime.enforces(limit).map_err(|why| {
                refused(
                    PluginRefusal::ManifestMismatch,
                    format!("the manifest declares {limit}, which {runtime} cannot enforce: {why}"),
                )
            })?;
        }
        if runtime == GuestRuntime::Rhai
            && let Some(depth) = host.depth
            && depth > u64::from(MAX_RHAI_CALL_DEPTH)
        {
            return Err(invalid(format!(
                "{} is at most {MAX_RHAI_CALL_DEPTH} for Rhai, got {depth}: a script runs on the \
                 stack of the statement's thread",
                PluginLimit::CallDepth
            )));
        }

        let defaults = Quotas::of_limits(&runtime.defaults());
        let mut ceiling = Quotas {
            millis: host.millis.or(defaults.millis),
            fuel: host.fuel.or(defaults.fuel),
            memory: host.memory.or(defaults.memory),
            output: host.output.or(defaults.output),
            depth: host.depth.or(defaults.depth),
            calls: host.calls.or(defaults.calls),
            rows: host.rows,
            total_memory: host.total_memory,
        };
        for ((limit, asked), (_, allowed)) in guest.each().into_iter().zip(ceiling.each()) {
            if let (Some(asked), Some(allowed)) = (asked, allowed)
                && asked > allowed
            {
                return Err(refused(
                    PluginRefusal::LimitAboveHost,
                    format!(
                        "the manifest asks for {limit} = {}, and the host allows {}. Raise it \
                         with the limits of the load, or lower it in the manifest",
                        shown(limit, asked),
                        shown(limit, allowed)
                    ),
                ));
            }
        }
        ceiling = ceiling.lower(guest);

        // A total over all instances is a number of instances and a size.
        if let Some(total) = ceiling.total_memory {
            let Some(each) = ceiling.memory else {
                return Err(invalid(format!(
                    "a {runtime} plugin cannot be held to TotalMemoryBytes: its memory is not \
                     counted per instance"
                )));
            };
            if runtime == GuestRuntime::Rhai {
                return Err(invalid(
                    "a Rhai plugin cannot be held to TotalMemoryBytes: max_memory_bytes bounds \
                     each value of a script, not their sum"
                        .to_owned(),
                ));
            }
            let each = each.min(total);
            ceiling.memory = Some(each);
            let instances = total / each.max(1);
            ceiling.calls = Some(ceiling.calls.map_or(instances, |c| c.min(instances)));
        }
        if matches!(runtime, GuestRuntime::Wasm | GuestRuntime::Extism)
            && let Some(bytes) = ceiling.memory
            && bytes < WASM_PAGE_BYTES
        {
            return Err(invalid(format!(
                "{} is at least one WebAssembly page ({WASM_PAGE_BYTES} bytes), got {bytes}",
                PluginLimit::Memory
            )));
        }

        let small = |n: u64| u32::try_from(n).unwrap_or(u32::MAX);
        let calls = ceiling.calls.map(small);
        Ok(Arc::new(Self {
            plugin,
            runtime,
            millis: ceiling.millis.unwrap_or(millis(DEFAULT_CALL_TIMEOUT)),
            fuel: ceiling.fuel,
            memory: ceiling.memory,
            output: ceiling.output.unwrap_or(DEFAULT_OUTPUT_BYTES),
            depth: ceiling.depth.map(small),
            calls,
            rows: ceiling.rows,
            places: calls.map(|n| Arc::new(Places::new(n))),
        }))
    }

    /// The defaults of `runtime`, for a plugin that no host grants limit.
    #[must_use]
    pub fn defaults(runtime: GuestRuntime, plugin: impl Into<String>) -> Arc<Self> {
        let none = CapabilitySet::new();
        Self::resolve(runtime, plugin, &none, &PluginLimits::default(), &none)
            .expect("nothing is asked for, so nothing can be refused")
    }

    /// The plugin these limits hold.
    #[must_use]
    pub fn plugin(&self) -> &str {
        &self.plugin
    }

    /// Wall-clock time of one call.
    #[must_use]
    pub fn call_timeout(&self) -> Duration {
        Duration::from_millis(self.millis)
    }

    /// Operations or fuel of one call; `None` when not metered.
    #[must_use]
    pub fn fuel_per_call(&self) -> Option<u64> {
        self.fuel
    }

    /// Bytes of one instance, or of one Rhai value; `None` for the size caps
    /// of the runtime.
    #[must_use]
    pub fn max_memory_bytes(&self) -> Option<u64> {
        self.memory
    }

    /// [`Self::max_memory_bytes`] in whole WebAssembly pages.
    #[must_use]
    pub fn memory_pages(&self) -> u32 {
        let bytes = self.memory.unwrap_or(DEFAULT_WASM_MEMORY_BYTES);
        u32::try_from(bytes / WASM_PAGE_BYTES).unwrap_or(u32::MAX)
    }

    /// Script functions active at once; `None` when the runtime decides.
    #[must_use]
    pub fn max_call_depth(&self) -> Option<u32> {
        self.depth
    }

    /// The limits in force, for a load to report.
    #[must_use]
    pub fn in_force(&self) -> PluginLimits {
        PluginLimits {
            call_timeout: Some(self.call_timeout()),
            fuel_per_call: self.fuel,
            max_memory_bytes: self.memory,
            max_output_bytes: Some(self.output),
            max_call_depth: self.depth,
            max_concurrent_calls: self.calls,
        }
    }

    /// [`Self::error`] as a call reports it.
    #[must_use]
    pub fn exceeded(&self, limit: PluginLimit) -> FnError {
        limit_error(self.error(limit))
    }

    /// The error of a call that went over `limit`.
    #[must_use]
    pub fn error(&self, limit: PluginLimit) -> UniError {
        let value = match limit {
            PluginLimit::CallTimeout => Some(self.millis),
            PluginLimit::Fuel => self.fuel,
            PluginLimit::Memory => self.memory,
            PluginLimit::OutputBytes => Some(self.output),
            PluginLimit::CallDepth => self.depth.map(u64::from),
            PluginLimit::ConcurrentCalls => self.calls.map(u64::from),
            PluginLimit::ResultRows => self.rows,
            _ => None,
        };
        let value = value.map_or_else(|| "the default".to_owned(), |v| shown(limit, v));
        let message = match limit {
            PluginLimit::CallTimeout => format!("the call ran longer than {value}"),
            PluginLimit::Fuel if self.runtime == GuestRuntime::Rhai => {
                format!("a script function used more than {value} operations")
            }
            // Extism meters the start of an instance even where calls are not.
            PluginLimit::Fuel if self.fuel.is_none() => {
                "an instance of the plugin did not finish starting".to_owned()
            }
            PluginLimit::Fuel => format!("the call used more than {value} units of fuel"),
            PluginLimit::Memory if self.runtime == GuestRuntime::Rhai => {
                format!("a value grew past {value}")
            }
            PluginLimit::Memory => format!("the instance needed more than {value}"),
            PluginLimit::OutputBytes => format!("the call returned more than {value}"),
            PluginLimit::CallDepth => {
                format!("script functions called each other more than {value} deep")
            }
            PluginLimit::ConcurrentCalls => {
                format!("{value} calls of the plugin are already running")
            }
            _ => format!("the call went over {value}"),
        };
        self.over(limit, &message)
    }

    fn over(&self, limit: PluginLimit, message: &str) -> UniError {
        UniError::PluginLimitExceeded {
            plugin: self.plugin.clone(),
            limit,
            message: format!("{message}. The host sets it with plugin_limits or on the load"),
        }
    }

    /// Starts the clock of one call without counting it: for the guest code a
    /// runtime runs before the call itself, as it instantiates a module.
    #[must_use]
    pub fn start_clock(&self) -> StopCheck {
        StopCheck::starting_now(self.call_timeout())
    }

    /// Opens a call on the current thread.
    ///
    /// When `max_concurrent_calls` calls are open, waits for one of them to
    /// end, in the order of arrival, and blocks the thread meanwhile; a worker
    /// of a multi-threaded runtime hands its other tasks on first. The clock of
    /// the call starts after the wait. The call is over, and its place free,
    /// when the value is dropped.
    ///
    /// Do not hold a lock that a running call may need, the interpreter's among
    /// them.
    ///
    /// # Errors
    ///
    /// - [`PluginLimit::ConcurrentCalls`] when no call ended within
    ///   `call_timeout`. At once, without a wait, when the call is made inside
    ///   another call of the plugin, which itself holds a place, and when a
    ///   running call needs the single thread of this runtime.
    /// - The statement's [`UniError::Timeout`] or [`UniError::Cancelled`] when
    ///   it ends first.
    pub fn begin(self: &Arc<Self>) -> Result<GuestCall, FnError> {
        let place = match &self.places {
            Some(places) => Some(
                places
                    .take(|| self.start_clock())
                    .map_err(|why| self.no_place(why))?,
            ),
            None => None,
        };
        Ok(GuestCall {
            stop: self.start_clock(),
            limits: Arc::clone(self),
            output: AtomicU64::new(0),
            _place: place,
        })
    }

    fn no_place(&self, why: NoPlace) -> FnError {
        let calls = self.calls.unwrap_or(u32::MAX);
        let message = match why {
            NoPlace::Statement(e) => return limit_error(e),
            NoPlace::TimedOut => format!(
                "none of the {calls} calls of the plugin that may run at once ended within {} ms",
                self.millis
            ),
            NoPlace::Inside => format!(
                "the call is made inside another call of the plugin, and {calls} are already \
                 running; it does not wait for them, because one of them waits for it"
            ),
            NoPlace::RuntimeNeeded => format!(
                "{calls} calls of the plugin are already running, and one of them needs the \
                 single thread of the runtime that would wait for it"
            ),
        };
        limit_error(self.over(PluginLimit::ConcurrentCalls, &message))
    }
}

/// `error`, a limit or the statement's own, as the [`FnError`] of the call it
/// stopped.
#[must_use]
pub fn limit_error(error: UniError) -> FnError {
    let mut out = FnError::new(FnError::CODE_RESOURCE_LIMIT, error.to_string());
    out.retryable = matches!(
        &error,
        UniError::PluginLimitExceeded {
            limit: PluginLimit::ConcurrentCalls,
            ..
        }
    );
    out.with_cause(error)
}

/// When a call must stop: past its own deadline, or with its statement.
///
/// Cheap to clone and to ask, and safe to ask from another thread.
#[derive(Clone, Debug)]
pub struct StopCheck {
    /// `None` when the timeout reaches past what the clock can hold.
    deadline: Option<Instant>,
    statement: Option<Arc<StatementLimits>>,
}

impl StopCheck {
    fn starting_now(timeout: Duration) -> Self {
        Self {
            deadline: Instant::now().checked_add(timeout),
            statement: statement_limits::current(),
        }
    }

    /// Whether the guest must be stopped now.
    #[must_use]
    pub fn must_stop(&self) -> bool {
        self.timed_out()
            || self
                .statement
                .as_ref()
                .is_some_and(|s| s.interrupted().is_some())
    }

    fn check_statement(&self) -> Result<(), UniError> {
        self.statement.as_ref().map_or(Ok(()), |s| s.check())
    }

    fn timed_out(&self) -> bool {
        self.deadline.is_some_and(|d| Instant::now() >= d)
    }
}

/// One call into guest code: its clock, its output and its place among the
/// plugin's concurrent calls.
///
/// Stays on the thread that opened it, whose further calls are inside this one.
#[derive(Debug)]
pub struct GuestCall {
    limits: Arc<GuestLimits>,
    stop: StopCheck,
    output: AtomicU64,
    _place: Option<Place>,
}

impl GuestCall {
    /// Starts the clock again, for a loader that opened the call before it
    /// compiled or instantiated the guest.
    pub fn restart_clock(&mut self) {
        self.stop = self.limits.start_clock();
    }

    /// The limits the call runs under.
    #[must_use]
    pub fn limits(&self) -> &Arc<GuestLimits> {
        &self.limits
    }

    /// The instant after which the call is over its time, if the clock can
    /// hold it.
    #[must_use]
    pub fn deadline(&self) -> Option<Instant> {
        self.stop.deadline
    }

    /// When whatever watches the guest must stop it.
    #[must_use]
    pub fn stop_check(&self) -> StopCheck {
        self.stop.clone()
    }

    /// Whether the call is past its own deadline, whatever the statement's.
    #[must_use]
    pub fn timed_out(&self) -> bool {
        self.stop.timed_out()
    }

    /// Fails if the statement must stop or the call is over its time.
    ///
    /// Asked after the guest returns, with a result or an error: a guest that
    /// was stopped reports whatever its runtime makes of that, and one that
    /// swallowed the interruption returns a partial result.
    ///
    /// # Errors
    ///
    /// The statement's [`UniError::Timeout`] or [`UniError::Cancelled`] before
    /// the call's own [`PluginLimit::CallTimeout`], as the cause of the
    /// [`FnError`].
    pub fn check(&self) -> Result<(), FnError> {
        self.check_statement()?;
        if self.stop.timed_out() {
            return Err(self.limits.exceeded(PluginLimit::CallTimeout));
        }
        Ok(())
    }

    /// Fails if the statement timed out or was cancelled.
    ///
    /// # Errors
    ///
    /// As [`Self::check`], without the call's own time.
    pub fn check_statement(&self) -> Result<(), FnError> {
        self.stop.check_statement().map_err(limit_error)
    }

    /// Counts `bytes` more of output.
    ///
    /// # Errors
    ///
    /// When the call has returned more than `max_output_bytes` in all.
    pub fn add_output(&self, bytes: usize) -> Result<(), FnError> {
        let bytes = bytes as u64;
        let total = self
            .output
            .fetch_add(bytes, Ordering::Relaxed)
            .saturating_add(bytes);
        if total > self.limits.output {
            return Err(self.limits.exceeded(PluginLimit::OutputBytes));
        }
        Ok(())
    }

    /// Fails if a procedure returned more `rows` than a `MaxResultRows` grant
    /// allows.
    ///
    /// # Errors
    ///
    /// [`PluginLimit::ResultRows`], as the cause of the [`FnError`].
    pub fn check_rows(&self, rows: usize) -> Result<(), FnError> {
        match self.limits.rows {
            Some(limit) if rows as u64 > limit => {
                Err(self.limits.exceeded(PluginLimit::ResultRows))
            }
            _ => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use uni_common::LimitOverride;
    use uni_common::statement_limits::Interrupt;

    fn grants(caps: impl IntoIterator<Item = Capability>) -> CapabilitySet {
        CapabilitySet::from_iter_of(caps)
    }

    fn resolve(
        runtime: GuestRuntime,
        host: impl IntoIterator<Item = Capability>,
        declared: PluginLimits,
    ) -> Result<Arc<GuestLimits>, UniError> {
        GuestLimits::resolve(
            runtime,
            "ai.test",
            &grants(host),
            &declared,
            &CapabilitySet::new(),
        )
    }

    fn limit_of(err: &FnError) -> PluginLimit {
        match UniError::recover(err) {
            Some(UniError::PluginLimitExceeded { plugin, limit, .. }) => {
                assert_eq!(plugin, "ai.test");
                limit
            }
            other => panic!("expected PluginLimitExceeded, got {other:?}"),
        }
    }

    #[test]
    fn defaults_apply_when_nothing_is_set() {
        for runtime in [
            GuestRuntime::Rhai,
            GuestRuntime::Wasm,
            GuestRuntime::Extism,
            GuestRuntime::Python,
        ] {
            let limits = GuestLimits::defaults(runtime, "ai.test");
            assert_eq!(limits.in_force(), runtime.defaults(), "{runtime}");
            assert_eq!(limits.call_timeout(), Duration::from_secs(30));
        }
    }

    #[test]
    fn a_grant_replaces_a_default_in_both_directions() {
        for fuel in [1_000, DEFAULT_RHAI_OPERATIONS * 5] {
            let limits = resolve(
                GuestRuntime::Rhai,
                [Capability::FuelPerCall(fuel)],
                PluginLimits::default(),
            )
            .unwrap();
            assert_eq!(limits.fuel_per_call(), Some(fuel));
        }
    }

    #[test]
    fn a_manifest_lowers_a_limit_and_is_refused_above_the_host() {
        let ask = |ms| PluginLimits {
            call_timeout: Some(Duration::from_millis(ms)),
            ..PluginLimits::default()
        };
        let host = || [Capability::WallClockMillisPerCall(200)];
        let lower = resolve(GuestRuntime::Wasm, host(), ask(100)).unwrap();
        assert_eq!(lower.call_timeout(), Duration::from_millis(100));

        // Above the grant, and above the default without a grant.
        for (host, ask) in [(host().to_vec(), ask(500)), (Vec::new(), ask(30_001))] {
            match resolve(GuestRuntime::Wasm, host, ask) {
                Err(UniError::PluginRefused {
                    plugin,
                    reason: PluginRefusal::LimitAboveHost,
                    message,
                }) => {
                    assert_eq!(plugin, "ai.test");
                    assert!(message.contains("call_timeout"), "{message}");
                }
                other => panic!("expected LimitAboveHost, got {other:?}"),
            }
        }
    }

    /// A quota written as a capability of the manifest declares as its own
    /// fields do.
    #[test]
    fn a_declared_quota_capability_counts() {
        let declared = grants([Capability::FuelPerCall(7)]);
        let limits = GuestLimits::resolve(
            GuestRuntime::Extism,
            "ai.test",
            &CapabilitySet::new(),
            &PluginLimits::default(),
            &declared,
        )
        .unwrap();
        assert_eq!(limits.fuel_per_call(), Some(7));
    }

    #[test]
    fn a_limit_the_runtime_cannot_enforce_is_refused() {
        for (runtime, quota) in [
            (GuestRuntime::Python, Capability::FuelPerCall(1)),
            (GuestRuntime::Python, Capability::MemoryBytes(1 << 20)),
            (GuestRuntime::Python, Capability::MaxCallDepth(8)),
            (GuestRuntime::Python, Capability::TotalMemoryBytes(1 << 20)),
            (GuestRuntime::Rhai, Capability::TotalMemoryBytes(1 << 20)),
            (GuestRuntime::Wasm, Capability::MaxCallDepth(8)),
            (GuestRuntime::Extism, Capability::MaxCallDepth(8)),
            (GuestRuntime::Rhai, Capability::MaxCallDepth(65)),
            (GuestRuntime::Wasm, Capability::MemoryBytes(1)),
        ] {
            let refused = resolve(runtime, [quota.clone()], PluginLimits::default());
            assert!(
                matches!(&refused, Err(UniError::InvalidArgument { arg, .. }) if arg == "plugin_limits"),
                "{runtime} {quota:?}: {refused:?}"
            );
        }
    }

    #[test]
    fn zero_is_refused_on_both_sides() {
        let host = resolve(
            GuestRuntime::Rhai,
            [Capability::FuelPerCall(0)],
            PluginLimits::default(),
        );
        assert!(matches!(host, Err(UniError::InvalidArgument { .. })));
        let guest = PluginLimits {
            max_output_bytes: Some(0),
            ..PluginLimits::default()
        };
        assert!(matches!(
            resolve(GuestRuntime::Rhai, [], guest),
            Err(UniError::PluginRefused {
                reason: PluginRefusal::ManifestMismatch,
                ..
            })
        ));
    }

    #[test]
    fn a_total_over_all_instances_bounds_their_number() {
        let of = |total| {
            resolve(
                GuestRuntime::Wasm,
                [
                    Capability::MemoryBytes(1 << 20),
                    Capability::TotalMemoryBytes(total),
                ],
                PluginLimits::default(),
            )
            .unwrap()
            .in_force()
        };
        assert_eq!(of(3 << 20).max_concurrent_calls, Some(3));
        assert_eq!(
            of(100 << 20).max_concurrent_calls,
            Some(default_wasm_concurrent_calls().min(100))
        );
        let small = of(1 << 19);
        assert_eq!(small.max_memory_bytes, Some(1 << 19));
        assert_eq!(small.max_concurrent_calls, Some(1));
    }

    #[test]
    fn a_load_may_lower_the_policy_and_not_raise_it() {
        let config = fuel_for_all(1_000, PluginRuntimeLimits::default());
        let within = |caps: Capability| within_policy(GuestRuntime::Rhai, &grants([caps]), &config);
        let lowered = within(Capability::FuelPerCall(10)).unwrap();
        assert_eq!(Quotas::of(&lowered).fuel, Some(10));
        let filled = within(Capability::ScalarFn).unwrap();
        assert!(filled.contains(&Capability::FuelPerCall(1_000)));
        assert!(filled.contains(&Capability::ScalarFn));
        let raised = within(Capability::FuelPerCall(1_001));
        assert!(matches!(raised, Err(UniError::InvalidArgument { .. })));
    }

    fn fuel_for_all(fuel: u64, plugin_runtime_limits: PluginRuntimeLimits) -> UniConfig {
        UniConfig {
            plugin_limits: PluginLimits {
                fuel_per_call: Some(fuel),
                ..PluginLimits::default()
            },
            plugin_runtime_limits,
            ..UniConfig::default()
        }
    }

    #[test]
    fn a_database_limit_a_runtime_cannot_enforce_is_refused_until_lifted() {
        let none = grants([Capability::ScalarFn]);
        let strict = fuel_for_all(1_000, PluginRuntimeLimits::default());
        let Err(UniError::InvalidArgument { arg, message }) =
            within_policy(GuestRuntime::Python, &none, &strict)
        else {
            panic!("a Python plugin loads without the limit the database sets");
        };
        assert_eq!(arg, "plugin_limits");
        assert!(message.contains("plugin_runtime_limits.python.fuel_per_call"));
        assert!(message.contains(r#"{"python": {"fuel_per_call": None}}"#));

        let lifted = fuel_for_all(
            1_000,
            PluginRuntimeLimits {
                python: RuntimeLimits {
                    fuel_per_call: LimitOverride::Lift,
                    ..RuntimeLimits::default()
                },
                ..PluginRuntimeLimits::default()
            },
        );
        let python = within_policy(GuestRuntime::Python, &none, &lifted).unwrap();
        assert_eq!(python, none);
        let rhai = within_policy(GuestRuntime::Rhai, &none, &lifted).unwrap();
        assert!(rhai.contains(&Capability::FuelPerCall(1_000)));
    }

    #[test]
    fn a_limit_of_one_runtime_replaces_the_one_of_the_database() {
        let for_wasm = |fuel_per_call| PluginRuntimeLimits {
            wasm: RuntimeLimits {
                fuel_per_call,
                ..RuntimeLimits::default()
            },
            ..PluginRuntimeLimits::default()
        };
        let higher = fuel_for_all(1_000, for_wasm(LimitOverride::Set(5_000)));
        let asked = grants([Capability::FuelPerCall(5_000)]);
        assert!(within_policy(GuestRuntime::Wasm, &asked, &higher).is_ok());
        assert!(within_policy(GuestRuntime::Extism, &asked, &higher).is_err());
        let above = grants([Capability::FuelPerCall(5_001)]);
        assert!(within_policy(GuestRuntime::Wasm, &above, &higher).is_err());
        let lifted = fuel_for_all(1_000, for_wasm(LimitOverride::Lift));
        assert!(within_policy(GuestRuntime::Wasm, &above, &lifted).is_ok());
    }

    /// Limits of a plugin that may have `calls` running and wait `ms` for one.
    fn at_most(calls: u32, ms: u64) -> Arc<GuestLimits> {
        resolve(
            GuestRuntime::Python,
            [
                Capability::ConcurrentInstances(calls),
                Capability::WallClockMillisPerCall(ms),
            ],
            PluginLimits::default(),
        )
        .unwrap()
    }

    /// Long enough that no test waits for it to pass.
    const FAR: u64 = 600_000;

    /// Makes `calls` calls of 1 ms and returns the most that ran at once.
    fn most_at_once(limits: &Arc<GuestLimits>, running: &AtomicU64, calls: usize) -> u64 {
        (0..calls)
            .map(|_| {
                let _call = limits.begin().unwrap();
                let now = running.fetch_add(1, Ordering::SeqCst) + 1;
                std::thread::sleep(Duration::from_millis(1));
                running.fetch_sub(1, Ordering::SeqCst);
                now
            })
            .max()
            .unwrap_or_default()
    }

    #[test]
    fn calls_over_the_limit_wait_for_a_place() {
        let (limits, running) = (at_most(2, FAR), AtomicU64::new(0));
        let most = std::thread::scope(|threads| {
            let all: Vec<_> = (0..64)
                .map(|_| threads.spawn(|| most_at_once(&limits, &running, 3)))
                .collect();
            all.into_iter().map(|t| t.join().unwrap()).max()
        });
        assert_eq!(most, Some(2));
    }

    /// More calls wait than the runtime has workers, and the calls they wait
    /// for need a worker to end.
    #[test]
    fn a_wait_leaves_the_workers_of_a_runtime_free() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let limits = at_most(2, FAR);
            let calls: Vec<_> = (0..64)
                .map(|_| {
                    let limits = Arc::clone(&limits);
                    tokio::spawn(async move {
                        let _call = limits.begin().unwrap();
                        tokio::task::block_in_place(|| {
                            let work = tokio::spawn(tokio::time::sleep(Duration::from_millis(1)));
                            tokio::runtime::Handle::current().block_on(work).unwrap();
                        });
                    })
                })
                .collect();
            for call in calls {
                call.await.unwrap();
            }
        });
    }

    /// A `LocalSet` refuses to hand its thread's work on; the wait still works.
    #[test]
    fn a_wait_inside_a_local_set_blocks_its_thread() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .build()
            .unwrap();
        let limits = at_most(1, FAR);
        std::thread::scope(|threads| {
            let (held, holds) = std::sync::mpsc::channel();
            let holder = Arc::clone(&limits);
            threads.spawn(move || {
                let _call = holder.begin().unwrap();
                held.send(()).unwrap();
                std::thread::sleep(Duration::from_millis(50));
            });
            holds.recv().unwrap();
            let local = tokio::task::LocalSet::new();
            local.block_on(&runtime, async {
                assert!(limits.begin().is_ok());
            });
        });
    }

    #[test]
    fn a_call_inside_another_fails_at_the_limit_without_a_wait() {
        let (limits, other) = (at_most(2, FAR), at_most(1, FAR));
        let outer = limits.begin().unwrap();
        let inner = limits.begin().expect("below the limit");
        let refused = limits.begin().unwrap_err();
        assert_eq!(limit_of(&refused), PluginLimit::ConcurrentCalls);
        assert!(refused.retryable);
        assert!(refused.message.contains("inside another call"), "{refused}");
        assert!(other.begin().is_ok(), "another plugin has its own places");
        drop(outer);
        assert!(limits.begin().is_ok(), "one place is free again");
        drop(inner);
    }

    /// The statement a host function runs is evaluated on other threads.
    #[test]
    fn a_call_of_a_nested_statement_is_inside_on_every_thread() {
        let limits = at_most(1, FAR);
        let outer = limits.begin().unwrap();
        let nested = Arc::new(StatementLimits::new(0, Duration::from_secs(30)));
        let begin = || nested.enter(|| limits.begin().map(drop));
        let refused = std::thread::scope(|threads| threads.spawn(begin).join().unwrap());
        assert_eq!(
            limit_of(&refused.unwrap_err()),
            PluginLimit::ConcurrentCalls
        );
        drop(outer);
        begin().unwrap();
    }

    #[test]
    fn a_wait_ends_with_its_statement_and_after_the_time_of_a_call() {
        let wait = |limits: &Arc<GuestLimits>, statement: Option<Arc<StatementLimits>>| {
            let _running = limits.begin().unwrap();
            let begin = || match &statement {
                Some(statement) => statement.enter(|| limits.begin().map(drop)),
                None => limits.begin().map(drop),
            };
            std::thread::scope(|threads| threads.spawn(begin).join().unwrap()).unwrap_err()
        };
        let started = Instant::now();
        // Made here, outside of the running call.
        let cancelled = Arc::new(
            StatementLimits::new(0, Duration::from_secs(600)).with_interrupt(move || {
                (started.elapsed() > Duration::from_millis(50)).then_some(Interrupt::Cancelled)
            }),
        );
        let slow = at_most(1, FAR);
        let e = wait(&slow, Some(cancelled));
        assert!(matches!(UniError::recover(&e), Some(UniError::Cancelled)));
        assert!(started.elapsed() < Duration::from_secs(20));
        // It has left the queue: the next call does not wait behind it.
        assert!(slow.begin().is_ok());

        let e = wait(&at_most(1, 20), None);
        assert_eq!(limit_of(&e), PluginLimit::ConcurrentCalls);
        assert!(e.message.contains("within 20 ms"), "{e}");
    }

    /// The thread that would wait is the one the running call needs.
    #[test]
    fn a_wait_does_not_block_a_runtime_a_running_call_needs() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let limits = at_most(1, FAR);
        std::thread::scope(|threads| {
            let (started, statement_runs) = std::sync::mpsc::channel();
            let (end, ends) = std::sync::mpsc::channel::<()>();
            let (holder, handle) = (Arc::clone(&limits), runtime.handle().clone());
            threads.spawn(move || {
                let _call = holder.begin().unwrap();
                let _on = handle.enter();
                let _statement = StatementLimits::new(0, Duration::ZERO);
                started.send(()).unwrap();
                ends.recv().unwrap();
            });
            statement_runs.recv().unwrap();
            let refused = runtime.block_on(async { limits.begin().map(drop) });
            end.send(()).unwrap();
            assert_eq!(
                limit_of(&refused.unwrap_err()),
                PluginLimit::ConcurrentCalls
            );
        });
        // The same call waits where nothing needs the thread.
        runtime
            .block_on(async { limits.begin().map(drop) })
            .unwrap();
    }

    #[test]
    fn a_webassembly_plugin_has_a_place_for_every_core() {
        let places = default_wasm_concurrent_calls();
        assert!(places >= MIN_DEFAULT_WASM_CONCURRENT_CALLS);
        let cores = std::thread::available_parallelism().map_or(1, usize::from);
        assert!(places as usize >= cores);
    }

    #[test]
    fn output_adds_up_over_a_call() {
        let limits = resolve(
            GuestRuntime::Rhai,
            [Capability::MaxOutputBytes(10), Capability::MaxResultRows(2)],
            PluginLimits::default(),
        )
        .unwrap();
        let call = limits.begin().unwrap();
        call.add_output(10).unwrap();
        let over = call.add_output(1).unwrap_err();
        assert_eq!(limit_of(&over), PluginLimit::OutputBytes);
        assert!(limits.begin().unwrap().add_output(10).is_ok());
        assert!(call.check_rows(2).is_ok());
        let rows = call.check_rows(3).unwrap_err();
        assert_eq!(limit_of(&rows), PluginLimit::ResultRows);
    }

    #[test]
    fn a_call_stops_at_its_deadline_and_with_its_statement() {
        let quick = resolve(
            GuestRuntime::Rhai,
            [Capability::WallClockMillisPerCall(1)],
            PluginLimits::default(),
        )
        .unwrap();
        let mut call = quick.begin().unwrap();
        std::thread::sleep(Duration::from_millis(5));
        assert!(call.stop_check().must_stop());
        assert_eq!(
            limit_of(&call.check().unwrap_err()),
            PluginLimit::CallTimeout
        );
        call.restart_clock();
        assert!(
            call.deadline()
                .is_some_and(|d| d + quick.call_timeout() > Instant::now())
        );

        let slow = GuestLimits::defaults(GuestRuntime::Rhai, "ai.test");
        let statement = Arc::new(
            StatementLimits::new(0, Duration::from_millis(9))
                .with_interrupt(|| Some(Interrupt::Cancelled)),
        );
        let call = statement.enter(|| slow.begin().unwrap());
        assert!(call.stop_check().must_stop());
        assert!(!call.timed_out());
        let err = call.check().unwrap_err();
        assert!(matches!(UniError::recover(&err), Some(UniError::Cancelled)));
    }

    #[test]
    fn a_bare_quota_names_a_default_only_where_there_is_one() {
        assert!(GuestRuntime::Rhai.has_default_quota("FuelPerCall"));
        assert!(!GuestRuntime::Rhai.has_default_quota("MemoryBytes"));
        assert!(!GuestRuntime::Wasm.has_default_quota("FuelPerCall"));
        assert!(!GuestRuntime::Python.has_default_quota("FuelPerCall"));
        assert!(!GuestRuntime::Rhai.has_default_quota("GraphComputeWork"));
    }
}
