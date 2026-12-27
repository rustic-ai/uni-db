//! Per-`Store` host state.
//!
//! Every wasmtime `Store<T>` carries a `T` that the host's `Linker`
//! references when wiring up imports. Our `T` is `HostState` — it
//! holds:
//!
//! - **WASI context** — most Rust→wasm32-wasip2 plugins import
//!   `wasi:cli`, `wasi:io`, `wasi:clocks`, etc., even when their
//!   user-facing logic doesn't need filesystem / network access
//!   (the standard library pulls these in transitively). Without
//!   `wasmtime-wasi` linked, instantiation fails with
//!   `component imports instance "wasi:io/poll@0.2.6", but a
//!   matching implementation was not found in the linker`.
//! - **Effective capability set** — so capability-gated host fns
//!   can dispatch on the granted set.

use std::sync::Arc;

use uni_plugin::limits::StopCheck;
use uni_plugin::{CapabilitySet, HttpEgress};
use wasmtime_wasi::{ResourceTable, WasiCtx, WasiCtxBuilder, WasiCtxView, WasiView};

/// State threaded through every wasmtime `Store<HostState>`.
pub struct HostState {
    /// Effective capability set (rich, with attenuation patterns) granted to
    /// the plugin instance — capability-gated host fns dispatch + enforce
    /// call-time attenuation against it.
    pub effective: CapabilitySet,
    /// HTTP egress backing the `host-net` interface, when granted + configured.
    pub http: Option<Arc<dyn HttpEgress>>,
    /// GraphCompute session registry backing the `host-graph` interface.
    pub graph: Option<uni_plugin_builtin::algorithms::graph_compute::SharedRegistry>,
    /// WASI context — minimal, no preopens, no inherited stdio.
    /// Plugins requesting filesystem / network access go through
    /// capability-gated host fns, not raw WASI preopens.
    pub wasi: WasiCtx,
    /// WASI resource table.
    pub table: ResourceTable,
    /// Counts the instance's memory. Lives here because `Store::limiter`
    /// borrows the limiter out of the store data. Unlimited until the loader
    /// installs the cap via `apply_resource_limits`.
    pub memory: MemoryMeter,
    /// When the guest must be interrupted, asked at every tick of the engine's
    /// epoch. The loader sets it before any guest code runs.
    pub stop: Option<StopCheck>,
}

/// Memory of one instance: every linear memory and table of every module in
/// the component, together.
#[derive(Debug)]
pub struct MemoryMeter {
    limit: usize,
    used: usize,
    refused: bool,
}

/// Bytes counted for one table element, a pointer-sized reference with its tag.
const TABLE_ELEMENT_BYTES: usize = 16;

impl MemoryMeter {
    /// A meter that refuses to grow past `limit` bytes.
    #[must_use]
    pub fn new(limit: usize) -> Self {
        Self {
            limit,
            used: 0,
            refused: false,
        }
    }

    /// Whether the guest was refused memory at least once.
    ///
    /// A guest learns that its allocation failed and usually traps on it, which
    /// by itself looks like a fault of the guest.
    #[must_use]
    pub fn refused(&self) -> bool {
        self.refused
    }

    fn grow(&mut self, bytes: usize) -> bool {
        let wanted = self.used.saturating_add(bytes);
        let fits = wanted <= self.limit;
        if fits {
            self.used = wanted;
        } else {
            self.refused = true;
        }
        fits
    }
}

impl wasmtime::ResourceLimiter for MemoryMeter {
    fn memory_growing(
        &mut self,
        current: usize,
        desired: usize,
        maximum: Option<usize>,
    ) -> wasmtime::Result<bool> {
        // Past the maximum the module itself declares, the growth fails anyway.
        if maximum.is_some_and(|m| desired > m) {
            return Ok(false);
        }
        Ok(self.grow(desired.saturating_sub(current)))
    }

    fn table_growing(
        &mut self,
        current: usize,
        desired: usize,
        maximum: Option<usize>,
    ) -> wasmtime::Result<bool> {
        if maximum.is_some_and(|m| desired > m) {
            return Ok(false);
        }
        let elements = desired.saturating_sub(current);
        Ok(self.grow(elements.saturating_mul(TABLE_ELEMENT_BYTES)))
    }
}

impl HostState {
    /// Construct a fresh `HostState` with the given effective caps + egress.
    ///
    /// The WASI context starts minimal — no preopens, no inherited
    /// stdio, no environment.
    #[must_use]
    pub fn new(effective: CapabilitySet, http: Option<Arc<dyn HttpEgress>>) -> Self {
        let wasi = WasiCtxBuilder::new().build();
        Self {
            effective,
            http,
            graph: None,
            wasi,
            table: ResourceTable::new(),
            memory: MemoryMeter::new(usize::MAX),
            stop: None,
        }
    }

    /// Attaches a GraphCompute session registry backing `host-graph`.
    #[must_use]
    pub fn with_graph(
        mut self,
        graph: Option<uni_plugin_builtin::algorithms::graph_compute::SharedRegistry>,
    ) -> Self {
        self.graph = graph;
        self
    }
}

impl std::fmt::Debug for HostState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HostState")
            .field("effective", &self.effective)
            .field("http", &self.http.is_some())
            .finish_non_exhaustive()
    }
}

impl WasiView for HostState {
    fn ctx(&mut self) -> WasiCtxView<'_> {
        WasiCtxView {
            ctx: &mut self.wasi,
            table: &mut self.table,
        }
    }
}
