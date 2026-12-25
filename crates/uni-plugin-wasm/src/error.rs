//! Error types for the WASM loader.

use thiserror::Error;

/// Errors specific to the WASM loader.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum WasmError {
    /// The supplied WASM bytes failed to parse or validate.
    #[error("wasm parse / validation failure: {0}")]
    InvalidWasm(String),

    /// Component instantiation failed.
    #[error("wasm instantiation failed: {0}")]
    Instantiate(String),

    /// A plugin export call trapped, or could not run.
    #[error("wasm invoke failed: {0}")]
    Invoke(String),

    /// A plugin export returned its WIT `fn-error`.
    ///
    /// The guest's `code`, `message` and `retryable` are kept as returned, so
    /// an adapter can hand a plugin-range code (`0x100` and above) to the
    /// caller unchanged.
    #[error("wasm `{export}` returned fn-error code={code:#x} retryable={retryable}: {message}")]
    Guest {
        /// The export that failed (`invoke-scalar`, `agg-new`, ...).
        export: String,
        /// The guest's error code.
        code: u32,
        /// The guest's message.
        message: String,
        /// The guest's retry hint.
        retryable: bool,
    },

    /// Arrow IPC marshalling across the linear-memory boundary failed.
    #[error("arrow IPC at wasm boundary: {0}")]
    Ipc(#[from] uni_plugin_wasm_rt::IpcError),

    /// Wall-clock or fuel deadline exceeded.
    #[error("wasm plugin exceeded resource limit: {0}")]
    ResourceLimit(String),

    /// A limit of the load is refused, or the guest went over one; the API
    /// reports the wrapped error itself.
    #[error(transparent)]
    Limits(#[from] uni_common::UniError),

    /// The host registrar refused one of the plugin's registrations: a
    /// surface the registrar grants do not cover
    /// (`PluginError::CapabilityRequired`), or a qname already taken.
    /// Carried as the registrar's own error so the host reports it with
    /// the same kind a native or Rhai load does.
    #[error("plugin registration refused: {0}")]
    Registration(#[from] uni_plugin::PluginError),

    /// The component's `register` declares an entry of a world whose exports
    /// the component does not carry. A component exports only the worlds it
    /// registers entries for; one it declares must be complete.
    #[error(
        "component registers {surface} `{qname}` but does not export {missing:?}, which the \
         {world} world requires; export them, or remove the {surface} from `register`"
    )]
    MissingExport {
        /// The kind of entry (`scalar`, `aggregate`, `procedure`, `algorithm`).
        surface: &'static str,
        /// The entry's qname.
        qname: String,
        /// The WIT world the entry needs.
        world: &'static str,
        /// The world's exports the component lacks.
        missing: Vec<String>,
    },

    /// Internal / unexpected error.
    #[error("uni-plugin-wasm internal error: {0}")]
    Internal(String),

    /// The plugin's declared ABI range does not intersect any
    /// host-supported major (per the multi-version `Linker` cache in
    /// [`crate::multi_version`]).
    #[error("plugin abi {requested} unsupported; host majors: {supported:?}")]
    AbiUnsupported {
        /// The plugin's manifest `abi` range string.
        requested: String,
        /// Host-supported major versions.
        supported: Vec<u64>,
    },
}

impl uni_plugin_wasm_rt::pool::PoolResourceLimit for WasmError {
    fn resource_limit(msg: String) -> Self {
        Self::ResourceLimit(msg)
    }
}
