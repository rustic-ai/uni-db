//! Error types for the plugin framework.
//!
//! Errors are split between [`PluginError`] (framework-level failures —
//! invalid manifest, capability denied, duplicate registration, ABI
//! mismatch) and [`FnError`] (per-invocation failures returned by a plugin's
//! work function and wrapped into a `UniError::Plugin` by the host adapter).

use std::fmt;

use thiserror::Error;

use crate::capability::Capability;
use crate::qname::QName;
use uni_common::core::names::NameKind;

/// Errors surfaced by the plugin framework itself.
///
/// `PluginError` covers framework operations: manifest parsing, capability
/// checks, registration validation, dependency resolution, WASM loading,
/// signing. Per-invocation errors from plugin code are represented by
/// [`FnError`] instead.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum PluginError {
    /// The supplied manifest could not be parsed.
    #[error("plugin manifest parse failure: {0}")]
    ManifestParse(String),

    /// The manifest's `abi` range does not intersect any host-supported major.
    #[error(
        "plugin {plugin} requires uni-plugin ABI {required}; \
         host supports majors {supported:?}"
    )]
    AbiUnsupported {
        /// Plugin id reporting the mismatch.
        plugin: String,
        /// Required ABI range from the manifest.
        required: String,
        /// Host-supported major versions.
        supported: Vec<u64>,
    },

    /// A registration was attempted without the required capability.
    #[error("plugin attempted registration requiring capability {0:?}; not granted")]
    CapabilityRequired(Capability),

    /// A capability the plugin requested was denied by the host loader.
    #[error("plugin requested capability {0:?}; denied by host")]
    CapabilityDenied(Capability),

    /// An algorithm declared a capability slice/version the host lacks.
    ///
    /// Raised at load time when a provider's [`AlgorithmSignature::check_slices`]
    /// finds a requirement the host cannot satisfy, so a version mismatch fails
    /// registration with a clear message instead of trapping later on an unknown
    /// kernel op (proposal §4.3 / decision D6).
    ///
    /// [`AlgorithmSignature::check_slices`]: crate::traits::algorithm::AlgorithmSignature::check_slices
    #[error("plugin declared an unavailable capability slice: {0}")]
    SliceUnavailable(String),

    /// Two registrations attempted to claim the same qualified name.
    #[error("duplicate registration for qualified name {0}")]
    DuplicateRegistration(QName),

    /// A catalog resolves a label or edge type the graph itself declares.
    ///
    /// Reads of the name go to the graph, so the catalog's table would never
    /// be read.
    #[error(
        "catalog {catalog} claims the {kind} `{name}`, which the graph declares; \
         rename it in the catalog"
    )]
    NameDeclared {
        /// Name of the refused catalog.
        catalog: String,
        /// What the name stands for.
        kind: NameKind,
        /// The declared label or edge type.
        name: String,
    },

    /// A `depends_on` entry referenced a missing or version-incompatible plugin.
    #[error("plugin {dependent} depends on {dep_id} (req {req}); not satisfied")]
    DependencyMissing {
        /// Plugin id whose manifest declared the dependency.
        dependent: String,
        /// Missing dependency id.
        dep_id: String,
        /// Version requirement from the manifest.
        req: String,
    },

    /// A cycle was detected in the dependency graph.
    ///
    /// `Uni::add_plugin` requires every non-optional dependency to be
    /// installed already, so a cycle cannot form through it; the variant is
    /// kept for batch-install loaders.
    #[error("dependency cycle in plugin graph: {0:?}")]
    DependencyCycle(Vec<String>),

    /// A registration targeted a surface the host accepts no registrations
    /// for, because nothing in the engine would ever consult it.
    ///
    /// Raised by the registrar at registration time, so the whole plugin is
    /// refused rather than loaded with a registration that has no effect.
    #[error("plugin {plugin}: {surface} registrations are not supported: {reason}")]
    SurfaceUnsupported {
        /// Plugin id whose `register()` made the registration.
        plugin: String,
        /// The refused surface (e.g. `"index kind"`).
        surface: &'static str,
        /// Why it is refused and what to register instead.
        reason: String,
    },

    /// A procedure signature contradicts itself, so the engine could not
    /// honour it as declared (a `Read`-mode procedure declaring
    /// `SideEffects::Writes`: the mode, not the declaration, decides whether
    /// it gets a writer).
    #[error("procedure {procedure}: invalid signature: {reason}")]
    ProcedureSignatureInvalid {
        /// The procedure's qualified name.
        procedure: String,
        /// What contradicts what, and what to declare instead.
        reason: String,
    },

    /// The manifest's `side_effects`, `determinism` or `provides` does not
    /// match what the plugin's `register()` actually registered.
    #[error("plugin {plugin}: manifest does not match its registrations: {message}")]
    ManifestMismatch {
        /// Plugin id whose manifest disagrees with its registrations.
        plugin: String,
        /// The first disagreement found, naming the field and registration.
        message: String,
    },

    /// The manifest's signature failed verification against the trust root.
    #[error("plugin manifest signature invalid: {0}")]
    SignatureInvalid(String),

    /// The plugin's hash did not match the pinned blake3 digest.
    #[error("plugin hash mismatch: expected {expected}, actual {actual}")]
    HashMismatch {
        /// Hash declared in the manifest.
        expected: String,
        /// Hash actually computed at load.
        actual: String,
    },

    /// WASM component instantiation failed (loader-side).
    #[error("WASM instantiate failure: {0}")]
    WasmInstantiate(String),

    /// Lua source parse / compile failed.
    #[error("Lua plugin parse failure: {0}")]
    LuaParse(String),

    /// Rhai source parse / compile failed.
    #[error("Rhai plugin parse failure: {0}")]
    RhaiParse(String),

    /// A qualified name failed to parse.
    #[error("invalid qualified name: `{0}`")]
    InvalidQName(String),

    /// A logical type registration conflicted with an existing extension type.
    #[error("logical-type conflict: extension name `{0}` already registered")]
    LogicalTypeConflict(String),

    /// Storage scheme already registered.
    #[error("storage scheme `{0}` already registered")]
    StorageSchemeConflict(String),

    /// Catch-all for genuinely internal errors that don't map to a variant above.
    #[error("internal plugin-framework error: {0}")]
    Internal(String),
}

impl PluginError {
    /// Construct an [`PluginError::Internal`] with a descriptive message.
    #[must_use]
    pub fn internal(message: impl Into<String>) -> Self {
        Self::Internal(message.into())
    }
}

/// Per-invocation error returned by a plugin's work function.
///
/// `FnError` is what crosses the host↔plugin boundary on every call. The
/// host wraps it into the user-facing error chain. WASM plugins return this
/// shape over the WIT `fn-error` record.
#[derive(Clone, Debug)]
pub struct FnError {
    /// Plugin-defined error code. Reserved range `0..=0xFF` for framework
    /// errors; plugins use `0x100..=u32::MAX`.
    pub code: u32,
    /// Human-readable error message.
    pub message: String,
    /// Whether the caller should retry the operation (e.g., transient
    /// network failure).
    pub retryable: bool,
    /// The error this one reports, when it has one: kept as the
    /// [`std::error::Error::source`] so a typed engine error (an
    /// `AuthorizationDenied` from a statement the plugin ran, an
    /// `InvalidArgument` from an option map) reaches the caller as its own
    /// `UniError` variant instead of this error's text. Set with
    /// [`FnError::with_cause`].
    cause: Option<std::sync::Arc<dyn std::error::Error + Send + Sync + 'static>>,
}

impl FnError {
    /// Build an `FnError` with the given code and message; not retryable.
    #[must_use]
    pub fn new(code: u32, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            retryable: false,
            cause: None,
        }
    }

    /// Build a retryable `FnError`.
    #[must_use]
    pub fn retryable(code: u32, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            retryable: true,
            cause: None,
        }
    }

    /// Keeps `cause` as this error's source.
    ///
    /// The message stays what it was; the cause is what the API inspects to
    /// report a typed engine error behind it with its own `UniError` variant
    /// (`UniError::recover`). Pass the error the message was built from.
    ///
    /// # Examples
    ///
    /// ```
    /// use uni_common::UniError;
    /// use uni_plugin::FnError;
    ///
    /// let inner = UniError::AuthorizationDenied { reason: "no".into() };
    /// let err = FnError::new(0x100, format!("statement failed: {inner}")).with_cause(inner);
    /// assert!(matches!(
    ///     UniError::recover(&err),
    ///     Some(UniError::AuthorizationDenied { .. })
    /// ));
    /// ```
    #[must_use]
    pub fn with_cause<E>(mut self, cause: E) -> Self
    where
        E: Into<Box<dyn std::error::Error + Send + Sync + 'static>> + Send + Sync + 'static,
    {
        // An `anyhow::Error` goes through `uni_common::into_error_box`:
        // anyhow's own boxing hides its object from the source chain.
        let boxed = match uni_common::into_error_box(cause) {
            Ok(boxed) => boxed,
            Err(cause) => cause.into(),
        };
        self.cause = Some(std::sync::Arc::from(boxed));
        self
    }

    /// The error this one reports, if [`Self::with_cause`] set one.
    #[must_use]
    pub fn cause(&self) -> Option<&(dyn std::error::Error + Send + Sync + 'static)> {
        self.cause.as_deref()
    }

    /// Framework-reserved code for "unknown function name at dispatch site".
    pub const CODE_UNKNOWN_FUNCTION: u32 = 0x01;
    /// Framework-reserved code for "type-coercion failure on input column".
    pub const CODE_TYPE_COERCION: u32 = 0x02;
    /// Framework-reserved code for "null encountered where forbidden".
    pub const CODE_UNEXPECTED_NULL: u32 = 0x03;
    /// Framework-reserved code for "resource limit exceeded".
    pub const CODE_RESOURCE_LIMIT: u32 = 0x04;
    /// Framework-reserved code for "plugin attempted forbidden side effect".
    pub const CODE_FORBIDDEN: u32 = 0x05;
    /// Framework-reserved code for "the guest call failed without a plugin
    /// code": it trapped, ran out of fuel or time, or returned a code in the
    /// reserved range `0..=0xFF`, which only the framework may use.
    pub const CODE_GUEST_FAILED: u32 = 0x06;

    /// Convenience constructor for "unknown function" errors.
    #[must_use]
    pub fn unknown_function(name: impl AsRef<str>) -> Self {
        Self::new(
            Self::CODE_UNKNOWN_FUNCTION,
            format!("unknown function: {}", name.as_ref()),
        )
    }
}

impl fmt::Display for FnError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "plugin fn error (code={}, retryable={}): {}",
            self.code, self.retryable, self.message
        )
    }
}

impl std::error::Error for FnError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.cause
            .as_deref()
            .map(|e| e as &(dyn std::error::Error + 'static))
    }
}

/// A plugin error as a DataFusion error, under `message`.
///
/// When the error carries a typed engine error ([`FnError::with_cause`]) it
/// is kept as the source (`DataFusionError::External`), so the API reports
/// its `UniError` variant; otherwise this is `DataFusionError::Execution`
/// with `message`, as before.
#[must_use]
pub fn fn_error_to_datafusion(
    message: impl Into<String>,
    err: FnError,
) -> datafusion::error::DataFusionError {
    match uni_common::carry_boxed(message, Box::new(err)) {
        uni_common::Carried::Typed(c) => datafusion::error::DataFusionError::External(Box::new(c)),
        uni_common::Carried::Text(m) => datafusion::error::DataFusionError::Execution(m),
    }
}

/// Errors produced by the hot-reload pipeline.
///
/// Surfaced by [`crate::reload::ReloadDispatcher::dispatch`] and by
/// the host's `Uni::reload` / `Uni::remove_plugin` entry points. Each
/// variant maps to a distinct failure mode of the §11.2 epoch-fenced
/// cutover: a drain-state-machine failure, a per-kind schema-compat
/// rejection, a persistence/round-trip failure on a stateful surface,
/// or a generic plugin-framework error wrapped through.
///
/// Reload failures abort the cutover **before** the new plugin's
/// surfaces are committed to the registry, so the registry stays
/// consistent with the still-active old plugin.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum ReloadError {
    /// The drain state machine rejected the request.
    #[error("drain failure during reload: {0}")]
    Drain(String),

    /// A per-kind schema-compat check rejected the new provider.
    ///
    /// Holds the kind name (e.g., `"crdt:lww-register"`) and a
    /// human-readable explanation of the incompatibility.
    #[error("schema-incompat for {kind}: {reason}")]
    SchemaIncompat {
        /// Per-kind discriminator with a `kind:value` prefix
        /// (`"crdt:lww-register"`, `"logical-type:geo.point"`).
        kind: String,
        /// Human-readable explanation of the incompatibility.
        reason: String,
    },

    /// A stateful surface failed to persist/round-trip during reload.
    #[error("persist/restore failure during reload: {0}")]
    Persist(FnError),

    /// The new plugin's `register()` (or other framework op) failed.
    #[error(transparent)]
    Plugin(#[from] PluginError),

    /// The host lookup for a plugin handle came up empty.
    #[error("plugin {0} not found in host registry")]
    PluginNotFound(String),
}

impl ReloadError {
    /// Convenience constructor for a schema-incompatibility rejection.
    #[must_use]
    pub fn schema_incompat(kind: impl Into<String>, reason: impl Into<String>) -> Self {
        Self::SchemaIncompat {
            kind: kind.into(),
            reason: reason.into(),
        }
    }
}

/// Outcome of a host-side hook invocation.
///
/// Hooks may continue normally, request a rewrite of the operation, or
/// reject the operation outright with a reason.
#[derive(Debug)]
#[non_exhaustive]
pub enum HookOutcome {
    /// Continue normally.
    Continue,
    /// Reject the operation; surfaced as `UniError::HookRejected`.
    Reject {
        /// Human-readable rejection reason.
        reason: String,
    },
}

impl HookOutcome {
    /// Build a `Reject` outcome with the given reason.
    #[must_use]
    pub fn reject(reason: impl Into<String>) -> Self {
        Self::Reject {
            reason: reason.into(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fn_error_constructors() {
        let e = FnError::new(0x100, "boom");
        assert_eq!(e.code, 0x100);
        assert!(!e.retryable);
        assert_eq!(e.message, "boom");

        let e = FnError::retryable(0x101, "transient");
        assert!(e.retryable);

        let e = FnError::unknown_function("nope");
        assert_eq!(e.code, FnError::CODE_UNKNOWN_FUNCTION);
        assert!(e.message.contains("nope"));
    }

    /// A typed engine error kept as the cause is found through the
    /// `FnError`, also when it arrives inside an `anyhow::Error`.
    #[test]
    fn fn_error_cause_keeps_the_typed_error() {
        let denied = || uni_common::UniError::AuthorizationDenied {
            reason: "no".into(),
        };
        let direct = FnError::new(0x100, "x").with_cause(denied());
        let via_anyhow = FnError::new(0x100, "x").with_cause(anyhow::Error::new(denied()));
        for e in [direct, via_anyhow] {
            assert!(matches!(
                uni_common::UniError::recover(&e),
                Some(uni_common::UniError::AuthorizationDenied { .. })
            ));
        }
        assert!(uni_common::UniError::recover(&FnError::new(0x100, "x")).is_none());
    }

    #[test]
    fn plugin_error_internal_constructor() {
        let e = PluginError::internal("oops");
        match e {
            PluginError::Internal(message) => assert_eq!(message, "oops"),
            other => panic!("expected Internal, got {other:?}"),
        }
    }

    #[test]
    fn plugin_error_display_contains_context() {
        let e = PluginError::HashMismatch {
            expected: "abc".to_owned(),
            actual: "def".to_owned(),
        };
        let s = e.to_string();
        assert!(s.contains("abc"));
        assert!(s.contains("def"));
    }
}
