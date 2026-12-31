// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

use std::path::{Path, PathBuf};
use std::thread;
use std::time::Duration;

use crate::deadline::LONGEST_WAIT;

#[derive(Clone, Debug)]
pub struct CompactionConfig {
    /// Enable background compaction (default: true)
    pub enabled: bool,

    /// Max uncompacted flush generations before triggering compaction (default: 8).
    ///
    /// The flush that reaches it starts a pass at once rather than at the
    /// next `check_interval` tick: the write throttle holds writes from
    /// `throttle.soft_limit` generations on until a pass folds them, so keep
    /// this below `throttle.soft_limit`.
    pub max_l1_runs: usize,

    /// Max L1 size in bytes before compaction (default: 256MB)
    pub max_l1_size_bytes: u64,

    /// Max age of oldest L1 run before compaction (default: 1 hour)
    pub max_l1_age: Duration,

    /// Background check interval for the size and age triggers (default: 10s).
    ///
    /// Opening a database refuses zero and more than a century.
    pub check_interval: Duration,

    /// Deprecated, and only `1` is accepted: compaction runs as a single
    /// background task, so there is no pool for this to size.
    ///
    /// Opening a database with any other value fails with
    /// `UniError::InvalidArgument` naming `compaction.worker_threads`. The
    /// field will be removed in 8.0.0; leave it at its default.
    #[deprecated(
        since = "7.0.0",
        note = "compaction runs as a single background task; only 1 is accepted, and the field will be removed in 8.0.0"
    )]
    pub worker_threads: usize,

    /// Number of frozen L0-csr overlay segments that must accumulate before
    /// `AdjacencyManager::compact` is spawned post-flush (default: 2).
    ///
    /// Each frozen segment adds per-read overhead until merged back into the
    /// Main CSR. Lowering this triggers compaction sooner; higher values
    /// batch more segments per compaction at the cost of slower reads while
    /// they accumulate. The default of 2 keeps the read-side overhead
    /// bounded across a wide range of write rates. See issue #55.
    pub frozen_segments_compact_threshold: usize,

    /// How long a superseded dataset version is retained before compaction may
    /// delete it (default: 7 days).
    ///
    /// This is what `CompactionStats::bytes_reclaimed` measures against: nothing
    /// is reclaimed until a version is older than this, so a database younger
    /// than the window always reports zero. It is configurable so that a test
    /// can set it to zero and observe a non-zero reclaim — without that, the
    /// field would be real in production and indistinguishable from a constant
    /// everywhere it could be checked.
    ///
    /// Lowering it below the lifetime of the longest live fork chain is safe:
    /// version cleanup is branch-aware and retains versions a live branch still
    /// needs regardless of age.
    pub version_retention: Duration,
}

impl Default for CompactionConfig {
    #[expect(
        deprecated,
        reason = "the deprecated field still needs its one accepted value"
    )]
    fn default() -> Self {
        Self {
            enabled: true,
            max_l1_runs: 8,
            max_l1_size_bytes: 256 * 1024 * 1024,
            max_l1_age: Duration::from_secs(3600),
            check_interval: Duration::from_secs(10),
            worker_threads: 1,
            frozen_segments_compact_threshold: 2,
            version_retention: Duration::from_secs(7 * 24 * 3600),
        }
    }
}

/// Configuration for background index rebuilding.
#[derive(Clone, Debug)]
pub struct IndexRebuildConfig {
    /// Maximum number of retry attempts for failed index builds (default: 3).
    pub max_retries: u32,

    /// Delay between retry attempts (default: 60s).
    pub retry_delay: Duration,

    /// How often to check for pending index rebuild tasks (default: 5s).
    ///
    /// Opening a database refuses zero and more than a century.
    pub worker_check_interval: Duration,

    /// Row growth ratio to trigger rebuild (default: 0.5 = 50%). Set 0.0 to disable.
    pub growth_trigger_ratio: f64,

    /// Max index age before rebuild. `None` disables the time-based trigger.
    pub max_index_age: Option<Duration>,

    /// Enable post-flush automatic rebuild scheduling (default: false).
    pub auto_rebuild_enabled: bool,
}

impl Default for IndexRebuildConfig {
    fn default() -> Self {
        Self {
            max_retries: 3,
            retry_delay: Duration::from_secs(60),
            worker_check_interval: Duration::from_secs(5),
            growth_trigger_ratio: 0.5,
            max_index_age: None,
            auto_rebuild_enabled: false,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct WriteThrottleConfig {
    /// Uncompacted flush generations to start throttling (default: 16)
    pub soft_limit: usize,

    /// Uncompacted flush generations to stop writes entirely (default: 32)
    pub hard_limit: usize,

    /// Base delay when throttling (default: 10ms)
    pub base_delay: Duration,
}

impl Default for WriteThrottleConfig {
    fn default() -> Self {
        Self {
            soft_limit: 16,
            hard_limit: 32,
            base_delay: Duration::from_millis(10),
        }
    }
}

/// What one call into a guest plugin may use, whichever runtime runs it.
///
/// A guest plugin is one loaded from Rhai, WebAssembly (component or Extism)
/// or Python source; a native Rust plugin runs unlimited. A field that is
/// `None` leaves the runtime's own default in force, and a single load may then
/// be given any value. A field that is set is both the default and the ceiling
/// of every load: a load, or a plugin's manifest, may lower it and is refused
/// when it asks for more. Zero is refused.
///
/// Not every runtime can enforce every limit. Loading a plugin whose runtime
/// cannot enforce a limit that is set fails; it is never loaded without it.
/// [`UniConfig::plugin_runtime_limits`] gives one runtime another limit, or
/// lifts it there.
///
/// | limit | Rhai | WebAssembly | Python |
/// |---|---|---|---|
/// | `call_timeout` | 30 s | 30 s | 30 s |
/// | `fuel_per_call` | 10 000 000 operations | not metered | refused |
/// | `max_memory_bytes` | per value: 64 MiB of text, 4 Mi array and 1 Mi map entries | 1 GiB per instance | refused |
/// | `max_output_bytes` | 1 GiB | 1 GiB | 1 GiB |
/// | `max_call_depth` | 64 (also the most) | refused | refused |
/// | `max_concurrent_calls` | not limited | number of cores, at least 16 | not limited |
///
/// # Examples
///
/// ```
/// use std::time::Duration;
/// use uni_common::{PluginLimits, UniConfig};
///
/// let config = UniConfig {
///     plugin_limits: PluginLimits {
///         call_timeout: Some(Duration::from_secs(5)),
///         ..PluginLimits::default()
///     },
///     ..UniConfig::default()
/// };
/// assert!(config.unsupported_option().is_none());
/// ```
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PluginLimits {
    /// Wall-clock time of one call. A call covers one batch of rows of a scalar
    /// function or an aggregate, or one run of a procedure or an algorithm.
    pub call_timeout: Option<Duration>,

    /// Instructions of one call: Rhai operations of one script function call,
    /// or WebAssembly fuel.
    pub fuel_per_call: Option<u64>,

    /// Memory of one plugin instance; for Rhai, of any one value.
    pub max_memory_bytes: Option<u64>,

    /// Bytes one call may return.
    pub max_output_bytes: Option<u64>,

    /// Script functions that may be active at once in one call.
    pub max_call_depth: Option<u32>,

    /// Calls of one plugin that may run at once. A call over it waits for
    /// another to end, for as long as one call may run and while its statement
    /// may. Only a call made inside another call of the same plugin fails at
    /// once: the calls it would wait for may be waiting for it.
    pub max_concurrent_calls: Option<u32>,
}

impl PluginLimits {
    /// The first limit set to zero, by field name.
    ///
    /// Zero would mean "never run" to one runtime and "no limit" to another,
    /// so no one accepts it.
    #[must_use]
    pub fn zero_limit(&self) -> Option<&'static str> {
        let Self {
            call_timeout,
            fuel_per_call,
            max_memory_bytes,
            max_output_bytes,
            max_call_depth,
            max_concurrent_calls,
        } = self;
        [
            // Milliseconds are the unit every runtime takes.
            (
                "call_timeout",
                call_timeout.is_some_and(|t| t.as_millis() == 0),
            ),
            ("fuel_per_call", *fuel_per_call == Some(0)),
            ("max_memory_bytes", *max_memory_bytes == Some(0)),
            ("max_output_bytes", *max_output_bytes == Some(0)),
            ("max_call_depth", *max_call_depth == Some(0)),
            ("max_concurrent_calls", *max_concurrent_calls == Some(0)),
        ]
        .into_iter()
        .find_map(|(name, zero)| zero.then_some(name))
    }
}

/// What one runtime does with one limit of [`PluginLimits`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum LimitOverride<T> {
    /// The database-wide limit holds.
    #[default]
    Inherit,
    /// The database-wide limit does not hold; the runtime's own default does,
    /// and a load may be given any value.
    Lift,
    /// This limit holds instead of the database-wide one, as the default and
    /// the ceiling of the runtime's loads. It may be higher.
    Set(T),
}

impl<T: Copy> LimitOverride<T> {
    /// A limit that is set, or lifted by `None`.
    #[must_use]
    pub fn set_or_lift(limit: Option<T>) -> Self {
        limit.map_or(Self::Lift, Self::Set)
    }

    fn over(self, database: Option<T>) -> Option<T> {
        match self {
            Self::Inherit => database,
            Self::Lift => None,
            Self::Set(limit) => Some(limit),
        }
    }
}

/// How the plugins of one runtime differ from [`UniConfig::plugin_limits`].
///
/// The fields are those of [`PluginLimits`].
///
/// # Examples
///
/// Every plugin has a budget, except those of Python, which cannot count one:
///
/// ```
/// use uni_common::{
///     LimitOverride, PluginLimits, PluginRuntimeLimits, RuntimeLimits, UniConfig,
/// };
///
/// let config = UniConfig {
///     plugin_limits: PluginLimits {
///         fuel_per_call: Some(50_000_000),
///         ..PluginLimits::default()
///     },
///     plugin_runtime_limits: PluginRuntimeLimits {
///         python: RuntimeLimits {
///             fuel_per_call: LimitOverride::Lift,
///             ..RuntimeLimits::default()
///         },
///         ..PluginRuntimeLimits::default()
///     },
///     ..UniConfig::default()
/// };
/// let python = config.plugin_runtime_limits.python.over(&config.plugin_limits);
/// assert_eq!(python.fuel_per_call, None);
/// ```
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RuntimeLimits {
    /// See [`PluginLimits::call_timeout`].
    pub call_timeout: LimitOverride<Duration>,
    /// See [`PluginLimits::fuel_per_call`].
    pub fuel_per_call: LimitOverride<u64>,
    /// See [`PluginLimits::max_memory_bytes`].
    pub max_memory_bytes: LimitOverride<u64>,
    /// See [`PluginLimits::max_output_bytes`].
    pub max_output_bytes: LimitOverride<u64>,
    /// See [`PluginLimits::max_call_depth`].
    pub max_call_depth: LimitOverride<u32>,
    /// See [`PluginLimits::max_concurrent_calls`].
    pub max_concurrent_calls: LimitOverride<u32>,
}

impl RuntimeLimits {
    /// The limits the runtime's plugins are held to in a database that limits
    /// every plugin to `database`.
    #[must_use]
    pub fn over(&self, database: &PluginLimits) -> PluginLimits {
        // Every field of both, so that a new limit cannot be left out.
        let Self {
            call_timeout,
            fuel_per_call,
            max_memory_bytes,
            max_output_bytes,
            max_call_depth,
            max_concurrent_calls,
        } = *self;
        PluginLimits {
            call_timeout: call_timeout.over(database.call_timeout),
            fuel_per_call: fuel_per_call.over(database.fuel_per_call),
            max_memory_bytes: max_memory_bytes.over(database.max_memory_bytes),
            max_output_bytes: max_output_bytes.over(database.max_output_bytes),
            max_call_depth: max_call_depth.over(database.max_call_depth),
            max_concurrent_calls: max_concurrent_calls.over(database.max_concurrent_calls),
        }
    }
}

/// Exceptions to [`UniConfig::plugin_limits`], by plugin runtime.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PluginRuntimeLimits {
    /// Rhai scripts.
    pub rhai: RuntimeLimits,
    /// WebAssembly components.
    pub wasm: RuntimeLimits,
    /// Extism modules.
    pub extism: RuntimeLimits,
    /// Python plugins.
    pub python: RuntimeLimits,
}

impl PluginRuntimeLimits {
    /// The first limit set to zero, as `runtime.limit`.
    #[must_use]
    pub fn zero_limit(&self) -> Option<String> {
        let Self {
            rhai,
            wasm,
            extism,
            python,
        } = self;
        [
            ("rhai", rhai),
            ("wasm", wasm),
            ("extism", extism),
            ("python", python),
        ]
        .into_iter()
        .find_map(|(runtime, limits)| {
            let limit = limits.over(&PluginLimits::default()).zero_limit()?;
            Some(format!("{runtime}.{limit}"))
        })
    }
}

/// Single-writer lease and lock timing.
#[derive(Clone, Debug)]
pub struct WriterLeaseConfig {
    /// How long an object-store writer lease lasts without renewal. A writer
    /// that crashed blocks new writers for at most this long.
    pub ttl: Duration,
    /// How often the holder renews its lease (and heartbeats a custom
    /// `WriteLeaseProvider`).
    pub renew_interval: Duration,
    /// How long a writable open waits for a store held by another handle
    /// before failing with `StoreLocked`.
    pub acquire_grace: Duration,
    /// Allowance for clocks disagreeing between hosts when judging whether a
    /// lease has expired.
    pub clock_skew: Duration,
}

impl Default for WriterLeaseConfig {
    fn default() -> Self {
        Self {
            ttl: Duration::from_secs(30),
            renew_interval: Duration::from_secs(10),
            acquire_grace: Duration::from_secs(5),
            clock_skew: Duration::from_secs(5),
        }
    }
}

/// Object store resilience configuration.
#[derive(Debug, Clone)]
pub struct ObjectStoreConfig {
    pub connect_timeout: Duration,
    pub read_timeout: Duration,
    pub write_timeout: Duration,
    pub max_retries: u32,
    pub retry_backoff_base: Duration,
    pub retry_backoff_max: Duration,
}

impl Default for ObjectStoreConfig {
    fn default() -> Self {
        Self {
            connect_timeout: Duration::from_secs(10),
            read_timeout: Duration::from_secs(30),
            write_timeout: Duration::from_secs(60),
            max_retries: 3,
            retry_backoff_base: Duration::from_millis(100),
            retry_backoff_max: Duration::from_secs(10),
        }
    }
}

/// Security configuration for file system operations.
/// Controls which paths can be accessed by BACKUP, COPY, and EXPORT commands.
///
/// Disabled by default for backward compatibility in embedded mode.
/// MUST be enabled for server mode with untrusted clients.
#[derive(Clone, Debug, Default)]
pub struct FileSandboxConfig {
    /// If true, file operations are restricted to allowed_paths.
    /// If false, all paths are allowed (NOT RECOMMENDED for server mode).
    pub enabled: bool,

    /// List of allowed base directories for file operations.
    /// Paths must be absolute and canonical.
    /// File operations are only allowed within these directories.
    pub allowed_paths: Vec<PathBuf>,
}

/// Deployment mode for the database.
///
/// Used to determine appropriate security defaults.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum DeploymentMode {
    /// Embedded/library mode where the host application controls access.
    /// File sandbox is disabled by default for backward compatibility.
    #[default]
    Embedded,
    /// Server mode with untrusted clients.
    /// File sandbox is enabled by default with restricted paths.
    Server,
}

/// HTTP server configuration. **Deprecated, read by nothing.**
///
/// uni-db is embedded and runs no HTTP server: no code reads this type, so
/// setting `api_key` or `allowed_origins` enforces nothing. An application
/// relying on it got no authentication from uni-db (CWE-306). The type is
/// kept so existing code still builds, and is removed in 8.0.0; enforce CORS
/// and authentication in the server that embeds uni-db.
#[deprecated(
    since = "7.0.0",
    note = "unused: uni-db runs no HTTP server, so nothing reads this configuration and no CORS or API-key check is made; it will be removed in 8.0.0. Enforce authentication in the server that embeds uni-db"
)]
#[derive(Clone, Debug)]
pub struct ServerConfig {
    /// Allowed CORS origins.
    ///
    /// - Empty vector: No CORS headers (most restrictive)
    /// - `["*"]`: Allow all origins (NOT RECOMMENDED for production)
    /// - Explicit list: Only allow specified origins (RECOMMENDED)
    ///
    /// # Security
    ///
    /// **CWE-942**: Using `["*"]` allows any website to make requests to
    /// your server, potentially exposing sensitive data.
    #[deprecated(
        since = "7.0.0",
        note = "unused: uni-db runs no HTTP server, so nothing reads this configuration and no CORS or API-key check is made; it will be removed in 8.0.0. Enforce authentication in the server that embeds uni-db"
    )]
    pub allowed_origins: Vec<String>,

    /// Optional API key for request authentication.
    ///
    /// When set, all API requests must include the header:
    /// `X-API-Key: <key>`
    ///
    /// # Security
    ///
    /// **CWE-306**: Without authentication, any client can execute queries.
    /// Enable this for any deployment accessible beyond localhost.
    #[deprecated(
        since = "7.0.0",
        note = "unused: uni-db runs no HTTP server, so nothing reads this configuration and no CORS or API-key check is made; it will be removed in 8.0.0. Enforce authentication in the server that embeds uni-db"
    )]
    pub api_key: Option<String>,

    /// Whether to require API key for metrics endpoint.
    ///
    /// Default: false (metrics are public for observability tooling)
    #[deprecated(
        since = "7.0.0",
        note = "unused: uni-db runs no HTTP server, so nothing reads this configuration and no CORS or API-key check is made; it will be removed in 8.0.0. Enforce authentication in the server that embeds uni-db"
    )]
    pub require_auth_for_metrics: bool,
}

#[expect(deprecated, reason = "the deprecated type keeps its impls until 8.0.0")]
impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            // Default to localhost-only origin for development safety
            allowed_origins: vec!["http://localhost:3000".to_string()],
            api_key: None,
            require_auth_for_metrics: false,
        }
    }
}

#[expect(deprecated, reason = "the deprecated type keeps its impls until 8.0.0")]
impl ServerConfig {
    /// Create a permissive config for local development only.
    ///
    /// # Security
    ///
    /// **WARNING**: Do not use in production. This config allows all CORS origins
    /// and has no authentication.
    #[must_use]
    pub fn development() -> Self {
        Self {
            allowed_origins: vec!["*".to_string()],
            api_key: None,
            require_auth_for_metrics: false,
        }
    }

    /// Create a production config with explicit origins and required API key.
    ///
    /// # Panics
    ///
    /// Panics if `api_key` is empty.
    #[must_use]
    pub fn production(allowed_origins: Vec<String>, api_key: String) -> Self {
        assert!(
            !api_key.is_empty(),
            "API key must not be empty for production"
        );
        Self {
            allowed_origins,
            api_key: Some(api_key),
            require_auth_for_metrics: true,
        }
    }

    /// Returns a security warning if the config is insecure.
    pub fn security_warning(&self) -> Option<&'static str> {
        let allows_all_origins = self.allowed_origins.iter().any(|o| o == "*");
        if allows_all_origins && self.api_key.is_none() {
            Some(
                "Server config has permissive CORS (allow all origins) and no API key. \
                 This is insecure for production deployments.",
            )
        } else if allows_all_origins {
            Some(
                "Server config has permissive CORS (allow all origins). \
                 Consider restricting to specific origins for production.",
            )
        } else if self.api_key.is_none() {
            Some(
                "Server config has no API key authentication. \
                 Enable api_key for production deployments.",
            )
        } else {
            None
        }
    }
}

impl FileSandboxConfig {
    /// Creates a sandboxed config that only allows operations in the specified directories.
    pub fn sandboxed(paths: Vec<PathBuf>) -> Self {
        Self {
            enabled: true,
            allowed_paths: paths,
        }
    }

    /// Creates a config with appropriate defaults for the deployment mode.
    ///
    /// # Security
    ///
    /// - **Embedded mode**: Sandbox disabled (host application controls access)
    /// - **Server mode**: Sandbox enabled with default paths `/var/lib/uni/data` and
    ///   `/var/lib/uni/backups`
    ///
    /// **CWE-22 (Path Traversal)**: Server deployments MUST enable the sandbox to
    /// prevent arbitrary file read/write via BACKUP, COPY, and EXPORT commands.
    pub fn default_for_mode(mode: DeploymentMode) -> Self {
        match mode {
            DeploymentMode::Embedded => Self {
                enabled: false,
                allowed_paths: vec![],
            },
            DeploymentMode::Server => Self {
                enabled: true,
                allowed_paths: vec![
                    PathBuf::from("/var/lib/uni/data"),
                    PathBuf::from("/var/lib/uni/backups"),
                ],
            },
        }
    }

    /// Returns a security warning message if the sandbox is disabled.
    ///
    /// Call this at startup to alert administrators about potential security risks.
    /// Returns `Some(message)` if a warning should be displayed, `None` otherwise.
    ///
    /// # Security
    ///
    /// **CWE-22 (Path Traversal)**, **CWE-73 (External Control of File Name)**:
    /// Disabled sandbox allows unrestricted filesystem access for BACKUP, COPY,
    /// and EXPORT commands, which can lead to:
    /// - Arbitrary file read/write in server deployments
    /// - Data exfiltration to attacker-controlled paths
    /// - Potential privilege escalation via file overwrites
    ///
    /// # Example
    ///
    /// ```ignore
    /// if let Some(warning) = config.file_sandbox.security_warning() {
    ///     tracing::warn!(target: "uni_db::security", "{}", warning);
    /// }
    /// ```
    pub fn security_warning(&self) -> Option<&'static str> {
        if !self.enabled {
            Some(
                "File sandbox is DISABLED. This allows unrestricted filesystem access \
                 for BACKUP, COPY, and EXPORT commands. Enable sandbox for server \
                 deployments: file_sandbox.enabled = true",
            )
        } else {
            None
        }
    }

    /// Returns whether the sandbox is in a potentially insecure state.
    ///
    /// Returns `true` if the sandbox is disabled or enabled with no allowed paths.
    pub fn is_potentially_insecure(&self) -> bool {
        !self.enabled || self.allowed_paths.is_empty()
    }

    /// Checks that a path is within the allowed directories.
    ///
    /// Returns the real path, links followed; the file itself may not exist
    /// yet. With the sandbox enabled, open it with [`crate::confined`], which
    /// follows no link put in its place since. With the sandbox disabled every
    /// path is returned as given.
    ///
    /// # Errors
    ///
    /// Returns a message when the path does not resolve (its directory does not
    /// exist, or it is a link to a path that does not exist) or resolves
    /// outside every allowed directory.
    pub fn validate_path(&self, path: &str) -> Result<PathBuf, String> {
        if !self.enabled {
            // Sandbox disabled - allow all paths
            return Ok(PathBuf::from(path));
        }

        if self.allowed_paths.is_empty() {
            return Err("File sandbox is enabled but no allowed paths configured".to_string());
        }

        let canonical = crate::confined::resolve(Path::new(path))
            .map_err(|e| format!("Failed to resolve path '{path}': {e}"))?;

        for allowed in &self.allowed_paths {
            // A directory that does not resolve holds no file, and an empty
            // path names none though every path starts with it.
            let Ok(allowed) = allowed.canonicalize() else {
                continue;
            };
            if canonical.starts_with(&allowed) {
                return Ok(canonical);
            }
        }

        Err(format!(
            "Path '{}' is outside allowed sandbox directories. Allowed: {:?}",
            path, self.allowed_paths
        ))
    }
}

/// How a read path treats a stored CRDT that fails to decode or validate.
///
/// Write paths always reject an invalid CRDT payload; this mode applies only
/// to values already in storage (written before validation existed, or
/// corrupted). See [`UniConfig::crdt_decode_mode`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CrdtDecodeMode {
    /// Return a typed error (`Invalid` for a broken invariant,
    /// `Serialization` for a payload that does not parse).
    #[default]
    Strict,
    /// Quarantine: log a warning and return the stored value unchanged (as
    /// generic JSON), or `NULL` when the bytes do not parse at all. Never
    /// fabricates a value.
    Lenient,
}

/// Default of [`UniConfig::vector_knn_default_k`].
///
/// The `K` an unsized `~=` search used before it was configurable, kept so
/// existing queries return the same rows. Large enough for interactive
/// retrieval, small enough that hydrating every hit stays cheap.
pub const DEFAULT_VECTOR_KNN_K: usize = 100;

/// Labels of the records a database keeps in its own graph.
///
/// No user declares them, so the writer accepts them under
/// [`UniConfig::strict_schema`]. The executor still refuses a statement of a
/// caller that writes one there.
pub const SYSTEM_LABELS: &[&str] = &["_DeclaredPlugin", "_BackgroundJob"];

#[derive(Clone, Debug)]
pub struct UniConfig {
    /// Maximum adjacency cache size in bytes (default: 1GB)
    pub cache_size: usize,

    /// Partitions the query engine plans with (DataFusion's
    /// `target_partitions`). Defaults to the number of CPUs, which is also
    /// DataFusion's own default.
    pub parallelism: usize,

    /// Rows per page a query cursor hands back (default: 1024).
    ///
    /// This is the consumer-facing page size, not the query engine's internal
    /// batch size; see [`Self::execution_batch_size`] for that.
    pub batch_size: usize,

    /// Rows per batch inside the query engine (DataFusion's `batch_size`).
    ///
    /// `None` (the default) keeps DataFusion's default of 8192. Result-neutral:
    /// changing it changes how work is chunked, never what a query returns,
    /// which is what lets tests vary it to catch results that depend on batch
    /// boundaries.
    pub execution_batch_size: Option<usize>,

    /// Maximum size of traversal frontier before pruning
    pub max_frontier_size: usize,

    /// Auto-flush threshold for L0 buffer (default: 10_000 mutations)
    pub auto_flush_threshold: usize,

    /// Capacity of the commit-notification broadcast channel (default: 256).
    ///
    /// `session.watch()` is a best-effort stream over a bounded broadcast
    /// channel: a consumer that falls behind by more than this many commits
    /// loses the oldest ones, reported on
    /// `CommitNotification::dropped_before`. Raising it buys headroom for a
    /// slow consumer at the cost of retaining that many notifications per
    /// channel; it does not make the stream a contiguous feed — use the CDC
    /// surface for that.
    ///
    /// #233: this was hardcoded at two sites, so a consumer could neither
    /// detect the loss nor buy room to avoid it.
    pub commit_channel_capacity: usize,

    /// Auto-flush interval for L0 buffer (default: 5 seconds).
    /// Flush triggers if time elapsed AND mutation count >= auto_flush_min_mutations.
    /// Set to `None` to disable time-based flush; opening a database refuses
    /// zero and more than a century.
    pub auto_flush_interval: Option<Duration>,

    /// Minimum mutations required before the time-based flush triggers
    /// (default: 1).
    ///
    /// Prevents unnecessary flushes when activity is minimal. Raising this
    /// (e.g., to 1000) lets small bursts coalesce into one flush — useful
    /// for benchmark workloads — but for active databases with high write
    /// rates, raising it reduces flush frequency and lets the active overlay
    /// grow larger between flushes, which can hurt read latency. Tune with
    /// `compaction.frozen_segments_compact_threshold` together. See issue
    /// #55 for the trade-off discussion.
    pub auto_flush_min_mutations: usize,

    /// Enable write-ahead logging (default: true)
    pub wal_enabled: bool,

    /// Compaction configuration
    pub compaction: CompactionConfig,

    /// Write throttling configuration
    pub throttle: WriteThrottleConfig,

    /// File sandbox configuration for BACKUP/COPY/EXPORT commands.
    /// MUST be enabled with allowed paths in server mode to prevent arbitrary file access.
    pub file_sandbox: FileSandboxConfig,

    /// Default query execution timeout (default: 30s)
    pub query_timeout: Duration,

    /// Maximum time a transaction commit waits for the writer's flush lock
    /// (contention with another in-progress commit) before failing with the
    /// retriable `CommitTimeout` (default: 5s).
    ///
    /// Only that wait is bounded. Once the lock is held, the commit's own work
    /// (validation, the WAL write, merging into L0) runs to completion however
    /// long it takes: cancelling it past the durable point would report a
    /// timeout for a transaction that is already durable and visible.
    pub commit_timeout: Duration,

    /// Default maximum memory per query (default: 1GB)
    pub max_query_memory: usize,

    /// Backtracking steps one `=~` match may take on the backtracking
    /// matcher (default: 10,000,000, which a refused match reaches in about
    /// 0.1–0.3 s in a release build).
    ///
    /// Only patterns with look-around, backreferences, atomic groups,
    /// possessive quantifiers, `\b`, `\X`, `\b{g}`, `(?c)`, a quantified `\R`
    /// or an anchor away from the pattern's ends or under `(?m)` use that
    /// matcher; the rest run in linear time. A match that exceeds the limit
    /// fails with `UniError::RegexBacktrackLimit`.
    pub regex_backtrack_limit: usize,

    /// Maximum transaction buffer memory in bytes (default: 1GB).
    /// Limits memory usage during transactions to prevent OOM.
    pub max_transaction_memory: usize,

    /// Maximum rows for in-memory compaction (default: 5M, ~725MB at 145 bytes/row).
    /// Configurable OOM guard to prevent memory exhaustion during compaction.
    pub max_compaction_rows: usize,

    /// Maximum iterations for recursive CTE evaluation (default: 1000).
    pub max_recursive_cte_iterations: usize,

    /// Neighbors a `n.prop ~= q` vector search returns when no `LIMIT`
    /// sizes it (default: 100).
    ///
    /// `~=` is a top-K index scan. `K` is the query's `LIMIT` (plus `SKIP`)
    /// when the scan feeds that `LIMIT` directly: through projections, and
    /// through an `ORDER BY` whose leading key is the scan's `_score`,
    /// descending. Everywhere else, including when a residual filter sits
    /// between the scan and the `LIMIT`, `K` is this value, and a search that
    /// returns exactly this many rows adds a warning to the result, because
    /// more rows may have qualified.
    ///
    /// Raising it trades search cost for completeness; every hit is hydrated,
    /// so the cost grows linearly. A value of `0` makes such searches return
    /// nothing.
    pub vector_knn_default_k: usize,

    /// Capacity in bytes of Lance's metadata cache for this database
    /// (default: `None`, Lance's own default of 1 GiB).
    ///
    /// Every Lance dataset this database opens through its storage backend
    /// shares one Lance session, which owns two caches: this one (manifests,
    /// fragment and file metadata) and the index cache sized by
    /// [`Self::lance_index_cache_bytes`]. A fork shares its primary's
    /// session. The caches fill as tables are opened, flushed and indexed and
    /// are only trimmed when full, so a long-running process that flushes
    /// often holds up to the full capacity. Set this to bound that memory;
    /// `Some(0)` disables the cache. Misses are re-read from storage, so a
    /// smaller cache costs I/O, never correctness.
    pub lance_metadata_cache_bytes: Option<usize>,

    /// Capacity in bytes of Lance's index cache for this database
    /// (default: `None`, Lance's own default of 6 GiB).
    ///
    /// Holds opened scalar, vector and full-text index structures. A cache
    /// too small for the working set of a vector index re-reads and
    /// re-decodes it on every search, so size it above the index if ANN
    /// latency matters. See [`Self::lance_metadata_cache_bytes`] for scope.
    pub lance_index_cache_bytes: Option<usize>,

    /// Object store resilience configuration
    pub object_store: ObjectStoreConfig,

    /// Single-writer lease and lock timing.
    pub writer_lease: WriterLeaseConfig,

    /// How often a read-only handle looks for a newer published manifest.
    ///
    /// Reads see the table versions the latest manifest names (its read
    /// cut). A writable handle moves its own cut as it publishes; a read-only
    /// handle re-reads `catalog/latest` at the start of a query, at most once
    /// per this interval. Zero re-reads it for every query. `None` (the
    /// default) is zero for a store in a local directory, where the read is
    /// a file read, and one second for an object store.
    pub read_cut_refresh: Option<Duration>,

    /// Background index rebuild configuration
    pub index_rebuild: IndexRebuildConfig,

    /// When true, reject writes that reference labels or edge types not declared
    /// in the schema. Default: false (schemaless mode — any label or edge type
    /// is accepted and dynamically registered).
    pub strict_schema: bool,

    /// Deprecated no-op; accepted so existing configurations still build.
    ///
    /// It used to route a `SET` through a Lance `MergeInsert` of the touched
    /// columns at flush. Vertex and edge tables hold one row per flushed
    /// version until compaction, which a key-matched merge cannot address:
    /// removed properties came back after a flush or a compaction, and a row
    /// created and updated in one flush window was lost. Every vertex and
    /// edge write is now stored as a full row whatever this says. Setting it
    /// to `true` logs one warning per process when a database is opened (see
    /// [`UniConfig::warn_deprecated_options`]).
    #[deprecated(
        since = "5.0.0",
        note = "no-op: every write is stored as a full row; the partial MergeInsert path was removed"
    )]
    pub partial_lance_writes: bool,

    /// When true, auto-embedding for vertex writes is deferred from the
    /// per-row `insert_vertex_*` path to the next L1 flush, where the
    /// existing `process_embeddings_for_batch` issues one model call for
    /// the whole flush batch instead of N per-row calls.
    ///
    /// Trade-off: in-tx reads of the embedding column on a freshly
    /// SET/inserted vertex see the OLD storage value (or no value, for
    /// new vertices) until flush. Existing behavior is identical to
    /// today's `process_embeddings_impl(target_prop present)` short-circuit
    /// (writer.rs:2727) — updating only the source text never refreshes
    /// the embedding mid-tx, deferred or not. Opt-in for workloads that
    /// don't read embeddings between write and commit.
    ///
    /// Default: `false` (preserves bit-for-bit compatibility with
    /// pre-Phase-B releases).
    pub defer_embeddings: bool,

    /// Per-fork L1 fragment-count threshold above which a `tracing::warn!`
    /// fires once per crossing during fork flush. Long-lived heavy-write
    /// forks accumulate fragments because fork compaction is deferred to
    /// Phase 5; this surfaces the risk operationally. Default: 256.
    pub fork_fragment_warn_threshold: usize,

    /// Per-transaction VID/EID reservoir refill size. Each `Transaction`
    /// pre-reserves this many IDs at a time from the global `IdAllocator`,
    /// amortizing its `tokio::Mutex` over `N` allocations. Tradeoff:
    /// larger = fewer global-mutex acquisitions but more wasted IDs on
    /// short transactions (capped at `batch_size - 1` per tx). u64 ID space
    /// makes the waste negligible. Default: 16.
    pub tx_id_reservoir_batch: usize,

    /// When `true`, `check_flush` on the commit path dispatches via the
    /// async path (`flush_to_l1_async`): rotate L0 under `flush_lock`,
    /// then spawn the streaming + finalize work on a background task.
    /// Concurrent committers no longer queue on the flush's long I/O.
    ///
    /// Default `true` (`UNI_ASYNC_FLUSH` overrides). When `false`, `check_flush` calls the original
    /// synchronous `flush_to_l1` and holds `flush_lock` across the full
    /// L1-streaming write. This is the kill-switch.
    pub async_flush_enabled: bool,

    /// Maximum number of L0→L1 flushes that may be in-flight simultaneously
    /// when `async_flush_enabled` is true. The (N+1)th rotate blocks until
    /// one of the in-flight flushes finalizes. Bounds WAL retention and
    /// memory growth. Default: 2.
    pub max_pending_flushes: usize,

    /// Maximum time an async L0→L1 stream phase may go *without a table
    /// commit* (by it, or by the stream it is waiting behind) before the
    /// flush coordinator converts it into a data-safe flush *failure* (issue
    /// #132). Each commit resets it, so a flush to a slow object store that
    /// keeps committing tables runs on (#355); in all a stream may run
    /// `STREAM_TIMEOUT_CAP_FACTOR` (15) times this. A stalled sparse/multi-vector Lance read-modify-write would
    /// otherwise never submit its rotate-seq, wedging the finalizer's
    /// consecutive-seq pipeline and — via back-pressure permit saturation —
    /// parking every later commit forever on `flush_lock`. On timeout the old
    /// L0 is retained in `pending_flush`, WAL data is NOT truncated, the
    /// permit is released, and `expected` advances; recovery is via WAL replay
    /// / a later retry. Only meaningful when `async_flush_enabled` is true.
    /// Default: 60s. Override with `UNI_FLUSH_STREAM_TIMEOUT` (seconds).
    pub flush_stream_timeout: Duration,

    /// Maximum time `drop_fork` waits for the fork's live sessions to be
    /// released, failing with `ForkInUse`, and for its pending async flushes
    /// to drain, failing with `PendingFlushTimeout`. Fork creation waits as long
    /// for the flushes begun before it, then goes on. Default: 10s.
    pub drop_fork_drain_timeout: Duration,

    /// Maximum time `flush_to_l1` will wait **without progress** while draining
    /// in-flight async flushes, before failing. Default: 900s.
    ///
    /// This bounds a *stall*, not total drain time. Ingesting a million rows
    /// queues roughly one flush per `auto_flush_threshold` mutations, so the
    /// backlog scales with the data and no fixed total is right for every load —
    /// a 3.8 GB corpus legitimately drains for well past any constant worth
    /// setting. What marks a wedged coordinator is that the pending count stops
    /// falling, which is what this measures.
    ///
    /// The default is deliberately generous because this is a backstop, not a
    /// control: its job is to stop a wedged coordinator hanging forever, and the
    /// per-stream `flush_stream_timeout` is what is meant to catch a stuck
    /// stream first. **Known gap:** a single large flush (measured on a 3.8 GB,
    /// 960-d corpus) can run past `flush_stream_timeout` without the pending
    /// count moving, so at this layer a legitimately slow flush and a stalled
    /// one are indistinguishable. Until that is resolved the bound has to exceed
    /// the longest single flush a deployment expects. Erring high is the right
    /// side to err on: the failure this replaced returned success while not
    /// having flushed.
    ///
    /// `flush_to_l1` is a **synchronization barrier**: fork setup, shutdown and
    /// test fixtures rely on it meaning "all writes are now durably in Lance".
    /// It previously bounded this wait with `drop_fork_drain_timeout` (10s) and
    /// **discarded the result**, so above roughly 600k rows the drain silently
    /// did not finish and the barrier returned success anyway. Downstream, the
    /// index build found no flushed table, declined at `debug!` level, and
    /// reported `Online` — measured consequence was an ANN index that was never
    /// built while every query quietly fell back to an exact scan.
    ///
    /// This is a backstop against a wedged coordinator, not a normal control:
    /// each individual stream is already bounded by `flush_stream_timeout`, so a
    /// healthy drain finishes far inside it (a 1M-row flush measures ~27s).
    /// Exceeding it is an error, never a silent partial flush.
    pub flush_drain_timeout: Duration,

    /// Phase 4a: cap on total fork count (Active + Pending + Tombstoned).
    /// `None` = unbounded. When set, `Session::fork(name).await` errors
    /// with `UniError::ForkBudgetExceeded` once the cap is reached.
    /// Tombstoned forks count because they still hold branch state on
    /// disk until recovery completes; counting them prevents churn-thrash.
    ///
    /// **Production guidance (L11):** the default is `None` (unbounded) to
    /// avoid surprising existing embedders, but each fork's branches scale
    /// with schema size and persist until dropped, so unbounded fork churn
    /// is an on-disk growth risk. Production deployments that create forks
    /// from untrusted/automated callers SHOULD set an explicit `max_forks`
    /// (and ideally `fork_default_ttl`).
    pub max_forks: Option<usize>,

    /// Phase 4a: default TTL applied to forks when the user does not
    /// supply one via `session.fork(name).ttl(...)`. `None` = no TTL.
    /// The background sweeper drops forks whose `ttl_expires_at` is in
    /// the past via `drop_fork_cascade`.
    pub fork_default_ttl: Option<Duration>,

    /// Phase 4a: how often the background TTL sweeper polls the
    /// registry for expired forks. Default: 60 seconds. Opening a database
    /// refuses zero and more than a century; see [`Self::disable_fork_sweeper`].
    pub fork_sweeper_interval: Duration,

    /// Phase 4a: skip spawning the TTL sweeper. Tests should set this
    /// to `true` when they want deterministic control over fork
    /// lifetimes; production should leave it `false`.
    pub disable_fork_sweeper: bool,

    /// Phase 5a: minimum per-fork row count (per label) before the
    /// background `IndexRebuildManager` schedules a fork-local index
    /// build. Below this threshold, fork reads inherit primary's
    /// indexes through Lance `base_paths`; above it, the planner
    /// switches to `FusedIndexScan` once the build completes. Default
    /// 10,000 rows per spec §8.
    pub fork_index_build_threshold: u64,

    /// Phase 5a-impl Step 7: how often the background fork index
    /// builder polls active forks for build candidates. Default
    /// 30 seconds. Opening a database refuses zero and more than a century;
    /// see [`Self::disable_fork_index_builder`].
    pub fork_index_builder_interval: Duration,

    /// Phase 5a-impl Step 7: skip spawning the background fork index
    /// builder. Tests that exercise the manual `Session::build_fork_local_index`
    /// trigger should set this to `true` so timing isn't dependent on
    /// the polling cadence.
    pub disable_fork_index_builder: bool,

    /// Enable Serializable Snapshot Isolation and optimistic concurrency
    /// control (default: `true`).
    ///
    /// When `true`, read-write transactions read from a pinned L0 snapshot,
    /// track an item-level read/write-set, and validate at commit under
    /// `flush_lock`: a write-write or read-write conflict against a commit
    /// landed since the transaction's snapshot aborts with
    /// `UniError::SerializationConflict`, a duplicate concurrent `MERGE` on a
    /// unique key aborts with `UniError::ConstraintConflict`, and `FOR UPDATE`
    /// acquires per-key row locks. Callers should wrap contended writes in
    /// `Session::transact_with_retry`, which re-runs retriable conflicts.
    ///
    /// When `false`, the engine reverts to last-writer-wins: concurrent
    /// read-modify-write transactions can silently lose updates, concurrent
    /// `MERGE` can create duplicate unique keys, and `FOR UPDATE` is a no-op
    /// (a `tracing::warn!` is emitted when a query requests it). Reads run
    /// against the live L0 with no snapshot pinning. This reproduces the
    /// pre-SSI behavior bit-for-bit and skips the (near-zero, but non-nil)
    /// read-set/validation overhead — appropriate only for single-writer
    /// workloads or callers that guard read-modify-write externally.
    ///
    /// Defaults to `true` because silent lost updates are a correctness hazard
    /// for any concurrent-writer workload.
    pub ssi_enabled: bool,

    /// Max wall-clock time an `EventualConsistency` trigger's coalescing
    /// bucket may accumulate before it is flushed as a single batched fire
    /// (default: 1s). The per-`Uni` deferral tick drains buckets whose
    /// oldest pending batch is older than this. Lower = fresher fires,
    /// higher = more coalescing per fire. See `FireMode::EventualConsistency`.
    pub ec_flush_interval: Duration,

    /// Row count at which an `EventualConsistency` trigger's coalescing
    /// bucket flushes early, before `ec_flush_interval` elapses (default:
    /// 10_000). A bucket whose accumulated rows reach this threshold is
    /// drained on the next tick regardless of age; a bucket that overshoots
    /// `4 ×` this cap is force-drained inline at enqueue time (back-pressure)
    /// so an in-flight commit's coalescing buffer can never grow unbounded.
    pub ec_flush_threshold: usize,

    /// How property reads treat a stored CRDT that fails to decode or
    /// validate (default: [`CrdtDecodeMode::Strict`], a typed error).
    /// [`CrdtDecodeMode::Lenient`] quarantines it: logged, returned unchanged.
    /// Writes always reject an invalid CRDT payload regardless of this.
    pub crdt_decode_mode: CrdtDecodeMode,

    /// Ceilings on one call into a guest plugin (default: none set, so each
    /// runtime's own default applies). See [`PluginLimits`].
    pub plugin_limits: PluginLimits,

    /// Exceptions to `plugin_limits` for the plugins of one runtime (default:
    /// none). A database-wide limit that a runtime cannot enforce refuses its
    /// plugins until it is lifted here. See [`PluginRuntimeLimits`].
    pub plugin_runtime_limits: PluginRuntimeLimits,
}

/// The text of an option: a number, `true` or `false`, a name.
fn shown(value: impl std::fmt::Display) -> Option<String> {
    Some(value.to_string())
}

/// The text of a time: `30s`, `250ms`.
fn shown_time(value: Duration) -> Option<String> {
    Some(format!("{value:?}"))
}

/// The text of one runtime's exception to a database-wide plugin limit.
fn shown_override<T>(
    value: LimitOverride<T>,
    show: impl Fn(T) -> Option<String>,
) -> Option<String> {
    match value {
        LimitOverride::Inherit => shown("inherit"),
        LimitOverride::Lift => shown("lift"),
        LimitOverride::Set(limit) => show(limit),
    }
}

impl UniConfig {
    /// Every option in effect, as its name and its value in text; `None` for one
    /// that is not set. What `SHOW CONFIG` answers.
    ///
    /// Sorted by name; the option of a nested struct is named after both
    /// (`compaction.check_interval`). Without the two deprecated options that
    /// nothing reads, `partial_lance_writes` and `compaction.worker_threads`. Of
    /// `file_sandbox.allowed_paths` only the number is told: whoever may read the
    /// graph need not learn the layout of the host.
    ///
    /// # Examples
    ///
    /// ```
    /// use uni_common::UniConfig;
    ///
    /// let options = UniConfig::default().options();
    /// assert!(options.contains(&("wal_enabled".to_string(), Some("true".to_string()))));
    /// ```
    #[must_use]
    pub fn options(&self) -> Vec<(String, Option<String>)> {
        // Every field of every struct is named, so that a new option cannot be
        // left out.
        #[expect(deprecated, reason = "named to leave it out")]
        let Self {
            cache_size,
            parallelism,
            batch_size,
            execution_batch_size,
            max_frontier_size,
            auto_flush_threshold,
            commit_channel_capacity,
            auto_flush_interval,
            auto_flush_min_mutations,
            wal_enabled,
            compaction,
            throttle,
            file_sandbox,
            query_timeout,
            commit_timeout,
            max_query_memory,
            regex_backtrack_limit,
            max_transaction_memory,
            max_compaction_rows,
            max_recursive_cte_iterations,
            vector_knn_default_k,
            lance_metadata_cache_bytes,
            lance_index_cache_bytes,
            object_store,
            writer_lease,
            read_cut_refresh,
            index_rebuild,
            strict_schema,
            partial_lance_writes: _,
            defer_embeddings,
            fork_fragment_warn_threshold,
            tx_id_reservoir_batch,
            async_flush_enabled,
            max_pending_flushes,
            flush_stream_timeout,
            drop_fork_drain_timeout,
            flush_drain_timeout,
            max_forks,
            fork_default_ttl,
            fork_sweeper_interval,
            disable_fork_sweeper,
            fork_index_build_threshold,
            fork_index_builder_interval,
            disable_fork_index_builder,
            ssi_enabled,
            ec_flush_interval,
            ec_flush_threshold,
            crdt_decode_mode,
            plugin_limits,
            plugin_runtime_limits,
        } = self;
        let decode_mode = match crdt_decode_mode {
            CrdtDecodeMode::Strict => "strict",
            CrdtDecodeMode::Lenient => "lenient",
        };
        let own = [
            ("cache_size", shown(cache_size)),
            ("parallelism", shown(parallelism)),
            ("batch_size", shown(batch_size)),
            ("execution_batch_size", execution_batch_size.and_then(shown)),
            ("max_frontier_size", shown(max_frontier_size)),
            ("auto_flush_threshold", shown(auto_flush_threshold)),
            ("commit_channel_capacity", shown(commit_channel_capacity)),
            (
                "auto_flush_interval",
                auto_flush_interval.and_then(shown_time),
            ),
            ("auto_flush_min_mutations", shown(auto_flush_min_mutations)),
            ("wal_enabled", shown(wal_enabled)),
            ("query_timeout", shown_time(*query_timeout)),
            ("commit_timeout", shown_time(*commit_timeout)),
            ("max_query_memory", shown(max_query_memory)),
            ("regex_backtrack_limit", shown(regex_backtrack_limit)),
            ("max_transaction_memory", shown(max_transaction_memory)),
            ("max_compaction_rows", shown(max_compaction_rows)),
            (
                "max_recursive_cte_iterations",
                shown(max_recursive_cte_iterations),
            ),
            ("vector_knn_default_k", shown(vector_knn_default_k)),
            (
                "lance_metadata_cache_bytes",
                lance_metadata_cache_bytes.and_then(shown),
            ),
            (
                "lance_index_cache_bytes",
                lance_index_cache_bytes.and_then(shown),
            ),
            ("read_cut_refresh", read_cut_refresh.and_then(shown_time)),
            ("strict_schema", shown(strict_schema)),
            ("defer_embeddings", shown(defer_embeddings)),
            (
                "fork_fragment_warn_threshold",
                shown(fork_fragment_warn_threshold),
            ),
            ("tx_id_reservoir_batch", shown(tx_id_reservoir_batch)),
            ("async_flush_enabled", shown(async_flush_enabled)),
            ("max_pending_flushes", shown(max_pending_flushes)),
            ("flush_stream_timeout", shown_time(*flush_stream_timeout)),
            (
                "drop_fork_drain_timeout",
                shown_time(*drop_fork_drain_timeout),
            ),
            ("flush_drain_timeout", shown_time(*flush_drain_timeout)),
            ("max_forks", max_forks.and_then(shown)),
            ("fork_default_ttl", fork_default_ttl.and_then(shown_time)),
            ("fork_sweeper_interval", shown_time(*fork_sweeper_interval)),
            ("disable_fork_sweeper", shown(disable_fork_sweeper)),
            (
                "fork_index_build_threshold",
                shown(fork_index_build_threshold),
            ),
            (
                "fork_index_builder_interval",
                shown_time(*fork_index_builder_interval),
            ),
            (
                "disable_fork_index_builder",
                shown(disable_fork_index_builder),
            ),
            ("ssi_enabled", shown(ssi_enabled)),
            ("ec_flush_interval", shown_time(*ec_flush_interval)),
            ("ec_flush_threshold", shown(ec_flush_threshold)),
            ("crdt_decode_mode", shown(decode_mode)),
        ];
        let mut options: Vec<(String, Option<String>)> = own
            .into_iter()
            .map(|(name, value)| (name.to_string(), value))
            .collect();
        let mut nested = |of: &str, values: Vec<(&str, Option<String>)>| {
            options.extend(values.into_iter().map(|(n, v)| (format!("{of}.{n}"), v)));
        };
        nested("compaction", compaction.options());
        nested("throttle", throttle.options());
        nested("file_sandbox", file_sandbox.options());
        nested("object_store", object_store.options());
        nested("writer_lease", writer_lease.options());
        nested("index_rebuild", index_rebuild.options());
        nested("plugin_limits", plugin_limits.options());
        let PluginRuntimeLimits {
            rhai,
            wasm,
            extism,
            python,
        } = plugin_runtime_limits;
        nested("plugin_runtime_limits.rhai", rhai.options());
        nested("plugin_runtime_limits.wasm", wasm.options());
        nested("plugin_runtime_limits.extism", extism.options());
        nested("plugin_runtime_limits.python", python.options());
        options.sort();
        options
    }
}

impl CompactionConfig {
    /// See [`UniConfig::options`].
    fn options(&self) -> Vec<(&'static str, Option<String>)> {
        #[expect(deprecated, reason = "named to leave it out")]
        let Self {
            enabled,
            max_l1_runs,
            max_l1_size_bytes,
            max_l1_age,
            check_interval,
            worker_threads: _,
            frozen_segments_compact_threshold,
            version_retention,
        } = self;
        vec![
            ("enabled", shown(enabled)),
            ("max_l1_runs", shown(max_l1_runs)),
            ("max_l1_size_bytes", shown(max_l1_size_bytes)),
            ("max_l1_age", shown_time(*max_l1_age)),
            ("check_interval", shown_time(*check_interval)),
            (
                "frozen_segments_compact_threshold",
                shown(frozen_segments_compact_threshold),
            ),
            ("version_retention", shown_time(*version_retention)),
        ]
    }
}

impl WriteThrottleConfig {
    /// See [`UniConfig::options`].
    fn options(&self) -> Vec<(&'static str, Option<String>)> {
        let Self {
            soft_limit,
            hard_limit,
            base_delay,
        } = self;
        vec![
            ("soft_limit", shown(soft_limit)),
            ("hard_limit", shown(hard_limit)),
            ("base_delay", shown_time(*base_delay)),
        ]
    }
}

impl FileSandboxConfig {
    /// See [`UniConfig::options`].
    fn options(&self) -> Vec<(&'static str, Option<String>)> {
        let Self {
            enabled,
            allowed_paths,
        } = self;
        let count = allowed_paths.len();
        let paths = format!("{count} path{}", if count == 1 { "" } else { "s" });
        vec![("enabled", shown(enabled)), ("allowed_paths", shown(paths))]
    }
}

impl ObjectStoreConfig {
    /// See [`UniConfig::options`].
    fn options(&self) -> Vec<(&'static str, Option<String>)> {
        let Self {
            connect_timeout,
            read_timeout,
            write_timeout,
            max_retries,
            retry_backoff_base,
            retry_backoff_max,
        } = self;
        vec![
            ("connect_timeout", shown_time(*connect_timeout)),
            ("read_timeout", shown_time(*read_timeout)),
            ("write_timeout", shown_time(*write_timeout)),
            ("max_retries", shown(max_retries)),
            ("retry_backoff_base", shown_time(*retry_backoff_base)),
            ("retry_backoff_max", shown_time(*retry_backoff_max)),
        ]
    }
}

impl WriterLeaseConfig {
    /// See [`UniConfig::options`].
    fn options(&self) -> Vec<(&'static str, Option<String>)> {
        let Self {
            ttl,
            renew_interval,
            acquire_grace,
            clock_skew,
        } = self;
        vec![
            ("ttl", shown_time(*ttl)),
            ("renew_interval", shown_time(*renew_interval)),
            ("acquire_grace", shown_time(*acquire_grace)),
            ("clock_skew", shown_time(*clock_skew)),
        ]
    }
}

impl IndexRebuildConfig {
    /// See [`UniConfig::options`].
    fn options(&self) -> Vec<(&'static str, Option<String>)> {
        let Self {
            max_retries,
            retry_delay,
            worker_check_interval,
            growth_trigger_ratio,
            max_index_age,
            auto_rebuild_enabled,
        } = self;
        vec![
            ("max_retries", shown(max_retries)),
            ("retry_delay", shown_time(*retry_delay)),
            ("worker_check_interval", shown_time(*worker_check_interval)),
            ("growth_trigger_ratio", shown(growth_trigger_ratio)),
            ("max_index_age", max_index_age.and_then(shown_time)),
            ("auto_rebuild_enabled", shown(auto_rebuild_enabled)),
        ]
    }
}

impl PluginLimits {
    /// See [`UniConfig::options`].
    fn options(&self) -> Vec<(&'static str, Option<String>)> {
        let Self {
            call_timeout,
            fuel_per_call,
            max_memory_bytes,
            max_output_bytes,
            max_call_depth,
            max_concurrent_calls,
        } = self;
        vec![
            ("call_timeout", call_timeout.and_then(shown_time)),
            ("fuel_per_call", fuel_per_call.and_then(shown)),
            ("max_memory_bytes", max_memory_bytes.and_then(shown)),
            ("max_output_bytes", max_output_bytes.and_then(shown)),
            ("max_call_depth", max_call_depth.and_then(shown)),
            ("max_concurrent_calls", max_concurrent_calls.and_then(shown)),
        ]
    }
}

impl RuntimeLimits {
    /// See [`UniConfig::options`].
    fn options(&self) -> Vec<(&'static str, Option<String>)> {
        let Self {
            call_timeout,
            fuel_per_call,
            max_memory_bytes,
            max_output_bytes,
            max_call_depth,
            max_concurrent_calls,
        } = *self;
        vec![
            ("call_timeout", shown_override(call_timeout, shown_time)),
            ("fuel_per_call", shown_override(fuel_per_call, shown)),
            ("max_memory_bytes", shown_override(max_memory_bytes, shown)),
            ("max_output_bytes", shown_override(max_output_bytes, shown)),
            ("max_call_depth", shown_override(max_call_depth, shown)),
            (
                "max_concurrent_calls",
                shown_override(max_concurrent_calls, shown),
            ),
        ]
    }
}

impl Default for UniConfig {
    fn default() -> Self {
        let parallelism = thread::available_parallelism().map_or(4, |n| n.get());

        Self {
            cache_size: 1024 * 1024 * 1024, // 1GB
            parallelism,
            batch_size: 1024, // Default cursor page size
            execution_batch_size: None,
            max_frontier_size: 1_000_000,
            auto_flush_threshold: 10_000,
            commit_channel_capacity: 256,
            auto_flush_interval: Some(Duration::from_secs(5)),
            auto_flush_min_mutations: 1,
            wal_enabled: true,
            compaction: CompactionConfig::default(),
            throttle: WriteThrottleConfig::default(),
            file_sandbox: FileSandboxConfig::default(),
            query_timeout: Duration::from_secs(30),
            commit_timeout: Duration::from_secs(5),
            max_query_memory: crate::statement_limits::DEFAULT_MAX_QUERY_MEMORY, // 1GB
            max_transaction_memory: 1024 * 1024 * 1024,                          // 1GB
            max_compaction_rows: 5_000_000,                                      // 5M rows
            regex_backtrack_limit: 10_000_000,
            max_recursive_cte_iterations: 1000,
            vector_knn_default_k: DEFAULT_VECTOR_KNN_K,
            lance_metadata_cache_bytes: None,
            lance_index_cache_bytes: None,
            object_store: ObjectStoreConfig::default(),
            writer_lease: WriterLeaseConfig::default(),
            read_cut_refresh: None,
            index_rebuild: IndexRebuildConfig::default(),
            strict_schema: false,
            #[expect(
                deprecated,
                reason = "the default must still name the deprecated field"
            )]
            partial_lance_writes: false,
            defer_embeddings: false,
            fork_fragment_warn_threshold: 256,
            tx_id_reservoir_batch: 16,
            // Default ON as of the Item-B-deep-fix landing (per-table
            // write serialization + Lance Table cache removed + drain
            // in flush_to_l1). Validated by full UNI_ASYNC_FLUSH=1
            // cross-crate nextest: 1754/1754 pass.
            //
            // `UNI_ASYNC_FLUSH=0` / `=false` / `=no` (case-insensitive)
            // explicitly DISABLES async flush — useful for bisecting
            // suspected async-flush regressions and for the sync-only
            // benchmarks in `flush_pressure.rs`. Unset = default
            // behavior (true).
            async_flush_enabled: std::env::var("UNI_ASYNC_FLUSH").map_or(true, |v| {
                let v = v.to_ascii_lowercase();
                !(v == "0" || v == "false" || v == "no")
            }),
            max_pending_flushes: 2,
            // Bound a stalled async flush stream so a lost-wakeup in the
            // sparse/multivec Lance RMW can't permanently wedge the pipeline
            // (issue #132). 60s ≈ 200× a healthy flush, so it never kills a
            // legitimately-slow flush, yet recovers a true stall in a minute.
            flush_stream_timeout: std::env::var("UNI_FLUSH_STREAM_TIMEOUT")
                .ok()
                .and_then(|v| v.parse::<u64>().ok())
                .map(Duration::from_secs)
                .unwrap_or(Duration::from_secs(60)),
            drop_fork_drain_timeout: Duration::from_secs(10),
            flush_drain_timeout: Duration::from_secs(900),
            max_forks: None,
            fork_default_ttl: None,
            fork_sweeper_interval: Duration::from_secs(60),
            disable_fork_sweeper: false,
            fork_index_build_threshold: 10_000,
            fork_index_builder_interval: Duration::from_secs(30),
            disable_fork_index_builder: false,
            // Correctness-first default: SSI/OCC on. See the field docs for
            // the behavioral contract and the migration note (concurrent
            // writers now observe aborts instead of silent lost updates;
            // wrap them in `Session::transact_with_retry`).
            ssi_enabled: true,
            // EventualConsistency coalescing (WS-E): default to a 1s window
            // and a 10k-row early-flush threshold, mirroring the L0
            // auto-flush knobs so operators reason about them together.
            ec_flush_interval: Duration::from_secs(1),
            ec_flush_threshold: 10_000,
            crdt_decode_mode: CrdtDecodeMode::Strict,
            plugin_limits: PluginLimits::default(),
            plugin_runtime_limits: PluginRuntimeLimits::default(),
        }
    }
}

impl UniConfig {
    /// The first setting this configuration holds that cannot be honoured, as
    /// `(field, message)`; `None` when every setting can be.
    ///
    /// `Uni` build refuses the configuration with `UniError::InvalidArgument`
    /// when this is `Some`: a `compaction.worker_threads` other than 1, a
    /// limit of `plugin_limits` or `plugin_runtime_limits` set to zero, or the
    /// interval of a background task set to zero or to more than
    /// [`LONGEST_WAIT`]. The interval of a task that is turned off is not read.
    pub fn unsupported_option(&self) -> Option<(&'static str, String)> {
        #[expect(deprecated, reason = "reads the deprecated field only to refuse it")]
        let worker_threads = self.compaction.worker_threads;
        if let Some(limit) = self.plugin_limits.zero_limit() {
            return Some((
                "plugin_limits",
                format!(
                    "plugin_limits.{limit} must be greater than zero; leave it unset for the \
                     default of each plugin runtime"
                ),
            ));
        }
        if let Some(limit) = self.plugin_runtime_limits.zero_limit() {
            return Some((
                "plugin_runtime_limits",
                format!(
                    "plugin_runtime_limits.{limit} must be greater than zero; lift the limit to \
                     leave the runtime its default"
                ),
            ));
        }
        if let Some(refused) = self.impossible_interval() {
            return Some(refused);
        }
        (worker_threads != 1).then(|| {
            (
                "compaction.worker_threads",
                format!(
                    "compaction.worker_threads = {worker_threads} is not supported: compaction \
                     runs as a single background task, so only 1 is accepted. Remove the \
                     setting; the field is deprecated and will be removed."
                ),
            )
        })
    }

    /// The first background task whose interval no timer can keep.
    ///
    /// A timer panics on zero and on an instant its clock cannot hold. It did
    /// so inside the spawned task: the open succeeded, and the database went on
    /// without that task.
    fn impossible_interval(&self) -> Option<(&'static str, String)> {
        let compaction = &self.compaction;
        let intervals = [
            (
                "auto_flush_interval",
                self.auto_flush_interval,
                "set it to `None` to turn the time-based flush off",
            ),
            (
                "compaction.check_interval",
                compaction.enabled.then_some(compaction.check_interval),
                "set `compaction.enabled` to false to turn compaction off",
            ),
            (
                "index_rebuild.worker_check_interval",
                Some(self.index_rebuild.worker_check_interval),
                "the worker runs only while an index is to be rebuilt",
            ),
            (
                "fork_sweeper_interval",
                (!self.disable_fork_sweeper).then_some(self.fork_sweeper_interval),
                "set `disable_fork_sweeper` to true to turn the sweeper off",
            ),
            (
                "fork_index_builder_interval",
                (!self.disable_fork_index_builder).then_some(self.fork_index_builder_interval),
                "set `disable_fork_index_builder` to true to turn the builder off",
            ),
        ];
        intervals.into_iter().find_map(|(field, interval, off)| {
            let interval = interval?;
            (interval.is_zero() || interval > LONGEST_WAIT).then(|| {
                let message = format!(
                    "{field} = {interval:?} must be more than zero and at most a century; {off}"
                );
                (field, message)
            })
        })
    }

    /// Logs a warning for each deprecated option this configuration sets.
    ///
    /// Each option warns at most once per process, however many databases are
    /// opened with it: the option is a no-op, so repeating the warning on every
    /// open adds noise without adding information. Called when a database is
    /// opened.
    pub fn warn_deprecated_options(&self) {
        static PARTIAL_LANCE_WRITES: std::sync::Once = std::sync::Once::new();
        #[expect(deprecated, reason = "reads the deprecated flag only to warn about it")]
        let partial = self.partial_lance_writes;
        if partial {
            PARTIAL_LANCE_WRITES.call_once(|| {
                tracing::warn!(
                    "UniConfig::partial_lance_writes is deprecated and has no effect: \
                     every vertex and edge write is stored as a full row"
                );
            });
        }
    }
}

/// Cloud storage backend configuration.
///
/// Supports Amazon S3, Google Cloud Storage, and Azure Blob Storage.
/// Each variant contains the credentials and connection parameters for
/// its respective cloud provider.
///
/// # Examples
///
/// ```ignore
/// // Create S3 configuration from environment variables
/// let config = CloudStorageConfig::s3_from_env("my-bucket");
///
/// // Create explicit S3 configuration for LocalStack testing
/// let config = CloudStorageConfig::S3 {
///     bucket: "test-bucket".to_string(),
///     region: Some("us-east-1".to_string()),
///     endpoint: Some("http://localhost:4566".to_string()),
///     access_key_id: Some("test".to_string()),
///     secret_access_key: Some("test".to_string()),
///     session_token: None,
///     virtual_hosted_style: false,
/// };
/// ```
///
/// `Debug` prints the bucket, region and endpoint, and never a key, token or
/// service-account secret.
#[derive(Clone)]
pub enum CloudStorageConfig {
    /// Amazon S3 storage configuration.
    S3 {
        /// S3 bucket name.
        bucket: String,
        /// AWS region (e.g., "us-east-1"). Uses AWS_REGION env var if None.
        region: Option<String>,
        /// Custom endpoint URL for S3-compatible services (MinIO, LocalStack).
        endpoint: Option<String>,
        /// AWS access key ID. Uses AWS_ACCESS_KEY_ID env var if None.
        access_key_id: Option<String>,
        /// AWS secret access key. Uses AWS_SECRET_ACCESS_KEY env var if None.
        secret_access_key: Option<String>,
        /// AWS session token for temporary credentials.
        session_token: Option<String>,
        /// Use virtual-hosted-style requests (bucket.s3.region.amazonaws.com).
        virtual_hosted_style: bool,
    },
    /// Google Cloud Storage configuration.
    Gcs {
        /// GCS bucket name.
        bucket: String,
        /// Path to service account JSON key file.
        service_account_path: Option<String>,
        /// Service account JSON key content (alternative to path).
        service_account_key: Option<String>,
    },
    /// Azure Blob Storage configuration.
    Azure {
        /// Azure container name.
        container: String,
        /// Azure storage account name.
        account: String,
        /// Azure storage account access key.
        access_key: Option<String>,
        /// Azure SAS token for limited access.
        sas_token: Option<String>,
    },
}

fn redacted(v: &Option<String>) -> Option<&'static str> {
    v.as_ref().map(|_| "<redacted>")
}

impl std::fmt::Debug for CloudStorageConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::S3 {
                bucket,
                region,
                endpoint,
                access_key_id,
                secret_access_key,
                session_token,
                virtual_hosted_style,
            } => f
                .debug_struct("S3")
                .field("bucket", bucket)
                .field("region", region)
                .field("endpoint", endpoint)
                .field("access_key_id", &redacted(access_key_id))
                .field("secret_access_key", &redacted(secret_access_key))
                .field("session_token", &redacted(session_token))
                .field("virtual_hosted_style", virtual_hosted_style)
                .finish(),
            Self::Gcs {
                bucket,
                service_account_path,
                service_account_key,
            } => f
                .debug_struct("Gcs")
                .field("bucket", bucket)
                .field("service_account_path", service_account_path)
                .field("service_account_key", &redacted(service_account_key))
                .finish(),
            Self::Azure {
                container,
                account,
                access_key,
                sas_token,
            } => f
                .debug_struct("Azure")
                .field("container", container)
                .field("account", account)
                .field("access_key", &redacted(access_key))
                .field("sas_token", &redacted(sas_token))
                .finish(),
        }
    }
}

impl CloudStorageConfig {
    /// Creates an S3 configuration from environment variables.
    ///
    /// Reads `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`,
    /// `AWS_REGION` (or `AWS_DEFAULT_REGION`), `AWS_ENDPOINT_URL_S3` (or
    /// `AWS_ENDPOINT_URL`) and `AWS_VIRTUAL_HOSTED_STYLE_REQUEST`.
    ///
    /// Opening a store does not need this: every field left `None` in a
    /// configuration falls back to the environment anyway, and so does a store
    /// opened with no configuration at all.
    #[must_use]
    pub fn s3_from_env(bucket: &str) -> Self {
        Self::s3_from_env_with(bucket, |k| std::env::var(k).ok())
    }

    #[doc(hidden)]
    pub fn s3_from_env_with(bucket: &str, get: impl Fn(&str) -> Option<String>) -> Self {
        Self::S3 {
            bucket: bucket.to_string(),
            region: get("AWS_REGION").or_else(|| get("AWS_DEFAULT_REGION")),
            endpoint: get("AWS_ENDPOINT_URL_S3").or_else(|| get("AWS_ENDPOINT_URL")),
            access_key_id: get("AWS_ACCESS_KEY_ID"),
            secret_access_key: get("AWS_SECRET_ACCESS_KEY"),
            session_token: get("AWS_SESSION_TOKEN"),
            virtual_hosted_style: get("AWS_VIRTUAL_HOSTED_STYLE_REQUEST")
                .is_some_and(|v| matches!(v.to_ascii_lowercase().as_str(), "true" | "1")),
        }
    }

    /// Creates a GCS configuration from environment variables.
    ///
    /// Reads the service account path from `GOOGLE_SERVICE_ACCOUNT` (or
    /// `GOOGLE_SERVICE_ACCOUNT_PATH`). Application-default credentials
    /// (`GOOGLE_APPLICATION_CREDENTIALS`) are picked up by the store itself.
    #[must_use]
    pub fn gcs_from_env(bucket: &str) -> Self {
        let get = |k: &str| std::env::var(k).ok();
        Self::Gcs {
            bucket: bucket.to_string(),
            service_account_path: get("GOOGLE_SERVICE_ACCOUNT")
                .or_else(|| get("GOOGLE_SERVICE_ACCOUNT_PATH")),
            service_account_key: get("GOOGLE_SERVICE_ACCOUNT_KEY"),
        }
    }

    /// Creates an Azure configuration from environment variables.
    ///
    /// Reads `AZURE_STORAGE_ACCOUNT` (or `AZURE_STORAGE_ACCOUNT_NAME`),
    /// `AZURE_STORAGE_ACCESS_KEY` (or `AZURE_STORAGE_ACCOUNT_KEY`) and
    /// `AZURE_STORAGE_SAS_TOKEN`.
    ///
    /// # Errors
    ///
    /// Neither `AZURE_STORAGE_ACCOUNT` nor `AZURE_STORAGE_ACCOUNT_NAME` is set.
    pub fn azure_from_env(container: &str) -> anyhow::Result<Self> {
        Self::azure_from_env_with(container, |k| std::env::var(k).ok())
    }

    #[doc(hidden)]
    pub fn azure_from_env_with(
        container: &str,
        get: impl Fn(&str) -> Option<String>,
    ) -> anyhow::Result<Self> {
        let account = get("AZURE_STORAGE_ACCOUNT")
            .or_else(|| get("AZURE_STORAGE_ACCOUNT_NAME"))
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "AZURE_STORAGE_ACCOUNT (or AZURE_STORAGE_ACCOUNT_NAME) must name the \
                     storage account"
                )
            })?;
        Ok(Self::Azure {
            container: container.to_string(),
            account,
            access_key: get("AZURE_STORAGE_ACCESS_KEY")
                .or_else(|| get("AZURE_STORAGE_ACCOUNT_KEY")),
            sas_token: get("AZURE_STORAGE_SAS_TOKEN"),
        })
    }

    /// Returns the bucket/container name for this configuration.
    #[must_use]
    pub fn bucket_name(&self) -> &str {
        match self {
            Self::S3 { bucket, .. } => bucket,
            Self::Gcs { bucket, .. } => bucket,
            Self::Azure { container, .. } => container,
        }
    }

    /// Returns a URL-style identifier for this storage location.
    #[must_use]
    pub fn to_url(&self) -> String {
        match self {
            Self::S3 { bucket, .. } => format!("s3://{bucket}"),
            Self::Gcs { bucket, .. } => format!("gs://{bucket}"),
            Self::Azure { container, .. } => format!("az://{container}"),
        }
    }
}

#[cfg(test)]
mod security_tests {
    use super::*;

    /// Tests for CWE-22 (Path Traversal) prevention in file sandbox.
    mod file_sandbox {
        use super::*;

        #[test]
        fn test_sandbox_disabled_allows_all_paths() {
            let config = FileSandboxConfig::default();
            assert!(!config.enabled);
            // When disabled, all paths are allowed
            assert!(config.validate_path("/tmp/test").is_ok());
        }

        #[test]
        fn test_sandbox_enabled_with_no_paths_rejects() {
            let config = FileSandboxConfig {
                enabled: true,
                allowed_paths: vec![],
            };
            let result = config.validate_path("/tmp/test");
            assert!(result.is_err());
            assert!(result.unwrap_err().contains("no allowed paths configured"));
        }

        #[test]
        fn test_sandbox_rejects_outside_path() {
            let config = FileSandboxConfig {
                enabled: true,
                allowed_paths: vec![PathBuf::from("/var/lib/uni")],
            };
            // A file that is there on every platform.
            let outside = std::env::current_exe().unwrap();
            let refusal = config.validate_path(outside.to_str().unwrap()).unwrap_err();
            assert!(refusal.contains("outside allowed sandbox"), "{refusal}");
        }

        /// A link to a file that does not exist yet passed as a new file, and
        /// the write created its target.
        #[cfg(unix)]
        #[test]
        fn a_dangling_link_is_refused() {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().canonicalize().unwrap();
            std::fs::create_dir(root.join("in")).unwrap();
            std::os::unix::fs::symlink(root.join("out.csv"), root.join("in/link.csv")).unwrap();
            let config = FileSandboxConfig::sandboxed(vec![root.join("in")]);
            let link = root.join("in/link.csv");
            let checked = config.validate_path(link.to_str().unwrap());
            assert!(checked.is_err(), "{checked:?}");
        }

        /// Every path starts with the empty path.
        #[test]
        fn an_empty_allowed_path_allows_nothing() {
            let config = FileSandboxConfig::sandboxed(vec![PathBuf::new()]);
            let checked = config.validate_path("/etc/hostname");
            assert!(checked.is_err(), "{checked:?}");
        }

        #[test]
        fn test_is_potentially_insecure() {
            // Disabled is insecure
            let disabled = FileSandboxConfig::default();
            assert!(disabled.is_potentially_insecure());

            // Enabled with no paths is insecure
            let no_paths = FileSandboxConfig {
                enabled: true,
                allowed_paths: vec![],
            };
            assert!(no_paths.is_potentially_insecure());

            // Enabled with paths is secure
            let secure = FileSandboxConfig::sandboxed(vec![PathBuf::from("/data")]);
            assert!(!secure.is_potentially_insecure());
        }

        #[test]
        fn test_security_warning_when_disabled() {
            let disabled = FileSandboxConfig::default();
            assert!(disabled.security_warning().is_some());

            let enabled = FileSandboxConfig::sandboxed(vec![PathBuf::from("/data")]);
            assert!(enabled.security_warning().is_none());
        }

        #[test]
        fn test_deployment_mode_defaults() {
            let embedded = FileSandboxConfig::default_for_mode(DeploymentMode::Embedded);
            assert!(!embedded.enabled);

            let server = FileSandboxConfig::default_for_mode(DeploymentMode::Server);
            assert!(server.enabled);
            assert!(!server.allowed_paths.is_empty());
        }
    }
}

#[cfg(test)]
mod cloud_config_tests {
    use super::*;
    use std::collections::HashMap;

    fn lookup(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let map: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        move |k| map.get(k).cloned()
    }

    #[test]
    fn debug_redacts_every_secret() {
        let configs = [
            CloudStorageConfig::S3 {
                bucket: "b".into(),
                region: Some("r".into()),
                endpoint: Some("http://e".into()),
                access_key_id: Some("AKIDVISIBLE".into()),
                secret_access_key: Some("s3secretvalue".into()),
                session_token: Some("s3tokenvalue".into()),
                virtual_hosted_style: false,
            },
            CloudStorageConfig::Gcs {
                bucket: "g".into(),
                service_account_path: Some("/sa.json".into()),
                service_account_key: Some("gcskeyvalue".into()),
            },
            CloudStorageConfig::Azure {
                container: "c".into(),
                account: "acct".into(),
                access_key: Some("azkeyvalue".into()),
                sas_token: Some("sv=1&sig=azsasvalue".into()),
            },
        ];
        for cfg in &configs {
            let text = format!("{cfg:?}");
            for secret in [
                "s3secretvalue",
                "s3tokenvalue",
                "gcskeyvalue",
                "azkeyvalue",
                "azsasvalue",
            ] {
                assert!(!text.contains(secret), "{text}");
            }
            assert!(
                text.contains("\"b\"") || text.contains("\"g\"") || text.contains("\"c\""),
                "{text}"
            );
        }
    }

    #[test]
    fn azure_from_env_errors_instead_of_panicking() {
        let err = CloudStorageConfig::azure_from_env_with("c", lookup(&[])).unwrap_err();
        assert!(err.to_string().contains("AZURE_STORAGE_ACCOUNT"), "{err}");
        let cfg =
            CloudStorageConfig::azure_from_env_with("c", lookup(&[("AZURE_STORAGE_ACCOUNT", "a")]))
                .unwrap();
        assert!(matches!(cfg, CloudStorageConfig::Azure { account, .. } if account == "a"));
    }

    #[test]
    fn s3_from_env_prefers_the_s3_specific_endpoint() {
        let cfg = CloudStorageConfig::s3_from_env_with(
            "b",
            lookup(&[
                ("AWS_ENDPOINT_URL", "http://generic"),
                ("AWS_ENDPOINT_URL_S3", "http://s3-specific"),
            ]),
        );
        assert!(
            matches!(&cfg, CloudStorageConfig::S3 { endpoint: Some(e), .. } if e == "http://s3-specific"),
            "{cfg:?}"
        );
        let cfg = CloudStorageConfig::s3_from_env_with(
            "b",
            lookup(&[("AWS_VIRTUAL_HOSTED_STYLE_REQUEST", "true")]),
        );
        assert!(
            matches!(
                &cfg,
                CloudStorageConfig::S3 {
                    virtual_hosted_style: true,
                    ..
                }
            ),
            "{cfg:?}"
        );
    }

    #[test]
    fn to_url_uses_the_object_store_azure_convention() {
        let cfg = CloudStorageConfig::Azure {
            container: "cont".into(),
            account: "acct".into(),
            access_key: None,
            sas_token: None,
        };
        assert_eq!(cfg.to_url(), "az://cont");
    }
}

#[cfg(test)]
mod plugin_limit_tests {
    use super::*;

    #[test]
    fn each_limit_of_zero_refuses_the_config() {
        let zero = [
            PluginLimits {
                call_timeout: Some(Duration::from_micros(999)),
                ..PluginLimits::default()
            },
            PluginLimits {
                fuel_per_call: Some(0),
                ..PluginLimits::default()
            },
            PluginLimits {
                max_memory_bytes: Some(0),
                ..PluginLimits::default()
            },
            PluginLimits {
                max_output_bytes: Some(0),
                ..PluginLimits::default()
            },
            PluginLimits {
                max_call_depth: Some(0),
                ..PluginLimits::default()
            },
            PluginLimits {
                max_concurrent_calls: Some(0),
                ..PluginLimits::default()
            },
        ];
        for plugin_limits in zero {
            let limit = plugin_limits.zero_limit().expect("one limit is zero");
            let config = UniConfig {
                plugin_limits,
                ..UniConfig::default()
            };
            let (field, message) = config.unsupported_option().expect("refused");
            assert_eq!(field, "plugin_limits");
            assert!(message.contains(limit), "{message}");
        }
        assert_eq!(PluginLimits::default().zero_limit(), None);

        let config = UniConfig {
            plugin_runtime_limits: PluginRuntimeLimits {
                extism: RuntimeLimits {
                    max_output_bytes: LimitOverride::Set(0),
                    ..RuntimeLimits::default()
                },
                ..PluginRuntimeLimits::default()
            },
            ..UniConfig::default()
        };
        let (field, message) = config.unsupported_option().expect("refused");
        assert_eq!(field, "plugin_runtime_limits");
        assert!(message.contains("extism.max_output_bytes"), "{message}");
    }

    /// The interval of a task that is turned off is not read, so it is not
    /// refused; that of any other is, by the name of its option.
    #[test]
    fn an_interval_no_timer_can_keep_is_refused_while_its_task_is_on() {
        type Set = fn(&mut UniConfig, Duration);
        type Off = fn(&mut UniConfig);
        let options: [(&str, Set, Off); 4] = [
            (
                "auto_flush_interval",
                |c, d| c.auto_flush_interval = Some(d),
                |c| c.auto_flush_interval = None,
            ),
            (
                "compaction.check_interval",
                |c, d| c.compaction.check_interval = d,
                |c| c.compaction.enabled = false,
            ),
            (
                "fork_sweeper_interval",
                |c, d| c.fork_sweeper_interval = d,
                |c| c.disable_fork_sweeper = true,
            ),
            (
                "fork_index_builder_interval",
                |c, d| c.fork_index_builder_interval = d,
                |c| c.disable_fork_index_builder = true,
            ),
        ];
        for (name, set, off) in options {
            for bad in [Duration::ZERO, LONGEST_WAIT + Duration::from_nanos(1)] {
                let mut config = UniConfig::default();
                set(&mut config, bad);
                let (field, message) = config.unsupported_option().expect(name);
                assert_eq!(field, name);
                assert!(message.contains(name), "{message}");
                off(&mut config);
                assert_eq!(config.unsupported_option(), None, "{name} is off");
            }
            for good in [Duration::from_nanos(1), LONGEST_WAIT] {
                let mut config = UniConfig::default();
                set(&mut config, good);
                assert_eq!(config.unsupported_option(), None, "{name} = {good:?}");
            }
        }
    }

    #[test]
    fn a_runtime_inherits_lifts_or_replaces_each_limit() {
        let database = PluginLimits {
            call_timeout: Some(Duration::from_secs(5)),
            fuel_per_call: Some(10),
            max_memory_bytes: Some(20),
            max_output_bytes: Some(30),
            max_call_depth: Some(40),
            max_concurrent_calls: None,
        };
        assert_eq!(RuntimeLimits::default().over(&database), database);
        let runtime = RuntimeLimits {
            call_timeout: LimitOverride::Set(Duration::from_secs(60)),
            fuel_per_call: LimitOverride::Lift,
            max_memory_bytes: LimitOverride::set_or_lift(None),
            max_output_bytes: LimitOverride::set_or_lift(Some(31)),
            max_call_depth: LimitOverride::Inherit,
            max_concurrent_calls: LimitOverride::Set(2),
        };
        assert_eq!(
            runtime.over(&database),
            PluginLimits {
                call_timeout: Some(Duration::from_secs(60)),
                fuel_per_call: None,
                max_memory_bytes: None,
                max_output_bytes: Some(31),
                max_call_depth: Some(40),
                max_concurrent_calls: Some(2),
            }
        );
    }
}
