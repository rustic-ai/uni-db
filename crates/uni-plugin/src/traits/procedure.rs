//! Cypher procedure plugins — `CALL ... YIELD ...`.
//!
//! Procedures differ from scalar functions in three ways: they can perform
//! writes, they return streams of rows (`YIELD a, b, c`), and they may
//! take optional input streams (`CALL ... { } IN TRANSACTIONS OF N`).

use std::any::Any;
use std::time::Duration;

use arrow_schema::Field;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::logical_expr::ColumnarValue;
use datafusion::scalar::ScalarValue;
use smol_str::SmolStr;

use crate::capability::SideEffects;
use crate::errors::FnError;
use crate::traits::connector::Principal;
use crate::traits::scalar::ArgType;

/// A Cypher procedure plugin — `CALL uni.foo.bar(args) YIELD ...`.
///
/// Procedures return a stream of `RecordBatch`es; the host attaches the
/// stream to the surrounding query plan via a `ProcedureCallExec` node.
pub trait ProcedurePlugin: Send + Sync {
    /// Static signature.
    fn signature(&self) -> &ProcedureSignature;

    /// Invoke the procedure with the given arguments and execution context.
    ///
    /// The returned stream is consumed lazily by downstream `YIELD`. The
    /// procedure is responsible for cooperatively yielding to the executor
    /// (no long blocking calls; use `tokio::task::yield_now` between batches).
    ///
    /// # Errors
    ///
    /// Returns [`FnError`] if the procedure cannot start (validation
    /// failure, capability check). Errors raised *during* stream production
    /// are signaled via `Err` items in the stream.
    fn invoke(
        &self,
        ctx: ProcedureContext<'_>,
        args: &[ColumnarValue],
    ) -> Result<SendableRecordBatchStream, FnError>;
}

/// Static signature of a procedure.
#[derive(Clone, Debug)]
pub struct ProcedureSignature {
    /// Named arguments, in declaration order.
    pub args: Vec<NamedArgType>,
    /// Schema of the `YIELD` columns.
    pub yields: Vec<Field>,
    /// Mode declaration — drives capability requirements.
    pub mode: ProcedureMode,
    /// What stored graph data a call reads, for the policies that keep a
    /// principal from a label or an edge type (see [`GraphReads`]).
    pub reads: GraphReads,
    /// Declared side-effects. `Writes` requires a writing mode (refused at
    /// registration with `Read`); `ExternalIo` refuses the procedure in
    /// `ASSUME` bodies and session-level Locy programs (see [`SideEffects`]).
    pub side_effects: SideEffects,
    /// Optional retry contract for atomic / CAS-style procedures.
    pub retry_contract: Option<RetryContract>,
    /// Optional batch-input shape for `CALL { } IN TRANSACTIONS OF N`.
    pub batch_input: Option<BatchInputShape>,
    /// Markdown docs surfaced via `uni.plugin.help`.
    pub docs: String,
}

/// What stored graph data a procedure reads by itself.
///
/// The host asks an `AuthzPolicy` about the labels and edge types a statement
/// touches. It sees those of a pattern; those a procedure reads it knows only
/// from this declaration and from [`NamedArgType::names`]. There is no
/// default: a procedure that reads the graph and declares [`Self::Nothing`]
/// lets a principal read labels a policy keeps from it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GraphReads {
    /// No stored vertex or edge: a function of the arguments.
    Nothing,
    /// Stored data this signature does not list: the procedure runs Cypher the
    /// host judges as statements of their own, or reads in a way the host
    /// cannot see. A call asks a policy nothing by itself; what is kept of its
    /// result (a stored projection) counts as read from every label and every
    /// edge type.
    Unlisted,
    /// Only what the arguments declared with [`ArgNames`] name. An omitted,
    /// `null` or empty one means every label (or edge type).
    Named,
    /// Any vertex or edge, whatever the arguments: judged as every label and
    /// every edge type.
    Everything,
}

/// What the value of a procedure argument names, for authorization.
///
/// A value known when the statement is parsed joins the statement's own
/// request; any other is judged when the call runs, before the procedure is
/// invoked.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ArgNames {
    /// Nothing: plain data.
    Nothing,
    /// A vertex label or a list of them. A map is a projection
    /// ([`Self::GraphRef`]).
    Labels,
    /// An edge type or a list of them.
    EdgeTypes,
    /// An index, and through it the label or edge type it covers.
    Index,
    /// A constraint, and through it the label or edge type it covers.
    Constraint,
    /// A projection map: `nodeLabels`, `edgeTypes` / `relationshipTypes`,
    /// `name`, `scopes`. Its `nodeQuery` / `edgeQuery` are statements of the
    /// caller's, judged when they run.
    GraphRef,
    /// The name of a stored projection, and through it what it was built
    /// from.
    Projection,
}

/// Named procedure argument.
#[derive(Clone, Debug)]
pub struct NamedArgType {
    /// Argument name (as `CALL fn(name => value)`).
    pub name: SmolStr,
    /// Argument type.
    pub ty: ArgType,
    /// What the argument's value names in the catalog (see [`ArgNames`]).
    pub names: ArgNames,
    /// Default value if omitted at call site.
    pub default: Option<ScalarValue>,
    /// Human-readable description.
    pub doc: String,
}

impl NamedArgType {
    /// The optional trailing projection-config argument every GraphCompute
    /// algorithm accepts (`{nodeLabels, edgeTypes, projectAll, ...}`).
    ///
    /// Guest-loader algorithm signatures append this so `coerce_config_json`
    /// accounts for the config object the CALL convention places *after* the
    /// guest's own arguments — the adapter strips it back off (via
    /// `GraphProjectionSpec::take_from_args`) before invoking the guest. Without
    /// it, declaring any typed `args` would reject every scoped CALL as having
    /// one argument too many. Mirrors the first-party `gcpagerank` provider's
    /// trailing `config` arg; opaque (`CypherValue`) and defaulted (`Null`) so it
    /// is always optional and accepts any projection object.
    #[must_use]
    pub fn projection_config() -> Self {
        Self {
            name: "config".into(),
            ty: ArgType::CypherValue,
            names: ArgNames::GraphRef,
            default: Some(ScalarValue::Null),
            doc: "Optional {nodeLabels, edgeTypes, projectAll, ...} projection config.".to_owned(),
        }
    }
}

/// Procedure-mode declaration.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum ProcedureMode {
    /// Read-only; requires `Capability::Procedure`.
    Read,
    /// May mutate graph; requires `Capability::Procedure + ProcedureWrites`.
    Write,
    /// May issue DDL; requires `Capability::Procedure + ProcedureSchema`.
    Schema,
    /// Administrative; requires `Capability::Procedure + ProcedureDbms`.
    Dbms,
}

impl ProcedureMode {
    /// The mode a manifest or declaration names, in any case.
    ///
    /// `None` for an unknown name. Refuse it: taken for [`Self::Read`], a
    /// misspelled `write` would need less than it asked for.
    ///
    /// # Examples
    ///
    /// ```
    /// use uni_plugin::traits::procedure::ProcedureMode;
    ///
    /// assert_eq!(ProcedureMode::from_name("WRITE"), Some(ProcedureMode::Write));
    /// assert_eq!(ProcedureMode::from_name("wirte"), None);
    /// ```
    #[must_use]
    pub fn from_name(name: &str) -> Option<Self> {
        match name.trim().to_ascii_lowercase().as_str() {
            "read" => Some(Self::Read),
            "write" => Some(Self::Write),
            "schema" => Some(Self::Schema),
            "dbms" => Some(Self::Dbms),
            _ => None,
        }
    }

    /// The capability this mode needs on top of
    /// [`Capability::Procedure`](crate::Capability::Procedure).
    #[must_use]
    pub fn required_capability(self) -> Option<crate::Capability> {
        match self {
            Self::Read => None,
            Self::Write => Some(crate::Capability::ProcedureWrites),
            Self::Schema => Some(crate::Capability::ProcedureSchema),
            Self::Dbms => Some(crate::Capability::ProcedureDbms),
        }
    }
}

/// Retry contract for procedures with optimistic-CAS semantics.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum RetryContract {
    /// Host will re-run the procedure on retryable conflict up to
    /// `max_retries` times.
    Atomic {
        /// Maximum retry count before giving up.
        max_retries: u32,
    },
}

/// Shape of an optional input stream for `CALL { } IN TRANSACTIONS OF N`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum BatchInputShape {
    /// Plain rows; the host batches them into N-row groups.
    Rows,
}

/// Marker trait for the host's procedure execution facilities.
///
/// Concrete hosts (such as `uni-query`'s `QueryProcedureHost`) implement
/// this and expose typed accessors on the concrete type. Plugins
/// downcast through [`ProcedureHost::as_any`] when they need
/// host-specific facilities (snapshot, schema manager, vector search,
/// algorithm registry). The trait is intentionally tiny — adding a new
/// host accessor does NOT touch the plugin ABI.
///
/// The proposal-spec `session: &Session` / `tx: Option<&Transaction>`
/// fields land in M6 once the public `Session` trait stabilizes; until
/// then the host pointer is the interim bridge for in-tree built-ins.
pub trait ProcedureHost: Send + Sync + Any {
    /// Returns the host as a downcastable `&dyn Any`.
    fn as_any(&self) -> &dyn Any;
}

/// Per-call context passed to [`ProcedurePlugin::invoke`].
///
/// Carries an optional host pointer (for in-tree built-ins that need
/// snapshot / schema / algorithm access), an optional principal (for
/// capability gating), and an optional wall-clock deadline. All fields
/// are `Option` so pure procedures and unit tests can construct a
/// context with [`ProcedureContext::default`].
#[derive(Default)]
#[non_exhaustive]
pub struct ProcedureContext<'a> {
    /// Host services pointer; `None` in pure procedure tests.
    pub host: Option<&'a dyn ProcedureHost>,
    /// Optional wall-clock deadline for the procedure invocation.
    pub deadline: Option<Duration>,
    /// Authenticated principal, if any.
    pub principal: Option<&'a Principal>,
    /// The calling session's own plugin registry (its session-scoped
    /// plugins), if any. A procedure that runs Cypher on the caller's behalf
    /// passes it on, with the principal and the deadline, so that Cypher
    /// resolves the same plugins the caller's statement does.
    pub session_registry: Option<std::sync::Arc<crate::PluginRegistry>>,
    /// Lifetime marker. The plugin ABI keeps `'a` exposed so future
    /// fields (session / transaction) can borrow without a breaking
    /// change.
    pub _marker: std::marker::PhantomData<&'a ()>,
}

impl<'a> ProcedureContext<'a> {
    /// Construct a context with every field set to `None`.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Attach a host pointer.
    #[must_use]
    pub fn with_host(mut self, host: &'a dyn ProcedureHost) -> Self {
        self.host = Some(host);
        self
    }

    /// Attach a wall-clock deadline.
    #[must_use]
    pub fn with_deadline(mut self, deadline: Duration) -> Self {
        self.deadline = Some(deadline);
        self
    }

    /// Attach an authenticated principal.
    #[must_use]
    pub fn with_principal(mut self, principal: &'a Principal) -> Self {
        self.principal = Some(principal);
        self
    }

    /// Attach the calling session's own plugin registry.
    #[must_use]
    pub fn with_session_registry(
        mut self,
        registry: std::sync::Arc<crate::PluginRegistry>,
    ) -> Self {
        self.session_registry = Some(registry);
        self
    }
}

impl std::fmt::Debug for ProcedureContext<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProcedureContext")
            .field("host", &self.host.map(|_| "<host>"))
            .field("deadline", &self.deadline)
            .field("principal", &self.principal)
            .field(
                "session_registry",
                &self.session_registry.as_ref().map(|_| "<registry>"),
            )
            .finish()
    }
}

/// Checks one row a script procedure returned as a key-to-value map.
///
/// `absent` names the declared yields row `row` has no key for, `undeclared` a
/// key of it that no yield declares. Leaving a yield out means NULL; a row
/// that does so while carrying an undeclared key has misspelled a yield, and
/// reading it as NULL would drop the value the procedure returned.
///
/// # Errors
///
/// [`FnError::CODE_TYPE_COERCION`] naming the procedure, the row, the absent
/// yields and the undeclared key.
pub fn check_yield_row(
    procedure: &str,
    row: usize,
    absent: &[&str],
    undeclared: Option<&str>,
) -> Result<(), FnError> {
    match undeclared {
        Some(key) if !absent.is_empty() => Err(FnError::new(
            FnError::CODE_TYPE_COERCION,
            format!(
                "procedure `{procedure}`: row {row} has no value for the declared yield(s) {} \
                 but a key `{key}` that no yield declares",
                absent
                    .iter()
                    .map(|name| format!("`{name}`"))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        )),
        _ => Ok(()),
    }
}
