// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

use crate::core::names::{NameKind, did_you_mean, may_show};
use std::path::PathBuf;
use thiserror::Error;

#[derive(Debug, Error)]
#[non_exhaustive]
pub enum UniError {
    #[error("Database not found: {path}")]
    NotFound { path: PathBuf },

    #[error("Schema error: {message}")]
    Schema { message: String },

    #[error("Parse error: {message}")]
    Parse {
        message: String,
        position: Option<usize>,
        line: Option<usize>,
        column: Option<usize>,
        context: Option<String>,
    },

    #[error("Query error: {message}")]
    Query {
        message: String,
        query: Option<String>,
    },

    #[error("Transaction error: {message}")]
    Transaction { message: String },

    #[error("Transaction conflict: {message}")]
    TransactionConflict { message: String },

    #[error("Transaction already completed")]
    TransactionAlreadyCompleted,

    /// A previous statement in this transaction failed, marking it rollback-only.
    ///
    /// Once any statement returns an error, the transaction is poisoned: it has
    /// possibly half-applied rows in its private buffer, so it is no longer
    /// committable (rollback-only semantics). All further statements
    /// and `commit()` are rejected with this error; only `rollback()` (or drop)
    /// succeeds, discarding the partial writes. Start a fresh transaction to
    /// retry. If a restore or the change of a property replaced the state of the
    /// store meanwhile, that error ([`Self::StoreRestored`]) comes instead.
    #[error(
        "Transaction is rollback-only: a previous statement failed; the transaction can no longer be committed and must be rolled back"
    )]
    TransactionRollbackOnly,

    /// Operation not supported on read-only database
    #[error("Operation '{operation}' not supported on read-only database")]
    ReadOnly { operation: String },

    /// Another handle holds the store open for writing.
    #[error(
        "The store at {store} is open for writing elsewhere ({holder}). Close that handle, open \
         this one read-only, or wait for its lease to expire."
    )]
    StoreLocked { store: String, holder: String },

    /// A WAL holds commits from an earlier writer of the store, made against
    /// a state another writer has since moved on from. Replaying them would
    /// corrupt the store.
    #[error(
        "The WAL at {wal} belongs to an earlier writer of {store}: another writer (or a copy \
         of this directory) has opened the store since, so its {segments} segment(s) may hold \
         commits that were never flushed and cannot be replayed safely. Some may be flushed \
         already (a flush whose WAL cleanup was cut short). Open with `set_aside_stale_wal()` \
         to move them to wal_set_aside/ and open the store as it is."
    )]
    StaleWal {
        store: String,
        wal: String,
        segments: usize,
    },

    /// This handle may no longer write: its lease was lost or it was closed.
    #[error("This handle can no longer write to the store: {reason}")]
    WriterFenced { reason: String },

    /// Label not found in schema
    #[error("Label '{label}' not found in schema{}", did_you_mean(.similar.as_deref()))]
    LabelNotFound {
        label: String,
        /// The declared label it differs from only in case.
        similar: Option<String>,
    },

    /// Edge type not found in schema
    #[error("Edge type '{edge_type}' not found in schema{}", did_you_mean(.similar.as_deref()))]
    EdgeTypeNotFound {
        edge_type: String,
        /// The known edge type it differs from only in case.
        similar: Option<String>,
    },

    /// Property not found on node/edge
    #[error("Property '{property}' not found on {entity_type} with label '{label}'")]
    PropertyNotFound {
        property: String,
        entity_type: String, // "node" or "edge"
        label: String,
    },

    /// Index not found
    #[error("Index '{index}' not found")]
    IndexNotFound { index: String },

    /// Snapshot not found.
    ///
    /// The display carries a tag and the JSON-encoded id (stable text; the
    /// typed error itself crosses the executor as an error source, see
    /// [`UniError::recover`]).
    #[error(
        "{SNAPSHOT_NOT_FOUND_TAG}{}: Snapshot '{snapshot_id}' not found",
        serde_json::to_string(snapshot_id).unwrap_or_default()
    )]
    SnapshotNotFound { snapshot_id: String },

    /// A query or Locy evaluation was refused for exceeding a memory budget.
    ///
    /// Covers the per-query operator pool (`max_query_memory`), the
    /// result-size estimate, and a Locy relation's `max_derived_bytes`.
    /// `message` keeps the refusing layer's own text — which operator or rule
    /// asked, and for how much — since the budget alone does not locate it.
    #[error("Query exceeded memory limit of {limit_bytes} bytes: {message}")]
    MemoryLimitExceeded { limit_bytes: usize, message: String },

    #[error("Database is locked by another process")]
    DatabaseLocked,

    #[error("Operation timed out after {timeout_ms}ms")]
    Timeout { timeout_ms: u64 },

    /// A `=~` match needed more backtracking steps than the limit allows.
    ///
    /// Patterns with look-around, backreferences, atomic groups, possessive
    /// quantifiers and a few other constructs (`\b`, `\X`, `\b{g}`, `(?c)`)
    /// run on a backtracking matcher, which can take exponential
    /// time on some inputs. It stops after `limit` steps
    /// (`UniConfig::regex_backtrack_limit`) instead of running away; Java has
    /// no such limit, so the query fails where a Java matcher would keep searching.
    #[error(
        "Regex backtrack limit of {limit} steps exceeded by pattern '{pattern}'; \
         simplify the pattern or raise UniConfig::regex_backtrack_limit"
    )]
    RegexBacktrackLimit { pattern: String, limit: usize },

    /// A Locy program stopped before reaching its least fixed point because it
    /// exceeded its wall-clock `timeout` or its `max_iterations` cap.
    ///
    /// This is the default outcome of an over-budget evaluation: partial results
    /// are *not* returned silently. The boxed [`LocyIncomplete`] carries the
    /// diagnostics (which rules were skipped, which complement rules are now
    /// unsound, how far evaluation got). The partial facts themselves are not
    /// embedded here — to recover them, re-run with `allow_partial` set, which
    /// returns `Ok` with the partial result instead of this error.
    #[error("Locy evaluation incomplete: {detail}")]
    LocyIncomplete { detail: Box<LocyIncomplete> },

    /// A Locy model a rule invokes declares `CALIBRATION <method>` (not
    /// `none`), and the classifier registered under its name carries no
    /// calibrator of that method (or for `conformal(alpha)`, not that alpha),
    /// or none is registered. Raised before any rule is evaluated: the
    /// declaration promises calibrated probabilities, and a bare classifier
    /// would ship raw ones.
    #[error(
        "{}",
        model_calibration_not_registered_message(model, declared, registered)
    )]
    ModelCalibrationNotRegistered {
        /// The `CREATE MODEL` name.
        model: String,
        /// The declared method, as written (`platt_scaling`, `conformal(0.1)`).
        declared: String,
        /// What the registry holds under the name instead.
        registered: String,
    },

    /// A GraphCompute invocation stopped before producing a complete result
    /// because it exceeded its wall-clock deadline, its convergence-iteration
    /// cap, or its native-work budget.
    ///
    /// Like [`UniError::LocyIncomplete`], this is the *default* outcome of an
    /// over-budget run: partial output is never returned silently (GraphCompute
    /// proposal §5.2). The boxed [`GraphComputeIncomplete`] distinguishes
    /// `Timeout` (too slow) from `IterationLimit` (did not converge) from
    /// `Exhausted` (hit the native-work meter), so a caller can pick the right
    /// remedy. To recover an anytime partial result, re-run with `allow_partial`.
    #[error("GraphCompute invocation incomplete: {detail}")]
    GraphComputeIncomplete { detail: Box<GraphComputeIncomplete> },

    /// A value had the wrong type.
    ///
    /// Two shapes reach this variant. Value conversions fill both fields
    /// (`expected: "Int32"`, `actual: "Float"`). The query layer instead
    /// classifies an engine message containing `TypeError:` and carries it
    /// whole in `expected`, with `actual` empty; that form displays as the
    /// message alone, rather than `expected <message>, got ` with nothing
    /// after "got".
    #[error("{}", type_error_display(expected, actual))]
    Type { expected: String, actual: String },

    #[error("Constraint violation: {message}")]
    Constraint { message: String },

    /// A transaction was aborted at commit because a concurrent transaction
    /// committed a conflicting write since this transaction began (optimistic
    /// concurrency control). The transaction may be safely retried.
    #[error("Serialization conflict: {message}")]
    SerializationConflict { message: String },

    /// A transaction was aborted at commit because a concurrent transaction
    /// committed a row with the same unique key (serializable MERGE). The
    /// transaction may be safely retried, which will observe the existing row.
    #[error("Constraint conflict: {message}")]
    ConstraintConflict { message: String },

    #[error("Storage error: {message}")]
    Storage {
        message: String,
        #[source]
        source: Option<Box<dyn std::error::Error + Send + Sync>>,
    },

    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    #[error("Internal error: {0}")]
    Internal(#[from] anyhow::Error),

    #[error("Invalid identifier '{name}': {reason}")]
    InvalidIdentifier { name: String, reason: String },

    #[error("Label '{label}' already exists")]
    LabelAlreadyExists { label: String },

    #[error("Edge type '{edge_type}' already exists")]
    EdgeTypeAlreadyExists { edge_type: String },

    #[error("Permission denied: {action}")]
    PermissionDenied { action: String },

    #[error("Argument '{arg}' is invalid: {message}")]
    InvalidArgument { arg: String, message: String },

    /// Write context (transaction, bulk writer, or appender) is already active on session.
    #[error("A write context is already active on session '{session_id}'")]
    WriteContextAlreadyActive {
        session_id: String,
        hint: &'static str,
    },

    /// Transaction commit timed out waiting for the global writer lock.
    #[error("Transaction '{tx_id}' commit timed out")]
    CommitTimeout { tx_id: String, hint: &'static str },

    /// A `FOR UPDATE` pessimistic row lock could not be acquired within the
    /// deadline — the holder is another live transaction (contention or a
    /// lock-ordering deadlock). Unlike a plain [`UniError::Timeout`] (a slow
    /// operation that would just time out again), this is transient: a fresh
    /// transaction can retry and win the lock once the holder releases it, so
    /// it is classified retriable. See `is_retriable`.
    #[error("FOR UPDATE lock acquisition timed out after {timeout_ms}ms")]
    LockTimeout { timeout_ms: u64 },

    /// Transaction exceeded its deadline.
    #[error("Transaction '{tx_id}' expired")]
    TransactionExpired { tx_id: String, hint: &'static str },

    /// Operation was cancelled via a cancellation token.
    #[error("Operation cancelled")]
    Cancelled,

    /// Derived facts are stale relative to the current database version.
    #[error("Derived facts are stale: version gap is {version_gap}")]
    StaleDerivedFacts { version_gap: u64 },

    /// A Locy rule conflict was detected during transaction commit rule promotion.
    #[error("Rule conflict: rule '{rule_name}' conflicts during promotion")]
    RuleConflict { rule_name: String },

    /// A session hook rejected the operation.
    #[error("Hook rejected: {message}")]
    HookRejected { message: String },

    /// A plugin install, reload or removal was refused.
    ///
    /// `reason` says which check refused it (stable across releases, see
    /// [`PluginRefusal::as_str`]); `message` says why and what to do instead.
    /// Nothing of a refused install or reload is registered, and a refused
    /// reload or removal leaves the installed plugin as it was.
    #[error("plugin '{plugin}' refused ({reason}): {message}")]
    PluginRefused {
        plugin: String,
        reason: PluginRefusal,
        message: String,
    },

    /// A call into a guest plugin went over one of its limits and was stopped.
    ///
    /// The limits come from `UniConfig::plugin_limits`, the load call and the
    /// plugin's manifest, whichever is lowest; `message` gives the value in
    /// force. The statement fails, and one that writes leaves its transaction
    /// rollback-only. Running the same call again fails the same way, except
    /// for [`PluginLimit::ConcurrentCalls`].
    #[error("plugin '{plugin}' exceeded its {limit} limit: {message}")]
    PluginLimitExceeded {
        plugin: String,
        limit: PluginLimit,
        message: String,
    },

    /// A synchronous trigger returned `TriggerOutcome::Reject` (or `Err`)
    /// during a `BeforeMutation` / `BeforeCommit` phase, aborting commit.
    #[error("Trigger '{trigger}' rejected commit: {reason}")]
    TriggerRejected { trigger: String, reason: String },

    /// Authentication failed (M5i). Raised when
    /// `Uni::session_with_credentials` cannot find a matching
    /// `AuthProvider` or the matched provider rejects the credentials.
    #[error("Authentication failed: {reason}")]
    AuthenticationFailed {
        /// Human-readable failure reason.
        reason: String,
    },

    /// An `AuthzPolicy::check` returned `Decision::Deny` for the
    /// current principal (M5i).
    #[error("Authorization denied: {reason}")]
    AuthorizationDenied {
        /// Reason from the deciding policy.
        reason: String,
    },

    /// A write was attempted against an ephemeral (transient, in-query)
    /// node or edge — i.e. one whose `Vid` / `Eid` has the
    /// `EPHEMERAL_BIT` set. Ephemeral entities are return-only
    /// projections; SET / DELETE / MERGE against them must fail before
    /// they reach storage (M5g / proposal §4.13.1).
    #[error("Cannot mutate ephemeral {kind} {id}: ephemeral entities are return-only")]
    EphemeralWriteAttempt {
        /// `"node"` or `"edge"`.
        kind: &'static str,
        /// Transient id (bottom 63 bits) for diagnostic output.
        id: u64,
    },

    /// A bulk load is **committed** but `commit` could not finish publishing
    /// it in this process.
    ///
    /// The load passed its commit point (its durable publish marker), so it
    /// is decided: a background task retries the publish, with backoff, until
    /// it completes or the database shuts down, and otherwise the next open
    /// completes it, exactly once. Until then none of it is visible to readers
    /// of this database handle. **Do not retry the load** -- a retry would
    /// apply it twice. `load_id` is the load's id (`BulkWriter::load_id`);
    /// `Uni::bulk_load_applied` (or `Session::bulk_load_applied` on a fork)
    /// answers `true` for it.
    #[error(
        "Bulk load '{load_id}' is committed but its publish could not be finished by the \
         commit ({message}); it is completed in the background, or on the next open -- do \
         NOT retry it"
    )]
    BulkCommitIncomplete {
        /// The committed load's id.
        load_id: String,
        /// Why the in-process publish could not be finished.
        message: String,
    },

    /// Whether a bulk load reached its commit point is unknown: writing its
    /// publish marker failed in a way that may still have written it, and
    /// reading it back did not settle the question.
    ///
    /// The staged rows are kept. If the marker exists the next open completes
    /// the load; otherwise nothing of it is ever visible. Reopen the database,
    /// then check `Uni::bulk_load_applied(load_id)` before deciding to retry.
    #[error(
        "Bulk load '{load_id}': whether it committed is unknown ({message}); reopen the \
         database and check bulk_load_applied before retrying"
    )]
    BulkCommitOutcomeUnknown {
        /// The load's id.
        load_id: String,
        /// The marker write failure, and why reading it back did not decide.
        message: String,
    },

    /// The storage backend cannot stage a bulk load's rows invisibly until
    /// commit, so it cannot run one.
    ///
    /// A bulk load's isolation, abort and crash recovery all rest on staging
    /// (`StorageBackend::stages_invisibly`): without it every write would be
    /// visible as it lands, and the only undo would roll each table back by
    /// version, discarding whatever other writers committed to it meanwhile.
    /// Refused when the writer is built, before anything is written. Every
    /// Lance-backed database, primary or fork, stages.
    #[error("Bulk loading is not supported here: {reason}")]
    BulkLoadUnsupported {
        /// Why the backend cannot run a bulk load.
        reason: String,
    },

    /// An insert, append or flush of a bulk load failed (or was dropped) after
    /// it had taken rows, so the load can no longer be committed whole.
    ///
    /// The call that failed returned the cause; every later call on the load
    /// except `abort` returns this, `commit` and `finish` included. Nothing of
    /// the load is stored: its staged rows were discarded. Start a new load.
    #[error(
        "Bulk load '{load_id}' failed and cannot be committed ({reason}); nothing of it was \
         stored -- start a new load"
    )]
    BulkLoadFailed {
        /// The refused load's id.
        load_id: String,
        /// The failure that ended the load.
        reason: String,
    },

    /// A bulk load would write rows that a synchronous `BeforeMutation` /
    /// `BeforeCommit` trigger subscribes to.
    ///
    /// A bulk load's events are emitted only once the load is visible, past
    /// the point a before-trigger could veto it, so such a trigger cannot be
    /// honoured. The load is refused before the matching rows are staged (or,
    /// for a trigger registered mid-load, at commit), and nothing of it
    /// becomes visible. To load anyway, accepting that those triggers do not
    /// run for the load, opt in with `BulkWriterBuilder::skip_before_triggers`.
    #[error(
        "Bulk load refused: synchronous before-trigger '{trigger}' subscribes to {target}, and a \
         bulk load cannot be vetoed; opt in with skip_before_triggers(true) to load without it"
    )]
    BulkLoadBlockedByTrigger {
        /// The trigger that would have seen the load's rows.
        trigger: String,
        /// What the load writes that it subscribes to (`label 'A'` /
        /// `edge type 'R'`).
        target: String,
    },

    /// Fork with the given name does not exist in the registry.
    #[error("Fork '{name}' not found")]
    ForkNotFound { name: String },

    /// `session.fork(name).new_()` was called against an existing fork.
    #[error("Fork '{name}' already exists")]
    ForkAlreadyExists { name: String },

    /// The fork name is empty, all-whitespace, too long, or contains
    /// control characters. Names flow into the registry key and on-disk
    /// catalog, so they are validated before any state is created.
    #[error("Invalid fork name: {reason}")]
    ForkNameInvalid { reason: String },

    /// Phase-1 gate: writes through `forked_session.tx()` are blocked
    /// until Phase 2 lands. Reads, `locy()`, and admin paths work.
    #[error(
        "Writes on a forked session are not yet supported (Phase 2); reads, locy, and admin paths work"
    )]
    ForkWritesNotYetSupported,

    /// Drop refused because forked sessions are still alive on the fork.
    #[error("Fork '{name}' is held by {holder_count} live session(s); drop refused")]
    ForkInUse { name: String, holder_count: usize },

    /// Drop refused because a transaction has uncommitted mutations on the
    /// fork. Commit or roll back the transaction first, then retry drop.
    #[error("Fork '{name}' has uncommitted transaction state; commit or rollback first")]
    ForkInflightTx { name: String },

    /// Drop refused because the fork has pending async flushes that did
    /// not drain within `UniConfig::drop_fork_drain_timeout`. Either retry
    /// later (the streams will eventually complete) or raise the timeout.
    #[error("Fork '{name}' has pending flushes that did not drain within timeout")]
    PendingFlushTimeout { name: String },

    /// Registry on disk is malformed (corrupt JSON, missing required field, etc.).
    #[error("Fork registry is corrupt: {message}")]
    ForkCorruptRegistry { message: String },

    /// Drop refused because this fork has nested children. Use
    /// `drop_fork_cascade` to remove the whole subtree, or drop the
    /// children individually first.
    #[error(
        "Fork '{name}' has nested children {children:?}; use drop_fork_cascade or drop them first"
    )]
    ForkHasChildren { name: String, children: Vec<String> },

    /// Drop refused because the fork has tags (applied with `tag_fork`).
    ///
    /// A tag pins a version of the fork's branch, and a tagged branch cannot
    /// be deleted, so the drop is refused before anything is tombstoned.
    /// `name` is the tagged fork (for `drop_fork_cascade`, the first tagged
    /// node of the subtree) and `tags` its tag names. Untag the fork with
    /// `untag_fork`, then retry.
    #[error("Fork '{name}' has tags {tags:?}; untag it with untag_fork before dropping")]
    ForkTagged { name: String, tags: Vec<String> },

    /// Opening or reading a fork failed because files it needs are not where
    /// it looks for them.
    ///
    /// `state` says why: [`Damaged`](crate::ForkState::Damaged) (files are
    /// gone), [`Moved`](crate::ForkState::Moved) (the store was moved) or
    /// [`Copied`](crate::ForkState::Copied) (this store is a copy and its
    /// original lost files). `tables` are the tables concerned and `missing`
    /// the files with rows that are missing; `Damaged` with none means that
    /// only an index is missing. The primary graph and the fork's other tables
    /// still read. `Uni::check_forks` reports every table.
    #[error("{}", fork_damaged_text(.name, .state, .tables, .missing))]
    ForkDamaged {
        name: String,
        state: crate::ForkState,
        tables: Vec<String>,
        missing: usize,
    },

    /// `drop_fork_cascade` refused because at least one fork in the
    /// subtree has live sessions or in-flight transactions. No branch
    /// has been deleted yet — the cascade is atomic at the validation
    /// step. Resolve the blockers and retry.
    #[error("Fork subtree cannot be dropped: {blockers:?}")]
    ForkSubtreeInUse { blockers: Vec<String> },

    /// `Session::fork(name)` refused because the configured `max_forks`
    /// budget is at capacity. Drop existing forks (or wait for the
    /// sweeper to reap expired ones) and retry. Counts include Active,
    /// Pending, and Tombstoned entries.
    #[error("Fork budget exceeded: {current}/{max} forks; drop one or raise UniConfig::max_forks")]
    ForkBudgetExceeded { current: usize, max: usize },

    /// 2PC step on a fork lifecycle operation failed.
    ///
    /// `stage` names the step (`registry_pending`, `create_branch`,
    /// `registry_active`, `tombstone`, `delete_branch`, `registry_clear`,
    /// `backend_unsupported`, `recovery`, `restore_race`, `promote_lookup`,
    /// `check`) so recovery and humans can triage without parsing prose.
    /// `promote_lookup` means a promote could not find out what primary already holds and
    /// applied nothing. `restore_race` means a snapshot restore, or a rename
    /// or drop of a property, ran while the fork was being created; the create
    /// was rolled back and can be retried.
    #[error("Fork '{name}' lifecycle failed at stage '{stage}': {source}")]
    ForkLifecycle {
        name: String,
        stage: &'static str,
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    /// A statement references parameters that the caller did not supply.
    ///
    /// Raised for reads and writes alike, before any row is written, so a
    /// missing `$x` can no longer be stored as `NULL`. `names` lists the
    /// parameters by name, without the `$`. openCypher's `ParameterMissing`.
    #[error("{PARAMETER_MISSING_TAG}{}", names.join(", "))]
    ParameterMissing { names: Vec<String> },

    /// The operation cannot run in a transaction that holds uncommitted writes.
    ///
    /// Raised by operations whose effect is not transactional -- such as
    /// `uni.graph.project`, whose projection catalog is shared by every session
    /// and is not undone by a rollback -- and which would otherwise publish the
    /// transaction's uncommitted writes. Commit or roll back first, or run the
    /// operation outside the transaction.
    #[error(
        "'{operation}' cannot run in a transaction with uncommitted writes: {reason}; \
         commit or roll back first"
    )]
    UncommittedWritesInTransaction { operation: String, reason: String },

    /// Writes are stopped: the uncompacted flush generations reached the
    /// write throttle's hard limit while background compaction is disabled,
    /// so nothing would ever lower the count and a wait could only end in a
    /// timeout. Run `CALL uni.admin.compact()` (or `Uni::compact`) to resume
    /// writes, or enable compaction. Not retriable as is.
    #[error(
        "{WRITE_STALLED_TAG}l1_runs={l1_runs} hard_limit={hard_limit}: writes are stopped \
         because {l1_runs} uncompacted flush generations reached the hard limit of \
         {hard_limit} and background compaction is disabled; run CALL uni.admin.compact() \
         to resume writes"
    )]
    WriteStalled { l1_runs: usize, hard_limit: usize },

    /// A relationship's endpoint does not carry a label its declared edge type
    /// allows.
    ///
    /// An edge type declared with source or target labels accepts an endpoint
    /// only when the endpoint carries at least one of them. Raised when an
    /// edge is written (CREATE, MERGE, bulk insert, COPY FROM, fork promote)
    /// and when a `REMOVE` of a label would leave an existing edge violating
    /// its declaration. `endpoint` is `"source"` or `"target"`; `labels` are
    /// the endpoint's labels, `allowed` the declared ones, both without those
    /// the caller may not read. Made by [`UniError::edge_endpoint`].
    #[error(
        "{EDGE_ENDPOINT_TAG}{edge_type}|{endpoint}|{}|{}: edge type '{edge_type}' requires \
         its {endpoint} to carry {}, but it carries [{}]",
        labels.join(","), allowed.join(","), one_of(allowed), labels.join(", ")
    )]
    EdgeEndpointViolation {
        edge_type: String,
        endpoint: String,
        labels: Vec<String>,
        allowed: Vec<String>,
    },

    /// A property write (`SET` / `REMOVE`) on a relationship named endpoints
    /// or a type other than the stored ones.
    ///
    /// A relationship's endpoints and type are fixed when it is created; a
    /// property write rewrites its row but cannot move it. Raised when the
    /// relationship value a `SET` / `REMOVE` acts on -- a map carrying `_eid`,
    /// `_src`, `_dst` and `_type`, typically -- disagrees with the stored edge
    /// `eid`. `stored` and `requested` read `(src)-[:TYPE]->(dst)`, with vertex
    /// ids and the type name (`#<id>` when the schema cannot name it).
    #[error(
        "{EDGE_IDENTITY_TAG}{eid}|{stored}|{requested}: relationship {eid} is {stored}; a \
         property write cannot change its endpoints or type to {requested}"
    )]
    EdgeIdentityChange {
        eid: u64,
        stored: String,
        requested: String,
    },

    /// `restore_snapshot` refused because the database has forks.
    ///
    /// A restore rewinds the primary tables and the UID index that primary
    /// and every fork share, but not the forks' branches: a fork would keep
    /// data cut from the pre-restore primary and lose the UID entries it
    /// registered after the snapshot. So a restore runs only once every fork
    /// is fully dropped. `forks` names each fork the registry still holds,
    /// whatever its state (active, being created, or being dropped), sorted.
    /// Drop them with `drop_fork` (or `drop_fork_cascade` for a fork with
    /// children) and retry.
    #[error(
        "{RESTORE_BLOCKED_BY_FORKS_TAG}{}: restore_snapshot refused: the database has \
         forks [{}], and a restore does not rewind fork branches; drop them first \
         (drop_fork, or drop_fork_cascade for a fork with children)",
        serde_json::to_string(forks).unwrap_or_default(), forks.join(", ")
    )]
    RestoreBlockedByForks { forks: Vec<String> },

    /// `restore_snapshot` refused because of what runs beside it: an open
    /// transaction, a bulk load that is publishing, or an earlier flush that
    /// failed. Nothing was restored; `reason` says what to end first.
    #[error("{RESTORE_BLOCKED_TAG}restore_snapshot refused: {reason}")]
    RestoreBlocked { reason: String },

    /// A snapshot was restored, or a property renamed or dropped, since the
    /// statement, transaction or bulk load began.
    ///
    /// Either replaces the state it was reading, or writing to, so it ends
    /// with this error rather than mix two states. Nothing of it was applied.
    /// Begin it again, on the state that is served now, if it still applies
    /// there.
    #[error(
        "{STORE_RESTORED_TAG}a snapshot was restored, or a property renamed or dropped, since \
         this statement, transaction or bulk load began, and the state it began in is gone; \
         nothing of it was applied, begin it again"
    )]
    StoreRestored,

    /// `ALTER ... RENAME PROPERTY` or `DROP PROPERTY` refused because of what
    /// uses the property, or the new name.
    ///
    /// Raised before the catalog or storage changes. `entity` is the label or
    /// edge type, `change` is `"rename"`, `"drop"` or `"declare"`, and `blockers` names
    /// everything in the way: indexes, constraints and generated columns on
    /// the property, forks, another label that declares the property for the
    /// same nodes, rows that hold the new name already. Drop or change those,
    /// then retry.
    ///
    /// A declaration (`"declare"`) is refused like this while an open
    /// transaction or pinned session reads a value, replaced since, that the
    /// declared type cannot hold.
    #[error(
        "{PROPERTY_CHANGE_BLOCKED_TAG}cannot {change} property '{property}' of '{entity}': {}",
        blockers.join("; ")
    )]
    PropertyChangeBlocked {
        entity: String,
        property: String,
        change: &'static str,
        blockers: Vec<String>,
    },

    /// A property declaration refused because values the entity already holds
    /// cannot be stored in the declared type.
    ///
    /// Raised before the catalog or storage changes. Declaring the property
    /// would move those values (schemaless data in the main vertex table or
    /// the `overflow_json` blob) into a typed column, and a value that the
    /// write path would refuse for that type would read back as NULL there.
    /// Values of deleted rows, and values replaced since, do not count.
    /// The rule is the write path's: whatever a `CREATE`/`SET` of the declared
    /// property would accept (including its widenings and coercions, such as
    /// `Int` into a float column or a temporal string into a temporal column)
    /// is accepted here too. See [`DeclaredTypeConflict`] for the payload.
    #[error(
        "{DECLARED_TYPE_CONFLICT_TAG}{}: cannot declare {}.{} as {}: {} existing value(s) \
         cannot be stored as {} (e.g. {} holds {}); convert or remove them first",
        serde_json::json!([
            detail.entity,
            detail.property,
            detail.declared,
            detail.count,
            detail.example_id,
            detail.example_value
        ]),
        detail.entity,
        detail.property,
        detail.declared,
        detail.count,
        detail.declared,
        detail.example_id,
        detail.example_value
    )]
    DeclaredTypeConflict { detail: Box<DeclaredTypeConflict> },
}

/// Payload of [`UniError::DeclaredTypeConflict`]. Boxed to keep `UniError`
/// small.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeclaredTypeConflict {
    /// The label or edge type.
    pub entity: String,
    /// The property being declared.
    pub property: String,
    /// The declared type, as written by its `Debug` form (`Int64`, ...).
    pub declared: String,
    /// How many stored values the type cannot hold.
    pub count: usize,
    /// One of them: `vid N` or `eid N`.
    pub example_id: String,
    /// That value, as Cypher renders it.
    pub example_value: String,
}

// Display prefixes of variants and of refusals raised below the API. They
// are stable text for people and logs; nothing parses them back: the typed
// error crosses every boundary as an error source ([`UniError::recover`]).

/// Display prefix of a refused option ([`crate::options::OptionError`]).
/// Stable: the text after it is `<context>: <detail>`.
pub const INVALID_OPTION_TAG: &str = "InvalidOption: ";

/// Display prefix of [`UniError::DeclaredTypeConflict`].
pub const DECLARED_TYPE_CONFLICT_TAG: &str = "DeclaredTypeConflict: ";

/// Display prefix of [`UniError::RestoreBlockedByForks`].
pub const RESTORE_BLOCKED_BY_FORKS_TAG: &str = "RestoreBlockedByForks: ";

/// Display prefix of [`UniError::RestoreBlocked`].
pub const RESTORE_BLOCKED_TAG: &str = "RestoreBlocked: ";

/// Display prefix of [`UniError::StoreRestored`].
pub const STORE_RESTORED_TAG: &str = "StoreRestored: ";

/// Display prefix of [`UniError::PropertyChangeBlocked`].
pub const PROPERTY_CHANGE_BLOCKED_TAG: &str = "PropertyChangeBlocked: ";

/// Display prefix of [`UniError::SnapshotNotFound`].
pub const SNAPSHOT_NOT_FOUND_TAG: &str = "SnapshotNotFound: ";

/// Display prefix of [`UniError::WriteStalled`].
pub const WRITE_STALLED_TAG: &str = "WriteStalled: ";

/// The declared labels of an endpoint in a message.
fn one_of(allowed: &[String]) -> String {
    if allowed.is_empty() {
        "a label that is not shown".to_owned()
    } else {
        format!("one of [{}]", allowed.join(", "))
    }
}

/// Display prefix of [`UniError::EdgeEndpointViolation`].
pub const EDGE_ENDPOINT_TAG: &str = "EdgeEndpointViolation: ";

/// Prefix of [`UniError::Constraint`]'s display text.
pub const CONSTRAINT_VIOLATION_TAG: &str = "Constraint violation: ";

/// Display prefix of [`UniError::EdgeIdentityChange`].
pub const EDGE_IDENTITY_TAG: &str = "EdgeIdentityChange: ";

/// Display prefix of [`UniError::ParameterMissing`] (openCypher's
/// `ParameterMissing` code and message).
pub const PARAMETER_MISSING_TAG: &str =
    "ParameterMissing: MissingParameter - Expected parameter(s): ";

/// Display prefix of [`UniError::UncommittedWritesInTransaction`] text.
pub const UNCOMMITTED_WRITES_TAG: &str = "UncommittedWritesInTransaction:";

/// Tag at the start of the reason of a reserved-property-name rejection
/// ([`UniError::reserved_property_name`]).
pub const RESERVED_PROPERTY_TAG: &str = "ReservedPropertyName";

/// Tag at the start of the message of a refused write to a plugin-storage
/// label ([`UniError::plugin_storage_write`]).
pub const PLUGIN_STORAGE_READ_ONLY_TAG: &str = "PluginStorageReadOnly";

/// The message of [`UniError::ModelCalibrationNotRegistered`]: what was
/// declared, what is registered, and how to fit and register a calibrator.
#[must_use]
pub fn model_calibration_not_registered_message(
    model: &str,
    declared: &str,
    registered: &str,
) -> String {
    format!(
        "model '{model}' declares CALIBRATION {declared}, but the registry holds {registered} \
         under '{model}'. Fit a calibrator with `CALIBRATE {model} ON MATCH ... TARGET ... \
         METHOD {declared}` (in a program that does not declare the method), then register the \
         classifier wrapped with the result's calibrator (Rust: CalibratedClassifier::new; \
         Python: register_classifier('{model}', fn, calibrator=...)); or remove the \
         CALIBRATION clause to use raw outputs"
    )
}

/// `Display` for [`UniError::Type`]: see that variant for the two shapes.
fn type_error_display(expected: &str, actual: &str) -> String {
    if actual.is_empty() {
        format!("Type error: {expected}")
    } else {
        format!("Type error: expected {expected}, got {actual}")
    }
}

impl UniError {
    /// [`Self::EdgeEndpointViolation`], without the labels the caller may not
    /// be shown ([`crate::core::names::scope`]).
    #[must_use]
    pub fn edge_endpoint(
        edge_type: &str,
        endpoint: &str,
        labels: &[String],
        allowed: &[String],
    ) -> Self {
        let shown = |labels: &[String]| {
            labels
                .iter()
                .filter(|label| may_show(NameKind::Label, label))
                .cloned()
                .collect()
        };
        Self::EdgeEndpointViolation {
            edge_type: edge_type.to_owned(),
            endpoint: endpoint.to_owned(),
            labels: shown(labels),
            allowed: shown(allowed),
        }
    }

    /// The rejection of a write whose property is named after a storage column.
    #[must_use]
    pub fn reserved_property_name(name: &str) -> Self {
        Self::InvalidIdentifier {
            name: name.to_string(),
            reason: format!(
                "{RESERVED_PROPERTY_TAG}: the property name is reserved by the storage layer; \
                 please choose a different name"
            ),
        }
    }

    /// The refusal of a write to `label`, which plugin label storage serves.
    ///
    /// Reads of such a label come from the plugin, so a row written to
    /// native storage could never be read back once flushed.
    #[must_use]
    pub fn plugin_storage_write(label: &str) -> Self {
        Self::InvalidArgument {
            arg: "label".to_string(),
            message: format!(
                "{PLUGIN_STORAGE_READ_ONLY_TAG}: label '{label}' is served by plugin label \
                 storage, which is read-only: reads of '{label}' come from the plugin, so a row \
                 written here could never be read back. Write through the plugin's own store \
                 instead"
            ),
        }
    }

    /// Returns `true` when retrying the failed operation from scratch may succeed.
    ///
    /// Distinguishes transient contention failures — optimistic-concurrency
    /// aborts and lock/commit timeouts, which a fresh transaction can win — from
    /// deterministic failures (bad query, schema or type violation) that would
    /// fail identically on retry. This is the signal
    /// [`Session::transact_with_retry`](../../../uni_db/api/session/struct.Session.html)
    /// uses to decide whether to re-run a transaction closure.
    ///
    /// `TransactionExpired` is deliberately *not* retriable here: a fresh
    /// transaction gets a new deadline, but the helper treats deadline expiry as
    /// a caller-set budget, not a contention signal. A plain `Timeout` is
    /// likewise *not* retriable — re-running the same slow operation would just
    /// time out again; only `CommitTimeout` (lock contention at the commit point)
    /// and `LockTimeout` (a contended `FOR UPDATE` row lock / deadlock) signal
    /// retriable contention. `StoreRestored` is retriable because a fresh
    /// transaction begins in the state that is served now.
    ///
    /// # Examples
    /// ```
    /// use uni_common::UniError;
    ///
    /// assert!(UniError::SerializationConflict { message: "lost update".into() }.is_retriable());
    /// assert!(!UniError::Schema { message: "no such label".into() }.is_retriable());
    /// ```
    #[must_use]
    pub fn is_retriable(&self) -> bool {
        matches!(
            self,
            UniError::SerializationConflict { .. }
                | UniError::ConstraintConflict { .. }
                | UniError::TransactionConflict { .. }
                | UniError::CommitTimeout { .. }
                | UniError::LockTimeout { .. }
                | UniError::StoreRestored
        )
    }
}

pub type Result<T> = std::result::Result<T, UniError>;

/// Why a Locy evaluation stopped before reaching its least fixed point.
///
/// A wall-clock timeout and a non-convergence failure are both *incomplete*
/// outcomes, but they call for different remedies (raise the timeout / fix a
/// slow rule vs. raise `max_iterations` / fix a non-monotone rule), so they are
/// reported distinctly rather than collapsed into one flag.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LocyIncompleteReason {
    /// The wall-clock `timeout` budget was exhausted mid-evaluation.
    Timeout,
    /// A recursive stratum hit `max_iterations` without converging.
    IterationLimit,
}

impl LocyIncompleteReason {
    /// Returns a stable machine-readable tag (`"timeout"` / `"iteration_limit"`).
    ///
    /// Used as the discriminator surfaced to non-Rust callers (e.g. the Python
    /// bindings), where matching on a Rust enum is not available.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            LocyIncompleteReason::Timeout => "timeout",
            LocyIncompleteReason::IterationLimit => "iteration_limit",
        }
    }
}

impl std::fmt::Display for LocyIncompleteReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Which check refused a plugin install, reload or removal.
///
/// Carried by [`UniError::PluginRefused`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum PluginRefusal {
    /// A plugin with this id is already installed; reload it instead.
    AlreadyInstalled,
    /// No plugin with this id is installed.
    NotInstalled,
    /// The manifest's `abi` range matches no ABI major the host supports.
    AbiUnsupported,
    /// The manifest declares a scope this entry point cannot install.
    ScopeUnsupported,
    /// A non-optional `depends_on` entry is not installed, or its version
    /// does not satisfy the requirement.
    DependencyMissing,
    /// Another installed plugin depends on this one.
    InUse,
    /// The plugin's `init()` returned an error.
    InitFailed,
    /// A registration targets a surface the engine never consults.
    SurfaceUnsupported,
    /// The manifest's `side_effects`, `determinism` or `provides` does not
    /// match the plugin's registrations.
    ManifestMismatch,
    /// A plugin loaded through a guest loader cannot be reloaded with a
    /// native plugin object.
    GuestReload,
    /// A trigger the plugin registers has a `predicate_source` that does not
    /// compile (a syntax error, a reference outside the event row, a call to a
    /// function nothing registers).
    TriggerPredicate,
    /// The plugin's manifest asks for more than the host allows of a limit
    /// (`UniConfig::plugin_limits`, or the limits of the load).
    LimitAboveHost,
}

impl PluginRefusal {
    /// A stable machine-readable tag (`"already_installed"`, `"in_use"`, ...)
    /// for non-Rust callers.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::AlreadyInstalled => "already_installed",
            Self::NotInstalled => "not_installed",
            Self::AbiUnsupported => "abi_unsupported",
            Self::ScopeUnsupported => "scope_unsupported",
            Self::DependencyMissing => "dependency_missing",
            Self::InUse => "in_use",
            Self::InitFailed => "init_failed",
            Self::SurfaceUnsupported => "surface_unsupported",
            Self::ManifestMismatch => "manifest_mismatch",
            Self::GuestReload => "guest_reload",
            Self::TriggerPredicate => "trigger_predicate",
            Self::LimitAboveHost => "limit_above_host",
        }
    }
}

impl std::fmt::Display for PluginRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Which limit of a guest plugin a call exceeded.
///
/// Carried by [`UniError::PluginLimitExceeded`]. Each is set by the field of
/// `UniConfig::plugin_limits` that [`Self::as_str`] names, except
/// [`Self::ResultRows`], which only a `MaxResultRows` grant sets.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum PluginLimit {
    /// Wall-clock time of one call.
    CallTimeout,
    /// Script operations, or WebAssembly fuel, of one call.
    Fuel,
    /// Memory of one instance, or of one script value.
    Memory,
    /// Bytes one call returned.
    OutputBytes,
    /// Script functions active at once.
    CallDepth,
    /// Calls of the plugin running at once.
    ConcurrentCalls,
    /// Rows one procedure call returned.
    ResultRows,
}

impl PluginLimit {
    /// The option that sets the limit (`"call_timeout"`, `"fuel_per_call"`,
    /// ...), stable for non-Rust callers.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::CallTimeout => "call_timeout",
            Self::Fuel => "fuel_per_call",
            Self::Memory => "max_memory_bytes",
            Self::OutputBytes => "max_output_bytes",
            Self::CallDepth => "max_call_depth",
            Self::ConcurrentCalls => "max_concurrent_calls",
            Self::ResultRows => "max_result_rows",
        }
    }
}

impl std::fmt::Display for PluginLimit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Diagnostics describing a Locy evaluation that stopped before completing.
///
/// Returned (boxed) inside [`UniError::LocyIncomplete`] when a program exceeds
/// its time or iteration budget, and also attached to a `LocyResult` when the
/// caller opts into partial results. The rule lists exist so a caller can tell
/// "not evaluated" apart from "genuinely empty": any rule named in
/// `incomplete_rules` or `skipped_rules` may be missing facts purely because
/// evaluation was cut short, so a zero-row count for it is not authoritative.
///
/// # Examples
/// ```
/// use uni_common::{LocyIncomplete, LocyIncompleteReason};
///
/// let detail = LocyIncomplete {
///     reason: LocyIncompleteReason::Timeout,
///     elapsed_ms: 305_000,
///     limit_ms: 300_000,
///     max_iterations: 1000,
///     completed_strata: 2,
///     total_strata: 4,
///     incomplete_rules: vec!["upstream_reaches".into()],
///     skipped_rules: vec!["healthy_assets".into()],
///     complement_rules_affected: vec!["healthy_assets".into()],
/// };
/// assert!(detail.to_string().contains("timeout"));
/// assert!(detail.to_string().contains("UNSOUND"));
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocyIncomplete {
    /// Why evaluation stopped.
    pub reason: LocyIncompleteReason,
    /// Wall-clock time elapsed when evaluation was cut short, in milliseconds.
    pub elapsed_ms: u64,
    /// The configured wall-clock `timeout`, in milliseconds.
    pub limit_ms: u64,
    /// The configured `max_iterations` cap for recursive strata.
    pub max_iterations: usize,
    /// Number of strata fully evaluated before the cutoff.
    pub completed_strata: usize,
    /// Total number of strata in the program.
    pub total_strata: usize,
    /// Rules in the stratum that was interrupted mid-evaluation. Their facts may
    /// be a partial fixpoint rather than the least fixed point.
    pub incomplete_rules: Vec<String>,
    /// Rules in strata that were never reached. They derived no facts solely
    /// because evaluation stopped first, not because their result is empty.
    pub skipped_rules: Vec<String>,
    /// Subset of the incomplete/skipped rules that use an `IS NOT` complement.
    /// Stratified negation over a partial relation is unsound, so these results
    /// must not be trusted at all — surfaced separately for emphasis.
    pub complement_rules_affected: Vec<String>,
}

impl std::fmt::Display for LocyIncomplete {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{reason} after {elapsed_ms}ms (limit {limit_ms}ms, max_iterations {max_iters}); \
             evaluated {done}/{total} strata, {n_incomplete} rule(s) incomplete, \
             {n_skipped} rule(s) skipped",
            reason = self.reason,
            elapsed_ms = self.elapsed_ms,
            limit_ms = self.limit_ms,
            max_iters = self.max_iterations,
            done = self.completed_strata,
            total = self.total_strata,
            n_incomplete = self.incomplete_rules.len(),
            n_skipped = self.skipped_rules.len(),
        )?;
        if !self.complement_rules_affected.is_empty() {
            write!(
                f,
                "; UNSOUND complement rule(s) affected: {:?}",
                self.complement_rules_affected
            )?;
        }
        Ok(())
    }
}

/// Why a GraphCompute invocation stopped before producing a complete result.
///
/// The three outcomes call for different remedies — raise the deadline, raise
/// the iteration cap, or raise the native-work budget — so they are reported
/// distinctly rather than collapsed into a single "incomplete" flag
/// (GraphCompute proposal §5.2, error codes `0x865`–`0x867`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum GraphComputeIncompleteReason {
    /// The native-work budget (a multiple of `|E|` plus an absolute ceiling)
    /// was drained by kernel work before the algorithm finished. Maps to `0x865`.
    Exhausted,
    /// A convergence loop reached its superstep/iteration cap without settling.
    /// Maps to `0x866`.
    IterationLimit,
    /// The wall-clock deadline elapsed mid-invocation. Maps to `0x867`.
    Timeout,
}

impl GraphComputeIncompleteReason {
    /// Returns a stable machine-readable tag for non-Rust callers.
    ///
    /// One of `"exhausted"`, `"iteration_limit"`, or `"timeout"` — surfaced to
    /// callers (e.g. the Python bindings) that cannot match on a Rust enum.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            GraphComputeIncompleteReason::Exhausted => "exhausted",
            GraphComputeIncompleteReason::IterationLimit => "iteration_limit",
            GraphComputeIncompleteReason::Timeout => "timeout",
        }
    }

    /// Returns the GraphCompute error code (`0x865`–`0x867`) for this reason.
    ///
    /// Lets the loader shims map an incomplete outcome onto the pinned error
    /// block (proposal §12) without re-deriving the mapping per loader.
    #[must_use]
    pub fn error_code(self) -> u32 {
        match self {
            GraphComputeIncompleteReason::Exhausted => 0x865,
            GraphComputeIncompleteReason::IterationLimit => 0x866,
            GraphComputeIncompleteReason::Timeout => 0x867,
        }
    }

    /// Maps a GraphCompute error code (`0x865`–`0x867`) back to its reason.
    ///
    /// The inverse of [`error_code`](Self::error_code): the provider boundary
    /// receives a typed `FnError` carrying one of these codes and reconstructs
    /// the reason for the user-visible [`UniError::GraphComputeIncomplete`].
    /// Any other code is not an incomplete outcome and yields `None`.
    #[must_use]
    pub fn from_error_code(code: u32) -> Option<Self> {
        match code {
            0x865 => Some(GraphComputeIncompleteReason::Exhausted),
            0x866 => Some(GraphComputeIncompleteReason::IterationLimit),
            0x867 => Some(GraphComputeIncompleteReason::Timeout),
            _ => None,
        }
    }
}

impl std::fmt::Display for GraphComputeIncompleteReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Diagnostics describing a GraphCompute invocation that stopped early.
///
/// Returned (boxed) inside [`UniError::GraphComputeIncomplete`] when an
/// invocation exceeds its native-work budget, iteration cap, or wall-clock
/// deadline. The counters let a caller tell "too slow" apart from "did not
/// converge" apart from "did too much work", and size a retry accordingly.
///
/// # Examples
/// ```
/// use uni_common::{GraphComputeIncomplete, GraphComputeIncompleteReason};
///
/// let detail = GraphComputeIncomplete {
///     reason: GraphComputeIncompleteReason::Exhausted,
///     algorithm: "guest.ppr".into(),
///     elapsed_ms: 120,
///     iterations: 7,
///     work_charged: 1_000_000_000,
///     work_budget: 1_000_000_000,
/// };
/// assert!(detail.to_string().contains("exhausted"));
/// ```
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct GraphComputeIncomplete {
    /// Why the invocation stopped.
    pub reason: GraphComputeIncompleteReason,
    /// Qualified name of the algorithm being run, for the diagnostic message.
    pub algorithm: String,
    /// Wall-clock time elapsed when the invocation was cut short, in milliseconds.
    pub elapsed_ms: u64,
    /// Number of guest control-loop iterations completed before the cutoff.
    pub iterations: u64,
    /// Native work units charged when the invocation stopped (`0` if untracked).
    pub work_charged: u64,
    /// The configured native-work budget in the same units as `work_charged`.
    pub work_budget: u64,
}

impl std::fmt::Display for GraphComputeIncomplete {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{reason} in algorithm `{algo}` after {elapsed_ms}ms, {iters} iteration(s); \
             charged {charged}/{budget} native-work units",
            reason = self.reason,
            algo = self.algorithm,
            elapsed_ms = self.elapsed_ms,
            iters = self.iterations,
            charged = self.work_charged,
            budget = self.work_budget,
        )
    }
}

/// Stable marker prefixing a serialized [`GraphComputeIncomplete`] in an error
/// message, so the structured reason survives the DataFusion error channel.
///
/// The GraphCompute `CALL` runs through generic DataFusion machinery whose only
/// egress is a stringified error (there is no bespoke execution node to carry an
/// out-of-band slot, as Locy uses for `LocyIncomplete`). The provider serializes
/// the diagnostics behind this tag; the query API boundary
/// ([`GraphComputeIncomplete::from_tagged_message`]) recovers them into the typed
/// [`UniError::GraphComputeIncomplete`]. This mirrors the codebase's existing
/// message-classification boundary (e.g. `TypeError:`, `ConstraintVerificationFailed:`).
pub const GRAPH_COMPUTE_INCOMPLETE_TAG: &str = "GraphComputeIncomplete:";

impl GraphComputeIncomplete {
    /// Serializes this diagnostic behind [`GRAPH_COMPUTE_INCOMPLETE_TAG`].
    ///
    /// The provider boundary returns the result as a `DataFusionError` message;
    /// the query API recovers the struct with
    /// [`from_tagged_message`](Self::from_tagged_message). Serialization cannot
    /// fail for this plain-data struct, so a marshalling error degrades to the
    /// bare tag rather than panicking.
    #[must_use]
    pub fn to_tagged_message(&self) -> String {
        let json = serde_json::to_string(self).unwrap_or_default();
        format!("{GRAPH_COMPUTE_INCOMPLETE_TAG}{json}")
    }

    /// Recovers a [`GraphComputeIncomplete`] from a tagged error message.
    ///
    /// Locates [`GRAPH_COMPUTE_INCOMPLETE_TAG`] anywhere in `msg` (upstream
    /// layers prepend context such as `Algorithm 'x': `) and deserializes the
    /// single JSON object that follows, ignoring any trailing text a later
    /// error-wrapping layer may append. Returns `None` when the tag is absent or
    /// the payload does not parse.
    #[must_use]
    pub fn from_tagged_message(msg: &str) -> Option<Self> {
        let start = msg.find(GRAPH_COMPUTE_INCOMPLETE_TAG)? + GRAPH_COMPUTE_INCOMPLETE_TAG.len();
        let payload = &msg[start..];
        // A streaming deserializer reads exactly one JSON value and stops, so any
        // suffix appended by an outer error wrapper is harmless.
        let mut stream =
            serde_json::Deserializer::from_str(payload).into_iter::<GraphComputeIncomplete>();
        stream.next()?.ok()
    }
}

/// What [`UniError::ForkDamaged`] says.
fn fork_damaged_text(
    name: &str,
    state: &crate::ForkState,
    tables: &[String],
    missing: &usize,
) -> String {
    use crate::ForkState;

    let cause = match state {
        ForkState::Moved => "the directory it was made in does not exist. The store was moved or \
                             renamed: move it back, or leave a symbolic link at its old path"
            .to_string(),
        _ if *missing == 0 => {
            "an index has no files where the fork looks for them. No row is lost: open the fork \
             once from a writable handle, which corrects an index recorded at the wrong place, \
             or build the index again"
                .to_string()
        }
        ForkState::Copied => format!(
            "this store is a copy whose forks read the files of the original, and {missing} of \
             them are missing there"
        ),
        ForkState::Damaged | ForkState::AtRisk | ForkState::Sound => format!(
            "{missing} of its files are missing and cannot be restored. The primary graph and \
             the fork's other tables can still be read"
        ),
    };
    format!(
        "Fork '{name}' is {state} (tables {}): {cause}",
        tables.join(", ")
    )
}

/// A typed engine error found in an error's source chain.
enum TypedRef<'a> {
    Uni(&'a UniError),
    Option(&'a crate::options::OptionError),
    TemporalRange(&'a crate::datetime::TemporalRangeError),
}

/// The first typed engine error among `layers`, outermost first.
///
/// `Query` and `Internal` are skipped: they are the generic buckets the
/// text path produces too, so one deeper in the chain is more specific, and
/// with none the caller's text classification keeps its old result.
fn find_typed<'a>(
    layers: impl Iterator<Item = &'a (dyn std::error::Error + 'static)>,
) -> Option<TypedRef<'a>> {
    for layer in layers {
        if let Some(uni) = layer.downcast_ref::<UniError>() {
            if !matches!(uni, UniError::Query { .. } | UniError::Internal(_)) {
                return Some(TypedRef::Uni(uni));
            }
        } else if let Some(opt) = layer.downcast_ref::<crate::options::OptionError>() {
            return Some(TypedRef::Option(opt));
        } else if let Some(range) = layer.downcast_ref::<crate::datetime::TemporalRangeError>() {
            return Some(TypedRef::TemporalRange(range));
        }
    }
    None
}

impl TypedRef<'_> {
    fn to_owned_error(&self) -> UniError {
        match self {
            Self::Uni(e) => e.duplicate(),
            Self::Option(e) => UniError::InvalidArgument {
                arg: e.context().to_owned(),
                message: e.detail().to_owned(),
            },
            Self::TemporalRange(e) => (*e).clone().into(),
        }
    }
}

/// An error that holds a message only: what a duplicated source becomes.
#[derive(Debug)]
struct SourceText(String);

impl std::fmt::Display for SourceText {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for SourceText {}

impl UniError {
    /// The typed engine error behind `err`: `err` itself or the first error
    /// in its source chain that is a [`UniError`] (other than the generic
    /// `Query` and `Internal`) or an
    /// [`OptionError`](crate::options::OptionError) or
    /// [`TemporalRangeError`](crate::datetime::TemporalRangeError) (as
    /// `InvalidArgument`).
    ///
    /// Layers that add context keep the error they wrap as its source (see
    /// [`crate::CarriedError`]), so the variant survives them; the API calls
    /// this before it falls back to classifying the error's text.
    ///
    /// # Examples
    ///
    /// ```
    /// use uni_common::UniError;
    ///
    /// let inner = UniError::Constraint { message: "x".into() };
    /// let err = anyhow::Error::new(inner).context("CREATE failed");
    /// let as_std: &(dyn std::error::Error + 'static) = err.as_ref();
    /// assert!(matches!(
    ///     UniError::recover(as_std),
    ///     Some(UniError::Constraint { message }) if message == "x"
    /// ));
    /// ```
    #[must_use]
    pub fn recover(err: &(dyn std::error::Error + 'static)) -> Option<Self> {
        find_typed(std::iter::successors(Some(err), |e| e.source())).map(|t| t.to_owned_error())
    }

    /// [`Self::recover`] for an `anyhow::Error`, walking its context layers
    /// and their sources.
    #[must_use]
    pub fn recover_anyhow(err: &anyhow::Error) -> Option<Self> {
        find_typed(err.chain()).map(|t| t.to_owned_error())
    }

    /// Whether [`Self::recover`] would find a typed error behind `err`.
    #[must_use]
    pub fn is_recoverable(err: &(dyn std::error::Error + 'static)) -> bool {
        find_typed(std::iter::successors(Some(err), |e| e.source())).is_some()
    }

    /// An owned copy of this error, for one found by reference in a source
    /// chain ([`Self::recover`]).
    ///
    /// Every field is kept, except that a wrapped source (`Io`, `Internal`,
    /// `Storage`, `ForkLifecycle`) is kept as its text, since those sources
    /// cannot be cloned. Exhaustive on purpose: a new variant must decide
    /// here how it is copied.
    #[must_use]
    pub fn duplicate(&self) -> Self {
        let text = |e: &dyn std::error::Error| -> Box<dyn std::error::Error + Send + Sync> {
            Box::new(SourceText(e.to_string()))
        };
        match self {
            Self::NotFound { path } => Self::NotFound { path: path.clone() },
            Self::Schema { message } => Self::Schema {
                message: message.clone(),
            },
            Self::Parse {
                message,
                position,
                line,
                column,
                context,
            } => Self::Parse {
                message: message.clone(),
                position: *position,
                line: *line,
                column: *column,
                context: context.clone(),
            },
            Self::Query { message, query } => Self::Query {
                message: message.clone(),
                query: query.clone(),
            },
            Self::Transaction { message } => Self::Transaction {
                message: message.clone(),
            },
            Self::TransactionConflict { message } => Self::TransactionConflict {
                message: message.clone(),
            },
            Self::TransactionAlreadyCompleted => Self::TransactionAlreadyCompleted,
            Self::TransactionRollbackOnly => Self::TransactionRollbackOnly,
            Self::ReadOnly { operation } => Self::ReadOnly {
                operation: operation.clone(),
            },
            Self::StoreLocked { store, holder } => Self::StoreLocked {
                store: store.clone(),
                holder: holder.clone(),
            },
            Self::StaleWal {
                store,
                wal,
                segments,
            } => Self::StaleWal {
                store: store.clone(),
                wal: wal.clone(),
                segments: *segments,
            },
            Self::WriterFenced { reason } => Self::WriterFenced {
                reason: reason.clone(),
            },
            Self::LabelNotFound { label, similar } => Self::LabelNotFound {
                label: label.clone(),
                similar: similar.clone(),
            },
            Self::EdgeTypeNotFound { edge_type, similar } => Self::EdgeTypeNotFound {
                edge_type: edge_type.clone(),
                similar: similar.clone(),
            },
            Self::PropertyNotFound {
                property,
                entity_type,
                label,
            } => Self::PropertyNotFound {
                property: property.clone(),
                entity_type: entity_type.clone(),
                label: label.clone(),
            },
            Self::IndexNotFound { index } => Self::IndexNotFound {
                index: index.clone(),
            },
            Self::SnapshotNotFound { snapshot_id } => Self::SnapshotNotFound {
                snapshot_id: snapshot_id.clone(),
            },
            Self::MemoryLimitExceeded {
                limit_bytes,
                message,
            } => Self::MemoryLimitExceeded {
                limit_bytes: *limit_bytes,
                message: message.clone(),
            },
            Self::DatabaseLocked => Self::DatabaseLocked,
            Self::Timeout { timeout_ms } => Self::Timeout {
                timeout_ms: *timeout_ms,
            },
            Self::RegexBacktrackLimit { pattern, limit } => Self::RegexBacktrackLimit {
                pattern: pattern.clone(),
                limit: *limit,
            },
            Self::LocyIncomplete { detail } => Self::LocyIncomplete {
                detail: detail.clone(),
            },
            Self::ModelCalibrationNotRegistered {
                model,
                declared,
                registered,
            } => Self::ModelCalibrationNotRegistered {
                model: model.clone(),
                declared: declared.clone(),
                registered: registered.clone(),
            },
            Self::GraphComputeIncomplete { detail } => Self::GraphComputeIncomplete {
                detail: detail.clone(),
            },
            Self::Type { expected, actual } => Self::Type {
                expected: expected.clone(),
                actual: actual.clone(),
            },
            Self::Constraint { message } => Self::Constraint {
                message: message.clone(),
            },
            Self::SerializationConflict { message } => Self::SerializationConflict {
                message: message.clone(),
            },
            Self::ConstraintConflict { message } => Self::ConstraintConflict {
                message: message.clone(),
            },
            Self::Storage { message, source } => Self::Storage {
                message: message.clone(),
                source: source.as_deref().map(|s| text(s)),
            },
            Self::Io(e) => Self::Io(std::io::Error::new(e.kind(), e.to_string())),
            Self::Internal(e) => Self::Internal(anyhow::anyhow!("{e:#}")),
            Self::InvalidIdentifier { name, reason } => Self::InvalidIdentifier {
                name: name.clone(),
                reason: reason.clone(),
            },
            Self::LabelAlreadyExists { label } => Self::LabelAlreadyExists {
                label: label.clone(),
            },
            Self::EdgeTypeAlreadyExists { edge_type } => Self::EdgeTypeAlreadyExists {
                edge_type: edge_type.clone(),
            },
            Self::PermissionDenied { action } => Self::PermissionDenied {
                action: action.clone(),
            },
            Self::InvalidArgument { arg, message } => Self::InvalidArgument {
                arg: arg.clone(),
                message: message.clone(),
            },
            Self::WriteContextAlreadyActive { session_id, hint } => {
                Self::WriteContextAlreadyActive {
                    session_id: session_id.clone(),
                    hint,
                }
            }
            Self::CommitTimeout { tx_id, hint } => Self::CommitTimeout {
                tx_id: tx_id.clone(),
                hint,
            },
            Self::LockTimeout { timeout_ms } => Self::LockTimeout {
                timeout_ms: *timeout_ms,
            },
            Self::TransactionExpired { tx_id, hint } => Self::TransactionExpired {
                tx_id: tx_id.clone(),
                hint,
            },
            Self::Cancelled => Self::Cancelled,
            Self::StaleDerivedFacts { version_gap } => Self::StaleDerivedFacts {
                version_gap: *version_gap,
            },
            Self::RuleConflict { rule_name } => Self::RuleConflict {
                rule_name: rule_name.clone(),
            },
            Self::HookRejected { message } => Self::HookRejected {
                message: message.clone(),
            },
            Self::PluginRefused {
                plugin,
                reason,
                message,
            } => Self::PluginRefused {
                plugin: plugin.clone(),
                reason: *reason,
                message: message.clone(),
            },
            Self::PluginLimitExceeded {
                plugin,
                limit,
                message,
            } => Self::PluginLimitExceeded {
                plugin: plugin.clone(),
                limit: *limit,
                message: message.clone(),
            },
            Self::TriggerRejected { trigger, reason } => Self::TriggerRejected {
                trigger: trigger.clone(),
                reason: reason.clone(),
            },
            Self::AuthenticationFailed { reason } => Self::AuthenticationFailed {
                reason: reason.clone(),
            },
            Self::AuthorizationDenied { reason } => Self::AuthorizationDenied {
                reason: reason.clone(),
            },
            Self::EphemeralWriteAttempt { kind, id } => {
                Self::EphemeralWriteAttempt { kind, id: *id }
            }
            Self::BulkCommitIncomplete { load_id, message } => Self::BulkCommitIncomplete {
                load_id: load_id.clone(),
                message: message.clone(),
            },
            Self::BulkCommitOutcomeUnknown { load_id, message } => Self::BulkCommitOutcomeUnknown {
                load_id: load_id.clone(),
                message: message.clone(),
            },
            Self::BulkLoadUnsupported { reason } => Self::BulkLoadUnsupported {
                reason: reason.clone(),
            },
            Self::BulkLoadFailed { load_id, reason } => Self::BulkLoadFailed {
                load_id: load_id.clone(),
                reason: reason.clone(),
            },
            Self::BulkLoadBlockedByTrigger { trigger, target } => Self::BulkLoadBlockedByTrigger {
                trigger: trigger.clone(),
                target: target.clone(),
            },
            Self::ForkNotFound { name } => Self::ForkNotFound { name: name.clone() },
            Self::ForkAlreadyExists { name } => Self::ForkAlreadyExists { name: name.clone() },
            Self::ForkNameInvalid { reason } => Self::ForkNameInvalid {
                reason: reason.clone(),
            },
            Self::ForkWritesNotYetSupported => Self::ForkWritesNotYetSupported,
            Self::ForkInUse { name, holder_count } => Self::ForkInUse {
                name: name.clone(),
                holder_count: *holder_count,
            },
            Self::ForkInflightTx { name } => Self::ForkInflightTx { name: name.clone() },
            Self::PendingFlushTimeout { name } => Self::PendingFlushTimeout { name: name.clone() },
            Self::ForkCorruptRegistry { message } => Self::ForkCorruptRegistry {
                message: message.clone(),
            },
            Self::ForkHasChildren { name, children } => Self::ForkHasChildren {
                name: name.clone(),
                children: children.clone(),
            },
            Self::ForkTagged { name, tags } => Self::ForkTagged {
                name: name.clone(),
                tags: tags.clone(),
            },
            Self::ForkDamaged {
                name,
                state,
                tables,
                missing,
            } => Self::ForkDamaged {
                name: name.clone(),
                state: *state,
                tables: tables.clone(),
                missing: *missing,
            },
            Self::ForkSubtreeInUse { blockers } => Self::ForkSubtreeInUse {
                blockers: blockers.clone(),
            },
            Self::ForkBudgetExceeded { current, max } => Self::ForkBudgetExceeded {
                current: *current,
                max: *max,
            },
            Self::ForkLifecycle {
                name,
                stage,
                source,
            } => Self::ForkLifecycle {
                name: name.clone(),
                stage,
                source: text(&**source),
            },
            Self::ParameterMissing { names } => Self::ParameterMissing {
                names: names.clone(),
            },
            Self::UncommittedWritesInTransaction { operation, reason } => {
                Self::UncommittedWritesInTransaction {
                    operation: operation.clone(),
                    reason: reason.clone(),
                }
            }
            Self::WriteStalled {
                l1_runs,
                hard_limit,
            } => Self::WriteStalled {
                l1_runs: *l1_runs,
                hard_limit: *hard_limit,
            },
            Self::EdgeEndpointViolation {
                edge_type,
                endpoint,
                labels,
                allowed,
            } => Self::EdgeEndpointViolation {
                edge_type: edge_type.clone(),
                endpoint: endpoint.clone(),
                labels: labels.clone(),
                allowed: allowed.clone(),
            },
            Self::EdgeIdentityChange {
                eid,
                stored,
                requested,
            } => Self::EdgeIdentityChange {
                eid: *eid,
                stored: stored.clone(),
                requested: requested.clone(),
            },
            Self::RestoreBlockedByForks { forks } => Self::RestoreBlockedByForks {
                forks: forks.clone(),
            },
            Self::RestoreBlocked { reason } => Self::RestoreBlocked {
                reason: reason.clone(),
            },
            Self::StoreRestored => Self::StoreRestored,
            Self::PropertyChangeBlocked {
                entity,
                property,
                change,
                blockers,
            } => Self::PropertyChangeBlocked {
                entity: entity.clone(),
                property: property.clone(),
                change,
                blockers: blockers.clone(),
            },
            Self::DeclaredTypeConflict { detail } => Self::DeclaredTypeConflict {
                detail: detail.clone(),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn type_error_displays_both_shapes_without_a_dangling_got() {
        let pair = UniError::Type {
            expected: "Int32".to_string(),
            actual: "Float".to_string(),
        };
        assert_eq!(pair.to_string(), "Type error: expected Int32, got Float");

        let message = UniError::Type {
            expected: "TypeError: InvalidArgumentValue - size() is not supported".to_string(),
            actual: String::new(),
        };
        assert_eq!(
            message.to_string(),
            "Type error: TypeError: InvalidArgumentValue - size() is not supported"
        );
    }

    /// A typed error behind context layers comes back with every field.
    #[test]
    fn write_stalled_is_recovered_through_context() {
        let e = UniError::WriteStalled {
            l1_runs: 32,
            hard_limit: 32,
        };
        assert!(e.to_string().contains("uni.admin.compact()"));
        let wrapped = anyhow::Error::new(e).context("CREATE failed");
        assert!(matches!(
            UniError::recover_anyhow(&wrapped),
            Some(UniError::WriteStalled {
                l1_runs: 32,
                hard_limit: 32
            })
        ));
        assert!(UniError::recover_anyhow(&anyhow::anyhow!("unrelated")).is_none());
    }

    #[test]
    fn a_blocked_property_change_names_what_is_in_the_way() {
        let e = UniError::PropertyChangeBlocked {
            entity: "Doc".into(),
            property: "a".into(),
            change: "rename",
            blockers: vec!["index 'doc_a'".into(), "fork 'f'".into()],
        };
        assert_eq!(
            e.to_string(),
            "PropertyChangeBlocked: cannot rename property 'a' of 'Doc': index 'doc_a'; fork 'f'"
        );
        assert!(!e.is_retriable());
        let wrapped = anyhow::Error::new(e).context("ALTER LABEL failed");
        let Some(UniError::PropertyChangeBlocked {
            entity,
            property,
            change,
            blockers,
        }) = UniError::recover_anyhow(&wrapped)
        else {
            panic!("not recovered: {wrapped:?}");
        };
        assert_eq!(
            (entity.as_str(), property.as_str(), change),
            ("Doc", "a", "rename")
        );
        assert_eq!(blockers, ["index 'doc_a'", "fork 'f'"]);
    }

    #[test]
    fn edge_endpoint_violation_is_recovered_through_a_carrier() {
        let e = UniError::EdgeEndpointViolation {
            edge_type: "R".into(),
            endpoint: "target".into(),
            labels: vec!["A".into(), "C".into()],
            allowed: vec!["B".into()],
        };
        let crate::Carried::Typed(carried) = crate::carry(format!("CREATE failed: {e}"), e) else {
            panic!("a typed error is carried");
        };
        match UniError::recover(&carried) {
            Some(UniError::EdgeEndpointViolation {
                edge_type,
                endpoint,
                labels,
                allowed,
            }) => {
                assert_eq!(edge_type, "R");
                assert_eq!(endpoint, "target");
                assert_eq!(labels, vec!["A".to_string(), "C".to_string()]);
                assert_eq!(allowed, vec!["B".to_string()]);
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn edge_endpoint_violation_names_only_what_the_caller_may_read() {
        use crate::core::names::{MayShow, sync_scope};
        let names = |names: &[&str]| names.iter().map(|n| n.to_string()).collect::<Vec<_>>();
        let error = |allowed: &[&str]| {
            let may_show = MayShow::only(|_, name| name != "Secret");
            sync_scope(may_show, || {
                let labels = names(&["Plain", "Secret"]);
                UniError::edge_endpoint("R", "target", &labels, &names(allowed)).to_string()
            })
        };
        let some = error(&["Doc", "Secret"]);
        assert!(
            some.contains("one of [Doc], but it carries [Plain]"),
            "{some}"
        );
        let none = error(&["Secret"]);
        assert!(none.contains("a label that is not shown"), "{none}");
        assert!(!some.contains("Secret") && !none.contains("Secret"));
    }

    /// `Query` and `Internal` are generic: one deeper in the chain wins, and
    /// with none the caller classifies the text.
    #[test]
    fn generic_variants_are_not_recovered() {
        let q = UniError::Query {
            message: "q".into(),
            query: None,
        };
        assert!(UniError::recover(&q).is_none());
        let inner = UniError::Constraint {
            message: "c".into(),
        };
        let internal = UniError::Internal(anyhow::Error::new(inner));
        assert!(matches!(
            UniError::recover(&internal),
            Some(UniError::Constraint { message }) if message == "c"
        ));
    }

    #[test]
    fn graph_compute_incomplete_tag_round_trips() {
        let original = GraphComputeIncomplete {
            reason: GraphComputeIncompleteReason::IterationLimit,
            // A qname with dots/quotes must survive the round trip intact.
            algorithm: "guest.author's.ppr".into(),
            elapsed_ms: 42,
            iterations: 200,
            work_charged: 1_234,
            work_budget: 5_678,
        };
        let tagged = original.to_tagged_message();
        assert!(tagged.starts_with(GRAPH_COMPUTE_INCOMPLETE_TAG));

        // Recovered verbatim even when an outer layer wraps the message with a
        // prefix and a trailing suffix (as the DataFusion channel does).
        let wrapped = format!("Algorithm 'x': {tagged}\ncaused by: stream closed");
        let recovered =
            GraphComputeIncomplete::from_tagged_message(&wrapped).expect("tag must be recovered");
        assert_eq!(recovered, original);
    }

    #[test]
    fn graph_compute_incomplete_reason_code_round_trips() {
        for reason in [
            GraphComputeIncompleteReason::Exhausted,
            GraphComputeIncompleteReason::IterationLimit,
            GraphComputeIncompleteReason::Timeout,
        ] {
            assert_eq!(
                GraphComputeIncompleteReason::from_error_code(reason.error_code()),
                Some(reason)
            );
        }
        // Codes outside the 0x865-0x867 incomplete block are not incomplete.
        assert_eq!(GraphComputeIncompleteReason::from_error_code(0x860), None);
    }

    #[test]
    fn untagged_message_yields_no_incomplete() {
        assert!(GraphComputeIncomplete::from_tagged_message("Execution error: boom").is_none());
    }

    #[test]
    fn retriable_errors_are_contention_failures() {
        let s = String::new;
        let retriable = [
            UniError::SerializationConflict { message: s() },
            UniError::ConstraintConflict { message: s() },
            UniError::TransactionConflict { message: s() },
            UniError::CommitTimeout {
                tx_id: s(),
                hint: "",
            },
            // A contended FOR UPDATE row lock / deadlock clears when the holder
            // releases; a fresh transaction can retry and win it.
            UniError::LockTimeout { timeout_ms: 10_000 },
            // The restored state is there for a fresh transaction.
            UniError::StoreRestored,
        ];
        for e in &retriable {
            assert!(e.is_retriable(), "{e:?} should be retriable");
        }
    }

    #[test]
    fn deterministic_errors_are_not_retriable() {
        let s = String::new;
        let terminal = [
            UniError::Parse {
                message: s(),
                position: None,
                line: None,
                column: None,
                context: None,
            },
            UniError::Query {
                message: s(),
                query: None,
            },
            UniError::Schema { message: s() },
            UniError::Constraint { message: s() },
            UniError::InvalidArgument {
                arg: s(),
                message: s(),
            },
            // A caller-set deadline is not a contention signal.
            UniError::TransactionExpired {
                tx_id: s(),
                hint: "",
            },
            // Re-running the same slow operation would just time out again.
            UniError::Timeout { timeout_ms: 1 },
        ];
        for e in &terminal {
            assert!(!e.is_retriable(), "{e:?} should not be retriable");
        }
    }
}
