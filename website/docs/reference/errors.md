# Errors

Every error the database returns: the variant of `UniError` in Rust, the exception class
in Python, and when it occurs. Both have the same message.

- **In Python every class extends `uni_db.UniError`.** The class of a variant is `Uni`,
  the name and `Error` (`LabelNotFound` is `UniLabelNotFoundError`) unless the table
  says otherwise. *Base* names the class it extends if that is not `UniError`: catching
  the base catches it too.
- **Attributes** are the fields of the variant. In Python they are attributes of the
  exception where the table lists them (`error.snapshot_id`); other fields are in the
  message only.
- **Retry** marks errors that running the same work again can cure. In Rust ask
  `error.is_retriable()`, in Python `isinstance(error, uni_db.RETRIABLE_EXCEPTIONS)`.
  [Retrying](#retrying) shows the helpers that do it.

<!-- doc-check: skip reason="the query is wrong on purpose, to show its error" -->
```python
import uni_db

db = uni_db.Uni.in_memory()
session = db.session()

try:
    session.query("RETURN 1 +")
except uni_db.UniParseError as error:
    print("not valid Cypher:", error)
except uni_db.UniError as error:
    print("another error of the database:", type(error).__name__, error)
```

## Opening and Writing a Store

| Variant | Occurs when | Attributes in Python | Retry |
|---|---|---|---|
| `NotFound` | `open_existing` names a path without a database, or a read-only open one that is not there. `open` creates the path | | |
| `StoreLocked` | Another handle has the store open for writing | `store`, `holder` | |
| `StaleWal` | The write-ahead log beside the store belongs to an earlier writer. `set_aside_stale_wal()` opens the store without it | `store`, `wal`, `segments` | |
| `WriterFenced` | This handle lost its right to write: another writer opened the store, or its lease ended. Open the store again | `reason` | |
| `ReadOnly` | A write, or an administrative call, on a handle, session or `query` that only reads | | |
| `WriteStalled` | Compaction is switched off and too many flushed generations wait. `CALL uni.admin.compact()` | `l1_runs`, `hard_limit` | |
| `Storage` | A stored file is damaged or cannot be written, or a value cannot be stored in its column | | |
| `Io`; Python `UniIOError` | The operating system refused to read or write a file, such as a schema file | | |
| `Internal` | An error that no other variant describes. Please report one that a valid statement causes | | |

## Statements

| Variant | Occurs when | Attributes in Python | Retry |
|---|---|---|---|
| `Parse` | The statement is not valid: a syntax error, an unknown function, a wrong number of arguments, a variable that is not defined. Rust has `line`, `column`, `position` and `context` | | |
| `Query` | The statement is valid but cannot be planned or run | | |
| `Type` | A value has a type the operator, function, property or condition does not take | | |
| `ParameterMissing`; base `UniQueryError` | The statement uses `$name` and no value was given | `names` | |
| `InvalidArgument` | An argument or option is unknown, out of range or of the wrong type. The message names it | | |
| `InvalidIdentifier` | A property or a column of an imported file has a name the engine keeps for itself, such as `_vid` | | |
| `Timeout` | The statement ran past its timeout | | |
| `Cancelled` | The session, cursor or statement was cancelled | | |
| `MemoryLimitExceeded` | The statement needed more memory than `max_query_memory` | | |
| `RegexBacktrackLimit` | A regular expression took too many steps; `regex_backtrack_limit` | `pattern`, `limit` | |
| `EphemeralWriteAttempt`; Python `UniEphemeralWriteError`, base `UniQueryError` | A write to a virtual node or relationship | `kind`, `id` | |
| `GraphComputeIncomplete` | A graph algorithm of a plugin was stopped by a deadline, a bound on its work or a cancel | `reason`, `algorithm`, `elapsed_ms`, `iterations`, `work_charged`, `work_budget` | |

## Schema and Constraints

| Variant | Occurs when | Attributes in Python | Retry |
|---|---|---|---|
| `Schema` | A declaration contradicts the schema or the stored data | | |
| `DeclaredTypeConflict`; Python `UniSchemaError` | Current values cannot be converted to the type a property is declared with | `entity`, `property`, `declared`, `count`, `example_id`, `example_value` | |
| `LabelNotFound` | A label is used where it must be declared, or `compact` is given a name that is neither a label nor a relationship type. The message proposes a similar name | | |
| `EdgeTypeNotFound` | The same for a relationship type | | |
| `LabelAlreadyExists` | `CREATE LABEL` or `uni.schema.createLabel` of a declared label | | |
| `EdgeTypeAlreadyExists` | `CREATE EDGE TYPE` or `uni.schema.createEdgeType` of a declared relationship type | | |
| `IndexNotFound` | `DROP INDEX` or `uni.schema.dropIndex` of an index that does not exist | | |
| `PropertyChangeBlocked` | A property cannot be renamed or dropped, because a fork, an index or a constraint uses it. Also when a dropped label or edge type is declared again without one of its old properties, or with another type for it, and that property cannot be dropped, or when a property is declared while an open transaction reads an earlier value that the type cannot hold | `entity`, `property`, `change` (`rename`, `drop` or `declare`), `blockers` | |
| `Constraint` | A write breaks a `UNIQUE`, `NODE KEY`, `EXISTS`, `CHECK` or `NOT NULL` rule | | |
| `EdgeEndpointViolation`; Python `UniEdgeEndpointError`, base `UniConstraintError` | A relationship starts or ends at a node without a label its type demands | `edge_type`, `endpoint`, `labels`, `allowed` | |
| `EdgeIdentityChange`; Python `UniEdgeIdentityError`, base `UniConstraintError` | A write would give a stored relationship another start, end or type | `eid`, `stored`, `requested` | |

## Transactions

| Variant | Occurs when | Attributes in Python | Retry |
|---|---|---|---|
| `SerializationConflict`; Python `UniTransactionConflictError` | Another transaction changed what this one read or wrote | | yes |
| `ConstraintConflict` | Another transaction committed the same unique key first | | yes |
| `CommitTimeout` | The commit did not get its turn in time; nothing was applied | | yes |
| `LockTimeout` | `FOR UPDATE`, or a statement that waits for its transaction, got no lock in time | | yes |
| `StoreRestored` | A snapshot was restored, or a property renamed or dropped, while the work ran; nothing was applied | | yes |
| `WriteContextAlreadyActive` | A second transaction or bulk writer is opened on a session that has one | | |
| `TransactionAlreadyCompleted` | A committed or rolled back transaction is used | | |
| `TransactionRollbackOnly`; base `UniTransactionError` | A statement of the transaction failed before; it can only be rolled back | | |
| `TransactionExpired` | The transaction ran past its timeout | | |
| `UncommittedWritesInTransaction`; Python `UniUncommittedWritesError`, base `UniTransactionError` | `uni.graph.project` in a transaction that has written | `operation`, `reason` | |
| `Transaction` | A savepoint of a Locy program could not be made or undone | | |
| `StaleDerivedFacts` | Facts of a `DERIVE` are applied after another commit. Evaluate again, or allow a gap in `apply_with` | | |

## Snapshots

| Variant | Occurs when | Attributes in Python | Retry |
|---|---|---|---|
| `SnapshotNotFound` | No snapshot has the id or name | `snapshot_id` | |
| `RestoreBlockedByForks` | A restore while forks exist | `forks` | |
| `RestoreBlocked` | A restore while, for example, a bulk load is being published | `reason` | |

## Forks

| Variant | Occurs when | Attributes in Python | Retry |
|---|---|---|---|
| `ForkNotFound` | No fork has the name | `name` | |
| `ForkAlreadyExists` | `new_()` names a fork that exists | `name` | |
| `ForkNameInvalid`; base `UniInvalidArgumentError` | The name is blank, longer than 255 bytes or has a control character | `reason` | |
| `ForkBudgetExceeded` | There are `max_forks` forks | `current`, `max` | |
| `ForkInUse` | A fork is dropped while sessions hold it | `name`, `holder_count` | |
| `ForkInflightTx` | A fork is dropped while a transaction runs on it | `name` | |
| `PendingFlushTimeout`; Python `UniTimeoutError` | A fork is dropped and its last writes were not stored in time | | |
| `ForkHasChildren` | A fork with forks of its own is dropped. `drop_fork_cascade` | `name`, `children` | |
| `ForkSubtreeInUse` | `drop_fork_cascade` finds a fork below that is in use or tagged | `blockers` | |
| `ForkTagged` | A tagged fork is dropped. `untag_fork` first | `name`, `tags` | |
| `ForkDamaged` | Files a fork reads are not there: the store was moved, or files were deleted. See [Moving a Store](troubleshooting.md#moving-a-store) | `name`, `state`, `tables`, `missing` | |
| `ForkCorruptRegistry` | The list of forks cannot be read | | |
| `ForkLifecycle` | Another step of making, dropping, comparing or promoting a fork failed | `name`, `stage` | |

## Bulk Loading

| Variant | Occurs when | Attributes in Python | Retry |
|---|---|---|---|
| `BulkLoadUnsupported` | The session cannot load in bulk, such as one on a fork | `reason` | |
| `BulkLoadBlockedByTrigger` | A trigger that may refuse writes watches the target. `skip_before_triggers(true)` loads without it | `trigger`, `target` | |
| `BulkLoadFailed` | A part of the load failed. Nothing is stored; begin a new load | `load_id`, `reason` | |
| `BulkCommitIncomplete` | The load is committed and is still being made visible. **Do not load again** | `load_id`, `reason` | |
| `BulkCommitOutcomeUnknown` | It is not known whether the load was committed. Open the store again and ask `bulk_load_applied(load_id)` | `load_id`, `reason` | |

## Plugins, Hooks and Access

| Variant | Occurs when | Attributes in Python | Retry |
|---|---|---|---|
| `HookRejected` | A hook refused the statement or the commit | | |
| `TriggerRejected` | A trigger refused the commit | `trigger`, `reason` | |
| `PluginRefused`; Python `UniPluginError` or a class below | A plugin cannot be installed, reloaded or removed | `plugin`, `reason` | |
| `PluginLimitExceeded`; Python `UniPluginLimitError` | A plugin used more time, memory, instructions, result bytes or result rows than it may | `plugin`, `limit` | |
| `AuthenticationFailed`; Python `UniAuthenticationError` | The credentials of a session were refused | `reason` | |
| `AuthorizationDenied`; base `UniPermissionDeniedError` | The principal of the session may not do this | `reason` | |

`reason` of a `PluginRefused` decides the class in Python. All extend `UniPluginError`:

| `reason` | Python class |
|---|---|
| `init_failed` | `UniPluginInitError` |
| `in_use` | `UniPluginInUseError` |
| `dependency_missing` | `UniPluginDependencyError` |
| `abi_unsupported` | `UniPluginAbiError` |
| `already_installed`, `not_installed`, `scope_unsupported`, `surface_unsupported`, `manifest_mismatch`, `guest_reload`, `trigger_predicate`, `limit_above_host` | `UniPluginError` |

## Locy

| Variant | Occurs when | Attributes in Python | Retry |
|---|---|---|---|
| `LocyIncomplete` | An evaluation reached its timeout or its number of iterations. `allow_partial` returns what there is instead | `reason`, `elapsed_ms`, `limit_ms`, `max_iterations`, `completed_strata`, `total_strata`, `incomplete_rules`, `skipped_rules`, `complement_rules_affected` | |
| `ModelCalibrationNotRegistered`; base `UniQueryError` | A model names a calibration that its classifier does not have | `model`, `declared`, `registered` | |

In Python a program that does not compile raises `UniLocyCompileError`, and one that
fails while it runs `UniLocyRuntimeError`; both extend `UniQueryError`. In Rust the first is
`Query`, and the second the variant of what failed, mostly `Query`. A syntax error is
`Parse`.

## Not Raised in This Release

These variants and their Python classes exist, but nothing returns them today:
`TransactionConflict` (Python `UniTransactionConflictError`, which `SerializationConflict`
raises), `DatabaseLocked` (`StoreLocked` took its place), `PropertyNotFound` (reading a
property that does not exist gives `null`), `PermissionDenied`, `RuleConflict` and
`ForkWritesNotYetSupported`.

## Retrying

A conflict means that nothing of the transaction was applied. Run it again from its
first read:

```python
def add_visit(tx):
    tx.execute("MERGE (c:Counter {name: 'visits'}) SET c.value = coalesce(c.value, 0) + 1")

uni_db.transact_with_retry(session, add_visit)

session.execute_with_retry("MATCH (c:Counter) SET c.value = c.value + 1")
print(session.query("MATCH (c:Counter) RETURN c.value AS value")[0]["value"])
```

`async_transact_with_retry` is the form for an `AsyncSession`. In Rust use
`Session::transact_with_retry` and `Session::execute_with_retry`. All make up to 5
attempts and wait longer before each: at first 200 microseconds, at most 50
milliseconds, changed at random by up to half. In Rust `RetryOptions` changes that, in
Python the arguments of the helpers.
