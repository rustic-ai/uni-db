# SPDX-License-Identifier: Apache-2.0
# Copyright 2024-2026 Dragonscale Team
"""
Type stubs for the Uni Graph Database Python bindings.

Uni is an embedded, multi-model graph database with OpenCypher queries,
Locy datalog evaluation, and columnar analytics.
"""

from __future__ import annotations

import builtins  # qualify annotations where methods shadow builtins (e.g. Value.bool)
from collections.abc import Awaitable, Callable, Iterator
from datetime import date, datetime, time, timedelta, tzinfo
from typing import Any, ClassVar, Literal, NamedTuple, Self, final, overload

from typing_extensions import deprecated

# `datetime.date` and `datetime.time`, for a class whose methods have the names.
_Date = date
_Time = time

# =============================================================================
# Typed Exception Hierarchy
# =============================================================================

class UniError(Exception):
    """Base exception for all Uni database errors."""

    ...

# Database lifecycle
class UniNotFoundError(UniError):
    """Database path does not exist."""

    ...

class UniDatabaseLockedError(UniError):
    """Kept for compatibility; nothing raises it (see ``UniStoreLockedError``)."""

    ...

# Schema errors
class UniSchemaError(UniError):
    """Schema definition or migration error."""

    ...

class UniLabelNotFoundError(UniError):
    """Label not found in schema."""

    ...

class UniEdgeTypeNotFoundError(UniError):
    """Edge type not found in schema."""

    ...

class UniPropertyNotFoundError(UniError):
    """Property not found on entity."""

    ...

class UniIndexNotFoundError(UniError):
    """Index not found."""

    ...

class UniLabelAlreadyExistsError(UniError):
    """Label already exists in schema."""

    ...

class UniEdgeTypeAlreadyExistsError(UniError):
    """Edge type already exists in schema."""

    ...

class UniConstraintError(UniError):
    """Constraint violation."""

    ...

class UniEdgeEndpointError(UniConstraintError):
    """A relationship's endpoint lacks every label its declared edge type allows.

    Raised when an edge is written (CREATE, MERGE, bulk insert, COPY FROM,
    fork promote) and when a ``REMOVE`` of a label would leave an existing
    edge outside its declaration.
    """

    edge_type: str
    endpoint: str
    labels: list[str]
    allowed: list[str]

class UniEdgeIdentityError(UniConstraintError):
    """A ``SET`` / ``REMOVE`` on a relationship named other endpoints or another type.

    A relationship's endpoints and type are fixed at creation; a property write
    cannot move it. ``stored`` and ``requested`` read ``(src)-[:TYPE]->(dst)``.
    """

    eid: int
    stored: str
    requested: str

class UniInvalidIdentifierError(UniError):
    """Invalid identifier name."""

    ...

# Query & parse errors
class UniParseError(UniError):
    """Cypher or Locy parse error."""

    ...

class UniQueryError(UniError):
    """Query execution error."""

    ...

class UniEphemeralWriteError(UniQueryError):
    """A write targeted an ephemeral (in-query, return-only) node or edge.

    ``kind`` is ``"node"`` or ``"edge"``; ``id`` is its transient id.
    """

    kind: str
    id: int

class UniModelCalibrationNotRegisteredError(UniQueryError):
    """A Locy model declares ``CALIBRATION <method>`` (not ``none``) but the
    classifier registered under its name carries no calibrator of that
    method (or none is registered). Raised before any rule is evaluated.

    Fit one with ``CALIBRATE`` and register the classifier with
    ``LocyConfig.register_classifier(name, fn, calibrator=...)``.
    """

    model: str
    declared: str
    registered: str

class UniParameterMissingError(UniQueryError):
    """A query refers to a ``$parameter`` the call did not supply.

    Raised for reads and writes alike, before any row is written.
    """

    names: list[str]

class UniTypeError(UniError):
    """Type mismatch error."""

    ...

# Transaction errors
class UniTransactionError(UniError):
    """Transaction error."""

    ...

class UniUncommittedWritesError(UniTransactionError):
    """The operation cannot run in a transaction holding uncommitted writes.

    Raised by operations whose effect is not transactional, such as
    ``uni.graph.project``, whose projection catalog is shared and is not
    undone by a rollback. Commit or roll back first.
    """

    operation: str
    reason: str

class UniTransactionRollbackOnlyError(UniTransactionError):
    """A previous statement in this transaction failed; it can only be rolled back.

    Every further statement and ``commit()`` raises this. Roll back and retry
    in a fresh transaction.
    """

    ...

class UniTransactionConflictError(UniError):
    """Transaction serialization conflict."""

    ...

class UniTransactionAlreadyCompletedError(UniError):
    """Transaction has already been committed or rolled back."""

    ...

class UniTransactionExpiredError(UniError):
    """Transaction exceeded its deadline."""

    ...

class UniCommitTimeoutError(UniError):
    """Transaction commit timed out waiting for the writer lock."""

    ...

class UniConstraintConflictError(UniError):
    """Commit-time uniqueness race (e.g. concurrent MERGE on the same key).

    Retriable — unlike ``UniConstraintError``, which is a non-retriable
    constraint violation.
    """

    ...

class UniLockTimeoutError(UniError):
    """Timed out waiting for a FOR UPDATE row lock. Retriable."""

    ...

# Conflict-retry helpers (mirror Rust's Session::transact_with_retry).
RETRIABLE_EXCEPTIONS: tuple[type[BaseException], ...]

def transact_with_retry[T](
    session: Session,
    fn: Callable[[Transaction], T],
    *,
    max_attempts: int = 5,
    base_backoff: float = 0.0002,
    max_backoff: float = 0.05,
    jitter: float = 0.5,
) -> T: ...
def execute_with_retry(
    session: Session,
    cypher: str,
    params: dict[str, Any] | None = None,
    *,
    max_attempts: int = 5,
    base_backoff: float = 0.0002,
    max_backoff: float = 0.05,
    jitter: float = 0.5,
) -> ExecuteResult: ...
async def async_transact_with_retry[T](
    session: AsyncSession,
    fn: Callable[[AsyncTransaction], Awaitable[T]],
    *,
    max_attempts: int = 5,
    base_backoff: float = 0.0002,
    max_backoff: float = 0.05,
    jitter: float = 0.5,
) -> T: ...
async def async_execute_with_retry(
    session: AsyncSession,
    cypher: str,
    params: dict[str, Any] | None = None,
    *,
    max_attempts: int = 5,
    base_backoff: float = 0.0002,
    max_backoff: float = 0.05,
    jitter: float = 0.5,
) -> ExecuteResult: ...

# Host probe (pure Python, `uni_db._probe`) and the wheel variant name.
VARIANT: str

def probe() -> dict[str, Any]:
    """Report the installed wheel variant and its host runtime checks."""

def recommend() -> str:
    """Name the published uni-db wheel best suited to this host."""

# Resource limits
class UniMemoryLimitExceededError(UniError):
    """A query or Locy program was refused for exceeding a memory budget.

    Raised for the per-query pool (`max_memory` / `max_query_memory`), the
    result-size estimate, and a Locy relation's `max_derived_bytes` -- as
    distinct from `UniQueryError`, which a program that is simply wrong raises.
    """

    ...

class UniTimeoutError(UniError):
    """Operation timed out -- a Cypher query or Locy program included."""

    ...

class UniWriteStalledError(UniError):
    """Writes are stopped at the write throttle's hard limit with compaction disabled.

    Run ``CALL uni.admin.compact()`` to resume writes, or enable compaction.
    """

    l1_runs: int
    hard_limit: int

class UniRegexBacktrackLimitError(UniError):
    r"""A `=~` match needed more backtracking steps than allowed.

    Patterns with look-around, backreferences, atomic groups, possessive
    quantifiers and a few other constructs (`\b`, `\X`, `\b{g}`, `(?c)`)
    run on a backtracking matcher bounded by the
    `regex_backtrack_limit` config key (default 10,000,000 steps).
    """

    pattern: str
    limit: int

# Access control
class UniReadOnlyError(UniError):
    """Operation not supported on read-only database."""

    ...

class UniStoreLockedError(UniError):
    """Another handle holds the store open for writing; ``holder`` names it."""

    store: str
    holder: str

class UniStaleWalError(UniError):
    """The hybrid WAL is an earlier writer's; ``set_aside_stale_wal()`` moves it."""

    store: str
    wal: str
    segments: int

class UniWriterFencedError(UniError):
    """This handle may no longer write (lease lost, closed, read-only)."""

    reason: str

class UniPermissionDeniedError(UniError):
    """Permission denied."""

    ...

class UniAuthorizationDeniedError(UniPermissionDeniedError):
    """An authorization policy denied the operation for the session's principal."""

    reason: str

class UniAuthenticationError(UniError):
    """The credentials matched no authentication provider, or it rejected them."""

    reason: str

# Storage & I/O
class UniStorageError(UniError):
    """Storage layer error."""

    ...

class UniIOError(UniError):
    """I/O error."""

    ...

class UniInternalError(UniError):
    """Internal error."""

    ...

# Snapshot
class UniSnapshotNotFoundError(UniError):
    """Snapshot not found (restore_snapshot, delete_snapshot).

    Attributes:
        snapshot_id: The id that names no snapshot.
    """

    snapshot_id: str

# Arguments
class UniInvalidArgumentError(UniError):
    """Invalid argument."""

    ...

# Concurrency
class UniWriteContextAlreadyActiveError(UniError):
    """A write context is already active on the session."""

    ...

class UniCancelledError(UniError):
    """Operation was cancelled."""

    ...

# Locy-specific
class UniStaleDerivedFactsError(UniError):
    """Derived facts are stale relative to the current database version."""

    ...

class UniRuleConflictError(UniError):
    """Locy rule conflict during promotion."""

    ...

class UniHookRejectedError(UniError):
    """A session hook rejected the operation."""

    ...

class UniTriggerRejectedError(UniError):
    """A synchronous before-mutation or before-commit trigger rejected the commit."""

    trigger: str
    reason: str

class UniLocyCompileError(UniQueryError):
    """Locy program compilation error."""

    ...

class UniLocyRuntimeError(UniQueryError):
    """Locy program runtime error."""

    ...

class UniGraphComputeIncompleteError(UniError):
    """A graph algorithm stopped before completing.

    ``reason`` is ``"timeout"`` (raise the deadline), ``"iteration_limit"``
    (did not converge) or ``"exhausted"`` (its native-work budget ran out).
    """

    reason: str
    algorithm: str
    elapsed_ms: int
    iterations: int
    work_charged: int
    work_budget: int

class UniLocyIncompleteError(UniError):
    """Locy evaluation stopped early (timeout or iteration/depth limit).

    Carries diagnostic attributes set when raised: ``reason``, ``elapsed_ms``,
    ``limit_ms``, ``max_iterations``, ``completed_strata``, ``total_strata``,
    ``incomplete_rules``, ``skipped_rules``, ``complement_rules_affected``.
    """

    reason: str
    elapsed_ms: int
    limit_ms: int
    max_iterations: int
    completed_strata: int
    total_strata: int
    incomplete_rules: list[str]
    skipped_rules: list[str]
    complement_rules_affected: list[str]

# =============================================================================
# Type System Enums
# =============================================================================

class CrdtType:
    """CRDT type for conflict-free replicated data."""

    @staticmethod
    def G_COUNTER() -> CrdtType: ...
    @staticmethod
    def G_SET() -> CrdtType: ...
    @staticmethod
    def OR_SET() -> CrdtType: ...
    @staticmethod
    def LWW_REGISTER() -> CrdtType: ...
    @staticmethod
    def LWW_MAP() -> CrdtType: ...
    @staticmethod
    def RGA() -> CrdtType: ...
    @staticmethod
    def VECTOR_CLOCK() -> CrdtType: ...
    @staticmethod
    def VC_REGISTER() -> CrdtType: ...

class DataType:
    """Data type for schema property definitions.

    Simple types are available as class attributes (e.g., ``DataType.STRING``).
    Parameterized types use factory methods (e.g., ``DataType.vector(128)``).
    """

    # Simple types
    @staticmethod
    def STRING() -> DataType: ...
    @staticmethod
    def INT32() -> DataType: ...
    @staticmethod
    def INT64() -> DataType: ...
    @staticmethod
    def FLOAT32() -> DataType: ...
    @staticmethod
    def FLOAT64() -> DataType: ...
    @staticmethod
    def BOOL() -> DataType: ...
    @staticmethod
    def TIMESTAMP() -> DataType: ...
    @staticmethod
    def DATE() -> DataType: ...
    @staticmethod
    def TIME() -> DataType: ...
    @staticmethod
    def DATETIME() -> DataType: ...
    @staticmethod
    def DURATION() -> DataType: ...
    @staticmethod
    def JSON() -> DataType: ...
    @staticmethod
    def BTIC() -> DataType: ...
    @staticmethod
    def BYTES() -> DataType: ...

    # Parameterized types
    @staticmethod
    def vector(dimensions: int) -> DataType: ...
    @staticmethod
    def sparse_vector(dimensions: int) -> DataType: ...
    @staticmethod
    def list(element_type: DataType) -> DataType: ...
    @staticmethod
    def map(key_type: DataType, value_type: DataType) -> DataType: ...
    @staticmethod
    def crdt(crdt_type: CrdtType) -> DataType: ...

# =============================================================================
# ID Types
# =============================================================================

class Vid:
    """Vertex identifier (64-bit sequential ID)."""

    def __new__(cls, id: int) -> Vid: ...
    def as_int(self) -> int: ...
    def __int__(self) -> int: ...
    def __index__(self) -> int: ...
    def __eq__(self, other: object) -> bool: ...
    def __hash__(self) -> int: ...
    def __repr__(self) -> str: ...

class Eid:
    """Edge identifier (64-bit sequential ID)."""

    def __new__(cls, id: int) -> Eid: ...
    def as_int(self) -> int: ...
    def __int__(self) -> int: ...
    def __index__(self) -> int: ...
    def __eq__(self, other: object) -> bool: ...
    def __hash__(self) -> int: ...
    def __repr__(self) -> str: ...

class UniId:
    """Universal content-addressed identifier (SHA3-256, multibase-encoded)."""

    def __new__(cls, multibase: str) -> UniId: ...
    def to_multibase(self) -> str: ...
    def as_bytes(self) -> bytes: ...
    def __eq__(self, other: object) -> bool: ...
    def __hash__(self) -> int: ...
    def __repr__(self) -> str: ...
    def __str__(self) -> str: ...

# =============================================================================
# Data Classes — Query Results
# =============================================================================

class Value:
    """A tagged Uni value — opt-in wrapper for explicit type discrimination.

    Query results return native Python types by default. Use ``Value`` when
    you need to distinguish types explicitly.
    """

    @staticmethod
    def null() -> Value: ...
    @staticmethod
    def bool(v: bool) -> Value: ...
    @staticmethod
    def int(v: int) -> Value: ...
    @staticmethod
    def float(v: float) -> Value: ...
    @staticmethod
    def string(v: str) -> Value: ...
    @staticmethod
    def bytes(v: bytes) -> Value: ...
    @staticmethod
    def vector(v: builtins.list[builtins.float]) -> Value: ...
    @staticmethod
    def binary_vector(v: builtins.bytes) -> Value: ...
    @staticmethod
    def btic(literal: str) -> Value: ...
    @property
    def type_name(self) -> str: ...
    def is_null(self) -> builtins.bool: ...
    def is_bool(self) -> builtins.bool: ...
    def is_int(self) -> builtins.bool: ...
    def is_float(self) -> builtins.bool: ...
    def is_string(self) -> builtins.bool: ...
    def is_btic(self) -> builtins.bool: ...
    def to_python(self) -> Any: ...
    def __repr__(self) -> str: ...
    def __bool__(self) -> builtins.bool: ...

class SparseVector:
    """Learned-sparse vector (term-id -> weight) for SPLADE/BGE-M3 retrieval."""

    def __new__(cls, indices: list[int], values: list[float]) -> SparseVector: ...
    @staticmethod
    def from_dict(mapping: dict[int, float]) -> SparseVector: ...
    @property
    def indices(self) -> list[int]: ...
    @property
    def values(self) -> list[float]: ...
    def to_dict(self) -> dict[int, float]: ...
    def __len__(self) -> int: ...
    def __repr__(self) -> str: ...
    def __eq__(self, other: object) -> bool: ...

class Btic:
    """Bitemporal interval `[lo, hi)` (ms since epoch) with granularity/certainty."""

    def __new__(cls, literal: str) -> Btic: ...
    @staticmethod
    def from_raw(lo: int, hi: int, meta: int) -> Btic: ...
    @property
    def lo(self) -> int: ...
    @property
    def hi(self) -> int: ...
    @property
    def meta(self) -> int: ...
    @property
    def lo_granularity(self) -> str: ...
    @property
    def hi_granularity(self) -> str: ...
    @property
    def lo_certainty(self) -> str: ...
    @property
    def hi_certainty(self) -> str: ...
    @property
    def duration_ms(self) -> int | None: ...
    @property
    def is_instant(self) -> bool: ...
    @property
    def is_unbounded(self) -> bool: ...
    @property
    def is_finite(self) -> bool: ...
    def contains_point(self, point_ms: int) -> bool: ...
    def overlaps(self, other: Btic) -> bool: ...
    def contains(self, other: Btic) -> bool: ...
    def before(self, other: Btic) -> bool: ...
    def after(self, other: Btic) -> bool: ...
    def meets(self, other: Btic) -> bool: ...
    def adjacent(self, other: Btic) -> bool: ...
    def disjoint(self, other: Btic) -> bool: ...
    def intersection(self, other: Btic) -> Btic | None: ...
    def span(self, other: Btic) -> Btic: ...
    def gap(self, other: Btic) -> Btic | None: ...

class DurationParts(NamedTuple):
    """The counts a duration was written with, each on its own."""

    months: int
    days: int
    seconds: int
    nanoseconds: int

class Duration(timedelta):
    """A ``timedelta`` that keeps nanoseconds, and its days apart from its hours.

    A query returns a plain ``timedelta`` for a duration that one holds as it
    was written, and a ``Duration`` for one it would change: ``PT24H``, which is
    not ``P1D`` to the database, ``P1DT-1H``, or a part of a microsecond.

    It compares, hashes and calculates by its length, like any ``timedelta``:
    ``PT24H`` equals ``timedelta(days=1)``. ``parts`` has the counts as they
    were written, and those are what the database gets back. ``nanoseconds``
    (0 to 999) is what lies past ``microseconds``.
    """

    def __new__(
        cls,
        days: float = 0,
        seconds: float = 0,
        microseconds: float = 0,
        milliseconds: float = 0,
        minutes: float = 0,
        hours: float = 0,
        weeks: float = 0,
        *,
        nanoseconds: float = 0,
    ) -> Self: ...
    @classmethod
    def of(cls, value: str | timedelta) -> Self: ...
    @classmethod
    def fromisoformat(cls, duration_string: str, /) -> Self: ...
    def isoformat(self) -> str: ...
    @property
    def parts(self) -> DurationParts: ...
    @property
    def nanoseconds(self) -> int: ...
    def __add__(self, other: timedelta, /) -> Duration: ...
    def __radd__(self, other: timedelta, /) -> Duration: ...
    def __sub__(self, other: timedelta, /) -> Duration: ...
    def __rsub__(self, other: timedelta, /) -> Duration: ...
    def __mul__(self, other: float, /) -> Duration: ...
    def __rmul__(self, other: float, /) -> Duration: ...
    @overload
    def __floordiv__(self, other: timedelta, /) -> int: ...
    @overload
    def __floordiv__(self, other: int, /) -> Duration: ...
    @overload
    def __truediv__(self, other: timedelta, /) -> float: ...
    @overload
    def __truediv__(self, other: float, /) -> Duration: ...
    def __mod__(self, other: timedelta, /) -> Duration: ...
    def __divmod__(self, other: timedelta, /) -> tuple[int, Duration]: ...
    def __neg__(self) -> Duration: ...
    def __pos__(self) -> Duration: ...
    def __abs__(self) -> Duration: ...
    def __rfloordiv__(self, other: timedelta, /) -> int: ...
    def __rtruediv__(self, other: timedelta, /) -> float: ...
    def __rmod__(self, other: timedelta, /) -> Duration: ...
    def __rdivmod__(self, other: timedelta, /) -> tuple[int, Duration]: ...
    @classmethod
    def __get_pydantic_core_schema__(cls, source_type: Any, handler: Any) -> Any: ...
    @classmethod
    def __get_pydantic_json_schema__(
        cls, schema: Any, handler: Any
    ) -> dict[str, Any]: ...

class CalendarDuration:
    """A duration with months, or one too long for a ``timedelta``.

    A month has no fixed number of days, so this is no ``timedelta``: it has no
    length, and no order. Two are equal when all their counts are. Use it to
    pass a duration with months to a query, which can add it to a date.
    """

    def __new__(
        cls,
        *,
        years: int = 0,
        months: int = 0,
        weeks: int = 0,
        days: int = 0,
        hours: int = 0,
        minutes: int = 0,
        seconds: int = 0,
        nanoseconds: int = 0,
    ) -> Self: ...
    @classmethod
    def of(cls, value: str | timedelta | CalendarDuration) -> Self: ...
    @classmethod
    def fromisoformat(cls, duration_string: str, /) -> Self: ...
    def isoformat(self) -> str: ...
    @property
    def months(self) -> int: ...
    @property
    def days(self) -> int: ...
    @property
    def seconds(self) -> int: ...
    @property
    def nanoseconds(self) -> int: ...
    @property
    def parts(self) -> DurationParts: ...
    def __eq__(self, other: object, /) -> bool: ...
    def __hash__(self) -> int: ...
    def __bool__(self) -> bool: ...
    def __add__(self, other: timedelta | CalendarDuration, /) -> CalendarDuration: ...
    def __radd__(self, other: timedelta, /) -> CalendarDuration: ...
    def __sub__(self, other: timedelta | CalendarDuration, /) -> CalendarDuration: ...
    def __rsub__(self, other: timedelta, /) -> CalendarDuration: ...
    def __mul__(self, other: int, /) -> CalendarDuration: ...
    def __rmul__(self, other: int, /) -> CalendarDuration: ...
    def __neg__(self) -> CalendarDuration: ...
    def __pos__(self) -> CalendarDuration: ...
    @classmethod
    def __get_pydantic_core_schema__(cls, source_type: Any, handler: Any) -> Any: ...
    @classmethod
    def __get_pydantic_json_schema__(
        cls, schema: Any, handler: Any
    ) -> dict[str, Any]: ...

class Time(time):
    """A ``datetime.time`` with nanoseconds.

    A query returns a plain ``time`` for a value of whole microseconds, and
    this for any other. ``nanosecond`` is what lies past ``microsecond``, so
    0 to 999. It equals, and hashes like, a plain ``time`` when it is 0.
    """

    def __new__(
        cls,
        hour: int = 0,
        minute: int = 0,
        second: int = 0,
        microsecond: int = 0,
        tzinfo: tzinfo | None = None,
        *,
        nanosecond: int = 0,
        fold: int = 0,
    ) -> Self: ...
    @classmethod
    def of(cls, value: str | time) -> Self: ...
    @classmethod
    def fromisoformat(cls, time_string: str, /) -> Self: ...
    @property
    def nanosecond(self) -> int: ...
    def replace(
        self, *args: Any, nanosecond: int | None = None, **changes: Any
    ) -> Self: ...
    def __replace__(
        self, *args: Any, nanosecond: int | None = None, **changes: Any
    ) -> Self: ...
    @classmethod
    def __get_pydantic_core_schema__(cls, source_type: Any, handler: Any) -> Any: ...
    @classmethod
    def __get_pydantic_json_schema__(
        cls, schema: Any, handler: Any
    ) -> dict[str, Any]: ...

class DateTime(datetime):
    """A ``datetime.datetime`` with nanoseconds.

    A query returns a plain ``datetime`` for a value of whole microseconds, and
    this for any other. ``nanosecond`` is what lies past ``microsecond``, so
    0 to 999. It equals, and hashes like, a plain ``datetime`` when it is 0.

    Adding a ``Duration`` keeps its nanoseconds, and the difference of two is a
    ``Duration``. Python itself adds to a *plain* ``datetime`` and rounds to
    microseconds: write ``duration + at`` or ``DateTime.of(at) + duration``.
    """

    def __new__(
        cls,
        year: int,
        month: int,
        day: int,
        hour: int = 0,
        minute: int = 0,
        second: int = 0,
        microsecond: int = 0,
        tzinfo: tzinfo | None = None,
        *,
        nanosecond: int = 0,
        fold: int = 0,
    ) -> Self: ...
    @classmethod
    def of(cls, value: str | datetime) -> Self: ...
    @classmethod
    def fromisoformat(cls, date_string: str, /) -> Self: ...
    @property
    def nanosecond(self) -> int: ...
    def replace(
        self, *args: Any, nanosecond: int | None = None, **changes: Any
    ) -> Self: ...
    def time(self) -> Time: ...
    def timetz(self) -> Time: ...
    @overload  # type: ignore[override]
    def __sub__(self, other: timedelta, /) -> Self: ...
    @overload
    def __sub__(self, other: datetime, /) -> Duration: ...
    def __rsub__(self, other: datetime, /) -> Duration: ...
    def __replace__(
        self, *args: Any, nanosecond: int | None = None, **changes: Any
    ) -> Self: ...
    @classmethod
    def combine(
        cls, date: _Date, time: _Time, tzinfo: tzinfo | Literal[True] | None = True
    ) -> Self: ...
    @classmethod
    def __get_pydantic_core_schema__(cls, source_type: Any, handler: Any) -> Any: ...
    @classmethod
    def __get_pydantic_json_schema__(
        cls, schema: Any, handler: Any
    ) -> dict[str, Any]: ...

class WideDate:
    """A date whose year no ``datetime.date`` has: before 1 or after 9999.

    It holds every date of the database, and equals and orders with a ``date``
    by the day it stands for.
    """

    def __new__(cls, year: int, month: int, day: int) -> Self: ...
    @classmethod
    def of(cls, value: str | date | WideDate) -> Self: ...
    @classmethod
    def fromisoformat(cls, date_string: str, /) -> Self: ...
    @classmethod
    def fromordinal(cls, ordinal: int, /) -> Self: ...
    @property
    def year(self) -> int: ...
    @property
    def month(self) -> int: ...
    @property
    def day(self) -> int: ...
    def toordinal(self) -> int: ...
    def isoformat(self) -> str: ...
    def __eq__(self, other: object, /) -> bool: ...
    def __hash__(self) -> int: ...
    def __lt__(self, other: date | WideDate, /) -> bool: ...
    def __le__(self, other: date | WideDate, /) -> bool: ...
    def __gt__(self, other: date | WideDate, /) -> bool: ...
    def __ge__(self, other: date | WideDate, /) -> bool: ...
    @classmethod
    def __get_pydantic_core_schema__(cls, source_type: Any, handler: Any) -> Any: ...
    @classmethod
    def __get_pydantic_json_schema__(
        cls, schema: Any, handler: Any
    ) -> dict[str, Any]: ...

class ZoneOffset(tzinfo):
    """The offset of a named zone, where this Python has no rules for it.

    A query returns a ``datetime`` with this ``tzinfo`` when ``zoneinfo`` does
    not know the zone, or gives it another offset at that instant than the
    database has stored. ``key`` is the name, as of a ``zoneinfo.ZoneInfo``;
    the offset is that of the one value, not of the zone at other times.
    """

    def __init__(self, key: str, offset: timedelta) -> None: ...
    @property
    def key(self) -> str: ...
    def utcoffset(self, dt: datetime | None, /) -> timedelta: ...
    def dst(self, dt: datetime | None, /) -> None: ...
    def tzname(self, dt: datetime | None, /) -> str: ...
    def __eq__(self, other: object, /) -> bool: ...
    def __hash__(self) -> int: ...

class Calibrator:
    """Probability calibration function (e.g. Platt scaling) for Locy scores."""

    @property
    def method(self) -> str: ...
    def apply(self, raw: float) -> float: ...
    def apply_batch(self, raws: list[float]) -> list[float]: ...
    def __call__(self, raw: float) -> float: ...

class Row:
    """A query result row with named columns.

    Supports dict-like access (``row["name"]``, ``row[0]``) and
    conversion to a plain dict via ``row.to_dict()``.
    """

    @property
    def columns(self) -> list[str]: ...
    def get(self, column: str, default: Any = None) -> Any: ...
    def to_dict(self) -> dict[str, Any]: ...
    def __getitem__(self, key: str | int) -> Any: ...
    def __contains__(self, key: str) -> bool: ...
    def __len__(self) -> int: ...
    def __iter__(self) -> Iterator[str]: ...
    def __repr__(self) -> str: ...

class QueryMetrics:
    """Query performance metrics returned with every query result."""

    parse_time_ms: float
    plan_time_ms: float
    exec_time_ms: float
    total_time_ms: float
    rows_returned: int
    rows_scanned: int
    bytes_read: int
    plan_cache_hit: bool
    l0_reads: int
    storage_reads: int
    cache_hits: int
    branch_scans: int
    snapshot_reads: int
    index_scans: int
    index_comparisons: int
    scans_reported: int
    vector_index_scans: int
    fts_index_scans: int
    searches_reported: int
    lance_iops: int
    """Lance I/O operations issued by the query's scans (physical reads;
    moves across a compaction and is sensitive to caching)."""
    subquery_executions: int
    """Sub-plan executions performed per outer row: correlated subqueries
    evaluated per row and expression fallbacks. A subquery planned as a join
    reads zero."""
    physical_plans: int
    """Physical plans built: one for the query plus one per execution-time
    sub-plan (a correlated subquery body per outer row, a Locy clause body per
    fixpoint iteration)."""
    physical_plan_time_ms: float
    """Wall time spent building those physical plans, in milliseconds. Part of
    ``exec_time_ms``; distinct from ``plan_time_ms`` (logical planning)."""
    shortest_path_searches: int
    """Breadth-first searches started by ``shortestPath`` /
    ``allShortestPaths``: one per distinct source searched from."""
    shortest_path_adjacency_reads: int
    """Per-vertex adjacency lookups made by ``shortestPath`` /
    ``allShortestPaths``: bounded by the vertices searched, not by the paths
    emitted."""
    rewrites_declined: int
    """Optimizer rewrites tried and declined for this query (for example a
    correlated subquery left per row); their reasons are listed by EXPLAIN."""
    rewrites_declined_by_reason: dict[str, int]
    """``rewrites_declined`` by reason code (for example
    ``decorrelate.correlated_predicate``)."""

class QueryWarning:
    """A query warning emitted during execution (e.g., missing index)."""

    code: str
    """``index_unavailable``, ``no_index_for_filter``, ``name_in_other_case``
    (a read names a label or relationship type that is known only in another
    case, as ``paper`` for ``Paper``) or ``other``."""
    message: str

class Node:
    """A graph node returned from a Cypher query.

    Provides graph-native attributes (``.id``, ``.labels``, ``.properties``)
    and dict-like property access (``node["name"]``, ``"name" in node``).
    """

    @property
    def id(self) -> Vid: ...
    @property
    def element_id(self) -> Vid: ...
    @property
    def labels(self) -> list[str]: ...
    @property
    def properties(self) -> dict[str, Any]: ...
    def get(self, key: str, default: Any = None) -> Any: ...
    def keys(self) -> list[str]: ...
    def values(self) -> list[Any]: ...
    def items(self) -> list[tuple[str, Any]]: ...
    def __getitem__(self, key: str) -> Any: ...
    def __contains__(self, key: str) -> bool: ...
    def __len__(self) -> int: ...
    def __iter__(self) -> Iterator[str]: ...
    def __eq__(self, other: object) -> bool: ...
    def __hash__(self) -> int: ...
    def __bool__(self) -> bool: ...
    def __repr__(self) -> str: ...

class Edge:
    """A graph edge (relationship) returned from a Cypher query.

    Provides graph-native attributes (``.id``, ``.type``, ``.start_id``,
    ``.end_id``, ``.properties``) and dict-like property access.
    """

    @property
    def id(self) -> Eid: ...
    @property
    def element_id(self) -> Eid: ...
    @property
    def type(self) -> str: ...
    @property
    def start_id(self) -> Vid: ...
    @property
    def end_id(self) -> Vid: ...
    @property
    def properties(self) -> dict[str, Any]: ...
    def get(self, key: str, default: Any = None) -> Any: ...
    def keys(self) -> list[str]: ...
    def values(self) -> list[Any]: ...
    def items(self) -> list[tuple[str, Any]]: ...
    def __getitem__(self, key: str) -> Any: ...
    def __contains__(self, key: str) -> bool: ...
    def __len__(self) -> int: ...
    def __iter__(self) -> Iterator[str]: ...
    def __eq__(self, other: object) -> bool: ...
    def __hash__(self) -> int: ...
    def __bool__(self) -> bool: ...
    def __repr__(self) -> str: ...

class Path:
    """A graph path (alternating sequence of nodes and edges).

    Supports ``len()`` (number of hops), interleaved indexing
    (``path[0]`` → first node, ``path[1]`` → first edge), and iteration.
    """

    @property
    def nodes(self) -> list[Node]: ...
    @property
    def edges(self) -> list[Edge]: ...
    @property
    def start(self) -> Node | None: ...
    @property
    def end(self) -> Node | None: ...
    def is_empty(self) -> bool: ...
    def __len__(self) -> int: ...
    def __getitem__(self, idx: int) -> Node | Edge: ...
    def __iter__(self) -> Iterator[Node | Edge]: ...
    def __eq__(self, other: object) -> bool: ...
    def __hash__(self) -> int: ...
    def __bool__(self) -> bool: ...
    def __repr__(self) -> str: ...

class QueryResult:
    """Rich query result with rows, metrics, warnings, and column names.

    Implements the sequence protocol: ``for row in result``, ``result[0]``,
    ``len(result)`` all work.
    """

    metrics: QueryMetrics
    warnings: list[QueryWarning]
    columns: list[str]

    @property
    def rows(self) -> list[Row]: ...
    def __len__(self) -> int: ...
    @overload
    def __getitem__(self, idx: int) -> Row: ...
    @overload
    def __getitem__(self, idx: slice) -> list[Row]: ...
    def __iter__(self) -> Iterator[Row]: ...
    def __bool__(self) -> bool: ...

class ExplainOutput:
    """Typed output from ``session.query_with(cypher).explain()``."""

    plan_text: str
    warnings: list[str]
    cost_estimates: Any
    index_usage: Any
    suggestions: Any

class ProfileOutput:
    """Typed output from ``session.query_with(cypher).profile()``.

    The transaction query and execute builders' ``profile()`` return it too.
    """

    total_time_ms: int
    peak_memory_bytes: int
    plan_text: str
    operators: Any
    """One dict per physical operator, children before parents: ``operator``
    (str), ``actual_rows`` (``int | None``), ``time_ms`` (``float | None``),
    ``memory_bytes`` (int) and, when reported, ``index_hits``.

    ``None`` means unmeasured, never zero: an operator that ran and produced
    nothing reports ``0``. ``time_ms`` is the operator's own compute time,
    excluding its children; it reads ``None`` for a full sort (DataFusion 54's
    metric misses the sort, #364) and for hash, cross and nested-loop joins
    (their metric includes the build side's time)."""
    logical_planning_ms: float
    """Logical planning time (Cypher AST to logical plan), in milliseconds.
    Measured before execution, so not part of ``total_time_ms``."""
    physical_planning_ms: float
    """Physical planning time in milliseconds, summed over every plan built,
    including execution-time sub-plans. Part of ``total_time_ms``."""
    physical_plans: int
    """Physical plans built: one for the query plus one per execution-time
    sub-plan."""
    warnings: list[str]
    """Planner warnings: EXPLAIN's (index advice, each optimizer rewrite
    declined with its reason code in brackets) plus the rewrites physical
    planning declined while the query ran."""

class LocyExplainOutput:
    """Typed output from ``session.locy_with(program).explain()``."""

    plan_text: str
    strata_count: int
    rule_names: list[str]
    has_recursive_strata: bool
    warnings: list[str]
    command_count: int

class LocyProfileOutput:
    """Structured execution profile from ``session.locy_with(...).profile()``.

    The Locy analog of Cypher's profile: a stratum -> rule -> fixpoint-iteration
    tree, each iteration carrying per-operator metrics. Scalar summaries are
    exposed as attributes; the full tree is available via ``strata`` as nested
    dicts/lists, and ``str(profile)`` renders a readable report.
    """

    total_time_ms: float
    """Total program evaluation wall-clock time, in milliseconds."""
    peak_memory_bytes: int
    """Peak derived-fact memory, in bytes."""
    plan_text: str
    """Compile-time plan text (identical to ``locy_with(...).explain()``)."""
    strata: list[dict[str, Any]]
    """Per-stratum / per-rule / per-iteration profile as nested dicts and lists
    (snake_case keys; operators carry ``operator``, ``actual_rows`` and
    ``time_ms``, each ``None`` when unmeasured).
    Each iteration dict also carries ``planning_ms`` (physical planning time for
    that rule in that iteration) and ``plans`` (physical plans built)."""
    phases: list[dict[str, Any]]
    """Work on the derived facts outside the strata, in the order it ran: dicts
    with ``pass`` (``initial``, ``re_evaluation``, ``result``), ``kind``
    (``strata``, ``convert``, ``hydrate``), ``rules``, ``facts``, ``elapsed_ms``."""
    commands: list[dict[str, Any]]
    """One dict per dispatched command, in program order: ``index``, ``kind``,
    ``elapsed_ms``, ``facts_written``, ``strata_evaluated``, ``strata_reused``."""
    def __str__(self) -> str: ...
    def __repr__(self) -> str: ...

# =============================================================================
# Data Classes — Schema Info
# =============================================================================

class PropertyInfo:
    """Information about a property."""

    name: str
    #: Canonical type spec, in the same dialect ``property(name, data_type)``
    #: accepts: ``"string"``, ``"int64"``, ``"vector:128"``,
    #: ``"sparse_vector:30522"``, ``"binary_vector:64"``, ``"list:string"``,
    #: ``"map:string:float64"``, ``"crdt:GCounter"``, ``"point:geographic"``.
    #: Round-trips — what you read here can be fed straight back.
    #: (Before 3.5 this was a Rust ``Debug`` rendering, e.g.
    #: ``"BinaryVector { dimensions: 64 }"``, which nothing accepted.)
    data_type: str
    #: Whether a write may leave the property null. ``False`` for a property
    #: declared NOT NULL, including one declared over rows that already
    #: existed (those rows read null; every later write must supply it).
    nullable: bool
    is_indexed: bool
    description: str | None

class IndexInfo:
    """Information about an index."""

    name: str
    index_type: str
    properties: list[str]
    status: str

class ConstraintInfo:
    """Information about a constraint."""

    name: str
    constraint_type: str
    properties: list[str]
    enabled: bool

class LabelInfo:
    """Information about a vertex label."""

    name: str
    count: int
    properties: list[PropertyInfo]
    indexes: list[IndexInfo]
    constraints: list[ConstraintInfo]
    description: str | None

class EdgeTypeInfo:
    """Information about an edge type."""

    name: str
    count: int
    source_labels: list[str]
    target_labels: list[str]
    properties: list[PropertyInfo]
    indexes: list[IndexInfo]
    constraints: list[ConstraintInfo]
    description: str | None

class RuleInfo:
    """Metadata about a registered Locy rule."""

    name: str
    clause_count: int
    is_recursive: bool

class RuleRegistry:
    """Facade for managing pre-compiled Locy rules.

    Database-level registries persist registered rules to
    ``catalog/locy_rules.json`` so they survive restarts; session-,
    transaction-, and fork-scoped registries are ephemeral.
    """

    def register(self, program: str) -> None: ...
    def remove(self, name: str) -> bool: ...
    def list(self) -> list[str]: ...
    def get(self, name: str) -> RuleInfo | None: ...
    def clear(self) -> None: ...
    def count(self) -> int: ...

class AsyncRuleRegistry:
    """Async, durable facade for the database-level Locy rule registry.

    Mutating methods are awaitable because they persist registered rule
    sources to ``catalog/locy_rules.json``.
    """

    async def register(self, program: str) -> None: ...
    async def remove(self, name: str) -> bool: ...
    def list(self) -> list[str]: ...
    def get(self, name: str) -> RuleInfo | None: ...
    async def clear(self) -> None: ...
    def count(self) -> int: ...

class Compaction:
    """Facade for compaction operations (sync)."""

    def compact(self, name: str) -> CompactionStats: ...
    def wait(self) -> None: ...

class AsyncCompaction:
    """Facade for compaction operations (async)."""

    async def compact(self, name: str) -> CompactionStats: ...
    async def wait(self) -> None: ...

class Indexes:
    """Facade for index management (sync)."""

    def list(self, label: str | None = None) -> builtins.list[IndexDefinitionInfo]: ...
    def rebuild(self, label: str, background: bool = False) -> str | None: ...
    def rebuild_status(self) -> builtins.list[IndexRebuildTaskInfo]: ...
    def retry_failed(self) -> builtins.list[str]: ...

class AsyncIndexes:
    """Facade for index management (async)."""

    def list(self, label: str | None = None) -> builtins.list[IndexDefinitionInfo]: ...
    async def rebuild(self, label: str, background: bool = False) -> str | None: ...
    async def rebuild_status(self) -> builtins.list[IndexRebuildTaskInfo]: ...
    async def retry_failed(self) -> builtins.list[str]: ...

class SnapshotInfo:
    """Information about a database snapshot."""

    snapshot_id: str
    name: str | None
    created_at: str
    version_hwm: int

class IndexRebuildTaskInfo:
    """Status of a background index rebuild task."""

    id: str
    label: str
    status: str
    created_at: str
    started_at: str | None
    completed_at: str | None
    error: str | None
    retry_count: int

class IndexDefinitionInfo:
    """Definition of an index in the schema."""

    name: str
    index_type: str
    label: str
    properties: list[str]
    state: str

# =============================================================================
# Data Classes — Bulk Loading
# =============================================================================

class BulkStats:
    """Statistics from a bulk loading operation."""

    vertices_inserted: int
    edges_inserted: int
    indexes_rebuilt: int
    duration_secs: float
    index_build_duration_secs: float
    index_task_ids: list[str]
    indexes_pending: bool
    load_id: str
    """The load's id; pass it to ``bulk_load_applied``."""
    warnings: list[str]
    """Steps after the commit point that failed without affecting the load."""

class BulkProgress:
    """Progress callback data during bulk loading."""

    phase: str
    rows_processed: int
    total_rows: int | None
    current_label: str | None
    elapsed_secs: float

# =============================================================================
# Data Classes — Locy
# =============================================================================

class LocyStats:
    """Statistics from a Locy program evaluation."""

    strata_evaluated: int
    total_iterations: int
    derived_nodes: int
    derived_edges: int
    evaluation_time_secs: float
    queries_executed: int
    mutations_executed: int
    peak_memory_bytes: int
    hypothetical_strata_evaluated: int
    """Strata derived by ``ASSUME`` / ``ABDUCE`` re-evaluations, summed."""
    hypothetical_strata_reused: int
    """Strata those re-evaluations reused because their mutation could not affect them."""
    hypothetical_facts_derived: int
    """Facts the derived (not reused) hypothetical strata produced."""
    sequenced_strata_evaluated: int
    """Strata derived again after a top-level command wrote and a later command read the facts."""
    sequenced_strata_reused: int
    """Strata those re-derivations reused because the write could not affect them."""

class LocyResult:
    """Result of a Locy program evaluation."""

    @property
    def derived(self) -> dict[str, list[dict[str, Any]]]:
        """Every rule's facts, as they stood before the program's first command.

        Rules the evaluation left out because only goal-directed ``QUERY``
        commands needed them (the default ``goal_directed="auto"``) are derived
        on the first access, against the snapshot the evaluation read, and
        added to this dict, and the warnings that derivation raised are
        appended to ``warnings``. That access blocks while they are derived
        (in async code, ``await derived_async()`` instead) and raises what
        the derivation raised.
        """
    async def derived_async(self) -> dict[str, list[dict[str, Any]]]:
        """``derived``, without blocking the event loop.

        Derives the rules the evaluation left out on the runtime, then
        returns the same dict ``derived`` does. Use this from async code.
        """
    stats: Any
    command_results: Any
    warnings: Any
    """Runtime warnings, one dict each: ``code`` (snake_case), ``severity``
    (``"info"`` for a status report such as ``shared_dependency_resolved``,
    else ``"warning"``), ``message``, ``rule_name``, ``variable_count``,
    ``key_group``, and ``probability`` — the structured shared-dependency
    diagnostic (``inference_mode``, ``resolution``, ``reason``,
    ``groups_detected``, ``groups_fallen_back``,
    ``configured_bdd_variable_limit``, ``effective_bdd_variable_limit``) or
    ``None``."""
    notices: list[str]
    """What the program has to say about its answer beyond ``warnings``.

    A bound that cut an ``ABDUCE`` (``max_abduce_candidates``,
    ``max_abduce_results``), and the warnings a Cypher statement gives: a default
    hop bound that ended a path search, an algorithm that had not settled. The
    rules the evaluation left out add theirs when ``derived`` first derives
    them."""
    compile_warnings: list[dict[str, str]]
    approximate_groups: Any
    derived_fact_set: Any
    metrics: QueryMetrics
    """Timing and scan counters, the same type a Cypher ``QueryResult`` carries.

    ``parse_time_ms`` is always ``0.0`` here and ``plan_cache_hit`` is always
    ``False``: Locy does not go through the Cypher parse/cache path those
    measure. ``plan_time_ms`` times the program's logical planning and
    ``exec_time_ms`` is the remainder. Every other field is real.
    """

    def has_warning(self, code: str) -> bool:
        """Whether a runtime warning with this snake_case ``code`` was emitted."""
        ...
    def warnings_list(self) -> Any: ...
    def derived_facts(self, rule: str) -> list[dict[str, Any]] | None: ...
    def rows(self) -> list[dict[str, Any]] | None: ...
    def columns(self) -> list[str] | None: ...
    @property
    def iterations(self) -> int: ...
    @property
    def timed_out(self) -> bool: ...
    @property
    def incomplete(self) -> dict[str, Any] | None: ...

class CompiledProgram:
    """A compiled Locy program ready for evaluation."""

    @property
    def num_strata(self) -> int: ...
    @property
    def num_rules(self) -> int: ...
    @property
    def rule_names(self) -> list[str]: ...

class DerivedFactSet:
    """Opaque wrapper around a Locy-derived fact set.

    Obtained from ``LocyResult.derived_fact_set`` and passed to ``tx.apply()``.
    """

    @property
    def evaluated_at_version(self) -> int: ...
    @property
    def vertex_count(self) -> int: ...
    @property
    def edge_count(self) -> int: ...
    @property
    def fact_count(self) -> int: ...
    @property
    def vertices(self) -> dict[str, list[dict[str, Any]]]: ...
    @property
    def edges(self) -> list[dict[str, Any]]: ...
    def is_empty(self) -> bool: ...

# =============================================================================
# Data Classes — Compaction & Metrics
# =============================================================================

class CompactionStats:
    """What a compaction operation actually did."""

    tables_optimized: int
    fragments_removed: int
    fragments_added: int
    files_removed: int
    files_added: int
    bytes_reclaimed: int
    duration_secs: float
    semantic_passes: int
    crdt_merges: int

class DatabaseMetrics:
    """Database-wide metrics snapshot."""

    l0_mutation_count: int
    l0_estimated_size_bytes: int
    schema_version: int
    uptime_secs: float
    active_sessions: int
    l1_run_count: int
    write_throttle_pressure: float
    write_throttle_waits: int
    write_throttle_wait_time_secs: float
    writes_stalled: int
    compaction_in_progress: bool
    wal_size_bytes: int
    wal_lsn: int
    total_queries: int
    total_commits: int
    storage_metadata_cache_bytes: int
    storage_index_cache_bytes: int
    adjacency_cache_bytes: int
    """Bytes of cached adjacency CSRs, leased or not, across the database,
    its forks and pinned views. At or under ``adjacency_cache_max_bytes``
    whenever no query holds a CSR."""
    adjacency_cache_max_bytes: int
    """The adjacency cache budget (``cache_size``)."""
    adjacency_cache_evictions: int
    """Cached CSRs evicted to stay within the budget."""
    adjacency_cache_warms: int
    """CSRs built from storage (cache misses). Rising steadily under a
    repeated workload means the working set exceeds the budget."""
    adjacency_cache_oversize_admissions: int
    """CSRs built although each alone exceeded the budget."""
    adjacency_overlay_bytes: int
    """Estimated bytes of edges held in the in-memory overlay (not charged
    to the budget)."""
    adjacency_shadow_bytes: int
    """Estimated bytes of deleted-edge history kept for pinned readers (not
    charged to the budget)."""
    property_cache_bytes: int
    """Estimated bytes held by the property cache, bounded by
    ``cache_size``."""

class SessionMetrics:
    """Metrics for a session's lifetime."""

    session_id: str
    active_since_secs: float
    queries_executed: int
    locy_evaluations: int
    total_query_time_secs: float
    transactions_committed: int
    transactions_rolled_back: int
    total_rows_returned: int
    total_rows_scanned: int
    plan_cache_hits: int
    plan_cache_misses: int
    plan_cache_size: int

class SessionCapabilities:
    """Session capabilities snapshot."""

    can_write: bool
    can_pin: bool
    isolation: str
    has_notifications: bool
    write_lease: str | None

# =============================================================================
# Data Classes — Transaction & Mutation Results
# =============================================================================

class RulePromotionError:
    """A rule promotion error from a transaction commit."""

    rule_text: str
    error: str

class CommitResult:
    """Result of committing a transaction."""

    mutations_committed: int
    rules_promoted: int
    version: int
    started_at_version: int
    wal_lsn: int
    duration_secs: float
    rule_promotion_errors: list[RulePromotionError]

    def version_gap(self) -> int: ...

class ExecuteResult:
    """Result of a ``transaction.execute()`` call."""

    affected_rows: int
    nodes_created: int
    nodes_deleted: int
    relationships_created: int
    relationships_deleted: int
    properties_set: int
    properties_removed: int
    labels_added: int
    labels_removed: int
    metrics: dict[str, Any]

class ApplyResult:
    """Result of applying a DerivedFactSet to a transaction."""

    facts_applied: int
    """Changes applied, without ``facts_unmatched``."""
    facts_unmatched: int
    """Changes that did nothing: what they match is not in the transaction's
    snapshot. ``warnings`` then says so."""
    version_gap: int
    warnings: list[QueryWarning]

# =============================================================================
# Data Classes — Xervo (ML Runtime)
# =============================================================================

class Message:
    """A message in a conversation (role + text content)."""

    role: str
    content: str

    def __new__(cls, role: str, content: str) -> Message: ...
    @staticmethod
    def user(text: str) -> Message: ...
    @staticmethod
    def assistant(text: str) -> Message: ...
    @staticmethod
    def system(text: str) -> Message: ...

class TokenUsage:
    """Token usage statistics from a generation call."""

    prompt_tokens: int
    completion_tokens: int
    total_tokens: int

class GenerationResult:
    """Result of a Xervo generation call."""

    text: str
    usage: TokenUsage | None

class ExtractedFact:
    """One fact from ``Xervo.extract_facts``: the rows of ``uni.nlp.extract``.

    Character offsets (as ``str`` indexes) into the input text, or for a
    conversation the turn named by ``head_turn`` / ``tail_turn``, so
    ``text[f.head_start:f.head_end]`` is the mention; speakers have no offsets.
    ``confidence`` is ``1 / (1 + e^-margin)``, not a calibrated probability.
    """

    doc: int
    window: int
    head: int
    head_text: str
    head_type: str
    head_speaker: bool
    head_start: int | None
    head_end: int | None
    head_turn: int | None
    relation: str
    tail: int
    tail_text: str
    tail_type: str
    tail_speaker: bool
    tail_start: int | None
    tail_end: int | None
    tail_turn: int | None
    polarity: str
    modality: str
    holder: int | None
    time: int | None
    margin: float
    confidence: float
    model_alias: str
    model_id: str

class ExtractedEntity:
    """One entity from ``Xervo.extract_entities``: the rows of ``uni.nlp.entities``.

    ``mention_starts``, ``mention_ends`` and ``mention_turns`` are parallel to
    ``mentions``.
    """

    doc: int
    window: int
    entity: int
    text: str
    entity_type: str
    speaker: bool
    mentions: list[str]
    mention_starts: list[int | None]
    mention_ends: list[int | None]
    mention_turns: list[int | None]
    model_alias: str
    model_id: str

class AnalyzedWord:
    """One word from ``Xervo.analyze_words``: the rows of ``uni.nlp.words``.

    ``word`` and ``head`` index words across the whole document, so ``head``
    names another row's ``word``; it is ``None`` for a sentence root.
    ``start`` / ``end`` are character offsets into the input text, or for a
    conversation into turn ``turn``. Words past the encoder's limit carry no
    analysis.
    """

    doc: int
    window: int
    sentence: int | None
    word: int
    text: str
    start: int | None
    end: int | None
    turn: int | None
    speaker: str | None
    pos: str | None
    morph: str | None
    lemma: str | None
    head: int | None
    deprel: str | None
    model_alias: str
    model_id: str

class AnalyzedSentence:
    """One sentence from ``Xervo.analyze_sentences``: the rows of ``uni.nlp.sentences``.

    ``acts`` are the dialogue acts above the model's threshold (possibly
    several, or none); ``act_scores`` maps every act the model knows to its
    probability. ``whole`` is ``False`` when the sentence ran past the
    encoder's limit.
    """

    doc: int
    window: int
    sentence: int
    text: str
    start: int | None
    end: int | None
    turn: int | None
    speaker: str | None
    sentiment: str | None
    acts: list[str]
    act_scores: dict[str, float]
    whole: bool
    model_alias: str
    model_id: str

# =============================================================================
# Data Classes — Notifications & Coordination
# =============================================================================

class CommitNotification:
    """A commit notification describing the effects of a committed transaction."""

    version: int
    mutation_count: int
    labels_affected: list[str]
    edge_types_affected: list[str]
    rules_promoted: int
    timestamp: str
    tx_id: str
    session_id: str
    causal_version: int
    dropped_before: int
    """Commits lost immediately before this one because the consumer fell behind.

    ``0`` normally. Non-zero means the broadcaster evicted that many older
    commits; they cannot be redelivered. Filtered skips are never counted here.
    A consumer that invalidates a cache and re-reads can ignore this; one doing
    non-idempotent per-commit work must check it, or use the CDC surface, which
    guarantees a contiguous feed.
    """
    redacted: bool
    """Whether an authorization policy hid part of the commit from this session.

    The hidden labels and edge types are left out and ``mutation_count`` is 0. A
    commit that touched nothing the session may read is not delivered.
    """

class CancellationToken:
    """A cooperative cancellation token for long-running operations."""

    def cancel(self) -> None: ...
    def is_cancelled(self) -> bool: ...

class WriteLease:
    """Write lease configuration for multi-agent coordination.

    ``repr()`` is one of ``WriteLease.LOCAL`` (the default lock or lease),
    ``WriteLease.UNENFORCED``, ``WriteLease.DYNAMODB(...)`` or
    ``WriteLease.CUSTOM``. ``CUSTOM`` has no constructor and is read-back only:
    it denotes a lease provider configured in Rust, which is a trait object
    Python cannot supply. Passing one back to a builder raises ``ValueError``.
    """

    @staticmethod
    def LOCAL() -> WriteLease: ...
    @staticmethod
    def UNENFORCED() -> WriteLease: ...
    @staticmethod
    def DYNAMODB(table: str) -> WriteLease: ...

class ModelRuntime:
    """An opaque handle to a Xervo model runtime.

    Pass one handle to several ``UniBuilder``s so the databases share a single
    resident copy of the model weights instead of each loading its own.
    Equality and hashing are identity: two handles are equal exactly when they
    wrap the same underlying runtime.
    """

    @staticmethod
    def from_catalog_str(json: str) -> ModelRuntime: ...
    @staticmethod
    def from_catalog_file(path: str) -> ModelRuntime: ...
    @staticmethod
    async def from_catalog_str_async(json: str) -> ModelRuntime: ...
    @staticmethod
    async def from_catalog_file_async(path: str) -> ModelRuntime: ...
    def contains_alias(self, alias: str) -> bool: ...

# =============================================================================
# Data Classes — Prepared Statements
# =============================================================================

class PreparedQuery:
    """A prepared Cypher query that can be executed multiple times."""

    def execute(self, params: dict[str, Any] | None = None) -> QueryResult: ...
    def query_text(self) -> str: ...
    def bind(self) -> PreparedQueryBinder: ...

class PreparedLocy:
    """A prepared Locy program that can be executed multiple times."""

    def execute(self, params: dict[str, Any] | None = None) -> LocyResult: ...
    def program_text(self) -> str: ...
    def bind(self) -> PreparedLocyBinder: ...

class PreparedQueryBinder:
    """A fluent binder for executing a prepared Cypher query."""

    def param(self, name: str, value: Any) -> PreparedQueryBinder: ...
    def execute(self) -> QueryResult: ...

class PreparedLocyBinder:
    """A fluent binder for executing a prepared Locy program."""

    def param(self, name: str, value: Any) -> PreparedLocyBinder: ...
    def execute(self) -> LocyResult: ...

# =============================================================================
# Data Classes — Commit Streams
# =============================================================================

class CommitStream:
    """A synchronous iterator over commit notifications.

    ``close()`` also ends the wait of a reader in another thread. A Python
    callback (a plugin function, a hook) gets a ``RuntimeError`` for a read
    while another reader waits.
    """

    def close(self) -> None: ...
    def __iter__(self) -> CommitStream: ...
    def __next__(self) -> CommitNotification | None: ...
    def __enter__(self) -> CommitStream: ...
    def __exit__(
        self,
        exc_type: type[BaseException] | None = None,
        exc_val: BaseException | None = None,
        exc_tb: Any = None,
    ) -> bool: ...

class WatchBuilder:
    """Builder for configuring a commit watch stream."""

    def labels(self, labels: list[str]) -> WatchBuilder: ...
    def edge_types(self, types: list[str]) -> WatchBuilder: ...
    def debounce(self, seconds: float) -> WatchBuilder: ...
    def exclude_session(self, session_id: str) -> WatchBuilder: ...
    def build(self) -> CommitStream: ...
    def build_async(self) -> AsyncCommitStream: ...

# =============================================================================
# Builder Classes — Uni
# =============================================================================

class UniBuilder:
    """Builder for creating or opening a Uni database."""

    @staticmethod
    def open(path: str) -> UniBuilder: ...
    @staticmethod
    def create(path: str) -> UniBuilder: ...
    @staticmethod
    def open_existing(path: str) -> UniBuilder: ...
    @staticmethod
    def temporary() -> UniBuilder: ...
    @staticmethod
    def in_memory() -> UniBuilder: ...
    def hybrid(self, local_path: str, remote_url: str) -> UniBuilder: ...
    def cache_size(self, bytes: int) -> UniBuilder: ...
    def parallelism(self, n: int) -> UniBuilder: ...
    def schema_file(self, path: str) -> UniBuilder: ...
    def xervo_catalog_from_str(self, json: str) -> UniBuilder: ...
    def xervo_catalog_from_file(self, path: str) -> UniBuilder: ...
    def xervo_runtime(self, runtime: ModelRuntime) -> UniBuilder: ...
    def cloud_config(self, config: dict[str, Any]) -> UniBuilder: ...
    def storage_options(self, options: dict[str, str]) -> UniBuilder: ...
    def config(self, config: dict[str, Any]) -> UniBuilder: ...
    def batch_size(self, size: int) -> UniBuilder: ...
    def wal_enabled(self, enabled: bool) -> UniBuilder: ...
    def read_only(self) -> UniBuilder: ...
    def set_aside_stale_wal(self) -> UniBuilder: ...
    def skip_invalid_locy_rules(self, skip: bool) -> UniBuilder: ...
    def write_lease(self, lease: WriteLease) -> UniBuilder: ...
    def strict_schema(self, enabled: bool) -> UniBuilder: ...
    def max_forks(self, cap: int | None) -> UniBuilder: ...
    def fork_default_ttl(self, ttl: timedelta | None) -> UniBuilder: ...
    def fork_sweeper_interval(self, interval: timedelta) -> UniBuilder: ...
    def disable_fork_sweeper(self, disabled: bool) -> UniBuilder: ...
    def build(self) -> Uni: ...

# =============================================================================
# Builder Classes — Schema
# =============================================================================

class SchemaBuilder:
    """Builder for defining database schema."""

    def current(self) -> dict[str, Any]: ...
    def current_typed(self) -> Schema: ...
    def label(self, name: str, *, description: str | None = None) -> LabelBuilder: ...
    def edge_type(
        self,
        name: str,
        from_labels: list[str],
        to_labels: list[str],
        *,
        description: str | None = None,
    ) -> EdgeTypeBuilder: ...
    def apply(self) -> None: ...

class LabelBuilder:
    """Builder for defining a vertex label."""

    def property(
        self, name: str, data_type: str | DataType, *, description: str | None = None
    ) -> LabelBuilder: ...
    def property_nullable(
        self, name: str, data_type: str | DataType, *, description: str | None = None
    ) -> LabelBuilder: ...
    def vector(self, name: str, dimensions: int) -> LabelBuilder: ...
    def index(self, property: str, index_type: str | dict[str, Any]) -> LabelBuilder:
        """Add an index. ``index_type`` is a name (``"btree"``, ``"vector"``,
        ``"fulltext"``, ``"inverted"``) or a config dict with a ``"type"`` key.

        For ``"type": "vector"`` the optional ``"algorithm"`` is one of ``flat``,
        ``ivf_flat``, ``ivf_pq`` (default), ``ivf_sq``, ``ivf_rq``, ``hnsw_flat``,
        ``hnsw_sq``, ``hnsw_pq``, or ``muvera``; ``"metric"`` is ``cosine`` (default),
        ``l2``, or ``dot``. ``"muvera"`` (ColBERT/MaxSim Fixed-Dimensional Encoding over a
        ``list[Vector[N]]`` column) also accepts ``k_sim``, ``reps``, ``d_proj``,
        ``seed``, and ``inner`` (the ANN over the derived FDE column, default ``ivf_pq``).

        ``"embedding"`` turns on auto-embedding through a Xervo catalog alias:
        ``{"alias": "embed/default", "source_properties": ["title", "body"]}``
        (``"source"`` is accepted as the Cypher spelling), plus optional
        ``batch_size`` (default 32), ``document_prefix`` and ``query_prefix``.
        A malformed config raises instead of creating the index without it.
        """
        ...
    def unique(self, properties: str | builtins.list[str]) -> LabelBuilder:
        """Declare a UNIQUE constraint over one property or a list of properties.

        No two vertices of the label may hold the same values for all of them (a vertex
        missing one of them is not checked). Named ``{label}_{properties}_unique``
        and recorded in the same schema change as the rest of the batch;
        applying it again is a no-op. ``apply()`` raises
        :class:`UniConstraintError`, recording nothing, when existing vertices of the label
        already break it, and :class:`UniSchemaError` when a property is not
        declared.
        """
        ...
    def done(self) -> SchemaBuilder: ...
    def apply(self) -> None: ...

class EdgeTypeBuilder:
    """Builder for defining an edge type."""

    def property(
        self, name: str, data_type: str | DataType, *, description: str | None = None
    ) -> EdgeTypeBuilder:
        """Declare a NOT NULL property of the edge type.

        Every relationship of the type must carry a non-null value for it on
        every write path, as for a label's NOT NULL property; a write that
        leaves it missing or null raises ``UniConstraintError``. Declared on an
        edge type that already holds relationships, those relationships keep
        reading null and every later write is held to it. Use
        ``property_nullable`` for an optional property.
        """
        ...
    def property_nullable(
        self, name: str, data_type: str | DataType, *, description: str | None = None
    ) -> EdgeTypeBuilder: ...
    def unique(self, properties: str | builtins.list[str]) -> EdgeTypeBuilder:
        """Declare a UNIQUE constraint over one property or a list of properties.

        No two edges of the type may hold the same values for all of them (a edge
        missing one of them is not checked). Named ``{edge_type}_{properties}_unique``
        and recorded in the same schema change as the rest of the batch;
        applying it again is a no-op. ``apply()`` raises
        :class:`UniConstraintError`, recording nothing, when existing edges of the type
        already break it, and :class:`UniSchemaError` when a property is not
        declared.
        """
        ...
    def done(self) -> SchemaBuilder: ...
    def apply(self) -> None: ...

# =============================================================================
# Builder Classes — Session-Level Query Builders
# =============================================================================

class SessionQueryBuilder:
    """Fluent builder for parameterized read queries on a session."""

    def param(self, name: str, value: Any) -> SessionQueryBuilder: ...
    def params(self, params: dict[str, Any]) -> SessionQueryBuilder: ...
    def timeout(self, seconds: float) -> SessionQueryBuilder: ...
    def max_memory(self, bytes: int) -> SessionQueryBuilder: ...
    def cancellation_token(self, token: CancellationToken) -> SessionQueryBuilder: ...
    def fetch_all(self) -> QueryResult: ...
    def fetch_one(self) -> Row | None: ...
    def cursor(self) -> QueryCursor: ...
    def explain(self) -> ExplainOutput: ...
    def profile(self) -> tuple[QueryResult, ProfileOutput]: ...

class SessionLocyBuilder:
    """Fluent builder for Locy evaluation on a session."""

    def param(self, name: str, value: Any) -> SessionLocyBuilder: ...
    def params(self, params: dict[str, Any]) -> SessionLocyBuilder: ...
    def timeout(self, seconds: float) -> SessionLocyBuilder: ...
    def max_iterations(self, n: int) -> SessionLocyBuilder: ...
    def max_memory(self, bytes: int) -> SessionLocyBuilder: ...
    def with_config(
        self, config: dict[str, Any] | LocyConfig
    ) -> SessionLocyBuilder: ...
    def cancellation_token(self, token: CancellationToken) -> SessionLocyBuilder: ...
    def run(self) -> LocyResult: ...
    def explain(self) -> LocyExplainOutput: ...
    def profile(self) -> tuple[LocyResult, LocyProfileOutput]: ...

class Params:
    """Session-scoped parameter store, returned by ``Session.params()``.

    Every statement of the session reads a value as ``$session.<key>``, also in
    its transactions and from its prepared statements, as it is when the
    statement starts. A dict bound as the parameter ``session`` wins key by key.
    """

    def set(self, key: str, value: Any) -> None: ...
    def get(self, key: str) -> Any | None: ...
    def unset(self, key: str) -> Any | None: ...
    def get_all(self) -> dict[str, Any]: ...
    def set_all(self, params: dict[str, Any]) -> None: ...

# =============================================================================
# Builder Classes — Transaction Builders
# =============================================================================

class TransactionBuilder:
    """Builder for creating a transaction with options."""

    def timeout(self, seconds: float) -> TransactionBuilder: ...
    def isolation(self, level: str) -> TransactionBuilder: ...
    def start(self) -> Transaction: ...

class TxQueryBuilder:
    """Fluent builder for read queries within a transaction."""

    def param(self, name: str, value: Any) -> TxQueryBuilder: ...
    def timeout(self, seconds: float) -> TxQueryBuilder: ...
    def max_memory(self, bytes: int) -> TxQueryBuilder: ...
    def cancellation_token(self, token: CancellationToken) -> TxQueryBuilder: ...
    def profile(self) -> tuple[QueryResult, ProfileOutput]: ...
    def fetch_all(self) -> QueryResult: ...
    def fetch_one(self) -> Row | None: ...
    def execute(self) -> ExecuteResult: ...
    def cursor(self) -> QueryCursor: ...

class TxExecuteBuilder:
    """Fluent builder for mutations within a transaction."""

    def param(self, name: str, value: Any) -> TxExecuteBuilder: ...
    def timeout(self, seconds: float) -> TxExecuteBuilder: ...
    def max_memory(self, bytes: int) -> TxExecuteBuilder: ...
    def cancellation_token(self, token: CancellationToken) -> TxExecuteBuilder: ...
    def run(self) -> ExecuteResult: ...
    def profile(self) -> tuple[ExecuteResult, ProfileOutput]: ...
    def params(self, params: dict[str, Any]) -> TxExecuteBuilder: ...

class TxLocyBuilder:
    """Fluent builder for Locy evaluation within a transaction."""

    def param(self, name: str, value: Any) -> TxLocyBuilder: ...
    def timeout(self, seconds: float) -> TxLocyBuilder: ...
    def max_iterations(self, n: int) -> TxLocyBuilder: ...
    def max_memory(self, bytes: int) -> TxLocyBuilder: ...
    def with_config(self, config: dict[str, Any] | LocyConfig) -> TxLocyBuilder: ...
    def cancellation_token(self, token: CancellationToken) -> TxLocyBuilder: ...
    def run(self) -> LocyResult: ...
    def profile(self) -> tuple[LocyResult, LocyProfileOutput]: ...
    def params(self, params: dict[str, Any]) -> TxLocyBuilder: ...

class ApplyBuilder:
    """Fluent builder for applying derived facts.

    Defaults to fresh-required (version gap must be 0); chain
    ``allow_stale()`` or ``max_version_gap(n)`` to opt out.
    """

    def require_fresh(self, require: bool) -> ApplyBuilder: ...
    def allow_stale(self) -> ApplyBuilder: ...
    def max_version_gap(self, gap: int) -> ApplyBuilder: ...
    def run(self) -> ApplyResult: ...

# =============================================================================
# Builder Classes — Bulk Loading
# =============================================================================

class BulkWriter:
    """High-performance bulk data loader."""

    @property
    def load_id(self) -> str:
        """The load's id; still readable after ``commit`` or ``abort``."""
        ...
    def insert_vertices(self, label: str, vertices: list[dict[str, Any]]) -> list[int]:
        """Stage ``vertices`` of ``label``; returns their vertex ids.

        Each row gets the label's DDL defaults, is put in its declared form
        (a float list in a vector column becomes a vector, a CRDT the
        validated CRDT) and has its auto-embedded columns filled by the
        database's embedding runtime, as a Cypher ``CREATE`` would; a vector
        the row supplies is kept. Vector dimensions are always checked;
        NOT NULL / UNIQUE / CHECK only with ``validate_constraints``.

        A failed call stages nothing (earlier calls stay staged). Raises when
        auto-embedding fails (no runtime configured, model error, wrong
        output width), a CRDT is invalid, a vector has the wrong length, or
        a constraint fails.
        """
        ...
    def insert_edges(
        self,
        edge_type: str,
        edges: list[tuple[int, int, dict[str, Any]]],
    ) -> None: ...
    def stats(self) -> BulkStats: ...
    def touched_labels(self) -> list[str]: ...
    def touched_edge_types(self) -> list[str]: ...
    def commit(self) -> BulkStats: ...
    def abort(self) -> None: ...
    def __enter__(self) -> BulkWriter: ...
    def __exit__(
        self,
        exc_type: type[BaseException] | None = None,
        exc_val: BaseException | None = None,
        exc_tb: Any = None,
    ) -> bool: ...

# =============================================================================
# Builder Classes — Streaming Appender
# =============================================================================

class StreamingAppender:
    """Streaming data appender for a single label.

    Threads may share one appender: their calls run one after the other.
    """

    def append(self, properties: dict[str, Any]) -> None:
        """Buffer one row, staging the buffer once it is full.

        A full buffer is staged as ``BulkWriter.insert_vertices`` stages rows
        (declared form, auto-embedding, checks) and raises as it does; none of
        a failed buffer's rows is staged."""
        ...
    def write_batch(self, batch: Any) -> None: ...
    def finish(self) -> BulkStats: ...
    def abort(self) -> None: ...
    def buffered_count(self) -> int: ...
    def __enter__(self) -> StreamingAppender: ...
    def __exit__(
        self,
        exc_type: type[BaseException] | None = None,
        exc_val: BaseException | None = None,
        exc_tb: Any = None,
    ) -> bool: ...

# =============================================================================
# Builder Classes — Session Templates
# =============================================================================

class SessionTemplateBuilder:
    """Builder for pre-configured session templates."""

    def param(self, key: str, value: Any) -> SessionTemplateBuilder: ...
    def rules(self, program: str) -> SessionTemplateBuilder: ...
    def hook(self, name: str, hook: Any) -> SessionTemplateBuilder: ...
    def query_timeout(self, seconds: float) -> SessionTemplateBuilder: ...
    def transaction_timeout(self, seconds: float) -> SessionTemplateBuilder: ...
    def build(self) -> SessionTemplate: ...

class SessionTemplate:
    """A pre-configured session factory."""

    def create(self) -> Session: ...

# =============================================================================
# Query Cursor
# =============================================================================

class QueryCursor:
    """Streaming cursor for large result sets.

    Threads may share one cursor: each row is returned once. A Python callback
    (a plugin function, a hook) gets a ``RuntimeError`` for a call while another
    one runs, since it cannot wait for its own statement.
    """

    @property
    def columns(self) -> list[str]: ...
    def fetch_one(self) -> Row | None: ...
    def fetch_many(self, n: int) -> list[Row]: ...
    def fetch_all(self) -> list[Row]: ...
    def close(self) -> None: ...
    def __iter__(self) -> QueryCursor: ...
    def __next__(self) -> Row: ...
    def __enter__(self) -> QueryCursor: ...
    def __exit__(
        self,
        exc_type: type[BaseException] | None = None,
        exc_val: BaseException | None = None,
        exc_tb: Any = None,
    ) -> bool: ...

# =============================================================================
# Xervo (ML Runtime)
# =============================================================================

class Xervo:
    """Synchronous facade for embedding and text generation."""

    def is_available(self) -> bool: ...
    def raw_runtime(self) -> ModelRuntime | None: ...
    def prefetch(self, aliases: list[str]) -> None: ...
    def prefetch_all(self) -> None: ...
    def embed(self, alias: str, texts: list[str]) -> list[list[float]]: ...
    def generate(
        self,
        alias: str,
        messages: list[Message | dict[str, Any]],
        max_tokens: int | None = None,
        temperature: float | None = None,
        top_p: float | None = None,
    ) -> GenerationResult: ...
    def generate_text(
        self,
        alias: str,
        prompt: str,
        max_tokens: int | None = None,
        temperature: float | None = None,
        top_p: float | None = None,
    ) -> GenerationResult: ...
    def extract_facts(
        self,
        input: str | list[str] | list[dict[str, str]],
        *,
        alias: str | None = None,
        relations: list[str | dict[str, str | None]] | None = None,
        entity_types: list[str | dict[str, str | None]] | None = None,
        schema: str | dict[str, list[str]] | None = None,
        top_per_pair: int | None = None,
        rel_offsets: dict[str, float] | None = None,
    ) -> list[ExtractedFact]:
        """Extract facts with a kniv v7 model (the rows of ``uni.nlp.extract``).

        ``input`` is a string, a list of strings (one document each), or a
        list of ``{"speaker", "text"}`` dicts (one conversation).
        ``schema="graph"`` derives relations and entity types from the
        declared schema. ``alias=None`` uses ``"nlp/default"``. Raises
        ``UniInvalidArgumentError`` for malformed arguments before any model
        call.

        Span offsets are character offsets, so ``text[f.head_start:f.head_end]``
        is the mention.
        """
        ...
    def extract_entities(
        self,
        input: str | list[str] | list[dict[str, str]],
        *,
        alias: str | None = None,
        entity_types: list[str | dict[str, str | None]] | None = None,
        schema: str | dict[str, list[str]] | None = None,
    ) -> list[ExtractedEntity]:
        """Extract typed entities with a kniv v7 model (the rows of ``uni.nlp.entities``)."""
        ...
    def analyze_words(
        self,
        input: str | list[str] | list[dict[str, str]],
        *,
        alias: str | None = None,
    ) -> list[AnalyzedWord]:
        """Analyse text word by word with a kniv v7 model (the rows of ``uni.nlp.words``).

        Part of speech, morphology, lemma, and dependency head and relation.
        ``input`` is as for ``extract_facts``; ``alias=None`` uses
        ``"nlp/default"``.
        """
        ...
    def analyze_sentences(
        self,
        input: str | list[str] | list[dict[str, str]],
        *,
        alias: str | None = None,
    ) -> list[AnalyzedSentence]:
        """Analyse text sentence by sentence with a kniv v7 model (the rows of ``uni.nlp.sentences``).

        Sentiment and dialogue acts. ``input`` is as for ``extract_facts``.
        """
        ...

# =============================================================================
# Session (Sync)
# =============================================================================

class Session:
    """A query session with scoped variables.

    Sessions are the primary scope for reads and the factory for transactions.
    Create via ``db.session()``.

    Example::

        session = db.session()
        session.params().set("threshold", 0.5)
        results = session.query(
            "MATCH (n) WHERE n.score > $session.threshold RETURN n"
        )
    """

    # --- Parameters ---
    def params(self) -> Params: ...

    # --- Cypher Reads ---
    def query(
        self, cypher: str, params: dict[str, Any] | None = None
    ) -> QueryResult: ...
    def query_with(self, cypher: str) -> SessionQueryBuilder: ...
    def run(self, cypher: str) -> QueryResult: ...

    # --- Locy ---
    def locy(
        self, program: str, params: dict[str, Any] | None = None
    ) -> LocyResult: ...
    def locy_with(self, program: str) -> SessionLocyBuilder: ...
    def rules(self) -> RuleRegistry: ...
    def compile_locy(self, program: str) -> CompiledProgram: ...

    # --- Prepared Statements ---
    def prepare(self, cypher: str) -> PreparedQuery: ...
    def prepare_locy(self, program: str) -> PreparedLocy: ...

    # --- Transaction Factory ---
    def tx(self) -> Transaction: ...
    def scratch(self) -> Transaction:
        """Begin a scratch transaction: like ``tx()``, but ``commit()`` is
        refused, so its writes are always discarded."""
        ...
    def tx_with(self) -> TransactionBuilder: ...

    # --- Forks ---
    def fork(self, name: str) -> ForkBuilder: ...
    def fork_schema(self) -> ForkSchemaBuilder: ...
    def is_forked(self) -> bool: ...

    # --- Maintenance ---
    def flush(self) -> None: ...

    # --- Bulk loads ---
    def bulk_load_applied(self, load_id: str) -> bool:
        """Whether the bulk load ``load_id``, run through this session, reached its
        commit point. On a forked session it answers for loads on that fork."""
        ...

    # --- Version Pinning ---
    def pin_to_version(self, snapshot_id: str) -> None: ...
    def pin_to_timestamp(self, epoch_secs: float) -> None: ...
    def refresh(self) -> None: ...
    def is_pinned(self) -> bool: ...

    # --- Hooks & Notifications ---
    def add_hook(self, name: str, hook: Any) -> None: ...
    def remove_hook(self, name: str) -> bool: ...
    def list_hooks(self) -> list[str]: ...
    def clear_hooks(self) -> None: ...
    def watch(self) -> CommitStream: ...
    def watch_with(self) -> WatchBuilder: ...

    # --- Cancellation ---
    def cancel(self) -> None: ...
    def cancellation_token(self) -> CancellationToken: ...

    # --- Observability ---
    def id(self) -> str: ...
    def capabilities(self) -> SessionCapabilities: ...
    def metrics(self) -> SessionMetrics: ...

    # --- Plugins ---
    def set_plugin_id(self, plugin_id: str) -> None: ...
    def set_plugin_version(self, version: str) -> None: ...
    def load_python_plugin(
        self,
        module_src: str,
        module_name: str,
        grants: list[str] | None = None,
        limits: dict[str, Any] | None = None,
    ) -> dict[str, Any]: ...
    def finalize_plugin(
        self,
        plugin_id: str,
        version: str | None = None,
        grants: list[str] | None = None,
        limits: dict[str, Any] | None = None,
    ) -> dict[str, Any]: ...
    def scalar_fn(
        self,
        name: str,
        args: Any,
        returns: str,
        vectorized: bool = False,
        determinism: str = "pure",
        null_handling: str = "propagate",
    ) -> Callable[..., Any]:
        """Declare a scalar function of the plugin under construction.

        A null argument makes the result null without calling the function;
        with ``null_handling="user_handled"`` it is called with ``None``.
        """
        ...
    def aggregate_fn(
        self,
        name: str,
        args: Any,
        returns: str,
        determinism: str = "pure",
        null_handling: str = "propagate",
    ) -> Callable[..., Any]:
        """Declare an aggregate of the plugin under construction.

        A row with a null argument is skipped; with
        ``null_handling="user_handled"`` it is accumulated with ``None``.
        """
        ...
    def procedure(
        self,
        name: str,
        args: Any,
        yields: Any,
        mode: str = "read",
        null_handling: str = "user_handled",
    ) -> Callable[..., Any]:
        """Declare a procedure of the plugin under construction.

        A yield is a type (``"int"``, named ``col0``, ``col1``, ...) or
        ``"name:type"``, the name being the key of the dicts it returns. With
        ``null_handling="propagate"`` a call with a null argument yields
        nothing.
        """
        ...

    # --- Context Manager ---
    def __enter__(self) -> Session: ...
    def __exit__(
        self,
        exc_type: type[BaseException] | None = None,
        exc_val: BaseException | None = None,
        exc_tb: Any = None,
    ) -> bool:
        ...

        # =============================================================================
        # Transaction (Sync)
        # =============================================================================

    def compile_locy_with_config(
        self, program: str, config: LocyConfig | dict[str, Any]
    ) -> CompiledProgram: ...
    def build_fork_local_index(self, label: str, column: str, kind: str) -> None: ...
    def execute_with_retry(self, cypher: str) -> ExecuteResult: ...
    def replacement_scans_enabled(self) -> bool: ...
    def set_replacement_scans(self, enabled: bool) -> None: ...

class Transaction:
    """A database transaction with ACID guarantees.

    Use as a context manager for automatic rollback on error::

        with session.tx() as tx:
            tx.execute("CREATE (n:Person {name: 'Alice'})")
            tx.commit()

    Threads may share one transaction. ``commit()`` and ``rollback()`` raise
    ``RuntimeError`` while another thread runs a statement in it; leaving the
    ``with`` block cancels that statement, waits for its end and rolls back. A
    Python callback (a plugin function, a hook) cannot wait for a statement, so
    leaving the block there raises ``RuntimeError`` too and changes nothing.
    """

    # --- Cypher Reads ---
    def query(
        self, cypher: str, params: dict[str, Any] | None = None
    ) -> QueryResult: ...
    def query_with(self, cypher: str) -> TxQueryBuilder: ...

    # --- Cypher Writes ---
    def execute(
        self, cypher: str, params: dict[str, Any] | None = None
    ) -> ExecuteResult: ...
    def execute_with(self, cypher: str) -> TxExecuteBuilder: ...

    # --- Locy ---
    def locy(
        self, program: str, params: dict[str, Any] | None = None
    ) -> LocyResult: ...
    def locy_with(self, program: str) -> TxLocyBuilder: ...

    # --- Apply DerivedFactSet ---
    def apply(self, derived: DerivedFactSet) -> ApplyResult: ...
    def apply_with(self, derived: DerivedFactSet) -> ApplyBuilder: ...

    # --- Rule Management ---
    def rules(self) -> RuleRegistry: ...

    # --- Prepared Statements ---
    def prepare(self, cypher: str) -> PreparedQuery: ...
    def prepare_locy(self, program: str) -> PreparedLocy: ...

    # --- Lifecycle ---
    def commit(self) -> CommitResult: ...
    def rollback(self) -> None: ...
    def id(self) -> str: ...
    def started_at_version(self) -> int: ...
    def is_dirty(self) -> bool: ...
    def is_completed(self) -> bool: ...

    # --- Cancellation ---
    def cancel(self) -> None: ...
    def cancellation_token(self) -> CancellationToken: ...

    # --- Bulk Loading ---
    def bulk_writer(self) -> TxBulkWriterBuilder: ...
    def appender(self, label: str) -> StreamingAppender: ...
    def appender_builder(self, label: str) -> TxAppenderBuilder: ...

    # --- Context Manager ---
    def __enter__(self) -> Transaction: ...
    def __exit__(
        self,
        exc_type: type[BaseException] | None = None,
        exc_val: BaseException | None = None,
        exc_tb: Any = None,
    ) -> bool: ...

class TxBulkWriterBuilder:
    """Builder for configuring bulk data loading within a transaction."""
    def defer_vector_indexes(self, defer: bool) -> TxBulkWriterBuilder:
        """``True``: the loaded labels' vector, multi-vector and sparse-vector
        indexes are marked stale at commit and rebuilt by the background
        index worker. ``False``: rebuilt before ``commit`` returns. Unset:
        follows ``async_indexes``."""
        ...
    def defer_scalar_indexes(self, defer: bool) -> TxBulkWriterBuilder:
        """As ``defer_vector_indexes``, for every non-vector index (scalar,
        full-text, JSON full-text, inverted)."""
        ...
    def batch_size(self, size: int) -> TxBulkWriterBuilder: ...
    def async_indexes(self, async_: bool) -> TxBulkWriterBuilder:
        """Rebuild indexes in the background after commit: the default for
        each index kind whose own ``defer_*_indexes`` flag is unset."""
        ...
    def validate_constraints(self, validate: bool) -> TxBulkWriterBuilder: ...
    def max_buffer_size_bytes(self, size: int) -> TxBulkWriterBuilder: ...
    def on_progress(
        self, callback: Callable[[BulkProgress], None]
    ) -> TxBulkWriterBuilder:
        """Call ``callback`` as the load progresses, from inside the insert or
        commit. Calling the same writer from it raises ``RuntimeError``; an
        exception it raises goes to ``sys.unraisablehook`` and the load goes
        on."""
        ...
    def skip_before_triggers(self, skip: bool) -> TxBulkWriterBuilder: ...
    def build(self) -> BulkWriter: ...

class TxAppenderBuilder:
    """Builder for configuring a StreamingAppender within a transaction."""
    def batch_size(self, size: int) -> TxAppenderBuilder: ...
    def defer_vector_indexes(self, defer: bool) -> TxAppenderBuilder:
        """``True``: the label's vector indexes are rebuilt by the background
        index worker after ``finish``; unset or ``False``: before ``finish``
        returns."""
        ...
    def defer_scalar_indexes(self, defer: bool) -> TxAppenderBuilder:
        """As ``defer_vector_indexes``, for every non-vector index."""
        ...
    def max_buffer_size_bytes(self, size: int) -> TxAppenderBuilder: ...
    def skip_before_triggers(self, skip: bool) -> TxAppenderBuilder: ...
    def build(self) -> StreamingAppender: ...

# =============================================================================
# LocyConfig
# =============================================================================

class LocyConfig:
    """Configuration for Locy program evaluation."""
    def __new__(
        cls,
        max_iterations: int | None = None,
        timeout_secs: float | None = None,
        allow_partial: bool | None = None,
        max_explain_depth: int | None = None,
        max_slg_depth: int | None = None,
        max_abduce_candidates: int | None = None,
        max_abduce_results: int | None = None,
        max_derived_bytes: int | None = None,
        deterministic_best_by: bool | None = None,
        strict_probability_domain: bool | None = None,
        probability_epsilon: float | None = None,
        exact_probability: bool | None = None,
        max_bdd_variables: int | None = None,
        top_k_proofs: int | None = None,
        # "auto" (the default) | "off" | "on" | "shadow", matched
        # case-insensitively; anything else raises ValueError.
        goal_directed: str | None = None,
        semiring: str | dict[str, int] | None = None,
        neural_predicates_preview: bool | None = None,
        classifier_cache_max: int | None = None,
        # "all" (the default) | "none" | a list of rule names: the rules
        # whose facts the result carries. Commands are answered the same.
        returned_rules: str | list[str] | None = None,
    ) -> LocyConfig: ...
    @property
    def max_iterations(self) -> int: ...
    @property
    def timeout_secs(self) -> float | None: ...
    @property
    def allow_partial(self) -> bool: ...
    @property
    def max_explain_depth(self) -> int: ...
    @property
    @deprecated("max_slg_depth has no effect and will be removed")
    def max_slg_depth(self) -> int: ...
    @property
    def max_abduce_candidates(self) -> int: ...
    @property
    def max_abduce_results(self) -> int: ...
    @property
    def max_derived_bytes(self) -> int: ...
    @property
    def deterministic_best_by(self) -> bool: ...
    @property
    def strict_probability_domain(self) -> bool: ...
    @property
    def probability_epsilon(self) -> float: ...
    @property
    def exact_probability(self) -> bool: ...
    @property
    def max_bdd_variables(self) -> int: ...
    @property
    def top_k_proofs(self) -> int: ...
    @property
    def goal_directed(self) -> Literal["auto", "off", "on", "shadow"]: ...
    @property
    def returned_rules(self) -> Literal["all", "none"] | list[str]: ...
    def classifier_aliases(self) -> list[str]: ...
    # Parameter is named `callable` at runtime (src/classifier.rs). It shadows
    # the builtin, which is presumably why the stub renamed it -- but the stub
    # does not get a vote: `register_classifier(classifier=...)` is a TypeError.
    # `calibrator` (a CALIBRATE result's "calibrator") wraps the callable so
    # the model serves calibrated probabilities; a model declaring
    # `CALIBRATION <method>` requires one of that method.
    def register_classifier(
        self,
        alias: str,
        callable: Callable[..., Any],
        calibrator: Calibrator | None = None,
    ) -> None:
        ...

        # =============================================================================
        # Schema
        # =============================================================================

    @property
    def semiring(self) -> str | dict[str, int]: ...
    @property
    def neural_predicates_preview(self) -> bool: ...
    @property
    def classifier_cache_max(self) -> int: ...

class Schema:
    """A read-only snapshot of the database schema."""
    @property
    def version(self) -> int: ...
    @property
    def label_names(self) -> list[str]: ...
    @property
    def edge_type_names(self) -> list[str]: ...
    @property
    def label_count(self) -> int: ...
    @property
    def edge_type_count(self) -> int: ...
    def label_info(self, name: str) -> LabelInfo | None: ...

# =============================================================================
# CommandResult Classes
# =============================================================================

class QueryCommandResult:
    """Result from a Locy QUERY command."""
    @property
    def command_type(self) -> str: ...
    @property
    def rows(self) -> list[dict[str, Any]]: ...
    def __getitem__(self, key: str) -> Any: ...

class AssumeCommandResult:
    """Result from a Locy ASSUME command.

    ``results`` holds one result per body command, in order (a nested
    ASSUME's own ``AssumeCommandResult`` among them, and an EXPLAIN RULE's
    or ABDUCE's result computed in the hypothetical state). ``derived`` maps each
    rule to its facts in the hypothetical state the body's first command
    reads, after the ASSUME's mutations. ``rows`` is the first row-producing
    body result's rows, searched depth first, or an empty list.
    """
    @property
    def command_type(self) -> str: ...
    @property
    def results(
        self,
    ) -> list[
        QueryCommandResult
        | AssumeCommandResult
        | ExplainCommandResult
        | AbduceCommandResult
        | DeriveCommandResult
        | CypherCommandResult
    ]: ...
    @property
    def derived(self) -> dict[str, list[dict[str, Any]]]: ...
    @property
    def rows(self) -> list[dict[str, Any]]: ...
    def __getitem__(self, key: str) -> Any: ...

class ExplainCommandResult:
    """Result from a Locy EXPLAIN command."""
    @property
    def command_type(self) -> str: ...
    @property
    def tree(self) -> Any: ...
    def __getitem__(self, key: str) -> Any: ...

class AbduceCommandResult:
    """Result from a Locy ABDUCE command."""
    @property
    def command_type(self) -> str: ...
    @property
    def modifications(self) -> list[dict[str, Any]]: ...
    def __getitem__(self, key: str) -> Any: ...

class DeriveCommandResult:
    """Result from a Locy DERIVE command."""
    @property
    def command_type(self) -> str: ...
    affected: int
    def __getitem__(self, key: str) -> Any: ...

class CypherCommandResult:
    """Result from a Locy CYPHER command."""
    @property
    def command_type(self) -> str: ...
    @property
    def rows(self) -> list[dict[str, Any]]: ...
    def __getitem__(self, key: str) -> Any: ...

# =============================================================================
# Hook Context Types
# =============================================================================

class HookContext:
    """
    What a session's query hooks are told of a statement.

    Hooks receive the attributes as the keys of a dict (``ctx["query_text"]``).
    ``before_query`` gets ``params``, the parameters of the statement;
    ``after_query`` gets ``outcome`` instead: ``"completed"``, ``"failed"`` or
    ``"cancelled"``.
    """

    session_id: str
    query_text: str
    query_type: str
    params: dict[str, Any]
    outcome: str | None

class CommitHookContext:
    """Context passed to session hooks before/after transaction commit."""

    session_id: str
    tx_id: str
    mutation_count: int

class QueryType:
    """Query type discriminator for hook contexts."""
    @staticmethod
    def CYPHER() -> str: ...
    @staticmethod
    def LOCY() -> str: ...
    @staticmethod
    def EXECUTE() -> str: ...

# =============================================================================
# Uni (Sync)
# =============================================================================

class Uni:
    """
    The main synchronous Uni database interface.

    Uni is lifecycle and admin. It opens, shuts down, manages schema,
    and stamps out Sessions. It does not execute queries or mutations.

    Example::

        db = Uni.temporary()
        db.schema().label("Person").property("name", "String").apply()
        session = db.session()
        with session.tx() as tx:
            tx.execute("CREATE (n:Person {name: 'Alice'})")
            tx.commit()
        results = session.query("MATCH (n:Person) RETURN n.name AS name")
    """

    # Static Factories
    @staticmethod
    def open(path: str) -> Uni: ...
    @staticmethod
    def temporary() -> Uni: ...
    @staticmethod
    def in_memory() -> Uni: ...
    @staticmethod
    def create(path: str) -> Uni: ...
    @staticmethod
    def open_existing(path: str) -> Uni: ...
    @staticmethod
    def builder() -> UniBuilder: ...

    # Session Factory
    def session(self) -> Session: ...
    def session_template(self) -> SessionTemplateBuilder: ...

    # Schema DDL & Inspection
    def schema(self) -> SchemaBuilder: ...
    def label_exists(self, name: str) -> bool: ...
    def edge_type_exists(self, name: str) -> bool: ...
    def list_labels(self) -> list[str]: ...
    def list_edge_types(self) -> list[str]: ...
    def get_label_info(self, name: str) -> LabelInfo | None: ...
    def get_edge_type_info(self, name: str) -> EdgeTypeInfo | None: ...
    def load_schema(self, path: str) -> None: ...
    def save_schema(self, path: str) -> None: ...
    def bulk_load_applied(self, load_id: str) -> bool:
        """Whether the bulk load ``load_id`` reached its commit point."""
        ...

    # Facades
    def rules(self) -> RuleRegistry: ...
    def xervo(self) -> Xervo: ...
    def compaction(self) -> Compaction: ...
    def indexes(self) -> Indexes: ...

    # Storage Admin
    @property
    def uri(self) -> str: ...
    def flush(self) -> None: ...

    # Snapshots
    def create_snapshot(self, name: str) -> str: ...
    def list_snapshots(self) -> list[SnapshotInfo]: ...
    def restore_snapshot(self, snapshot_id: str) -> None: ...
    def delete_snapshot(self, snapshot_id: str) -> None: ...

    # Fork Management & Diff/Promote
    def list_forks(self) -> list[ForkInfo]: ...
    def fork_info(self, name: str) -> ForkInfo | None: ...
    def check_forks(self, name: str | None = None) -> list[ForkCheck]:
        """Check that forks find the files they inherited.

        Checks the fork ``name``, or every active fork, by name. Opens no
        fork, reads no rows and changes nothing, so a read-only handle can run
        it. Raises ``UniForkNotFoundError`` if there is no active fork
        ``name``.
        """
        ...
    def drop_fork(self, name: str) -> None: ...
    def drop_fork_cascade(self, name: str) -> None: ...
    def tag_fork(self, fork_name: str, tag: str) -> None: ...
    def untag_fork(self, fork_name: str, tag: str) -> None: ...
    def list_fork_tags(self, fork_name: str) -> list[str]: ...
    def diff_fork_primary(self, fork_name: str) -> ForkDiff: ...
    def diff_forks(self, a: str, b: str) -> ForkDiff: ...
    def promote_from_fork(
        self, fork_name: str, patterns: list[PromotePattern]
    ) -> PromoteReport: ...
    def promote_from_fork_with_options(
        self,
        fork_name: str,
        patterns: list[PromotePattern],
        options: PromoteOptions,
    ) -> PromoteReport: ...

    # Observability & Lifecycle
    def metrics(self) -> DatabaseMetrics: ...
    def config(self) -> dict[str, Any]: ...
    def write_lease(self) -> WriteLease | None: ...
    def shutdown(self) -> None: ...

    # Plugins
    def load_rhai_plugin(
        self,
        script: str,
        grants: list[str] | None = None,
        limits: dict[str, Any] | None = None,
    ) -> dict[str, Any]: ...
    def load_wasm_component(
        self,
        wasm_bytes: bytes,
        grants: list[str] | None = None,
        limits: dict[str, Any] | None = None,
    ) -> dict[str, Any]: ...
    def load_wasm_extism(
        self,
        wasm_bytes: bytes,
        grants: list[str] | None = None,
        limits: dict[str, Any] | None = None,
    ) -> dict[str, Any]: ...

    # Context Manager
    def __enter__(self) -> Uni: ...
    def __exit__(
        self,
        exc_type: type[BaseException] | None = None,
        exc_val: BaseException | None = None,
        exc_tb: Any = None,
    ) -> bool:
        ...

        # =============================================================================
        # Async API — Uni Builder
        # =============================================================================

    def recovery_trigger_skips(self) -> list[dict[str, Any]]:
        """Triggers that did not fire for the commits this open recovered from the WAL.

        Each entry has ``trigger``, ``reason`` (the predicate's compile error)
        and ``recovered_commits``. A trigger whose ``WHEN`` predicate calls a
        function registered only after the open cannot be routed for them.
        A bulk load the open completed counts as one commit.
        """
        ...
    def background_task_count(self) -> int: ...
    def load_python_plugin(
        self,
        module_src: str,
        module_name: str,
        grants: list[str] | None = None,
        limits: dict[str, Any] | None = None,
    ) -> dict[str, Any]: ...
    def plugins(self) -> list[tuple[str, int, str]]:
        """Installed plugins in install order, as ``(plugin_id, generation, state)``."""
        ...
    def remove_plugin(self, plugin_id: str) -> None:
        """Unload the installed plugin ``plugin_id``.

        Raises ``UniPluginError`` (reason ``not_installed``) for an unknown id and
        ``UniPluginInUseError`` while another installed plugin depends on it.
        """
        ...

class AsyncUniBuilder:
    """Async builder for creating and configuring an AsyncUni instance."""

    @staticmethod
    def open(path: str) -> AsyncUniBuilder: ...
    @staticmethod
    def open_existing(path: str) -> AsyncUniBuilder: ...
    @staticmethod
    def create(path: str) -> AsyncUniBuilder: ...
    @staticmethod
    def temporary() -> AsyncUniBuilder: ...
    @staticmethod
    def in_memory() -> AsyncUniBuilder: ...
    def hybrid(self, local_path: str, remote_url: str) -> AsyncUniBuilder: ...
    def cache_size(self, bytes: int) -> AsyncUniBuilder: ...
    def parallelism(self, n: int) -> AsyncUniBuilder: ...
    def schema_file(self, path: str) -> AsyncUniBuilder: ...
    def xervo_catalog_from_str(self, json: str) -> AsyncUniBuilder: ...
    def xervo_catalog_from_file(self, path: str) -> AsyncUniBuilder: ...
    def xervo_runtime(self, runtime: ModelRuntime) -> AsyncUniBuilder: ...
    def cloud_config(self, config: dict[str, Any]) -> AsyncUniBuilder: ...
    def storage_options(self, options: dict[str, str]) -> AsyncUniBuilder: ...
    def config(self, config: dict[str, Any]) -> AsyncUniBuilder: ...
    def batch_size(self, size: int) -> AsyncUniBuilder: ...
    def wal_enabled(self, enabled: bool) -> AsyncUniBuilder: ...
    def read_only(self) -> AsyncUniBuilder: ...
    def set_aside_stale_wal(self) -> AsyncUniBuilder: ...
    def skip_invalid_locy_rules(self, skip: bool) -> AsyncUniBuilder: ...
    def write_lease(self, lease: WriteLease) -> AsyncUniBuilder: ...
    def strict_schema(self, enabled: bool) -> AsyncUniBuilder: ...
    def max_forks(self, cap: int | None) -> AsyncUniBuilder: ...
    def fork_default_ttl(self, ttl: timedelta | None) -> AsyncUniBuilder: ...
    def fork_sweeper_interval(self, interval: timedelta) -> AsyncUniBuilder: ...
    def disable_fork_sweeper(self, disabled: bool) -> AsyncUniBuilder: ...
    async def build(self) -> AsyncUni: ...

# =============================================================================
# Async API — Uni
# =============================================================================

class AsyncUni:
    """
    The main asynchronous Uni database interface.

    Example::

        db = await AsyncUni.temporary()
        await db.schema().label("Person").property("name", "String").apply()
        session = db.session()
        tx = await session.tx()
        await tx.execute("CREATE (n:Person {name: 'Alice'})")
        await tx.commit()
        results = await session.query("MATCH (n:Person) RETURN n.name AS name")
    """

    @staticmethod
    async def open(path: str) -> AsyncUni: ...
    @staticmethod
    async def temporary() -> AsyncUni: ...
    @staticmethod
    async def create(path: str) -> AsyncUni: ...
    @staticmethod
    async def open_existing(path: str) -> AsyncUni: ...
    @staticmethod
    async def in_memory() -> AsyncUni: ...
    @staticmethod
    def builder() -> AsyncUniBuilder: ...

    # Session Factory
    def session(self) -> AsyncSession: ...
    def session_template(self) -> AsyncSessionTemplateBuilder: ...

    # Plugins
    async def load_rhai_plugin(
        self,
        script: str,
        grants: list[str] | None = None,
        limits: dict[str, Any] | None = None,
    ) -> dict[str, Any]: ...
    async def load_wasm_component(
        self,
        wasm_bytes: bytes,
        grants: list[str] | None = None,
        limits: dict[str, Any] | None = None,
    ) -> dict[str, Any]: ...
    async def load_wasm_extism(
        self,
        wasm_bytes: bytes,
        grants: list[str] | None = None,
        limits: dict[str, Any] | None = None,
    ) -> dict[str, Any]: ...
    async def plugins(self) -> list[tuple[str, int, str]]:
        """Installed plugins in install order, as ``(plugin_id, generation, state)``."""
        ...
    async def remove_plugin(self, plugin_id: str) -> None:
        """Unload the installed plugin ``plugin_id``."""
        ...

    # Schema DDL & Inspection
    def schema(self) -> AsyncSchemaBuilder: ...
    async def label_exists(self, name: str) -> bool: ...
    async def edge_type_exists(self, name: str) -> bool: ...
    async def list_labels(self) -> list[str]: ...
    async def list_edge_types(self) -> list[str]: ...
    async def get_label_info(self, name: str) -> LabelInfo | None: ...
    async def get_edge_type_info(self, name: str) -> EdgeTypeInfo | None: ...
    async def load_schema(self, path: str) -> None: ...
    async def save_schema(self, path: str) -> None: ...
    async def bulk_load_applied(self, load_id: str) -> bool:
        """Whether the bulk load ``load_id`` reached its commit point."""
        ...

    # Facades
    def rules(self) -> AsyncRuleRegistry: ...
    def xervo(self) -> AsyncXervo: ...
    def compaction(self) -> AsyncCompaction: ...
    def indexes(self) -> AsyncIndexes: ...

    # Storage Admin
    # Synchronous, matching the Rust getter: reading a path needs no runtime.
    @property
    def uri(self) -> str: ...
    async def flush(self) -> None: ...

    # Snapshots
    async def create_snapshot(self, name: str) -> str: ...
    async def list_snapshots(self) -> list[SnapshotInfo]: ...
    async def restore_snapshot(self, snapshot_id: str) -> None: ...
    async def delete_snapshot(self, snapshot_id: str) -> None: ...

    # Fork Management & Diff/Promote
    async def list_forks(self) -> list[ForkInfo]: ...
    async def fork_info(self, name: str) -> ForkInfo | None: ...
    async def check_forks(self, name: str | None = None) -> list[ForkCheck]:
        """Check that forks find the files they inherited.

        Checks the fork ``name``, or every active fork, by name. Opens no
        fork, reads no rows and changes nothing, so a read-only handle can run
        it. Raises ``UniForkNotFoundError`` if there is no active fork
        ``name``.
        """
        ...
    async def drop_fork(self, name: str) -> None: ...
    async def drop_fork_cascade(self, name: str) -> None: ...
    async def tag_fork(self, fork_name: str, tag: str) -> None: ...
    async def untag_fork(self, fork_name: str, tag: str) -> None: ...
    async def list_fork_tags(self, fork_name: str) -> list[str]: ...
    async def diff_fork_primary(self, fork_name: str) -> ForkDiff: ...
    async def diff_forks(self, a: str, b: str) -> ForkDiff: ...
    async def promote_from_fork(
        self, fork_name: str, patterns: list[PromotePattern]
    ) -> PromoteReport: ...
    async def promote_from_fork_with_options(
        self,
        fork_name: str,
        patterns: list[PromotePattern],
        options: PromoteOptions,
    ) -> PromoteReport: ...

    # Observability & Lifecycle
    def metrics(self) -> DatabaseMetrics: ...
    def config(self) -> dict[str, Any]: ...
    def write_lease(self) -> WriteLease | None: ...
    async def shutdown(self) -> None: ...

    # Context Manager
    async def __aenter__(self) -> AsyncUni: ...
    async def __aexit__(
        self,
        exc_type: type[BaseException] | None = None,
        exc_val: BaseException | None = None,
        exc_tb: Any = None,
    ) -> bool:
        ...

        # =============================================================================
        # Async API — Session
        # =============================================================================

    def recovery_trigger_skips(self) -> list[dict[str, Any]]:
        """Triggers that did not fire for the commits this open recovered from the WAL.

        Each entry has ``trigger``, ``reason`` (the predicate's compile error)
        and ``recovered_commits``. A trigger whose ``WHEN`` predicate calls a
        function registered only after the open cannot be routed for them.
        A bulk load the open completed counts as one commit.
        """
        ...
    def background_task_count(self) -> int: ...
    async def load_python_plugin(
        self,
        module_src: str,
        module_name: str,
        grants: list[str] | None = None,
        limits: dict[str, Any] | None = None,
    ) -> dict[str, Any]: ...

class AsyncSession:
    """An async query session with scoped variables.

    Sessions are the primary scope for reads and the factory for transactions.
    Create via ``db.session()``.
    """

    # --- Parameters ---
    def params(self) -> Params: ...

    # --- Cypher Reads ---
    async def query(
        self, cypher: str, params: dict[str, Any] | None = None
    ) -> QueryResult: ...
    def query_with(self, cypher: str) -> AsyncSessionQueryBuilder: ...
    async def run(self, cypher: str) -> QueryResult: ...

    # --- Locy ---
    async def locy(
        self, program: str, params: dict[str, Any] | None = None
    ) -> LocyResult: ...
    def locy_with(self, program: str) -> AsyncSessionLocyBuilder: ...
    def rules(self) -> RuleRegistry: ...
    async def compile_locy(self, program: str) -> CompiledProgram: ...

    # --- Prepared Statements ---
    async def prepare(self, cypher: str) -> PreparedQuery: ...
    async def prepare_locy(self, program: str) -> PreparedLocy: ...

    # --- Transaction Factory ---
    async def tx(self, timeout: float | None = None) -> AsyncTransaction: ...
    async def scratch(self) -> AsyncTransaction:
        """Begin a scratch transaction: like ``tx()``, but ``commit()`` is
        refused, so its writes are always discarded."""
        ...
    def tx_with(self) -> AsyncTransactionBuilder: ...

    # --- Forks ---
    def fork(self, name: str) -> AsyncForkBuilder: ...
    def fork_schema(self) -> AsyncForkSchemaBuilder: ...
    async def is_forked(self) -> bool: ...

    # --- Maintenance ---
    async def flush(self) -> None: ...

    # --- Bulk loads ---
    async def bulk_load_applied(self, load_id: str) -> bool:
        """Whether the bulk load ``load_id``, run through this session, reached its
        commit point. On a forked session it answers for loads on that fork."""
        ...

    # --- Version Pinning ---
    async def pin_to_version(self, snapshot_id: str) -> None: ...
    async def pin_to_timestamp(self, epoch_secs: float) -> None: ...
    async def refresh(self) -> None: ...
    async def is_pinned(self) -> bool: ...

    # --- Hooks & Notifications ---
    async def add_hook(self, name: str, hook: Any) -> None: ...
    async def remove_hook(self, name: str) -> bool: ...
    async def list_hooks(self) -> list[str]: ...
    async def clear_hooks(self) -> None: ...
    async def watch(self) -> AsyncCommitStream: ...
    async def watch_with(self) -> WatchBuilder: ...

    # --- Cancellation ---
    async def cancel(self) -> None:
        """Cancel the statements in flight, without waiting for them; they
        raise ``UniCancelledError`` where they are awaited."""
        ...
    async def cancellation_token(self) -> CancellationToken: ...

    # --- Observability ---
    async def id(self) -> str: ...
    async def capabilities(self) -> SessionCapabilities: ...
    async def metrics(self) -> SessionMetrics: ...

    # --- Plugins ---
    def set_plugin_id(self, plugin_id: str) -> None: ...
    def set_plugin_version(self, version: str) -> None: ...
    async def load_python_plugin(
        self,
        module_src: str,
        module_name: str,
        grants: list[str] | None = None,
        limits: dict[str, Any] | None = None,
    ) -> dict[str, Any]: ...
    async def finalize_plugin(
        self,
        plugin_id: str,
        version: str | None = None,
        grants: list[str] | None = None,
        limits: dict[str, Any] | None = None,
    ) -> dict[str, Any]: ...
    def scalar_fn(
        self,
        name: str,
        args: Any,
        returns: str,
        vectorized: bool = False,
        determinism: str = "pure",
        null_handling: str = "propagate",
    ) -> Callable[..., Any]:
        """Declare a scalar function of the plugin under construction.

        A null argument makes the result null without calling the function;
        with ``null_handling="user_handled"`` it is called with ``None``.
        """
        ...
    def aggregate_fn(
        self,
        name: str,
        args: Any,
        returns: str,
        determinism: str = "pure",
        null_handling: str = "propagate",
    ) -> Callable[..., Any]:
        """Declare an aggregate of the plugin under construction.

        A row with a null argument is skipped; with
        ``null_handling="user_handled"`` it is accumulated with ``None``.
        """
        ...
    def procedure(
        self,
        name: str,
        args: Any,
        yields: Any,
        mode: str = "read",
        null_handling: str = "user_handled",
    ) -> Callable[..., Any]:
        """Declare a procedure of the plugin under construction.

        A yield is a type (``"int"``, named ``col0``, ``col1``, ...) or
        ``"name:type"``, the name being the key of the dicts it returns. With
        ``null_handling="propagate"`` a call with a null argument yields
        nothing.
        """
        ...

    # --- Context Manager ---
    async def __aenter__(self) -> AsyncSession: ...
    async def __aexit__(
        self,
        exc_type: type[BaseException] | None = None,
        exc_val: BaseException | None = None,
        exc_tb: Any = None,
    ) -> bool:
        ...

        # =============================================================================
        # Async API — Transaction
        # =============================================================================

    async def compile_locy_with_config(
        self, program: str, config: LocyConfig | dict[str, Any]
    ) -> CompiledProgram: ...
    async def build_fork_local_index(
        self, label: str, column: str, kind: str
    ) -> None: ...
    async def execute_with_retry(self, cypher: str) -> ExecuteResult: ...
    async def replacement_scans_enabled(self) -> bool: ...
    async def set_replacement_scans(self, enabled: bool) -> None: ...

class AsyncTransaction:
    """An async database transaction with context manager support.

    Example::

        async with await session.tx() as tx:
            await tx.execute("CREATE (n:Person {name: 'Alice'})")
            await tx.commit()

    While another task runs a statement in it, ``commit()`` and ``rollback()``
    wait, and leaving the block cancels that statement. A Python callback (a
    plugin function, a hook) cannot wait for a statement: there all three raise
    ``RuntimeError`` and change nothing.
    """

    # --- Cypher Reads ---
    async def query(
        self, cypher: str, params: dict[str, Any] | None = None
    ) -> QueryResult: ...
    def query_with(self, cypher: str) -> AsyncTxQueryBuilder: ...

    # --- Cypher Writes ---
    async def execute(
        self, cypher: str, params: dict[str, Any] | None = None
    ) -> ExecuteResult: ...
    def execute_with(self, cypher: str) -> AsyncTxExecuteBuilder: ...

    # --- Locy ---
    async def locy(
        self, program: str, params: dict[str, Any] | None = None
    ) -> LocyResult: ...
    def locy_with(self, program: str) -> AsyncTxLocyBuilder: ...

    # --- Apply DerivedFactSet ---
    async def apply(
        self,
        derived: DerivedFactSet,
        require_fresh: bool = True,
        max_version_gap: int | None = None,
    ) -> ApplyResult: ...
    def apply_with(self, derived: DerivedFactSet) -> AsyncApplyBuilder: ...

    # --- Rule Management ---
    def rules(self) -> RuleRegistry: ...

    # --- Prepared Statements ---
    async def prepare(self, cypher: str) -> PreparedQuery: ...
    async def prepare_locy(self, program: str) -> PreparedLocy: ...

    # --- Lifecycle ---
    async def commit(self) -> CommitResult: ...
    async def rollback(self) -> None: ...
    async def id(self) -> str: ...
    async def started_at_version(self) -> int: ...
    async def is_dirty(self) -> bool: ...
    async def is_completed(self) -> bool: ...

    # --- Cancellation ---
    async def cancel(self) -> None: ...
    async def cancellation_token(self) -> CancellationToken: ...

    # --- Bulk Loading ---
    def bulk_writer(self) -> AsyncTxBulkWriterBuilder: ...
    async def appender(self, label: str) -> AsyncStreamingAppender: ...
    def appender_builder(self, label: str) -> AsyncTxAppenderBuilder: ...

    # --- Context Manager ---
    async def __aenter__(self) -> AsyncTransaction: ...
    async def __aexit__(
        self,
        exc_type: type[BaseException] | None = None,
        exc_val: BaseException | None = None,
        exc_tb: Any = None,
    ) -> bool: ...

class AsyncTxBulkWriterBuilder:
    """Async builder for configuring bulk data loading within a transaction."""
    def defer_vector_indexes(self, defer: bool) -> AsyncTxBulkWriterBuilder:
        """``True``: the loaded labels' vector, multi-vector and sparse-vector
        indexes are marked stale at commit and rebuilt by the background
        index worker. ``False``: rebuilt before ``commit`` returns. Unset:
        follows ``async_indexes``."""
        ...
    def defer_scalar_indexes(self, defer: bool) -> AsyncTxBulkWriterBuilder:
        """As ``defer_vector_indexes``, for every non-vector index (scalar,
        full-text, JSON full-text, inverted)."""
        ...
    def batch_size(self, size: int) -> AsyncTxBulkWriterBuilder: ...
    def async_indexes(self, async_: bool) -> AsyncTxBulkWriterBuilder:
        """Rebuild indexes in the background after commit: the default for
        each index kind whose own ``defer_*_indexes`` flag is unset."""
        ...
    def validate_constraints(self, validate: bool) -> AsyncTxBulkWriterBuilder: ...
    def max_buffer_size_bytes(self, size: int) -> AsyncTxBulkWriterBuilder: ...
    def on_progress(
        self, callback: Callable[[BulkProgress], None]
    ) -> AsyncTxBulkWriterBuilder:
        """Call ``callback`` as the load progresses, from inside the insert or
        commit. Calling the same writer from it raises ``RuntimeError``; an
        exception it raises goes to ``sys.unraisablehook`` and the load goes
        on."""
        ...
    def skip_before_triggers(self, skip: bool) -> AsyncTxBulkWriterBuilder: ...
    async def build(self) -> AsyncBulkWriter: ...

# =============================================================================
# Async API — Session-Level Builders
# =============================================================================

class AsyncSessionQueryBuilder:
    """Async fluent builder for parameterized read queries on a session."""

    def param(self, name: str, value: Any) -> AsyncSessionQueryBuilder: ...
    def params(self, params: dict[str, Any]) -> AsyncSessionQueryBuilder: ...
    def timeout(self, seconds: float) -> AsyncSessionQueryBuilder: ...
    def max_memory(self, bytes: int) -> AsyncSessionQueryBuilder: ...
    def cancellation_token(
        self, token: CancellationToken
    ) -> AsyncSessionQueryBuilder: ...
    async def fetch_all(self) -> QueryResult: ...
    async def fetch_one(self) -> Row | None: ...
    async def cursor(self) -> AsyncQueryCursor: ...
    async def explain(self) -> ExplainOutput: ...
    async def profile(self) -> tuple[QueryResult, ProfileOutput]: ...

class AsyncSessionLocyBuilder:
    """Async fluent builder for Locy evaluation on a session."""

    def param(self, name: str, value: Any) -> AsyncSessionLocyBuilder: ...
    def params(self, params: dict[str, Any]) -> AsyncSessionLocyBuilder: ...
    def timeout(self, seconds: float) -> AsyncSessionLocyBuilder: ...
    def max_iterations(self, n: int) -> AsyncSessionLocyBuilder: ...
    def max_memory(self, bytes: int) -> AsyncSessionLocyBuilder: ...
    def with_config(
        self, config: dict[str, Any] | LocyConfig
    ) -> AsyncSessionLocyBuilder: ...
    def cancellation_token(
        self, token: CancellationToken
    ) -> AsyncSessionLocyBuilder: ...
    async def run(self) -> LocyResult: ...
    async def explain(self) -> LocyExplainOutput: ...
    async def profile(self) -> tuple[LocyResult, LocyProfileOutput]: ...

# =============================================================================
# Async API — Transaction-Level Builders
# =============================================================================

class AsyncTransactionBuilder:
    """Async builder for creating a transaction with options."""

    def timeout(self, seconds: float) -> AsyncTransactionBuilder: ...
    def isolation(self, level: str) -> AsyncTransactionBuilder: ...
    async def start(self) -> AsyncTransaction: ...

class AsyncTxQueryBuilder:
    """Async fluent builder for read queries within a transaction."""

    def param(self, name: str, value: Any) -> AsyncTxQueryBuilder: ...
    def timeout(self, seconds: float) -> AsyncTxQueryBuilder: ...
    def max_memory(self, bytes: int) -> AsyncTxQueryBuilder: ...
    def cancellation_token(self, token: CancellationToken) -> AsyncTxQueryBuilder: ...
    async def profile(self) -> tuple[QueryResult, ProfileOutput]: ...
    async def fetch_all(self) -> QueryResult: ...
    async def fetch_one(self) -> Row | None: ...
    async def execute(self) -> ExecuteResult: ...
    async def cursor(self) -> AsyncQueryCursor: ...

class AsyncTxExecuteBuilder:
    """Async fluent builder for mutations within a transaction."""

    def param(self, name: str, value: Any) -> AsyncTxExecuteBuilder: ...
    def timeout(self, seconds: float) -> AsyncTxExecuteBuilder: ...
    def max_memory(self, bytes: int) -> AsyncTxExecuteBuilder: ...
    def cancellation_token(self, token: CancellationToken) -> AsyncTxExecuteBuilder: ...
    async def run(self) -> ExecuteResult: ...
    async def profile(self) -> tuple[ExecuteResult, ProfileOutput]: ...
    def params(self, params: dict[str, Any]) -> AsyncTxExecuteBuilder: ...

class AsyncTxLocyBuilder:
    """Async fluent builder for Locy evaluation within a transaction."""

    def param(self, name: str, value: Any) -> AsyncTxLocyBuilder: ...
    def timeout(self, seconds: float) -> AsyncTxLocyBuilder: ...
    def max_iterations(self, n: int) -> AsyncTxLocyBuilder: ...
    def max_memory(self, bytes: int) -> AsyncTxLocyBuilder: ...
    def with_config(
        self, config: dict[str, Any] | LocyConfig
    ) -> AsyncTxLocyBuilder: ...
    def cancellation_token(self, token: CancellationToken) -> AsyncTxLocyBuilder: ...
    async def run(self) -> LocyResult: ...
    async def profile(self) -> tuple[LocyResult, LocyProfileOutput]: ...
    def params(self, params: dict[str, Any]) -> AsyncTxLocyBuilder: ...

class AsyncApplyBuilder:
    """Async fluent builder for applying derived facts.

    Defaults to fresh-required (version gap must be 0); chain
    ``allow_stale()`` or ``max_version_gap(n)`` to opt out.
    """

    def require_fresh(self, require: bool) -> AsyncApplyBuilder: ...
    def allow_stale(self) -> AsyncApplyBuilder: ...
    def max_version_gap(self, gap: int) -> AsyncApplyBuilder: ...
    async def run(self) -> ApplyResult: ...

# =============================================================================
# Async API — Bulk Loading
# =============================================================================

class AsyncBulkWriter:
    """Async bulk writer for high-throughput data ingestion.

    Tasks and threads may share one writer: their calls run one after the
    other. The getters are not awaitable; called while an insert is running
    they block the calling thread until it has ended.
    """

    @property
    def load_id(self) -> str:
        """The load's id; still readable after ``commit`` or ``abort``."""
        ...
    async def insert_vertices(
        self, label: str, vertices: list[dict[str, Any]]
    ) -> list[int]:
        """Stage ``vertices`` of ``label``; returns their vertex ids.

        Each row gets the label's DDL defaults, is put in its declared form
        (a float list in a vector column becomes a vector, a CRDT the
        validated CRDT) and has its auto-embedded columns filled by the
        database's embedding runtime, as a Cypher ``CREATE`` would; a vector
        the row supplies is kept. Vector dimensions are always checked;
        NOT NULL / UNIQUE / CHECK only with ``validate_constraints``.

        A failed call stages nothing (earlier calls stay staged). Raises when
        auto-embedding fails (no runtime configured, model error, wrong
        output width), a CRDT is invalid, a vector has the wrong length, or
        a constraint fails.
        """
        ...
    async def insert_edges(
        self,
        edge_type: str,
        edges: list[tuple[int, int, dict[str, Any]]],
    ) -> None: ...
    def stats(self) -> BulkStats: ...
    def touched_labels(self) -> list[str]: ...
    def touched_edge_types(self) -> list[str]: ...
    async def commit(self) -> BulkStats: ...
    async def abort(self) -> None: ...
    async def __aenter__(self) -> AsyncBulkWriter: ...
    async def __aexit__(
        self,
        exc_type: type[BaseException] | None = None,
        exc_val: BaseException | None = None,
        exc_tb: Any = None,
    ) -> bool: ...

# =============================================================================
# Async API — Query Streaming
# =============================================================================

class AsyncStreamingAppender:
    """Async streaming data appender for a single label.

    Tasks and threads may share one appender: their calls run one after the
    other. ``buffered_count`` is not awaitable; called while an append is
    running it blocks the calling thread until that has ended.
    """

    async def append(self, properties: dict[str, Any]) -> None:
        """Buffer one row, staging the buffer once it is full.

        A full buffer is staged as ``BulkWriter.insert_vertices`` stages rows
        (declared form, auto-embedding, checks) and raises as it does; none of
        a failed buffer's rows is staged."""
        ...
    async def write_batch(self, batch: Any) -> None: ...
    async def finish(self) -> BulkStats: ...
    async def abort(self) -> None: ...
    def buffered_count(self) -> int: ...
    async def __aenter__(self) -> AsyncStreamingAppender: ...
    async def __aexit__(
        self,
        exc_type: type[BaseException] | None = None,
        exc_val: BaseException | None = None,
        exc_tb: Any = None,
    ) -> bool: ...

class AsyncTxAppenderBuilder:
    """Async builder for a StreamingAppender within a transaction."""

    def batch_size(self, size: int) -> AsyncTxAppenderBuilder: ...
    def defer_vector_indexes(self, defer: bool) -> AsyncTxAppenderBuilder:
        """``True``: the label's vector indexes are rebuilt by the background
        index worker after ``finish``; unset or ``False``: before ``finish``
        returns."""
        ...
    def defer_scalar_indexes(self, defer: bool) -> AsyncTxAppenderBuilder:
        """As ``defer_vector_indexes``, for every non-vector index."""
        ...
    def max_buffer_size_bytes(self, size: int) -> AsyncTxAppenderBuilder: ...
    def skip_before_triggers(self, skip: bool) -> AsyncTxAppenderBuilder: ...
    async def build(self) -> AsyncStreamingAppender: ...

class AsyncSessionTemplateBuilder:
    """Async builder for pre-configured session templates."""

    def param(self, key: str, value: Any) -> AsyncSessionTemplateBuilder: ...
    def rules(self, program: str) -> AsyncSessionTemplateBuilder: ...
    def hook(self, name: str, hook: Any) -> AsyncSessionTemplateBuilder: ...
    def query_timeout(self, seconds: float) -> AsyncSessionTemplateBuilder: ...
    def transaction_timeout(self, seconds: float) -> AsyncSessionTemplateBuilder: ...
    def build(self) -> AsyncSessionTemplate: ...

class AsyncSessionTemplate:
    """A pre-configured async session factory."""

    def create(self) -> AsyncSession: ...

class AsyncQueryCursor:
    """Async streaming cursor for large result sets.

    Tasks may share one cursor: each row is returned once. A Python callback
    (a plugin function, a hook) gets a ``RuntimeError`` for a call while another
    one runs, since it cannot wait for its own statement.
    """

    @property
    def columns(self) -> list[str]: ...
    async def fetch_one(self) -> Row | None: ...
    async def fetch_many(self, n: int) -> list[Row]: ...
    async def fetch_all(self) -> list[Row]: ...
    async def close(self) -> None: ...
    async def __aiter__(self) -> AsyncQueryCursor: ...
    async def __anext__(self) -> Row: ...
    async def __aenter__(self) -> AsyncQueryCursor: ...
    async def __aexit__(
        self,
        exc_type: type[BaseException] | None = None,
        exc_val: BaseException | None = None,
        exc_tb: Any = None,
    ) -> bool: ...

class AsyncCommitStream:
    """Async iterator over commit notifications.

    ``close()`` also ends the wait of a reader in another task. A Python
    callback (a plugin function, a hook) gets a ``RuntimeError`` for a read
    while another reader waits.
    """

    async def close(self) -> None: ...
    def __aiter__(self) -> AsyncCommitStream: ...
    async def __anext__(self) -> CommitNotification: ...

# =============================================================================
# Async API — Schema
# =============================================================================

class AsyncSchemaBuilder:
    """Async builder for defining database schema."""

    def current(self) -> dict[str, Any]: ...
    def current_typed(self) -> Schema: ...
    def label(
        self, name: str, *, description: str | None = None
    ) -> AsyncLabelBuilder: ...
    def edge_type(
        self,
        name: str,
        from_labels: list[str],
        to_labels: list[str],
        *,
        description: str | None = None,
    ) -> AsyncEdgeTypeBuilder: ...
    async def apply(self) -> None: ...

class AsyncLabelBuilder:
    """Async builder for defining a vertex label."""

    def property(
        self, name: str, data_type: str | DataType, *, description: str | None = None
    ) -> AsyncLabelBuilder: ...
    def property_nullable(
        self, name: str, data_type: str | DataType, *, description: str | None = None
    ) -> AsyncLabelBuilder: ...
    def vector(self, name: str, dimensions: int) -> AsyncLabelBuilder: ...
    def index(
        self, property: str, index_type: str | dict[str, Any]
    ) -> AsyncLabelBuilder:
        """Add an index. ``index_type`` is a name (``"btree"``, ``"vector"``,
        ``"fulltext"``, ``"inverted"``) or a config dict with a ``"type"`` key.

        For ``"type": "vector"`` the optional ``"algorithm"`` is one of ``flat``,
        ``ivf_flat``, ``ivf_pq`` (default), ``ivf_sq``, ``ivf_rq``, ``hnsw_flat``,
        ``hnsw_sq``, ``hnsw_pq``, or ``muvera``; ``"metric"`` is ``cosine`` (default),
        ``l2``, or ``dot``. ``"muvera"`` (ColBERT/MaxSim Fixed-Dimensional Encoding over a
        ``list[Vector[N]]`` column) also accepts ``k_sim``, ``reps``, ``d_proj``,
        ``seed``, and ``inner`` (the ANN over the derived FDE column, default ``ivf_pq``).

        ``"embedding"`` turns on auto-embedding through a Xervo catalog alias:
        ``{"alias": "embed/default", "source_properties": ["title", "body"]}``
        (``"source"`` is accepted as the Cypher spelling), plus optional
        ``batch_size`` (default 32), ``document_prefix`` and ``query_prefix``.
        A malformed config raises instead of creating the index without it.
        """
        ...
    def unique(self, properties: str | builtins.list[str]) -> AsyncLabelBuilder:
        """Declare a UNIQUE constraint over one property or a list of properties.

        No two vertices of the label may hold the same values for all of them (a vertex
        missing one of them is not checked). Named ``{label}_{properties}_unique``
        and recorded in the same schema change as the rest of the batch;
        applying it again is a no-op. ``apply()`` raises
        :class:`UniConstraintError`, recording nothing, when existing vertices of the label
        already break it, and :class:`UniSchemaError` when a property is not
        declared.
        """
        ...
    def done(self) -> AsyncSchemaBuilder: ...
    async def apply(self) -> None: ...

class AsyncEdgeTypeBuilder:
    """Async builder for defining an edge type."""

    def property(
        self, name: str, data_type: str | DataType, *, description: str | None = None
    ) -> AsyncEdgeTypeBuilder:
        """Declare a NOT NULL property of the edge type.

        Every relationship of the type must carry a non-null value for it on
        every write path, as for a label's NOT NULL property; a write that
        leaves it missing or null raises ``UniConstraintError``. Declared on an
        edge type that already holds relationships, those relationships keep
        reading null and every later write is held to it. Use
        ``property_nullable`` for an optional property.
        """
        ...
    def property_nullable(
        self, name: str, data_type: str | DataType, *, description: str | None = None
    ) -> AsyncEdgeTypeBuilder: ...
    def unique(self, properties: str | builtins.list[str]) -> AsyncEdgeTypeBuilder:
        """Declare a UNIQUE constraint over one property or a list of properties.

        No two edges of the type may hold the same values for all of them (a edge
        missing one of them is not checked). Named ``{edge_type}_{properties}_unique``
        and recorded in the same schema change as the rest of the batch;
        applying it again is a no-op. ``apply()`` raises
        :class:`UniConstraintError`, recording nothing, when existing edges of the type
        already break it, and :class:`UniSchemaError` when a property is not
        declared.
        """
        ...
    def done(self) -> AsyncSchemaBuilder: ...
    async def apply(self) -> None: ...

# =============================================================================
# Async API — Xervo (ML Runtime)
# =============================================================================

class AsyncXervo:
    """Async facade for embedding and text generation."""

    def is_available(self) -> bool: ...
    def raw_runtime(self) -> ModelRuntime | None: ...
    async def prefetch(self, aliases: list[str]) -> None: ...
    async def prefetch_all(self) -> None: ...
    async def embed(self, alias: str, texts: list[str]) -> list[list[float]]: ...
    async def generate(
        self,
        alias: str,
        messages: list[Message | dict[str, Any]],
        max_tokens: int | None = None,
        temperature: float | None = None,
        top_p: float | None = None,
    ) -> GenerationResult: ...
    async def generate_text(
        self,
        alias: str,
        prompt: str,
        max_tokens: int | None = None,
        temperature: float | None = None,
        top_p: float | None = None,
    ) -> GenerationResult: ...
    async def extract_facts(
        self,
        input: str | list[str] | list[dict[str, str]],
        *,
        alias: str | None = None,
        relations: list[str | dict[str, str | None]] | None = None,
        entity_types: list[str | dict[str, str | None]] | None = None,
        schema: str | dict[str, list[str]] | None = None,
        top_per_pair: int | None = None,
        rel_offsets: dict[str, float] | None = None,
    ) -> list[ExtractedFact]:
        """Extract facts with a kniv v7 model (the rows of ``uni.nlp.extract``).

        ``input`` is a string, a list of strings (one document each), or a
        list of ``{"speaker", "text"}`` dicts (one conversation).
        ``schema="graph"`` derives relations and entity types from the
        declared schema. ``alias=None`` uses ``"nlp/default"``. Raises
        ``UniInvalidArgumentError`` for malformed arguments before any model
        call.

        Span offsets are character offsets, so ``text[f.head_start:f.head_end]``
        is the mention.
        """
        ...
    async def extract_entities(
        self,
        input: str | list[str] | list[dict[str, str]],
        *,
        alias: str | None = None,
        entity_types: list[str | dict[str, str | None]] | None = None,
        schema: str | dict[str, list[str]] | None = None,
    ) -> list[ExtractedEntity]:
        """Extract typed entities with a kniv v7 model (the rows of ``uni.nlp.entities``)."""
        ...
    async def analyze_words(
        self,
        input: str | list[str] | list[dict[str, str]],
        *,
        alias: str | None = None,
    ) -> list[AnalyzedWord]:
        """Analyse text word by word with a kniv v7 model (the rows of ``uni.nlp.words``).

        Part of speech, morphology, lemma, and dependency head and relation.
        ``input`` is as for ``extract_facts``; ``alias=None`` uses
        ``"nlp/default"``.
        """
        ...
    async def analyze_sentences(
        self,
        input: str | list[str] | list[dict[str, str]],
        *,
        alias: str | None = None,
    ) -> list[AnalyzedSentence]:
        """Analyse text sentence by sentence with a kniv v7 model (the rows of ``uni.nlp.sentences``).

        Sentiment and dialogue acts. ``input`` is as for ``extract_facts``.
        """
        ...

# =============================================================================
# Forks (Phase 4b)
# =============================================================================

class ForkId:
    """Stable ULID-backed identifier for a fork."""

    @staticmethod
    def parse(s: str) -> ForkId: ...
    def __str__(self) -> str: ...
    def __repr__(self) -> str: ...
    def __eq__(self, other: object) -> bool: ...
    def __hash__(self) -> int: ...

class ForkStatus:
    """Lifecycle status of a fork in the registry.

    A PyO3 enum: its members are class attributes holding instances of the
    class (``ForkStatus.Active``), compared with ``==``; it is not an
    ``enum.Enum``.
    """

    Pending: ClassVar[ForkStatus]
    Active: ClassVar[ForkStatus]
    Tombstoned: ClassVar[ForkStatus]
    Unknown: ClassVar[ForkStatus]

class ForkInfo:
    """Registry record for a single fork."""

    id: ForkId
    name: str
    parent_fork_id: ForkId | None
    parent_snapshot_id: str
    created_at: datetime
    ttl_expires_at: datetime | None
    schema_version_at_creation: int
    datasets: dict[str, str]
    status: ForkStatus

@final
class ForkTableCheck:
    """What `check_forks` found for one table of a fork.

    ``state`` is one of ``"sound"``; ``"at_risk"`` (every file is there, but
    nothing keeps it from being cleaned up); ``"damaged"`` (files are missing);
    ``"moved"`` (the store was moved since the fork was made); ``"copied"``
    (the store is a copy, and its fork reads the files of the original).
    ``base`` is where the fork looks for the files that decided it, and
    ``example`` the address of one that is missing.
    """

    table: str
    state: Literal["sound", "at_risk", "damaged", "moved", "copied"]
    base: str
    pinned: bool
    missing_data: int
    missing_deletions: int
    missing_indexes: list[str]
    example: str | None

    def __repr__(self) -> str: ...

@final
class ForkCheck:
    """What `check_forks` found for one fork. ``state`` is the worst of its tables."""

    name: str
    state: Literal["sound", "at_risk", "damaged", "moved", "copied"]
    tables: list[ForkTableCheck]

    def __repr__(self) -> str: ...

class ForkBuilder:
    """Sync builder returned by `Session.fork(name)`. Drive via `.build()`."""

    def new_(self) -> ForkBuilder:
        """Require fresh creation; errors with `UniForkAlreadyExistsError`."""
        ...
    def ttl(self, ttl: timedelta) -> ForkBuilder:
        """Stamp a wall-clock TTL on the fork."""
        ...
    def build(self) -> Session:
        """Drive the open-or-create flow and return a forked Session."""
        ...

class ForkSchemaBuilder:
    """Sync builder returned by `Session.fork_schema()`. Drive via `.apply()`."""

    def label(self, name: str, description: str | None = None) -> ForkSchemaBuilder: ...
    def edge_type(
        self,
        name: str,
        from_labels: list[str],
        to_labels: list[str],
        description: str | None = None,
    ) -> ForkSchemaBuilder: ...
    def apply(self) -> None: ...

class AsyncForkBuilder:
    """Async builder returned by `AsyncSession.fork(name)`. Drive via `await .build()`."""

    def new_(self) -> AsyncForkBuilder: ...
    def ttl(self, ttl: timedelta) -> AsyncForkBuilder: ...
    async def build(self) -> AsyncSession: ...

class AsyncForkSchemaBuilder:
    """Async builder returned by `AsyncSession.fork_schema()`. Drive via `await .apply()`."""

    def label(
        self, name: str, description: str | None = None
    ) -> AsyncForkSchemaBuilder: ...
    def edge_type(
        self,
        name: str,
        from_labels: list[str],
        to_labels: list[str],
        description: str | None = None,
    ) -> AsyncForkSchemaBuilder: ...
    async def apply(self) -> None: ...

# Phase 4b — fork diff & promote

class PropertyChange:
    """A single property's before/after pair within a diff."""

    key: str
    before: Any | None
    after: Any | None

class DiffVertex:
    """A vertex row from one side of a fork diff."""

    label: str
    uid: str
    vid: int | None
    properties: dict[str, Any]

class DiffEdge:
    """An edge row from one side of a fork diff."""

    edge_type: str
    edge_uid: str
    src_uid: str
    dst_uid: str
    properties: dict[str, Any]

class VertexPropertyChange:
    """A vertex's property changes.

    Paired by ``(label, ext_id)``, or, when one side is the other's
    ancestor, by the VID the descendant inherited.
    """

    label: str
    uid: str
    after_uid: str
    ext_id: str | None
    vid: int | None
    changes: list[PropertyChange]

class EdgePropertyChange:
    """An edge's property changes, paired by inherited EID under shared lineage."""

    edge_type: str
    eid: int
    src_uid: str
    dst_uid: str
    after_src_uid: str
    after_dst_uid: str
    changes: list[PropertyChange]

class VertexDiff:
    """The vertex side of a `ForkDiff`."""

    added: list[DiffVertex]
    deleted: list[DiffVertex]
    changed: list[VertexPropertyChange]
    def is_empty(self) -> bool: ...
    def total_rows(self) -> int: ...

class EdgeDiff:
    """The edge side of a `ForkDiff`."""

    added: list[DiffEdge]
    deleted: list[DiffEdge]
    changed: list[EdgePropertyChange]
    def is_empty(self) -> bool: ...
    def total_rows(self) -> int: ...

class ForkDiff:
    """Structural delta between two fork views, or a fork and primary."""

    vertices: VertexDiff
    edges: EdgeDiff
    def is_empty(self) -> bool: ...
    def total_rows(self) -> int: ...
    def invert(self) -> ForkDiff: ...

class ConflictPolicy:
    """How a baseline-aware promote resolves concurrent divergent edits.

    A PyO3 enum, like :class:`ForkStatus`.
    """

    Skip: ClassVar[ConflictPolicy]
    Overwrite: ClassVar[ConflictPolicy]

class PromoteOptions:
    """Options for `Uni.promote_from_fork_with_options`."""

    upsert: bool
    delete_promotion: bool
    def __new__(
        cls,
        upsert: bool = False,
        delete_promotion: bool = False,
        on_conflict: ConflictPolicy = ...,
    ) -> PromoteOptions: ...

class PromotePattern:
    """Selector for which rows `Uni.promote_from_fork` copies up."""

    kind: str
    @classmethod
    def label(cls, label: str, where_clause: str | None = None) -> PromotePattern: ...
    @classmethod
    def edge_type(
        cls, edge_type: str, where_clause: str | None = None
    ) -> PromotePattern: ...

class PromoteReport:
    """Outcome counts from `Uni.promote_from_fork`."""

    vertices_inserted: int
    vertices_updated: int
    vertices_skipped_no_op: int
    vertices_deleted: int
    vertices_skipped_no_ext_id_for_delete: int
    vertices_conflicting: int
    vertices_skipped_uid_conflict: int
    edges_inserted: int
    edges_skipped: int
    edges_skipped_duplicate: int
    edges_skipped_no_endpoint: int
    per_pattern_inserted: list[int]

# Phase 4b — fork-related typed exceptions

class UniForkNotFoundError(UniError):
    """Fork with the given name does not exist."""

    name: str

class UniForkNameInvalidError(UniInvalidArgumentError):
    """The fork name is empty, all whitespace, too long, or has control characters."""

    reason: str

class UniForkAlreadyExistsError(UniError):
    """`Session.fork(name).new_()` called against an existing fork."""

    name: str

class UniForkInUseError(UniError):
    """Drop refused because forked sessions are still alive."""

    name: str
    holder_count: int

class UniForkInflightTxError(UniError):
    """Drop refused because a transaction has uncommitted mutations."""

    name: str

class UniForkHasChildrenError(UniError):
    """`drop_fork` refused because nested children exist."""

    name: str
    children: list[str]

class UniRestoreBlockedByForksError(UniError):
    """`restore_snapshot` refused because the database has forks.

    A restore rewinds primary storage but not fork branches. Drop every
    listed fork (``drop_fork``, or ``drop_fork_cascade`` for one with
    children), then retry.
    """

    forks: list[str]

class UniRestoreBlockedError(UniError):
    """`restore_snapshot` refused because of what runs beside it.

    An open transaction, a bulk load that is publishing, or an earlier flush
    that failed; ``reason`` says which. Nothing was restored.
    """

    reason: str

class UniStoreRestoredError(UniError):
    """A snapshot was restored, or a property renamed or dropped, since the work began.

    Raised by a statement, transaction or bulk load that began before a
    ``restore_snapshot``, or before ``ALTER ... RENAME PROPERTY`` or ``DROP
    PROPERTY``: the state it was reading is gone. Nothing of it was applied.
    Begin it again on the state served now; retriable.
    """

class UniPropertyChangeBlockedError(UniError):
    """`ALTER ... RENAME PROPERTY` or `DROP PROPERTY` refused.

    ``blockers`` names everything in the way: an index, constraint or
    generated column on the property, a fork, rows that have a value under the
    new name already. Nothing was changed. ``change`` is ``"rename"``,
    ``"drop"`` or ``"declare"``, and ``entity`` the label or edge type. A
    declaration is refused while an open transaction reads a value, replaced
    since, that the declared type cannot hold.
    """

    entity: str
    property: str
    change: str
    blockers: list[str]

class UniForkTaggedError(UniError):
    """`drop_fork` / `drop_fork_cascade` refused because a fork has tags.

    Nothing was dropped. Remove each tag with ``untag_fork``, then retry.
    """

    name: str
    tags: list[str]

class UniForkDamagedError(UniError):
    """Opening or reading a fork failed because files it needs are not there.

    ``state`` says why: ``"damaged"`` (files are gone), ``"moved"`` (the store
    was moved) or ``"copied"`` (the store is a copy whose original lost files).
    ``tables`` are the tables concerned and ``missing`` the files with rows that
    are missing; ``"damaged"`` with none means only an index is missing. The
    primary graph and the fork's other tables still read. See ``check_forks``.
    """

    name: str
    state: Literal["damaged", "moved", "copied"]
    tables: list[str]
    missing: int

class UniForkSubtreeInUseError(UniError):
    """`drop_fork_cascade` refused because the subtree has live sessions / open tx."""

    blockers: list[str]

class UniForkBudgetExceededError(UniError):
    """`Session.fork(name)` refused because `max_forks` is at capacity."""

    current: int
    max: int

class UniForkCorruptRegistryError(UniError):
    """Fork registry on disk is malformed."""

class UniForkLifecycleError(UniError):
    """A 2PC step on a fork lifecycle operation failed."""

    name: str
    stage: str

class UniBulkCommitIncompleteError(UniError):
    """A bulk load is committed, but its publish could not be finished by the commit.

    It stays hidden while a background task completes it, or the next open does,
    exactly once. Do NOT retry the load.
    """

    load_id: str
    reason: str

class UniBulkCommitOutcomeUnknownError(UniError):
    """Whether a bulk load committed is unknown.

    Reopen the database, then call ``bulk_load_applied(load_id)`` before retrying.
    """

    load_id: str
    reason: str

class UniBulkLoadFailedError(UniError):
    """An insert, append or flush of a bulk load failed after it had taken rows.

    The failing call raised the cause; every later call on the load except
    ``abort()`` raises this. Nothing of the load was stored; start a new load.
    ``reason`` is the first failure.
    """

    load_id: str
    reason: str

class UniBulkLoadBlockedByTriggerError(UniError):
    """A bulk load was refused because a synchronous before-trigger watches it.

    A load's events are emitted only once it is visible, too late for the
    trigger to veto it. Nothing of the load was written. Load with
    ``skip_before_triggers(True)`` to load anyway without running those triggers.
    ``target`` is ``label 'A'`` or ``edge type 'R'``.
    """

    trigger: str
    target: str

class UniBulkLoadUnsupportedError(UniError):
    """The storage backend cannot run a bulk load (it cannot stage rows)."""

    reason: str

class UniForkWritesNotYetSupportedError(UniError):
    """A write through a fork was refused because the fork cannot take writes."""

class UniPluginError(UniError):
    """A plugin install, reload or removal was refused.

    ``reason`` is one of ``already_installed``, ``not_installed``,
    ``abi_unsupported``, ``scope_unsupported``, ``dependency_missing``,
    ``in_use``, ``init_failed``, ``surface_unsupported``, ``manifest_mismatch``,
    ``guest_reload``, ``trigger_predicate``, ``limit_above_host``.
    """

    plugin: str
    reason: str

class UniPluginInitError(UniPluginError):
    """A plugin's ``init()`` failed; nothing of it was installed."""

class UniPluginInUseError(UniPluginError):
    """Another installed plugin depends on this one; remove the dependents first."""

class UniPluginDependencyError(UniPluginError):
    """A non-optional ``depends_on`` entry is not installed at a satisfying version."""

class UniPluginAbiError(UniPluginError):
    """The manifest's ``abi`` range matches no ABI the host supports."""

class UniPluginLimitError(UniError):
    """A call into a guest plugin went over a limit and was stopped.

    ``limit`` is the ``plugin_limits`` key that sets it: ``call_timeout``,
    ``fuel_per_call``, ``max_memory_bytes``, ``max_output_bytes``,
    ``max_call_depth`` or ``max_concurrent_calls`` (``max_result_rows`` for a
    ``MaxResultRows`` grant).
    """

    plugin: str
    limit: str
