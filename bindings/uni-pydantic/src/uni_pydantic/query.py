# SPDX-License-Identifier: Apache-2.0
# Copyright 2024-2026 Dragonscale Team

"""Query DSL builder for type-safe graph queries."""

from __future__ import annotations

import copy
import math
import re
from collections.abc import Sequence
from dataclasses import dataclass, field
from enum import Enum
from typing import (
    TYPE_CHECKING,
    Any,
    Generic,
    Literal,
    TypeVar,
    cast,
)

from pydantic import ValidationError as PydanticValidationError

from ._identifiers import IDENTIFIER_RE
from .base import SearchScores, UniEdge, UniNode
from .exceptions import (
    CypherInjectionError,
    NotRegisteredError,
    QueryError,
    RelationshipError,
    ValidationError,
)
from .fields import RelationshipConfig, RelationshipDescriptor

if TYPE_CHECKING:
    from .session import UniSession

NodeT = TypeVar("NodeT", bound=UniNode)
T = TypeVar("T")


def _node_return_clause(var: str, *, distinct: bool = False) -> str:
    """Build a RETURN clause that returns node properties, id, and labels.

    uni-db limitation: ``RETURN n`` with a WHERE clause returns None.
    Use ``properties(n)`` + ``id(n)`` + ``labels(n)`` instead.
    """
    prefix = "DISTINCT " if distinct else ""
    return (
        f"RETURN {prefix}properties({var}) AS _props, "
        f"id({var}) AS _vid, labels({var}) AS _labels"
    )


def _opt_float(value: Any) -> float | None:
    """Coerce an optional numeric column to ``float | None``."""
    return float(value) if value is not None else None


def _unhydratable(
    model: type[Any],
    vid: int | None,
    exc: PydanticValidationError,
) -> ValidationError:
    """The error for a stored row that does not satisfy its model.

    A row that cannot be hydrated is reported, not skipped: skipping made a
    result set that lost rows indistinguishable from one that matched fewer
    (``all()`` shorter than ``count()``). The message names the label and vid
    so the offending row can be found; the pydantic error is chained by the
    caller.

    Only a genuine pydantic ``ValidationError`` reaches here. Anything else
    raised during hydration is a defect in the mapping layer and propagates
    as-is.
    """
    label = getattr(model, "__label__", None) or getattr(
        model, "__edge_type__", model.__name__
    )
    where = f"vid={vid}" if vid is not None else "no vid"
    return ValidationError(
        f"{label} row ({where}) does not satisfy {model.__name__}: {exc}. "
        "Fix the stored row or make the model accept it.",
        model=model,
        vid=vid,
    )


def resolve_relationship_target(
    owner: type[Any],
    field_name: str,
    descriptor: RelationshipDescriptor[Any] | None,
    node_models: dict[str, type[UniNode]],
) -> type[UniNode]:
    """The registered model a relationship field points at.

    The descriptor carries the target as a class or, for an annotation that
    was not evaluated, as source text (``"Book"``); text is matched against
    registered models by class name or label.

    Raises:
        NotRegisteredError: the target is not registered with the session,
            or the annotation names no registered model.
    """
    target = getattr(descriptor, "target_type", None)
    if isinstance(target, str):
        noise = {"None", "Optional", "Union", "list", "List", "tuple", "Tuple"}
        for token in re.findall(r"[A-Za-z_][A-Za-z0-9_]*", target):
            if token in noise:
                continue
            for label, candidate in node_models.items():
                if candidate.__name__ == token or label == token:
                    return candidate
        raise NotRegisteredError(target, f"target of {owner.__name__}.{field_name}")
    if isinstance(target, type) and issubclass(target, UniNode):
        registered = node_models.get(target.__label__)
        if registered is None or not issubclass(registered, target):
            raise NotRegisteredError(target, f"target of {owner.__name__}.{field_name}")
        return target
    raise NotRegisteredError(
        repr(target), f"target of {owner.__name__}.{field_name} is not a UniNode"
    )


def relationship_query(
    owner_label: str,
    config: RelationshipConfig,
    *,
    batch: bool,
) -> str:
    """Cypher loading a relationship for one source vid or a batch of them.

    Every row carries the target node triple; with an ``edge_model`` it also
    carries the edge's properties, id and endpoints, which give the edge's
    true source and destination for a ``direction="both"`` relationship.
    """
    rel = f"[r:{config.edge_type}]"
    if config.direction == "outgoing":
        pattern = f"-{rel}->"
    elif config.direction == "incoming":
        pattern = f"<-{rel}-"
    else:
        pattern = f"-{rel}-"
    where = "id(a) IN $vids" if batch else "id(a) = $vid"
    cols = (
        "id(a) AS src_vid, properties(b) AS _props, id(b) AS _vid, labels(b) AS _labels"
    )
    if config.edge_model is not None:
        cols += (
            ", properties(r) AS _edge_props, id(r) AS _eid, "
            "id(startNode(r)) AS _edge_src, id(endNode(r)) AS _edge_dst"
        )
    return f"MATCH (a:{owner_label}){pattern}(b) WHERE {where} RETURN {cols}"


def hydrate_relationship_rows(
    session: Any,
    owner: type[Any],
    field_name: str,
    config: RelationshipConfig,
    rows: list[dict[str, Any]],
) -> dict[int, list[Any]]:
    """Group relationship rows by source vid, hydrated as model instances.

    The target model must be registered (``NotRegisteredError`` otherwise).
    A row whose label maps to the target model or a registered subclass of it
    is hydrated with that model; rows of other labels are not this
    relationship's targets and are left out. With an ``edge_model`` each
    entry is a ``(node, edge)`` pair.
    """
    node_models = session._schema_gen._node_models
    descriptor = getattr(owner, field_name, None)
    target = resolve_relationship_target(owner, field_name, descriptor, node_models)
    by_source: dict[int, list[Any]] = {}
    for row in rows:
        node_data = _row_to_node_dict(row)
        if node_data is None:
            continue
        node_label = node_data.get("_label")
        model = node_models.get(node_label) if node_label else None
        if model is None or not issubclass(model, target):
            continue
        instance = session._result_to_model(node_data, model)
        if instance is None:
            continue
        item: Any = instance
        if config.edge_model is not None:
            item = (instance, _hydrate_edge(session, config.edge_model, row))
        by_source.setdefault(row["src_vid"], []).append(item)
    return by_source


def _hydrate_edge(session: Any, edge_model: type[UniEdge], row: dict[str, Any]) -> Any:
    props = row.get("_edge_props") or {}
    eid = row.get("_eid")
    try:
        return edge_model.from_properties(
            props,
            eid=eid,
            src_vid=row.get("_edge_src"),
            dst_vid=row.get("_edge_dst"),
            session=session,
        )
    except PydanticValidationError as exc:
        raise _unhydratable(edge_model, eid, exc) from exc


def eager_relationship_names(model: type[Any], requested: list[str]) -> list[str]:
    """``requested`` plus the model's ``eager=True`` relationships, in order."""
    names = list(requested)
    for name, cfg in model.get_relationship_fields().items():
        if cfg.eager and name not in names:
            names.append(name)
    return names


def check_relationship_names(model: type[Any], names: list[str]) -> None:
    """Refuse relationship names the model does not declare."""
    known = model.get_relationship_fields()
    unknown = [n for n in names if n not in known]
    if unknown:
        raise RelationshipError(
            f"{model.__name__} has no relationship field(s) "
            f"{', '.join(repr(n) for n in unknown)}; its relationships are: "
            f"{', '.join(sorted(known)) or '(none)'}."
        )


def _row_to_node_dict(row: dict[str, Any]) -> dict[str, Any] | None:
    """Convert a properties()/id()/labels() result row into a node-like dict."""
    props = row.get("_props")
    if props is None:
        return None
    data = dict(props)
    vid = row.get("_vid")
    if vid is not None:
        data["_vid"] = vid
    labels = row.get("_labels")
    if labels:
        data["_label"] = labels[0] if isinstance(labels, list) else labels
    return data


# Known system properties that are always valid
_SYSTEM_PROPERTIES = {"_id", "_label", "_type", "_src", "_dst"}


def _validate_property(
    name: str, model: type[UniNode] | type[UniEdge] | None = None
) -> None:
    """Validate a property name to prevent Cypher injection.

    Raises CypherInjectionError for invalid names.
    """
    if name in _SYSTEM_PROPERTIES:
        return
    if not IDENTIFIER_RE.fullmatch(name):
        raise CypherInjectionError(
            name, f"Invalid property name {name!r}: must be alphanumeric/underscore"
        )
    if model is not None and name not in model.model_fields:
        raise CypherInjectionError(
            name,
            f"Property {name!r} is not defined on model {model.__name__!r}",
        )


def _require_number(where: str, name: str, value: Any, *, integer: bool) -> None:
    """Refuse a value the builder would write into the Cypher text as a number.

    ``k``, thresholds and fusion options are written as literals, so a string
    (or a bool, which is an ``int`` subclass) would change the statement.

    Raises:
        QueryError: ``value`` is not an ``int`` (``integer``) or not a finite
            ``int`` / ``float``.
    """
    if isinstance(value, bool):
        ok = False
    elif integer:
        ok = isinstance(value, int)
    else:
        ok = isinstance(value, (int, float)) and math.isfinite(value)
    if not ok:
        kind = "an integer" if integer else "a finite number"
        raise QueryError(f"{where}: {name} must be {kind}, got {value!r}")


class FilterOp(Enum):
    """Filter operation types."""

    EQ = "="
    NE = "<>"
    LT = "<"
    LE = "<="
    GT = ">"
    GE = ">="
    IN = "IN"
    NOT_IN = "NOT IN"
    LIKE = "=~"
    IS_NULL = "IS NULL"
    IS_NOT_NULL = "IS NOT NULL"
    STARTS_WITH = "STARTS WITH"
    ENDS_WITH = "ENDS WITH"
    CONTAINS = "CONTAINS"


@dataclass
class FilterExpr:
    """A filter expression for a query."""

    property_name: str
    op: FilterOp
    value: Any = None
    # The model the property was read from (``Book`` in ``Book.title == "x"``);
    # ``filter()`` uses it to choose which node of a traversal is meant.
    model: type[UniNode] | type[UniEdge] | None = field(
        default=None, compare=False, repr=False
    )

    def __post_init__(self) -> None:
        # The property name is written into the WHERE clause.
        _validate_property(self.property_name)

    def to_cypher(self, node_var: str, param_name: str) -> tuple[str, dict[str, Any]]:
        """Convert to Cypher WHERE clause fragment."""
        prop = f"{node_var}.{self.property_name}"

        if self.op == FilterOp.IS_NULL:
            return f"{prop} IS NULL", {}
        elif self.op == FilterOp.IS_NOT_NULL:
            return f"{prop} IS NOT NULL", {}
        elif self.op == FilterOp.IN:
            return f"{prop} IN ${param_name}", {param_name: self.value}
        elif self.op == FilterOp.NOT_IN:
            return f"NOT {prop} IN ${param_name}", {param_name: self.value}
        elif self.op == FilterOp.LIKE:
            return f"{prop} =~ ${param_name}", {param_name: self.value}
        elif self.op == FilterOp.STARTS_WITH:
            return f"{prop} STARTS WITH ${param_name}", {param_name: self.value}
        elif self.op == FilterOp.ENDS_WITH:
            return f"{prop} ENDS WITH ${param_name}", {param_name: self.value}
        elif self.op == FilterOp.CONTAINS:
            return f"{prop} CONTAINS ${param_name}", {param_name: self.value}
        else:
            return f"{prop} {self.op.value} ${param_name}", {param_name: self.value}


class PropertyProxy(Generic[T]):
    """
    Proxy for model properties that enables filter expressions.

    Used in query builder to create type-safe filter conditions.

    Example:
        >>> query.filter(Person.age >= 18)
        >>> query.filter(Person.name.starts_with("A"))
    """

    def __init__(
        self, property_name: str, model: type[UniNode] | type[UniEdge]
    ) -> None:
        self._property_name = property_name
        self._model = model

    def _expr(self, op: FilterOp, value: Any = None) -> FilterExpr:
        """A filter on this property that remembers its model."""
        return FilterExpr(self._property_name, op, value, model=self._model)

    def __eq__(self, other: Any) -> FilterExpr:  # type: ignore[override]
        return self._expr(FilterOp.EQ, other)

    def __ne__(self, other: Any) -> FilterExpr:  # type: ignore[override]
        return self._expr(FilterOp.NE, other)

    def __lt__(self, other: Any) -> FilterExpr:
        return self._expr(FilterOp.LT, other)

    def __le__(self, other: Any) -> FilterExpr:
        return self._expr(FilterOp.LE, other)

    def __gt__(self, other: Any) -> FilterExpr:
        return self._expr(FilterOp.GT, other)

    def __ge__(self, other: Any) -> FilterExpr:
        return self._expr(FilterOp.GE, other)

    def in_(self, values: Sequence[T]) -> FilterExpr:
        """Check if value is in a list."""
        return self._expr(FilterOp.IN, list(values))

    def not_in(self, values: Sequence[T]) -> FilterExpr:
        """Check if value is not in a list."""
        return self._expr(FilterOp.NOT_IN, list(values))

    def like(self, pattern: str) -> FilterExpr:
        """Match a regex pattern against the whole value (Cypher ``=~``).

        The pattern must match the entire string (whole-string match): use
        ``".*foo.*"`` to find ``foo`` anywhere.
        """
        return self._expr(FilterOp.LIKE, pattern)

    def is_null(self) -> FilterExpr:
        """Check if value is null."""
        return self._expr(FilterOp.IS_NULL)

    def is_not_null(self) -> FilterExpr:
        """Check if value is not null."""
        return self._expr(FilterOp.IS_NOT_NULL)

    def starts_with(self, prefix: str) -> FilterExpr:
        """Check if string starts with prefix."""
        return self._expr(FilterOp.STARTS_WITH, prefix)

    def ends_with(self, suffix: str) -> FilterExpr:
        """Check if string ends with suffix."""
        return self._expr(FilterOp.ENDS_WITH, suffix)

    def contains(self, substring: str) -> FilterExpr:
        """Check if string contains substring."""
        return self._expr(FilterOp.CONTAINS, substring)


class ModelProxy(Generic[NodeT]):
    """
    Proxy for model classes that provides property proxies.

    Enables type-safe property access in query filters.

    Example:
        >>> Person.name  # Returns PropertyProxy for 'name'
        >>> query.filter(Person.age >= 18)
    """

    def __init__(self, model: type[NodeT]) -> None:
        self._model = model

    def __getattr__(self, name: str) -> PropertyProxy[Any]:
        if name.startswith("_"):
            raise AttributeError(name)
        return PropertyProxy(name, self._model)


@dataclass
class OrderByClause:
    """An ORDER BY clause."""

    property_name: str
    descending: bool = False
    # The query variable ordered by: the node ``order_by()`` was called on.
    var: str = "n"


@dataclass
class TraversalStep:
    """A relationship traversal step."""

    edge_type: str
    direction: Literal["outgoing", "incoming", "both"]
    target_label: str | None = None
    # The model results are hydrated as: the ``target_model`` argument, else
    # the relationship's annotated target (resolved at execution).
    target_model: type[UniNode] | None = None
    # A RelationshipDescriptor; typed ``Any`` because a descriptor-typed
    # dataclass field would be read through its ``__get__`` by type checkers.
    descriptor: Any = None
    owner: type[UniNode] | None = None


@dataclass
class VectorSearchConfig:
    """Configuration for vector similarity search."""

    property_name: str
    query_vector: list[float]
    k: int
    threshold: float | None = None
    pre_filter: str | None = None


@dataclass
class SparseSearchConfig:
    """Configuration for learned-sparse (SPLADE) similarity search."""

    property_name: str
    query_indices: list[int]
    query_values: list[float]
    k: int
    threshold: float | None = None
    pre_filter: str | None = None


@dataclass
class HybridSearchConfig:
    """Configuration for three-way fused hybrid search (``uni.search``).

    Each ``*_property`` is ``None`` when that retrieval arm is off. ``query_text``
    is the shared string that drives both FTS matching and dense auto-embed
    (``None`` when no text was given: it binds ``null``, which the engine
    refuses only when an arm needs a text);
    ``query_vector`` holds a precomputed dense vector (``None`` ⇒ auto-embed from
    ``query_text``). ``sparse_query`` is the coerced ``(indices, values)`` pair
    (``None`` ⇒ sparse arm off).
    """

    query_text: str | None
    k: int
    vector_property: str | None = None
    fts_property: str | None = None
    sparse_property: str | None = None
    query_vector: list[float] | None = None
    sparse_query: tuple[list[int], list[float]] | None = None
    method: str | None = None
    alpha: float | None = None
    weights: list[float] | None = None
    rrf_k: int | None = None
    over_fetch: float | None = None
    filter: str | None = None


HybridMethod = Literal["rrf", "weighted", "relative_score", "rsf", "dbsf"]
"""Fusion methods ``uni.search`` accepts."""

_HYBRID_METHODS: tuple[str, ...] = ("rrf", "weighted", "relative_score", "rsf", "dbsf")
_WEIGHTS_METHODS: tuple[str, ...] = ("weighted", "relative_score", "rsf", "dbsf")


def _check_hybrid_options(
    *,
    method: str | None,
    weights: list[float] | None,
    alpha: float | None,
    rrf_k: int | None,
    has_sparse: bool,
) -> None:
    """Refuse a fusion option the chosen ``method`` would not read.

    Mirrors the engine's ``uni.search`` rules so the mistake surfaces when the
    query is built rather than when it runs.

    Raises:
        QueryError: An option outside ``method``'s set, or ``weights`` of the
            wrong length.
    """
    if method is not None and method not in _HYBRID_METHODS:
        raise QueryError(
            f"hybrid_search: unknown method {method!r}; "
            f"expected one of {', '.join(_HYBRID_METHODS)}"
        )
    shown = method if method is not None else "rrf (the default)"
    if weights is not None and method not in _WEIGHTS_METHODS:
        raise QueryError(
            f"hybrid_search: weights apply only to method 'weighted', "
            f"'relative_score', 'rsf' or 'dbsf', not {shown}; pass method= as well"
        )
    if alpha is not None:
        if method != "weighted":
            raise QueryError(
                f"hybrid_search: alpha applies only to method 'weighted', not {shown}"
            )
        if has_sparse:
            raise QueryError(
                "hybrid_search: alpha is the two-way (vector + fts) knob; with a "
                "sparse arm use weights=[vector, fts, sparse]"
            )
        if weights is not None:
            raise QueryError(
                "hybrid_search: give alpha or weights, not both "
                "(two-way weights [w_v, w_f] mean alpha = w_v / (w_v + w_f))"
            )
    if rrf_k is not None and method not in (None, "rrf"):
        raise QueryError(
            f"hybrid_search: rrf_k applies only to method 'rrf', not {shown}"
        )
    if weights is not None:
        want = 3 if has_sparse else 2
        if len(weights) != want:
            layout = "[vector, fts, sparse]" if has_sparse else "[vector, fts]"
            raise QueryError(
                f"hybrid_search: weights must have {want} entries {layout}, "
                f"got {len(weights)}"
            )


def _coerce_sparse_query(query: Any) -> tuple[list[int], list[float]]:
    """Normalize a sparse query into parallel ``(indices, values)`` lists.

    Accepts a ``SparseVector`` (OGM or Rust binding), a ``dict[int, float]``
    of term id -> weight, or an ``(indices, values)`` pair.
    """
    indices = getattr(query, "indices", None)
    values = getattr(query, "values", None)
    if indices is not None and values is not None:
        return [int(i) for i in indices], [float(v) for v in values]
    if isinstance(query, dict):
        items = sorted(query.items())
        return [int(k) for k, _ in items], [float(v) for _, v in items]
    if isinstance(query, (tuple, list)) and len(query) == 2:
        return [int(i) for i in query[0]], [float(v) for v in query[1]]
    raise TypeError(
        "sparse query must be a SparseVector, dict[int, float], or (indices, values)"
    )


SelfT = TypeVar("SelfT", bound="_QueryBuilderBase[Any]")


def _same_node_model(node: type[Any], model: type[Any]) -> bool:
    """Whether a property of ``model`` can be read from a node of model ``node``."""
    if issubclass(node, model) or issubclass(model, node):
        return True
    label = getattr(model, "__label__", None)
    return label is not None and label == node.__label__


class _QueryBuilderBase(Generic[NodeT]):
    """Shared state, cloning, and Cypher-building logic for query builders.

    Both ``QueryBuilder`` (sync) and ``AsyncQueryBuilder`` (async) inherit
    from this class so that all Cypher construction is defined once.
    """

    _session: Any  # UniSession or AsyncUniSession
    _model: type[NodeT]
    # Each filter with the query variable it restricts.
    _filters: list[tuple[str, FilterExpr]]
    _order_by: list[OrderByClause]
    _limit: int | None
    _skip: int | None
    _distinct: bool
    _traversals: list[TraversalStep]
    _eager_load: list[str]
    _vector_search: VectorSearchConfig | None
    _sparse_search: SparseSearchConfig | None
    _hybrid_search: HybridSearchConfig | None
    _timeout: float | None
    _max_memory: int | None
    _param_counter: int

    def _init_state(self, session: Any, model: type[NodeT]) -> None:
        """Initialise builder state (called from subclass ``__init__``)."""
        self._session = session
        self._model = model
        self._filters = []
        self._order_by = []
        self._limit = None
        self._skip = None
        self._distinct = False
        self._traversals = []
        self._eager_load = []
        self._vector_search = None
        self._sparse_search = None
        self._hybrid_search = None
        self._timeout = None
        self._max_memory = None
        self._param_counter = 0

    def _clone(self: SelfT) -> SelfT:
        """Create a shallow copy of this builder with all state."""
        new = self.__class__.__new__(self.__class__)
        new._session = self._session
        new._model = self._model
        new._filters = list(self._filters)
        new._order_by = list(self._order_by)
        new._limit = self._limit
        new._skip = self._skip
        new._distinct = self._distinct
        new._traversals = list(self._traversals)
        new._eager_load = list(self._eager_load)
        new._vector_search = copy.copy(self._vector_search)
        new._sparse_search = copy.copy(self._sparse_search)
        new._hybrid_search = copy.copy(self._hybrid_search)
        new._timeout = self._timeout
        new._max_memory = self._max_memory
        new._param_counter = self._param_counter
        return new

    def _next_param(self) -> str:
        """Generate a unique parameter name."""
        self._param_counter += 1
        return f"p{self._param_counter}"

    # ---- Immutable builder methods (shared) ----

    def filter(self: SelfT, expr: FilterExpr) -> SelfT:
        """Add a filter condition. Returns a new builder.

        A filter written on a model's property (``Book.title == "x"``)
        restricts the node of that model: the one the query has reached, else
        the closest one before it. Two nodes of one model are told apart by
        position: ``query(Person).filter(Person.age > 30)`` followed by
        ``.traverse(Person.friends).filter(Person.age < 20)`` restricts the
        person first and the friend second. An expression without a model
        restricts the node the query has reached.

        Raises:
            QueryError: the query has no node of the expression's model, or a
                ``traverse()`` step whose target model is unknown leaves it
                open which node is meant.
        """
        new = self._clone()
        new._filters.append((self._var_of(expr.model, "filter"), expr))
        return new

    def filter_by(self: SelfT, **kwargs: Any) -> SelfT:
        """Add equality filters by keyword arguments. Returns a new builder.

        They restrict the node the query has reached: the queried model, or
        the target of the last ``traverse()``.
        """
        new = self._clone()
        model = self._node_model(len(self._traversals))
        for prop, value in kwargs.items():
            _validate_property(prop, model)
            new._filters.append(
                (self._get_final_var(), FilterExpr(prop, FilterOp.EQ, value))
            )
        return new

    def order_by(
        self: SelfT,
        prop: PropertyProxy[Any] | str,
        descending: bool = False,
    ) -> SelfT:
        """Add an ORDER BY clause. Returns a new builder.

        Orders by a property of the node ``prop`` belongs to, chosen as
        :meth:`filter` chooses it; a property given by name belongs to the
        node the query has reached.

        Raises:
            QueryError: as for :meth:`filter`.
        """
        new = self._clone()
        if isinstance(prop, PropertyProxy):
            name, var = prop._property_name, self._var_of(prop._model, "order_by")
        else:
            name, var = prop, self._get_final_var()
        _validate_property(name)
        new._order_by.append(OrderByClause(name, descending, var))
        return new

    def limit(self: SelfT, n: int) -> SelfT:
        """Limit the number of results. Returns a new builder."""
        new = self._clone()
        new._limit = n
        return new

    def skip(self: SelfT, n: int) -> SelfT:
        """Skip the first n results. Returns a new builder."""
        new = self._clone()
        new._skip = n
        return new

    def distinct(self: SelfT) -> SelfT:
        """Return only distinct results. Returns a new builder."""
        new = self._clone()
        new._distinct = True
        return new

    def traverse(
        self: SelfT,
        relationship: RelationshipDescriptor[Any] | str,
        target_model: type[UniNode] | None = None,
    ) -> SelfT:
        """Traverse a relationship to related nodes. Returns a new builder.

        Results are the nodes at the end of the traversal, hydrated as
        ``target_model`` when given, else as the relationship's target model.
        Later ``filter_by()`` and ``order_by("name")`` calls refer to those
        nodes; :meth:`filter` says how a model's property is matched to a node.
        ``distinct()``, ``skip()`` and ``limit()`` always apply to the results,
        wherever they are called.

        Raises:
            QueryError: the builder already has a search (a search ranks the
                start label's nodes; it has no traversal form).
        """
        if self._is_search():
            raise QueryError(
                "traverse() cannot be combined with vector_search / "
                "sparse_search / hybrid_search: a search ranks the queried "
                "label's own nodes. Run the search, then query the related "
                "nodes separately."
            )
        new = self._clone()
        descriptor: RelationshipDescriptor[Any] | None = None
        if isinstance(relationship, RelationshipDescriptor):
            edge_type = relationship.config.edge_type
            direction = relationship.config.direction
            descriptor = relationship
        else:
            _validate_property(relationship)
            edge_type = relationship
            direction = "outgoing"
        owner = self._result_model()
        target_label = target_model.__label__ if target_model else None
        new._traversals.append(
            TraversalStep(
                edge_type,
                direction,
                target_label,
                target_model=target_model,
                descriptor=descriptor,
                owner=owner,
            )
        )
        return new

    def eager_load(
        self: SelfT, *relationships: RelationshipDescriptor[Any] | str
    ) -> SelfT:
        """Eager load relationships to avoid N+1 queries. Returns a new builder.

        Raises:
            RelationshipError: a name is not a relationship field of the
                model the results are hydrated as.
        """
        new = self._clone()
        names = [
            rel.field_name if isinstance(rel, RelationshipDescriptor) else rel
            for rel in relationships
        ]
        result_model = self._result_model()
        if result_model is not None:
            check_relationship_names(result_model, names)
        new._eager_load.extend(names)
        return new

    def _result_model(self) -> type[UniNode] | None:
        """The model results hydrate as, when known before execution."""
        return self._node_model(len(self._traversals))

    def _node_model(self, index: int) -> type[UniNode] | None:
        """The model of the query's ``index``-th node (0 is the queried one).

        ``None`` when ``traverse()`` was given an edge type without a
        ``target_model``, or a relationship whose target is not registered yet
        (which execution refuses).
        """
        if index == 0:
            return self._model
        step = self._traversals[index - 1]
        if step.target_model is not None or step.descriptor is None:
            return step.target_model
        try:
            return self._descriptor_target(step)
        except NotRegisteredError:
            return None

    def _descriptor_target(self, step: TraversalStep) -> type[UniNode]:
        """The registered model ``step``'s relationship points at."""
        return resolve_relationship_target(
            step.owner or self._model,
            step.descriptor.field_name,
            step.descriptor,
            self._session._schema_gen._node_models,
        )

    def _var_of(self, model: type[Any] | None, method: str) -> str:
        """The query variable of the node a property of ``model`` refers to.

        The closest node of that model, counting back from the one the query
        has reached. A node of unknown model in between might be meant as
        well, so that is refused rather than guessed.
        """
        if model is None:
            return self._get_final_var()
        unknown: list[int] = []
        for index in range(len(self._traversals), -1, -1):
            candidate = self._node_model(index)
            if candidate is None:
                unknown.append(index)
            elif _same_node_model(candidate, model):
                if unknown:
                    break
                return self._node_var(index)
        else:
            if len(unknown) == 1:
                return self._node_var(unknown[0])
            if not unknown:
                names = ", ".join(
                    getattr(self._node_model(i), "__name__", "?")
                    for i in range(len(self._traversals) + 1)
                )
                raise QueryError(
                    f"{method}(): {model.__name__} is not a node of this query "
                    f"(its nodes are: {names})"
                )
        raise QueryError(
            f"{method}(): which node {model.__name__} refers to is not known, "
            "because a traverse() step does not say which model it reaches; "
            "pass target_model= to that traverse()"
        )

    @staticmethod
    def _node_var(index: int) -> str:
        """The variable of the query's ``index``-th node."""
        return f"n{index}" if index else "n"

    def _refuse_second_search(self, method: str) -> None:
        if self._is_search():
            raise QueryError(
                f"{method}() on a builder that already has a search: a query "
                "runs one search. Use hybrid_search() to fuse several sources."
            )
        if self._traversals:
            raise QueryError(
                f"{method}() cannot be combined with traverse(): a search ranks "
                "the queried label's own nodes."
            )

    def vector_search(
        self: SelfT,
        prop: PropertyProxy[Any] | str,
        query_vector: list[float],
        k: int = 10,
        threshold: float | None = None,
        pre_filter: str | None = None,
    ) -> SelfT:
        """Perform vector similarity search. Returns a new builder.

        ``pre_filter`` scopes the search before the top-``k`` cut: only rows
        that pass it are ranked. It is a predicate over the label's columns by
        bare name (``"age >= 18"``, not ``"n.age >= 18"``). ``.filter()``, by
        contrast, trims the ``k`` rows the search already chose.
        """
        self._refuse_second_search("vector_search")
        _require_number("vector_search", "k", k, integer=True)
        if threshold is not None:
            _require_number("vector_search", "threshold", threshold, integer=False)
        new = self._clone()
        name = prop._property_name if isinstance(prop, PropertyProxy) else prop
        _validate_property(name)
        new._vector_search = VectorSearchConfig(
            property_name=name,
            query_vector=query_vector,
            k=k,
            threshold=threshold,
            pre_filter=pre_filter,
        )
        return new

    def sparse_search(
        self: SelfT,
        prop: PropertyProxy[Any] | str,
        query: Any,
        k: int = 10,
        threshold: float | None = None,
        pre_filter: str | None = None,
    ) -> SelfT:
        """Perform learned-sparse (SPLADE) similarity search.

        ``query`` may be a ``SparseVector``, a ``dict[int, float]`` of
        term id -> weight, or an ``(indices, values)`` pair. Returns a new
        builder. ``threshold`` filters on the dot-product score (``score >= t``).

        ``pre_filter`` scopes the search before the top-``k`` cut, as in
        :meth:`vector_search`.
        """
        self._refuse_second_search("sparse_search")
        _require_number("sparse_search", "k", k, integer=True)
        if threshold is not None:
            _require_number("sparse_search", "threshold", threshold, integer=False)
        new = self._clone()
        name = prop._property_name if isinstance(prop, PropertyProxy) else prop
        _validate_property(name)
        indices, values = _coerce_sparse_query(query)
        new._sparse_search = SparseSearchConfig(
            property_name=name,
            query_indices=indices,
            query_values=values,
            k=k,
            threshold=threshold,
            pre_filter=pre_filter,
        )
        return new

    def hybrid_search(
        self: SelfT,
        *,
        vector: tuple[PropertyProxy[Any] | str, list[float] | None]
        | PropertyProxy[Any]
        | str
        | None = None,
        fts: tuple[PropertyProxy[Any] | str, str]
        | PropertyProxy[Any]
        | str
        | None = None,
        sparse: tuple[PropertyProxy[Any] | str, Any] | None = None,
        query_text: str | None = None,
        k: int = 10,
        method: HybridMethod | None = None,
        weights: list[float] | None = None,
        alpha: float | None = None,
        rrf_k: int | None = None,
        over_fetch: float | None = None,
        filter: str | None = None,
    ) -> SelfT:
        """Perform three-way fused hybrid search (dense + FTS + sparse).

        Wraps the engine's ``uni.search`` procedure. Each source is optional;
        supply at least one of ``vector`` / ``fts`` / ``sparse``.

        ``vector`` / ``fts`` accept either a ``(property, query)`` tuple or a
        bare property (``PropertyProxy`` or ``str``). A bare ``vector`` (no
        precomputed vec) auto-embeds from the shared query text; a ``(property,
        vec)`` tuple uses the precomputed dense vector. ``sparse`` is always a
        ``(property, query)`` tuple where ``query`` is a ``SparseVector``,
        ``dict[int, float]``, or ``(indices, values)`` pair.

        The engine shares a single ``query_text`` positional across FTS and dense
        auto-embed: it comes from ``fts``'s query string, or the ``query_text=``
        override kwarg (which also supplies text when ``fts`` is omitted but dense
        auto-embed is wanted).

        ``method`` selects the fusion; ``None`` (the default) leaves it to the
        engine, which uses ``'rrf'``. Each fusion option belongs to particular
        methods, and one given to another method raises :class:`QueryError`
        (the engine refuses it the same way):

        - ``rrf_k``: ``'rrf'`` only.
        - ``alpha``: ``'weighted'`` with no sparse arm (two-way).
        - ``weights``: ``'weighted'``, ``'relative_score'`` / ``'rsf'``,
          ``'dbsf'``. Length 3 ``[vector, fts, sparse]`` when a sparse arm is
          configured, else length 2 ``[vector, fts]``; two-way ``'weighted'``
          weights ``[w_v, w_f]`` mean ``alpha = w_v / (w_v + w_f)``.
          ``alpha`` and ``weights`` together are refused.

        Results carry relevance scores via :attr:`UniNode.search_scores`.
        Returns a new builder.

        Raises:
            QueryError: No source is given, or a fusion option does not apply
                to ``method`` or has the wrong shape.
        """
        self._refuse_second_search("hybrid_search")
        vector_property: str | None = None
        query_vector: list[float] | None = None
        if vector is not None:
            if isinstance(vector, tuple):
                vprop, query_vector = vector
            else:
                vprop = vector
            vector_property = (
                vprop._property_name if isinstance(vprop, PropertyProxy) else vprop
            )

        fts_property: str | None = None
        fts_text: str | None = None
        if fts is not None:
            if isinstance(fts, tuple):
                fprop, fts_text = fts
            else:
                fprop = fts
            fts_property = (
                fprop._property_name if isinstance(fprop, PropertyProxy) else fprop
            )

        sparse_property: str | None = None
        sparse_query: tuple[list[int], list[float]] | None = None
        if sparse is not None:
            if not (isinstance(sparse, (tuple, list)) and len(sparse) == 2):
                raise QueryError("sparse= must be a (property, query) tuple")
            sprop, squery = sparse
            sparse_property = (
                sprop._property_name if isinstance(sprop, PropertyProxy) else sprop
            )
            sparse_query = _coerce_sparse_query(squery)

        if vector_property is None and fts_property is None and sparse_property is None:
            raise QueryError(
                "hybrid_search requires at least one of vector=, fts=, sparse="
            )
        _require_number("hybrid_search", "k", k, integer=True)
        if rrf_k is not None:
            _require_number("hybrid_search", "rrf_k", rrf_k, integer=True)
        for _opt, _val in (("alpha", alpha), ("over_fetch", over_fetch)):
            if _val is not None:
                _require_number("hybrid_search", _opt, _val, integer=False)
        for _w in weights or ():
            _require_number("hybrid_search", "each weight", _w, integer=False)
        _check_hybrid_options(
            method=method,
            weights=weights,
            alpha=alpha,
            rrf_k=rrf_k,
            has_sparse=sparse_property is not None,
        )

        # Format-only validation of the interpolated property names (they are
        # f-string'd into the properties map); rejects injection attempts.
        for _name in (vector_property, fts_property, sparse_property):
            if _name is not None:
                _validate_property(_name)

        # No text binds null: the engine refuses a text nothing reads (a
        # precomputed vector with no fts arm) and a missing text an arm needs.
        resolved_text = query_text if query_text is not None else fts_text

        new = self._clone()
        new._hybrid_search = HybridSearchConfig(
            query_text=resolved_text,
            k=k,
            vector_property=vector_property,
            fts_property=fts_property,
            sparse_property=sparse_property,
            query_vector=query_vector,
            sparse_query=sparse_query,
            method=method,
            alpha=alpha,
            weights=weights,
            rrf_k=rrf_k,
            over_fetch=over_fetch,
            filter=filter,
        )
        return new

    def timeout(self: SelfT, seconds: float) -> SelfT:
        """Set a query timeout. Returns a new builder."""
        new = self._clone()
        new._timeout = seconds
        return new

    def max_memory(self: SelfT, bytes_: int) -> SelfT:
        """Set a max memory limit for the query. Returns a new builder."""
        new = self._clone()
        new._max_memory = bytes_
        return new

    # ---- Cypher building (shared) ----

    def _build_match_where(self) -> tuple[str, dict[str, Any]]:
        """Build the MATCH ... WHERE portion of a Cypher query."""
        label = self._model.__label__
        params: dict[str, Any] = {}

        if self._traversals:
            match_pattern = self._build_traversal_pattern()
        else:
            match_pattern = f"(n:{label})"

        cypher = f"MATCH {match_pattern}"

        if self._filters:
            where_parts = []
            for var, f in self._filters:
                param_name = self._next_param()
                clause, clause_params = f.to_cypher(var, param_name)
                where_parts.append(clause)
                params.update(clause_params)
            cypher += " WHERE " + " AND ".join(where_parts)

        return cypher, params

    def _build_cypher(self) -> tuple[str, dict[str, Any]]:
        """Build the Cypher query string and parameters."""
        if self._vector_search:
            return self._build_vector_search_cypher()
        if self._sparse_search:
            return self._build_sparse_search_cypher()
        if self._hybrid_search:
            return self._build_hybrid_search_cypher()

        cypher, params = self._build_match_where()

        return_var = "n" if not self._traversals else self._get_final_var()
        cypher += " " + _node_return_clause(return_var, distinct=self._distinct)
        cypher += self._order_skip_limit(return_var)
        return cypher, params

    def _order_skip_limit(self, var: str, default_order: str = "") -> str:
        """`` ORDER BY .. SKIP .. LIMIT ..`` for this builder, over ``var``.

        ``default_order`` (a search's score order) applies when no
        ``order_by()`` was given. A search yields its one node as ``var``;
        otherwise each ``order_by()`` names its own.
        """
        out = ""
        if self._order_by:
            search = self._is_search()
            parts = [
                f"{var if search else o.var}.{o.property_name}"
                + (" DESC" if o.descending else "")
                for o in self._order_by
            ]
            out += " ORDER BY " + ", ".join(parts)
        elif default_order:
            out += f" ORDER BY {default_order}"
        if self._skip is not None:
            out += f" SKIP {int(self._skip)}"
        if self._limit is not None:
            out += f" LIMIT {int(self._limit)}"
        return out

    def _scope(self, var: str) -> str:
        """``WITH`` clause applying distinct / order / skip / limit to ``var``.

        Empty when none is set, so an unscoped write keeps its plain form.
        """
        tail = self._order_skip_limit(var)
        if not tail and not self._distinct:
            return ""
        prefix = "DISTINCT " if self._distinct else ""
        return f" WITH {prefix}{var}{tail}"

    def _build_traversal_pattern(self) -> str:
        """Build MATCH pattern for relationship traversals."""
        label = self._model.__label__
        parts = [f"(n:{label})"]

        for i, step in enumerate(self._traversals):
            var = self._node_var(i + 1)
            edge_var = f"r{i}"

            if step.direction == "outgoing":
                edge_pat = f"-[{edge_var}:{step.edge_type}]->"
            elif step.direction == "incoming":
                edge_pat = f"<-[{edge_var}:{step.edge_type}]-"
            else:  # both
                edge_pat = f"-[{edge_var}:{step.edge_type}]-"

            target_label = step.target_label
            if target_label is None and step.descriptor is not None:
                # The relationship's annotated target: match only its label,
                # since the rows are hydrated as that model.
                target_label = self._descriptor_target(step).__label__
            node_pat = f"({var}:{target_label})" if target_label else f"({var})"
            parts.append(edge_pat + node_pat)

        return "".join(parts)

    def _get_final_var(self) -> str:
        """Get the variable name for the final node in traversals."""
        return self._node_var(len(self._traversals))

    def _build_vector_search_cypher(self) -> tuple[str, dict[str, Any]]:
        """Build Cypher for vector search using uni.vector.query."""
        label = self._model.__label__
        vs = self._vector_search
        assert vs is not None

        params: dict[str, Any] = {"query_vec": vs.query_vector}

        # The pre-filter is the procedure's fifth argument, bound as a parameter:
        # it scopes the candidates before the top-k cut, unlike the trailing
        # WHERE below, which only trims rows already chosen.
        filter_arg = ""
        if vs.pre_filter is not None:
            params["pre_filter"] = vs.pre_filter
            filter_arg = ", $pre_filter"

        cypher = (
            f"CALL uni.vector.query('{label}', '{vs.property_name}', "
            f"$query_vec, {vs.k}{filter_arg})"
        )
        cypher += " YIELD node, distance, score"

        where_parts: list[str] = []
        if vs.threshold is not None:
            where_parts.append(f"distance <= {vs.threshold}")

        if self._filters:
            # A search has one node, yielded as `node`.
            for _, f in self._filters:
                param_name = self._next_param()
                clause, clause_params = f.to_cypher("node", param_name)
                where_parts.append(clause)
                params.update(clause_params)

        if where_parts:
            cypher += " WHERE " + " AND ".join(where_parts)

        # Return the properties()/id()/labels() triple (not ``node AS n``) so the
        # rows hydrate through ``_row_to_node_dict``; the score columns ride
        # alongside for the ``.search_scores`` sidecar.
        cypher += (
            " RETURN properties(node) AS _props, id(node) AS _vid, "
            "labels(node) AS _labels, distance, score"
        )
        cypher += self._order_skip_limit("node", "distance")
        return cypher, params

    def _build_sparse_search_cypher(self) -> tuple[str, dict[str, Any]]:
        """Build Cypher for sparse search using uni.sparse.query."""
        label = self._model.__label__
        ss = self._sparse_search
        assert ss is not None

        # The query is passed as an `{indices, values}` map; the procedure
        # accepts that shape directly (no SparseVector binding needed here).
        params: dict[str, Any] = {
            "sparse_q": {"indices": ss.query_indices, "values": ss.query_values}
        }

        # See ``_build_vector_search_cypher``: the pre-filter scopes candidates
        # before the top-k cut.
        filter_arg = ""
        if ss.pre_filter is not None:
            params["pre_filter"] = ss.pre_filter
            filter_arg = ", $pre_filter"

        cypher = (
            f"CALL uni.sparse.query('{label}', '{ss.property_name}', "
            f"$sparse_q, {ss.k}{filter_arg})"
        )
        cypher += " YIELD node, score"

        where_parts: list[str] = []
        if ss.threshold is not None:
            # Sparse score is a dot product — higher is better, so the
            # threshold is a lower bound (unlike vector distance).
            where_parts.append(f"score >= {ss.threshold}")

        if self._filters:
            # A search has one node, yielded as `node`.
            for _, f in self._filters:
                param_name = self._next_param()
                clause, clause_params = f.to_cypher("node", param_name)
                where_parts.append(clause)
                params.update(clause_params)

        if where_parts:
            cypher += " WHERE " + " AND ".join(where_parts)

        # See ``_build_vector_search_cypher`` for why we return the triple.
        cypher += (
            " RETURN properties(node) AS _props, id(node) AS _vid, "
            "labels(node) AS _labels, score"
        )
        cypher += self._order_skip_limit("node", "score DESC")
        return cypher, params

    def _build_hybrid_search_cypher(self) -> tuple[str, dict[str, Any]]:
        """Build Cypher for three-way fused hybrid search using ``uni.search``.

        Emits the 7-positional ``uni.search(label, properties, query_text,
        query_vector, k, filter, options)`` call. All user data is bound as
        ``$params``; only schema identifiers (label, property names) and numeric
        knobs are interpolated — mirroring the vector/sparse helpers' injection
        boundary.
        """
        label = self._model.__label__
        hs = self._hybrid_search
        assert hs is not None

        params: dict[str, Any] = {}

        # properties map (arg 1) — only present arms.
        prop_entries: list[str] = []
        if hs.vector_property is not None:
            prop_entries.append(f"vector: '{hs.vector_property}'")
        if hs.fts_property is not None:
            prop_entries.append(f"fts: '{hs.fts_property}'")
        if hs.sparse_property is not None:
            prop_entries.append(f"sparse: '{hs.sparse_property}'")
        properties_map = "{" + ", ".join(prop_entries) + "}"

        # query_text (arg 2) — always bound; None binds null.
        params["qtext"] = hs.query_text

        # query_vector (arg 3) — $qvec when precomputed, else null (auto-embed).
        if hs.query_vector is not None:
            params["qvec"] = hs.query_vector
            qvec_arg = "$qvec"
        else:
            qvec_arg = "null"

        # filter (arg 5) — $filter when set, else null.
        if hs.filter is not None:
            params["filter"] = hs.filter
            filter_arg = "$filter"
        else:
            filter_arg = "null"

        # options map (arg 6).
        # `method` is omitted when unset so the engine's default applies.
        opt_entries: list[str] = []
        if hs.method is not None:
            opt_entries.append(f"method: '{hs.method}'")
        if hs.alpha is not None:
            opt_entries.append(f"alpha: {hs.alpha}")
        if hs.weights is not None:
            weights_lit = ", ".join(str(w) for w in hs.weights)
            opt_entries.append(f"weights: [{weights_lit}]")
        if hs.rrf_k is not None:
            opt_entries.append(f"rrf_k: {hs.rrf_k}")
        if hs.over_fetch is not None:
            opt_entries.append(f"over_fetch: {hs.over_fetch}")
        if hs.sparse_query is not None:
            indices, values = hs.sparse_query
            params["sparse_q"] = {"indices": indices, "values": values}
            opt_entries.append("sparse_query: $sparse_q")
        options_map = "{" + ", ".join(opt_entries) + "}"

        cypher = (
            f"CALL uni.search('{label}', {properties_map}, "
            f"$qtext, {qvec_arg}, {hs.k}, {filter_arg}, {options_map})"
        )
        cypher += " YIELD node, score, vector_score, fts_score, sparse_score"

        # Model-level filters as a trailing WHERE over the returned node.
        if self._filters:
            where_parts: list[str] = []
            # A search has one node, yielded as `node`.
            for _, f in self._filters:
                param_name = self._next_param()
                clause, clause_params = f.to_cypher("node", param_name)
                where_parts.append(clause)
                params.update(clause_params)
            cypher += " WHERE " + " AND ".join(where_parts)

        cypher += (
            " RETURN properties(node) AS _props, id(node) AS _vid, "
            "labels(node) AS _labels, score, vector_score, fts_score, sparse_score"
        )
        cypher += self._order_skip_limit("node", "score DESC")
        return cypher, params

    def _build_count_cypher(self) -> tuple[str, dict[str, Any]]:
        """Build a COUNT query honouring distinct / skip / limit."""
        cypher, params = self._build_match_where()
        var = self._get_final_var()
        prefix = "DISTINCT " if self._distinct else ""
        tail = ""
        if self._skip is not None:
            tail += f" SKIP {int(self._skip)}"
        if self._limit is not None:
            tail += f" LIMIT {int(self._limit)}"
        if tail or self._distinct:
            cypher += f" WITH {prefix}{var}{tail}"
        cypher += f" RETURN count({var}) AS count"
        return cypher, params

    def _exists_builder(self: SelfT) -> SelfT:
        """A clone whose count is non-zero exactly when a row exists."""
        clone = self._clone()
        clone._limit = 1 if self._limit is None else min(int(self._limit), 1)
        return clone

    def _refuse_bulk_write(self, op: str) -> None:
        """Refuse a delete()/update() whose target set is not well defined."""
        if self._is_search():
            raise QueryError(
                f"{op}() cannot be combined with a search: run the search with "
                f"all(), then {op} the returned instances."
            )
        if self._traversals:
            raise QueryError(
                f"{op}() cannot be combined with traverse(): it is ambiguous "
                "whether the start or the traversed nodes are meant. Query the "
                f"nodes to {op} directly."
            )

    def _build_delete_cypher(self) -> tuple[str, dict[str, Any]]:
        """Build a DETACH DELETE query over the scoped matches."""
        self._refuse_bulk_write("delete")
        cypher, params = self._build_match_where()
        cypher += self._scope("n")
        cypher += " DETACH DELETE n RETURN count(n) AS count"
        return cypher, params

    def _build_update_cypher(self, **kwargs: Any) -> tuple[str, dict[str, Any]]:
        """Build an UPDATE (SET) query over the scoped matches."""
        self._refuse_bulk_write("update")
        if not kwargs:
            raise QueryError("update() needs at least one property=value")
        cypher, params = self._build_match_where()
        cypher += self._scope("n")
        set_parts = []
        for prop, value in kwargs.items():
            _validate_property(prop, self._model)
            param_name = self._next_param()
            set_parts.append(f"n.{prop} = ${param_name}")
            params[param_name] = value
        cypher += " SET " + ", ".join(set_parts)
        cypher += " RETURN count(n) AS count"
        return cypher, params

    def _tx_query(self, tx: Any, cypher: str, params: dict[str, Any]) -> Any:
        """Run a write in ``tx``, passing timeout / max_memory when set.

        Returns the result, or an awaitable of it for an async transaction.
        """
        if self._timeout is None and self._max_memory is None:
            return tx.query(cypher, params)
        builder = tx.query_with(cypher)
        for name, value in params.items():
            builder = builder.param(name, value)
        if self._timeout is not None:
            builder = builder.timeout(self._timeout)
        if self._max_memory is not None:
            builder = builder.max_memory(self._max_memory)
        return builder.fetch_all()

    def _is_search(self) -> bool:
        """Whether this builder is a vector/sparse/hybrid search query."""
        return bool(self._vector_search or self._sparse_search or self._hybrid_search)

    def _row_model(self, node_data: dict[str, Any]) -> type[Any]:
        """The model a result row hydrates as.

        Without traversals, the queried model. After a traversal, the last
        step's ``target_model``, else the traversed relationship's target, else
        the registered model of the row's label.
        """
        if not self._traversals:
            return self._model
        step = self._traversals[-1]
        if step.target_model is not None:
            return step.target_model
        if step.descriptor is not None:
            return self._descriptor_target(step)
        node_models = self._session._schema_gen._node_models
        label = node_data.get("_label")
        model = node_models.get(label) if label else None
        if model is None:
            raise NotRegisteredError(
                str(label), "label reached by traverse(); pass target_model="
            )
        return cast("type[Any]", model)

    def _rows_to_instances(self, results: list[dict[str, Any]]) -> list[NodeT]:
        """Convert result rows to model instances."""
        instances = []
        for row in results:
            node_data = _row_to_node_dict(row)
            if node_data is None:
                continue
            model = self._row_model(node_data)
            instance = self._session._result_to_model(node_data, model)
            if instance is not None:
                instances.append(instance)
        return instances

    def _eager_plan(self, instances: list[Any]) -> list[tuple[list[Any], list[str]]]:
        """Group instances by class with the relationships to load for each.

        Each class gets the ``eager_load()`` names plus its own
        ``eager=True`` relationships (one level).
        """
        groups: dict[type[Any], list[Any]] = {}
        for inst in instances:
            groups.setdefault(type(inst), []).append(inst)
        plan = []
        for model, members in groups.items():
            check_relationship_names(model, self._eager_load)
            names = eager_relationship_names(model, self._eager_load)
            if names:
                plan.append((members, names))
        return plan

    def _rows_to_scored_instances(self, results: list[dict[str, Any]]) -> list[NodeT]:
        """Convert search result rows to instances carrying ``.search_scores``.

        Hydrates the node exactly as ``_rows_to_instances`` does, then reads the
        score columns off the same row into a :class:`SearchScores` sidecar. The
        primary ``score`` is the fused score (hybrid) or the per-source score
        (single-source); the vector arm's raw ``distance`` is preserved too.
        """
        instances = []
        for row in results:
            node_data = _row_to_node_dict(row)
            if node_data is None:
                continue
            instance = self._session._result_to_model(node_data, self._model)
            if instance is None:
                continue
            primary = row.get("score")
            if primary is None:
                primary = row.get("distance")
            instance._scores = SearchScores(
                score=float(primary) if primary is not None else 0.0,
                vector=_opt_float(row.get("vector_score")),
                fts=_opt_float(row.get("fts_score")),
                sparse=_opt_float(row.get("sparse_score")),
                rerank=_opt_float(row.get("rerank_score")),
                distance=_opt_float(row.get("distance")),
            )
            instances.append(instance)
        return instances


class QueryBuilder(_QueryBuilderBase[NodeT]):
    """
    Immutable, type-safe query builder for graph queries.

    Each method returns a **new** QueryBuilder instance. The original is
    never mutated. Provides a fluent API for building Cypher queries
    with type checking and IDE autocomplete support.

    Example:
        >>> adults = (
        ...     session.query(Person)
        ...     .filter(Person.age >= 18)
        ...     .order_by(Person.name)
        ...     .limit(10)
        ...     .all()
        ... )
    """

    def __init__(self, session: UniSession, model: type[NodeT]) -> None:
        self._init_state(session, model)

    def _execute_query(
        self, cypher: str, params: dict[str, Any]
    ) -> list[dict[str, Any]]:
        """Execute a query, using query_with if timeout/max_memory is set."""
        if self._timeout is not None or self._max_memory is not None:
            builder = self._session._db_session.query_with(cypher)
            if params:
                builder = builder.params(params)
            if self._timeout is not None:
                builder = builder.timeout(self._timeout)
            if self._max_memory is not None:
                builder = builder.max_memory(self._max_memory)
            result = builder.fetch_all()
        else:
            result = self._session._db_session.query(cypher, params)
        return [row.to_dict() for row in result]

    def all(self) -> list[NodeT]:
        """Execute the query and return all results.

        Relationships named in ``eager_load()`` and those declared
        ``eager=True`` are loaded for every result (one level).
        """
        cypher, params = self._build_cypher()
        results = self._execute_query(cypher, params)
        if self._is_search():
            instances = self._rows_to_scored_instances(results)
        else:
            instances = self._rows_to_instances(results)
        for members, names in self._eager_plan(instances):
            self._session._eager_load_relationships(members, names)
        return instances

    def first(self) -> NodeT | None:
        """Execute the query and return the first result."""
        clone = self._clone()
        clone._limit = 1
        results = clone.all()
        return results[0] if results else None

    def one(self) -> NodeT:
        """Execute the query and return exactly one result.

        Raises QueryError if no results or more than one result.
        """
        clone = self._clone()
        clone._limit = 2
        results = clone.all()
        if not results:
            raise QueryError("Query returned no results")
        if len(results) > 1:
            raise QueryError("Query returned more than one result")
        return results[0]

    def count(self) -> int:
        """Count the results ``all()`` would return.

        Honours ``distinct()``, ``skip()`` and ``limit()``; for a search, the
        number of search rows.
        """
        if self._is_search():
            cypher, params = self._build_cypher()
            return len(self._execute_query(cypher, params))
        cypher, params = self._build_count_cypher()
        results = self._execute_query(cypher, params)
        return cast(int, results[0]["count"]) if results else 0

    def exists(self) -> bool:
        """Whether ``all()`` would return at least one result."""
        return self._exists_builder().count() > 0

    def delete(self) -> int:
        """Delete the matching records (DETACH DELETE) in one transaction.

        Honours ``order_by()``, ``skip()``, ``limit()``, ``timeout()`` and
        ``max_memory()``: ``.order_by(M.age).limit(1).delete()`` deletes one
        node. Returns the number deleted.

        Raises:
            QueryError: the builder has a search or a traversal.
        """
        cypher, params = self._build_delete_cypher()
        with self._session._db_session.tx() as tx:
            results = self._tx_query(tx, cypher, params)
            tx.commit()
        return results[0].to_dict()["count"] if results else 0

    def update(self, **kwargs: Any) -> int:
        """Set properties on the matching records in one transaction.

        Honours the same scope as :meth:`delete`. Returns the number updated.

        Raises:
            QueryError: the builder has a search or a traversal.
        """
        cypher, params = self._build_update_cypher(**kwargs)
        with self._session._db_session.tx() as tx:
            results = self._tx_query(tx, cypher, params)
            tx.commit()
        return results[0].to_dict()["count"] if results else 0
