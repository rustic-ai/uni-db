# SPDX-License-Identifier: Apache-2.0
# Copyright 2024-2026 Dragonscale Team

"""Field definitions and configuration for uni-pydantic models."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from dataclasses import field as dataclass_field
from typing import (
    TYPE_CHECKING,
    Any,
    Generic,
    Literal,
    TypeVar,
    cast,
    get_args,
    overload,
)

from pydantic.fields import FieldInfo

from ._identifiers import validate_identifier

if TYPE_CHECKING:
    from .base import UniEdge, UniNode

T = TypeVar("T")
NodeT = TypeVar("NodeT", bound="UniNode")
EdgeT = TypeVar("EdgeT", bound="UniEdge")

# Valid index types
IndexType = Literal[
    "btree", "hash", "bitmap", "inverted", "fulltext", "vector", "sparse"
]

# Valid relationship directions
Direction = Literal["outgoing", "incoming", "both"]

# Valid vector metrics
VectorMetric = Literal["l2", "cosine", "dot"]

# Runtime sets behind the literals above: the type checker does not run at
# class definition, so a typo would otherwise reach schema sync unseen.
INDEX_TYPES: frozenset[str] = frozenset(get_args(IndexType))
DIRECTIONS: frozenset[str] = frozenset(get_args(Direction))
VECTOR_METRICS: frozenset[str] = frozenset(get_args(VectorMetric))

# Fulltext tokenizers a ``Field`` can name. ``custom`` is left out: it needs a
# registered tokenizer name, which ``Field`` has no argument for.
FULLTEXT_TOKENIZERS: frozenset[str] = frozenset({"standard", "whitespace", "ngram"})


def _schema_error(message: str) -> Exception:
    # Imported here: ``exceptions`` imports this module's types for typing.
    from .exceptions import SchemaError

    return SchemaError(message)


def _sorted(values: frozenset[str]) -> str:
    return ", ".join(sorted(values))


@dataclass
class FieldConfig:
    """Configuration for a uni-pydantic field."""

    # Index configuration
    index: IndexType | None = None
    unique: bool = False

    # Fulltext index options
    tokenizer: str | None = None

    # Vector index options
    metric: VectorMetric | None = None

    # Pydantic field options (passed through)
    default: Any = dataclass_field(default_factory=lambda: ...)
    default_factory: Callable[[], Any] | None = None
    alias: str | None = None
    title: str | None = None
    description: str | None = None
    examples: list[Any] | None = None
    exclude: bool = False
    json_schema_extra: dict[str, Any] | None = None


def Field(
    default: Any = ...,
    *,
    default_factory: Callable[[], Any] | None = None,
    alias: str | None = None,
    title: str | None = None,
    description: str | None = None,
    examples: list[Any] | None = None,
    exclude: bool = False,
    json_schema_extra: dict[str, Any] | None = None,
    # Uni-specific options
    index: IndexType | None = None,
    unique: bool = False,
    tokenizer: str | None = None,
    metric: VectorMetric | None = None,
    generated: str | None = None,
) -> Any:
    """
    Create a field with uni-pydantic configuration.

    This extends Pydantic's Field with graph database options.

    Args:
        default: Default value for the field.
        default_factory: Factory function for default value.
        alias: Field alias for serialization.
        title: Human-readable title.
        description: Field description.
        examples: Example values.
        exclude: Exclude from serialization.
        json_schema_extra: Extra JSON schema properties.
        index: Index type: "btree", "hash", "bitmap", "inverted", "fulltext",
            "vector" or "sparse". Not allowed on ``UniEdge`` fields.
        unique: Declare an enforced UNIQUE constraint (labels and edge
            types). ``sync_schema`` refuses it when existing rows already
            share a value.
        tokenizer: Tokenizer for a fulltext index: "standard" (default),
            "whitespace" or "ngram". Requires ``index="fulltext"``.
        metric: Distance metric for a vector index ("l2", "cosine", "dot").
            Requires ``index="vector"`` or a ``Vector[N]`` field.
        generated: Not supported; raises ``SchemaError``. Compute the value
            in a ``@before_create`` / ``@before_update`` hook instead.

    Returns:
        A Pydantic FieldInfo with uni-pydantic metadata attached.

    Raises:
        SchemaError: An option has a value the database cannot honour, or
            options that do not combine (see each argument).

    Examples:
        >>> class Person(UniNode):
        ...     name: str = Field(index="btree")
        ...     email: str = Field(unique=True)
        ...     bio: str = Field(index="fulltext", tokenizer="standard")
        ...     embedding: Vector[768] = Field(metric="cosine")
    """
    if generated is not None:
        raise _schema_error(
            f"Field(generated={generated!r}) is not supported: uni-db has no "
            "user-declared generated properties. Compute the value in a "
            "@before_create / @before_update hook instead."
        )
    if index is not None and index not in INDEX_TYPES:
        raise _schema_error(
            f"Field(index={index!r}) is not a known index type; "
            f"use one of: {_sorted(INDEX_TYPES)}."
        )
    if metric is not None:
        if metric not in VECTOR_METRICS:
            raise _schema_error(
                f"Field(metric={metric!r}) is not a known vector metric; "
                f"use one of: {_sorted(VECTOR_METRICS)}."
            )
        if index not in (None, "vector"):
            raise _schema_error(
                f"Field(metric={metric!r}) applies only to a vector index, "
                f"not index={index!r}. Remove metric= or use index='vector'."
            )
    if tokenizer is not None:
        if index != "fulltext":
            raise _schema_error(
                f"Field(tokenizer={tokenizer!r}) needs index='fulltext' "
                f"(got index={index!r}): only a fulltext index tokenizes."
            )
        if tokenizer not in FULLTEXT_TOKENIZERS:
            raise _schema_error(
                f"Field(tokenizer={tokenizer!r}) is not a supported fulltext "
                f"tokenizer; use one of: {_sorted(FULLTEXT_TOKENIZERS)}."
            )

    # Default tokenizer for fulltext indexes
    if index == "fulltext" and tokenizer is None:
        tokenizer = "standard"

    # Store uni config in json_schema_extra
    uni_config = FieldConfig(
        index=index,
        unique=unique,
        tokenizer=tokenizer,
        metric=metric,
        default=default,
        default_factory=default_factory,
        alias=alias,
        title=title,
        description=description,
        examples=examples,
        exclude=exclude,
        json_schema_extra=json_schema_extra,
    )

    # Merge uni config into a copy of json_schema_extra (never the caller's dict)
    extra = dict(json_schema_extra or {})
    extra["uni_config"] = uni_config

    # Build the FieldInfo through ``pydantic.Field``: constructing
    # ``FieldInfo(alias=...)`` directly records the alias without the
    # validation alias derived from it, so pydantic then rejected the aliased
    # name at construction and required the field name instead.
    from pydantic import Field as PydanticField

    common: dict[str, Any] = {
        "alias": alias,
        "title": title,
        "description": description,
        "examples": examples,
        "exclude": exclude,
        "json_schema_extra": extra,
    }
    if default_factory is not None:
        return PydanticField(default_factory=default_factory, **common)
    return PydanticField(default, **common)


def get_field_config(field_info: FieldInfo) -> FieldConfig | None:
    """Extract uni-pydantic config from a Pydantic FieldInfo."""
    extra = field_info.json_schema_extra
    if isinstance(extra, dict):
        config = extra.get("uni_config")
        if isinstance(config, FieldConfig):
            return config
    return None


@dataclass
class RelationshipConfig:
    """Configuration for a relationship field."""

    edge_type: str
    direction: Direction = "outgoing"
    edge_model: type[UniEdge] | None = None
    eager: bool = False
    # Deprecated: deleting a node always removes its relationships. Kept for
    # one release so code that builds a config directly keeps working.
    cascade_delete: bool = False


class RelationshipDescriptor(Generic[NodeT]):
    """
    Descriptor for relationship fields that enables lazy loading.

    When accessed on an instance, it returns the related nodes.
    When accessed on the class, it returns the descriptor for query building.
    """

    def __init__(
        self,
        config: RelationshipConfig,
        field_name: str,
        target_type: type[NodeT] | str | None = None,
        is_list: bool = True,
    ) -> None:
        self.config = config
        self.field_name = field_name
        self.target_type = target_type
        self.is_list = is_list
        self._cache_attr = f"_rel_cache_{field_name}"

    def __set_name__(self, owner: type, name: str) -> None:
        self.field_name = name
        self._cache_attr = f"_rel_cache_{name}"

    @overload
    def __get__(
        self, obj: None, objtype: type[NodeT]
    ) -> RelationshipDescriptor[NodeT]: ...

    @overload
    def __get__(
        self, obj: NodeT, objtype: type[NodeT] | None = None
    ) -> list[NodeT] | NodeT | None: ...

    def __get__(
        self, obj: NodeT | None, objtype: type[NodeT] | None = None
    ) -> RelationshipDescriptor[NodeT] | list[NodeT] | NodeT | None:
        if obj is None:
            # Class-level access returns the descriptor
            return self

        # Instance-level access - check cache first
        if hasattr(obj, self._cache_attr):
            cached = getattr(obj, self._cache_attr)
            return cast("list[NodeT] | NodeT | None", cached)

        # Check if we have a session for lazy loading
        session = getattr(obj, "_session", None)
        if session is None:
            from .exceptions import LazyLoadError

            raise LazyLoadError(
                self.field_name,
                "No session attached. Use session.get() or enable eager loading.",
            )

        # Lazy load the relationship
        result = session._load_relationship(obj, self)

        # Cache the result
        setattr(obj, self._cache_attr, result)
        return cast("list[NodeT] | NodeT | None", result)

    def __set__(self, obj: NodeT, value: list[NodeT] | NodeT | None) -> None:
        # Allow setting the cached value (e.g., during eager loading)
        setattr(obj, self._cache_attr, value)

    def __repr__(self) -> str:
        return f"Relationship({self.config.edge_type!r}, direction={self.config.direction!r})"


# Sentinel value to detect unset relationship defaults
_RELATIONSHIP_UNSET: Any = object()


def Relationship(
    edge_type: str,
    *,
    direction: Direction = "outgoing",
    edge_model: type[UniEdge] | None = None,
    eager: bool = False,
    cascade_delete: bool = _RELATIONSHIP_UNSET,
) -> Any:
    """
    Declare a relationship to another node type.

    Relationships are lazy-loaded by default. Use eager=True or
    query.eager_load() to load them with the parent query.

    Args:
        edge_type: The edge type name (e.g., "FRIEND_OF", "WORKS_AT").
        direction: Relationship direction:
            - "outgoing": Follow edges from this node (default)
            - "incoming": Follow edges to this node
            - "both": Follow edges in both directions
        edge_model: Optional UniEdge subclass for typed edge properties. An
            explicit ``__edge_type__`` on it must equal ``edge_type``, and the
            field must be
            annotated ``list[tuple[Target, EdgeModel]]`` (or
            ``tuple[Target, EdgeModel] | None``): loading returns
            ``(node, edge)`` pairs.
        eager: Load this relationship with every query/get that returns the
            owning model (one level: the loaded targets' own eager
            relationships are not followed).
        cascade_delete: Deprecated. Deleting a node always removes its
            relationships (``DETACH DELETE``), so ``True`` is redundant and
            warns, and ``False`` cannot be honoured and raises.

    Returns:
        A RelationshipDescriptor that will be processed during model creation.

    Raises:
        SchemaError: ``direction`` is not one of outgoing / incoming / both,
            ``edge_model`` is not a ``UniEdge`` subclass or names another
            edge type, or ``cascade_delete=False``.

    Examples:
        >>> class Person(UniNode):
        ...     # Outgoing relationship (default)
        ...     follows: list["Person"] = Relationship("FOLLOWS")
        ...
        ...     # Incoming relationship
        ...     followers: list["Person"] = Relationship("FOLLOWS", direction="incoming")
        ...
        ...     # Single optional relationship
        ...     manager: "Person | None" = Relationship("REPORTS_TO")
        ...
        ...     # Relationship with edge properties
        ...     friendships: list[tuple["Person", FriendshipEdge]] = Relationship(
        ...         "FRIEND_OF",
        ...         edge_model=FriendshipEdge
        ...     )
    """
    validate_identifier(edge_type, "edge type")
    if direction not in DIRECTIONS:
        raise _schema_error(
            f"Relationship({edge_type!r}, direction={direction!r}): direction "
            f"must be one of: {_sorted(DIRECTIONS)}."
        )
    if edge_model is not None:
        from .base import UniEdge

        if not (isinstance(edge_model, type) and issubclass(edge_model, UniEdge)):
            raise _schema_error(
                f"Relationship({edge_type!r}, edge_model={edge_model!r}): "
                "edge_model must be a UniEdge subclass."
            )
        # A model that names no edge type defaults to its class name; only an
        # explicit, different ``__edge_type__`` contradicts the relationship.
        if edge_model.__edge_type__ not in (edge_type, edge_model.__name__):
            raise _schema_error(
                f"Relationship({edge_type!r}, edge_model={edge_model.__name__}): "
                f"the edge model's __edge_type__ is "
                f"{edge_model.__edge_type__!r}; the two must name the same "
                "edge type."
            )
    if cascade_delete is _RELATIONSHIP_UNSET:
        cascade_delete = False
    elif cascade_delete:
        import warnings

        warnings.warn(
            "Relationship(cascade_delete=True) is redundant: deleting a node "
            "always removes its relationships. The argument is deprecated and "
            "will be removed in the next release; remove it.",
            DeprecationWarning,
            stacklevel=2,
        )
    else:
        raise _schema_error(
            f"Relationship({edge_type!r}, cascade_delete=False) cannot be "
            "honoured: deleting a node always removes its relationships "
            "(DETACH DELETE). Remove the argument."
        )
    config = RelationshipConfig(
        edge_type=edge_type,
        direction=direction,
        edge_model=edge_model,
        eager=eager,
        cascade_delete=cascade_delete,
    )
    # Return a marker that will be processed by the metaclass
    return _RelationshipMarker(config)


@dataclass
class _RelationshipMarker:
    """Marker class to identify relationship fields before model creation."""

    config: RelationshipConfig

    def __repr__(self) -> str:
        return f"Relationship({self.config.edge_type!r})"
