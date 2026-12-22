# SPDX-License-Identifier: Apache-2.0
# Copyright 2024-2026 Dragonscale Team

"""Custom exceptions for uni-pydantic."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from .base import UniEdge, UniNode


class UniPydanticError(Exception):
    """Base exception for all uni-pydantic errors."""


class SchemaError(UniPydanticError):
    """Error related to schema definition or generation."""

    def __init__(self, message: str, model: type | None = None) -> None:
        self.model = model
        super().__init__(message)


class TypeMappingError(SchemaError):
    """Error mapping Python type to Uni DataType."""

    def __init__(self, python_type: Any, message: str | None = None) -> None:
        self.python_type = python_type
        msg = message or f"Cannot map Python type {python_type!r} to Uni DataType"
        super().__init__(msg)


class ValidationError(UniPydanticError):
    """A stored row does not satisfy the model it is loaded as.

    Raised while hydrating query, ``get`` and relationship results. The
    pydantic error is chained as ``__cause__``; ``label`` and ``vid`` name the
    offending row so it can be found and fixed.
    """

    def __init__(
        self,
        message: str,
        *,
        model: type | None = None,
        vid: int | None = None,
    ) -> None:
        self.model = model
        self.vid = vid
        super().__init__(message)


class SessionError(UniPydanticError):
    """Error related to session operations."""


class NotRegisteredError(SessionError):
    """Model type not registered with session.

    Raised when a relationship is loaded whose target model was never passed
    to ``session.register(...)`` (or whose annotation names no registered
    model). ``model`` is the class, or the target's name when only a name is
    known.
    """

    def __init__(
        self, model: type[UniNode] | type[UniEdge] | str, detail: str = ""
    ) -> None:
        self.model = model
        name = model if isinstance(model, str) else model.__name__
        suffix = f" ({detail})" if detail else ""
        super().__init__(
            f"Model {name!r} is not registered with this session{suffix}. "
            f"Call session.register({name}) first."
        )


class NotPersisted(SessionError):
    """Operation requires a persisted entity."""

    def __init__(self, entity: UniNode | UniEdge) -> None:
        self.entity = entity
        super().__init__(
            f"Entity {entity!r} is not persisted. Call session.add() and commit() first."
        )


class _NotTrackedError(SessionError):
    """Deprecated: never raised. Accessing the name warns; removed next release."""


class TransactionError(SessionError):
    """Error related to transaction operations."""


class QueryError(UniPydanticError):
    """Error executing a query."""


class RelationshipError(UniPydanticError):
    """Error related to relationship operations."""


class LazyLoadError(RelationshipError):
    """Error lazy-loading a relationship."""

    def __init__(self, field_name: str, reason: str) -> None:
        self.field_name = field_name
        super().__init__(f"Cannot lazy-load relationship '{field_name}': {reason}")


class BulkLoadError(UniPydanticError):
    """A bulk load failed before its commit point: nothing of it was applied.

    Retrying the load is safe. A load that *did* reach its commit point is never
    reported as this error: ``uni_db.UniBulkCommitIncompleteError`` (committed,
    completed on the next open -- do not retry) and
    ``uni_db.UniBulkCommitOutcomeUnknownError`` (check
    ``bulk_load_applied(load_id)`` before retrying) propagate unchanged.
    """


class CypherInjectionError(QueryError):
    """Property name validation failure — potential Cypher injection."""

    def __init__(self, name: str, reason: str | None = None) -> None:
        self.name = name
        msg = reason or f"Invalid property name {name!r}: possible Cypher injection"
        super().__init__(msg)


def _deprecated_not_tracked(stacklevel: int) -> type[SessionError]:
    import warnings

    warnings.warn(
        "uni_pydantic.NotTrackedError is deprecated: no operation raises it. "
        "Remove references to it; it will be removed in the next release.",
        DeprecationWarning,
        stacklevel=stacklevel + 1,
    )
    return _NotTrackedError


def __getattr__(name: str) -> Any:
    if name == "NotTrackedError":
        return _deprecated_not_tracked(2)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
