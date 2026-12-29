# SPDX-License-Identifier: Apache-2.0
# Copyright 2024-2026 Dragonscale Team

"""What a session knows about its entities, shared by the sync and async session.

An entity is in one state: unsaved, pending (it waits in one session or
transaction), clean, changed, or to be deleted. Only this module moves it from
one to another; the sessions do the I/O. A commit has three steps, and no user
code runs in the second:

1. ``_take_work`` runs the ``before_*`` hooks and takes the pending changes out;
2. the session writes them; ``_settle`` records that they are stored, or
   ``_undo`` puts them back;
3. ``run_after`` runs the ``after_*`` hooks.
"""

from __future__ import annotations

import asyncio
import weakref
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, TypeVar, cast
from weakref import WeakValueDictionary

from pydantic import ValidationError as PydanticValidationError

from ._identifiers import validate_identifier
from .base import UniEdge, UniNode, _by_alias, _resolve_type_hints
from .exceptions import (
    BulkLoadError,
    NotPersisted,
    QueryError,
    SessionError,
    TransactionError,
)
from .hooks import (
    _AFTER_CREATE,
    _AFTER_DELETE,
    _AFTER_LOAD,
    _AFTER_UPDATE,
    _BEFORE_CREATE,
    _BEFORE_DELETE,
    _BEFORE_LOAD,
    _BEFORE_UPDATE,
    run_class_hooks,
    run_hooks,
)
from .query import _unhydratable, _validate_property
from .types import python_to_db_value

NodeT = TypeVar("NodeT", bound=UniNode)


class _Gone(SessionError):
    """The entity's node is no longer stored."""

    def __init__(self, entity: UniNode) -> None:
        super().__init__(f"Entity with vid={entity._vid} no longer exists")


@dataclass
class _Work:
    """The changes one commit writes."""

    new: list[UniNode] = field(default_factory=list)
    changed: list[UniNode] = field(default_factory=list)
    deleted: list[UniNode] = field(default_factory=list)

    def __bool__(self) -> bool:
        return bool(self.new or self.changed or self.deleted)

    def all(self) -> list[UniNode]:
        return [*self.new, *self.changed, *self.deleted]


def claim(entity: UniNode, owner: Any) -> bool:
    """Make ``entity`` wait in ``owner``; ``False`` when it already does.

    The one question before an insert. The owner is held weakly, so a
    transaction that was dropped without an end holds no entity.

    Raises:
        SessionError: it is stored, or waits in another session or transaction.
    """
    if entity.is_persisted:
        raise SessionError(f"Entity {entity!r} is already persisted")
    waits_in = entity._waits_in() if entity._waits_in is not None else None
    if waits_in is owner:
        return False
    if waits_in is not None:
        raise SessionError(
            f"Entity {entity!r} already waits for the commit of another session "
            "or transaction"
        )
    entity._waits_in = weakref.ref(owner)
    return True


def release(entities: Iterable[UniNode]) -> None:
    """The entities wait nowhere any more."""
    for entity in entities:
        entity._waits_in = None


def run_after(entities: Sequence[UniNode], hook: str) -> list[Exception]:
    """Run an ``after_*`` hook of every entity; the errors they raised.

    The commit has happened, so one failing hook stops none of the others.
    """
    errors: list[Exception] = []
    for entity in entities:
        try:
            run_hooks(entity, hook)
        except Exception as error:
            errors.append(error)
    return errors


def raise_first(
    errors: Sequence[Exception], cancelled: asyncio.CancelledError | None = None
) -> None:
    """Raise the first of ``errors``, if any, with the others as its notes.

    A cancellation is raised before them, since the task has to end; its
    ``__cause__`` is then the first error.
    """
    first = errors[0] if errors else None
    if first is not None:
        for error in errors[1:]:
            first.add_note(f"After that: {type(error).__name__}: {error}")
    if cancelled is not None:
        raise cancelled from first
    if first is not None:
        raise first


def new_edge(
    edge_type: str,
    properties: Mapping[str, Any] | UniEdge | None,
    edge_models: Mapping[str, type[UniEdge]],
) -> dict[str, Any] | UniEdge:
    """The properties of an edge to create, as its model has them.

    A dict becomes an instance of the model registered for ``edge_type``, so
    its values are checked and converted and its defaults filled in, as if the
    caller had made the instance. Without a model it stays as it is.

    Raises:
        CypherInjectionError: a key is no plain identifier, or no field of the
            model.
        pydantic.ValidationError: the model refuses the values.
    """
    if isinstance(properties, UniEdge):
        return properties
    props = dict(properties or {})
    model = edge_models.get(edge_type)
    for key in props:
        _validate_property(key, model)
    return props if model is None else model.model_validate(_by_alias(props, model))


def edge_changes(
    edge_type: str,
    properties: Mapping[str, Any] | UniEdge,
    edge_models: Mapping[str, type[UniEdge]],
) -> dict[str, Any]:
    """The given properties of stored edges, checked and converted.

    Each value is what assigning it to the field of an instance makes of it.
    Nothing is added: a default would overwrite what is stored. The other
    fields of the edge are not known here, so a validator of the whole model
    has no say.

    Raises:
        CypherInjectionError: a key is no plain identifier, or no field of the
            model.
        pydantic.ValidationError: a field refuses its value.
    """
    if isinstance(properties, UniEdge):
        return properties.to_properties()
    props = dict(properties or {})
    model = edge_models.get(edge_type)
    for key in props:
        _validate_property(key, model)
    if model is None:
        return props
    hints = _resolve_type_hints(model)
    edge = model.model_construct(**_by_alias(props, model))
    for name in props.keys() & model.model_fields.keys():
        try:
            setattr(edge, name, props[name])
        except PydanticValidationError as error:
            if any(part["loc"][:1] == (name,) for part in error.errors()):
                raise
        except Exception:  # noqa: BLE001 - raised by a validator of the whole model
            pass
        value = getattr(edge, name)
        props[name] = python_to_db_value(value, hints[name]) if name in hints else value
    return props


def refuse_uid_lookup(model: type[UniNode]) -> None:
    """Refuse ``get(..., uid=...)``: nothing finds a node by its content id.

    Raises:
        QueryError: always.
    """
    raise QueryError(
        f"{model.__name__} cannot be looked up by uid: the content id of a node "
        "cannot be queried. Use vid=, or the value of a property that names the "
        "node (its ext_id, or a unique property)."
    )


class _TransactionCore:
    """What a transaction of the OGM collects. Does no I/O.

    It takes work until the database transaction commits, so a
    ``before_create`` hook may still add to it.
    """

    def __init__(self, session: Any) -> None:
        self._session = session
        self._tx: Any = None
        self._pending_nodes: list[UniNode] = []
        self._pending_edges: list[
            tuple[UniNode, str, UniNode, dict[str, Any] | UniEdge]
        ] = []
        # Nodes this transaction's commit created, detached again on rollback.
        self._created_nodes: list[UniNode] = []
        self._committing = False
        # The database transaction is being committed: nothing can join it.
        self._sealed = False
        self._committed = False
        self._rolled_back = False

    def add(self, entity: UniNode) -> None:
        """Add a node to be created in this transaction.

        Adding a node that already waits in this transaction changes nothing.

        Raises:
            SessionError: The node is stored, or waits in a session or in
                another transaction.
            TransactionError: The transaction has ended.
        """
        self._check_open()
        if claim(entity, self):
            self._pending_nodes.append(entity)

    def create_edge(
        self,
        source: UniNode,
        edge_type: str,
        target: UniNode,
        properties: dict[str, Any] | UniEdge | None = None,
    ) -> None:
        """Create an edge between two nodes in this transaction.

        Edge properties go in ``properties``, a ``UniEdge`` instance or a dict;
        there are no keyword properties. A dict is checked against the edge
        model registered for ``edge_type`` at once, and gets its defaults.
        """
        self._check_open()
        validate_identifier(edge_type, "edge type")
        for node in (source, target):
            if not node.is_persisted and not self._is_pending(node):
                raise NotPersisted(node)
        edge = new_edge(edge_type, properties, self._session._schema_gen._edge_models)
        self._pending_edges.append((source, edge_type, target, edge))

    def _is_pending(self, node: UniNode) -> bool:
        """Whether ``node`` was ``add``-ed to this transaction.

        Commit creates pending nodes before edges, so an edge may name one.
        """
        return node._waits_in is not None and node._waits_in() is self

    def _check_open(self) -> None:
        if self._committed:
            raise TransactionError("Transaction already committed")
        if self._rolled_back:
            raise TransactionError("Transaction already rolled back")
        if self._sealed:
            raise TransactionError("Transaction is being committed")

    def _start_commit(self) -> None:
        self._check_open()
        if self._committing:
            raise TransactionError("Transaction is being committed")
        if self._tx is None:
            raise TransactionError("Transaction not started")
        self._committing = True

    def _starts_rollback(self) -> bool:
        """Whether there is something to roll back."""
        if self._committed or self._rolled_back:
            return False
        if self._committing:
            raise TransactionError("Transaction is being committed")
        return True

    def _created(self, node: UniNode) -> None:
        """``node`` is written, so a rollback has to detach it."""
        self._created_nodes.append(node)

    def _settle(self) -> list[UniNode]:
        """The database transaction has committed; the created nodes."""
        self._committed = True
        created, self._created_nodes = self._created_nodes, []
        for node in created:
            node._end_write(stored=True)
        return created

    def _undo(self) -> None:
        """Nothing was stored: the nodes are unsaved again."""
        self._rolled_back = True
        release(self._pending_nodes)
        for node in self._pending_nodes:
            node._end_write(stored=False)
        for node in self._created_nodes:
            self._session._forget(node)
        self._created_nodes.clear()
        self._pending_nodes.clear()
        self._pending_edges.clear()


class _SessionCore:
    """Entity states of a session. Does no I/O."""

    def _init_core(self) -> None:
        self._identity_map: WeakValueDictionary[tuple[str, int], UniNode] = (
            WeakValueDictionary()
        )
        # Keyed by `id()`: an entity is compared by identity, never by value.
        self._pending_new: dict[int, UniNode] = {}
        self._pending_delete: dict[int, UniNode] = {}
        # Strong, so that a change is saved whether or not the caller keeps
        # the entity.
        self._changed: dict[int, UniNode] = {}

    def add(self, entity: UniNode) -> None:
        """Add a new entity; the next ``commit()`` inserts it.

        Adding an entity that already waits in this session changes nothing.

        Raises:
            SessionError: The entity is stored, or waits in another session or
                transaction.
        """
        if claim(entity, self):
            entity._session = self  # type: ignore[assignment]
            self._pending_new[id(entity)] = entity

    def add_all(self, entities: Sequence[UniNode]) -> None:
        """Add multiple entities to be persisted."""
        for entity in entities:
            self.add(entity)

    def delete(self, entity: UniNode) -> None:
        """Mark an entity for deletion."""
        if not entity.is_persisted:
            raise NotPersisted(entity)
        self._pending_delete[id(entity)] = entity

    def close(self) -> None:
        """Close the session and clear all pending state."""
        self._drop_pending()
        self._changed.clear()

    def _drop_pending(self) -> None:
        """Forget the pending inserts and deletions."""
        for entity in self._pending_new.values():
            entity._session = None
        release(self._pending_new.values())
        self._pending_new.clear()
        self._pending_delete.clear()

    def _note_change(self, entity: UniNode) -> None:
        """A field of ``entity`` was assigned (called by the entity)."""
        if self._tracks(entity):
            self._changed[id(entity)] = entity

    def _tracks(self, entity: UniNode) -> bool:
        key = (type(entity).__label__, cast(int, entity._vid))
        return self._identity_map.get(key) is entity

    def _track(self, entity: UniNode, vid: int) -> None:
        """``entity`` is the stored node ``vid``."""
        entity._waits_in = None
        entity._attach_session(self, vid)  # type: ignore[arg-type]
        self._identity_map[(type(entity).__label__, vid)] = entity
        if entity._dirty:
            self._changed[id(entity)] = entity

    def _forget(self, entity: UniNode) -> None:
        """``entity`` is no stored node any more, for its own session either."""
        for session in (self, entity._session):
            if isinstance(session, _SessionCore):
                session._drop(entity)
        entity._detach_session()

    def _drop(self, entity: UniNode) -> None:
        if self._tracks(entity):
            del self._identity_map[(type(entity).__label__, cast(int, entity._vid))]
        self._changed.pop(id(entity), None)
        self._pending_delete.pop(id(entity), None)

    def _take_work(self) -> _Work:
        """Run the ``before_*`` hooks and take the pending changes out.

        A hook may add, change or delete further entities: they are part of
        the same commit, their own hooks included. A hook that raises leaves
        everything pending.
        """
        done: set[tuple[int, str]] = set()

        def waiting() -> list[tuple[UniNode, str]]:
            groups = (
                (self._pending_new, _BEFORE_CREATE),
                (self._changed, _BEFORE_UPDATE),
                (self._pending_delete, _BEFORE_DELETE),
            )
            return [
                (entity, hook)
                for group, hook in groups
                for entity in group.values()
                if (id(entity), hook) not in done
                and not (hook == _BEFORE_UPDATE and id(entity) in self._pending_delete)
            ]

        while todo := waiting():
            for entity, hook in todo:
                done.add((id(entity), hook))
                run_hooks(entity, hook)
        work = _Work(
            list(self._pending_new.values()),
            [e for k, e in self._changed.items() if k not in self._pending_delete],
            list(self._pending_delete.values()),
        )
        for group in (self._pending_new, self._changed, self._pending_delete):
            group.clear()
        for entity in work.all():
            entity._begin_write()
        return work

    def _undo(self, work: _Work) -> None:
        """Nothing of ``work`` was stored: all of it is pending again."""
        for entity in work.all():
            entity._end_write(stored=False)
        self._pending_new = {id(e): e for e in work.new} | self._pending_new
        self._pending_delete = {id(e): e for e in work.deleted} | self._pending_delete
        self._changed = {id(e): e for e in work.changed} | self._changed

    def _settle(self, work: _Work, vids: Sequence[int]) -> None:
        """All of ``work`` is stored. Runs no user code."""
        for entity in work.all():
            entity._end_write(stored=True)
        for entity, vid in zip(work.new, vids, strict=True):
            self._track(entity, vid)
        for entity in work.deleted:
            self._forget(entity)

    @staticmethod
    def _run_after(work: _Work) -> list[Exception]:
        return [
            *run_after(work.new, _AFTER_CREATE),
            *run_after(work.changed, _AFTER_UPDATE),
            *run_after(work.deleted, _AFTER_DELETE),
        ]

    @staticmethod
    def _start_create(entity: UniNode) -> None:
        """Run ``before_create``; the write of ``entity`` follows."""
        run_hooks(entity, _BEFORE_CREATE)
        entity._begin_write()

    def _start_load(self, entities: Sequence[UniNode]) -> dict[str, list[UniNode]]:
        """Claim the entities of a ``bulk_add``, by label.

        Raises:
            SessionError: One is stored, waits for a commit, or is given twice.
        """
        claimed: list[UniNode] = []
        by_label: dict[str, list[UniNode]] = {}
        try:
            for entity in entities:
                if not claim(entity, self):
                    raise SessionError(
                        f"Entity {entity!r} is given twice, or already waits for "
                        "commit()"
                    )
                claimed.append(entity)
                by_label.setdefault(type(entity).__label__, []).append(entity)
        except BaseException:
            release(claimed)
            raise
        return by_label

    @staticmethod
    def _load_rows(group: Sequence[UniNode]) -> list[dict[str, Any]]:
        """Run ``before_create`` of a ``bulk_add`` group; the rows to insert."""
        for entity in group:
            run_hooks(entity, _BEFORE_CREATE)
        for entity in group:
            entity._begin_write()
        return [entity.to_properties() for entity in group]

    @staticmethod
    def _undo_load(entities: Sequence[UniNode], error: BaseException) -> BaseException:
        """A ``bulk_add`` failed before its commit ended; the error to raise.

        The entities are unsaved, and wait nowhere.
        """
        import uni_db

        for entity in entities:
            entity._end_write(stored=False)
        release(entities)
        maybe_stored = (
            uni_db.UniBulkCommitIncompleteError,
            uni_db.UniBulkCommitOutcomeUnknownError,
        )
        if isinstance(error, maybe_stored) or not isinstance(error, Exception):
            # Committed, or possibly committed: a BulkLoadError would invite a
            # retry that loads the entities twice.
            return error
        return BulkLoadError(f"Bulk insert failed: {error}")

    def _hydrate(self, data: dict[str, Any], model: type[NodeT]) -> NodeT:
        """An instance of a stored row, not tracked, without ``after_load`` run.

        Does not mutate the input dict.
        """
        data = dict(data)
        data = run_class_hooks(model, _BEFORE_LOAD, data) or data

        # uni-db returns `_id` as string or int.
        vid = data.pop("_id", None)
        if vid is None:
            vid = data.pop("_vid", None)
        if vid is None:
            vid = data.pop("vid", None)
        if vid is not None and not isinstance(vid, int):
            vid = int(vid)
        data.pop("_label", None)

        try:
            return model.from_properties(data, vid=vid, session=self)  # type: ignore[arg-type]
        except PydanticValidationError as exc:
            raise _unhydratable(model, vid, exc) from exc

    def _loaded(self, entity: UniNode) -> None:
        """``entity`` holds what is stored: run ``after_load``.

        What the hook computes is no change of the caller's. If it were, a loop
        that only reads would write every node back.
        """
        try:
            run_hooks(entity, _AFTER_LOAD)
        finally:
            entity._mark_clean()
            self._changed.pop(id(entity), None)

    def _result_to_model(
        self, data: dict[str, Any], model: type[NodeT]
    ) -> NodeT | None:
        """Convert a query result row to a model instance.

        A node the session already tracks keeps its instance. Does not mutate
        the input dict.
        """
        if not data:
            return None
        instance = self._hydrate(data, model)
        if instance._vid is not None:
            key = (model.__label__, instance._vid)
            existing = self._identity_map.get(key)
            if existing is not None:
                return cast(NodeT, existing)
            self._identity_map[key] = instance
        self._loaded(instance)
        return instance

    def _reload(self, entity: UniNode, row: dict[str, Any] | None) -> None:
        """Give ``entity`` the stored values of ``row``.

        Raises:
            _Gone: There is no row.
        """
        if row is None:
            raise _Gone(entity)
        fresh = self._hydrate(row, type(entity))
        for name in entity.get_property_fields():
            entity.__dict__[name] = fresh.__dict__[name]
        self._loaded(entity)
