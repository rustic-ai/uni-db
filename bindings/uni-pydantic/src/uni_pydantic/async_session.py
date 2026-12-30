# SPDX-License-Identifier: Apache-2.0
# Copyright 2024-2026 Dragonscale Team

"""Async session management for uni-pydantic OGM."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Sequence
from typing import (
    TYPE_CHECKING,
    Any,
    TypeVar,
    cast,
)

from ._core import (
    _Gone,
    _SessionCore,
    _TransactionCore,
    _Work,
    raise_first,
    refuse_uid_lookup,
    run_after,
)
from .async_query import AsyncQueryBuilder
from .base import UniEdge, UniNode, _resolve_type_hints
from .exceptions import (
    NotPersisted,
    SessionError,
    TransactionError,
)
from .fields import RelationshipDescriptor
from .hooks import _AFTER_CREATE
from .query import (
    _row_to_node_dict,
    _validate_property,
    check_relationship_names,
    eager_relationship_names,
    hydrate_relationship_rows,
    relationship_query,
)
from .schema import SchemaGenerator
from .session import _NODE_RETURN, UniSession, _cache_related, _cypher_node_target
from .types import python_to_db_value

if TYPE_CHECKING:
    from types import TracebackType

    import uni_db

NodeT = TypeVar("NodeT", bound=UniNode)
EdgeT = TypeVar("EdgeT", bound=UniEdge)


class _Uninterrupted:
    """Awaits operations to their end though the task is cancelled meanwhile.

    A cancelled commit may be stored or not, and nobody could tell. So the
    cancellation is kept in ``cancelled``, for the caller to raise once it has
    recorded the outcome.
    """

    def __init__(self) -> None:
        self.cancelled: asyncio.CancelledError | None = None

    async def run(self, operation: Awaitable[Any]) -> None:
        """Await ``operation``; raises what it raises."""
        running = asyncio.ensure_future(operation)
        while not running.done():
            try:
                await asyncio.wait({running})
            except asyncio.CancelledError as error:
                self.cancelled = error
        running.result()

    def raise_cancelled(self, cause: BaseException | None = None) -> None:
        """Raise the cancellation, if there was one, from what else went wrong."""
        if self.cancelled is not None:
            raise self.cancelled from cause


class AsyncUniTransaction(_TransactionCore):
    """Async transaction context for atomic operations."""

    _session: AsyncUniSession
    _tx: uni_db.AsyncTransaction | None

    def __init__(self, session: AsyncUniSession) -> None:
        super().__init__(session)

    async def __aenter__(self) -> AsyncUniTransaction:
        self._tx = await self._session._db_session.tx()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        if exc_type is not None:
            await self.rollback()
            return
        if not self._committed and not self._rolled_back:
            await self.commit()

    async def commit(self) -> None:
        """Commit the transaction.

        As ``UniTransaction.commit``. If the task is cancelled while the
        database commits, the outcome is awaited and recorded before
        ``CancelledError`` is raised.
        """
        self._start_commit()
        tx = cast("uni_db.AsyncTransaction", self._tx)
        landing = _Uninterrupted()
        nodes, edges = 0, 0
        try:
            while nodes < len(self._pending_nodes) or edges < len(self._pending_edges):
                if nodes < len(self._pending_nodes):
                    node = self._pending_nodes[nodes]
                    await self._session._create_node_in_tx(node, tx)
                    self._created(node)
                    nodes += 1
                else:
                    edge = self._pending_edges[edges]
                    await self._session._create_edge_in_tx(*edge, tx)
                    edges += 1
            self._sealed = True
            await landing.run(tx.commit())
        except BaseException as e:
            await landing.run(self._abandon())
            landing.raise_cancelled(e)
            if not isinstance(e, Exception):
                raise
            raise TransactionError(f"Commit failed: {e}") from e

        # As `UniTransaction.commit`: `after_create` hooks run once committed.
        raise_first(run_after(self._settle(), _AFTER_CREATE), landing.cancelled)

    async def rollback(self) -> None:
        """Rollback the transaction.

        A no-op once the transaction has committed: an error raised after an
        explicit ``commit()`` inside the ``with`` block leaves the committed
        nodes as they are.
        """
        if self._starts_rollback():
            ending = _Uninterrupted()
            await ending.run(self._abandon())
            ending.raise_cancelled()

    async def _abandon(self) -> None:
        """As ``UniTransaction._abandon``."""
        try:
            if self._tx is not None and not await self._tx.is_completed():
                await self._tx.rollback()
        finally:
            self._undo()


class AsyncUniSession(_SessionCore):
    """
    Async session for interacting with the graph database.

    Mirrors UniSession with async methods. Uses AsyncUni.

    Example:
        >>> from uni_db import AsyncUni
        >>> from uni_pydantic import AsyncUniSession
        >>>
        >>> db = await AsyncUni.open("./my_graph")
        >>> async with AsyncUniSession(db) as session:
        ...     session.register(Person)
        ...     await session.sync_schema()
        ...     alice = Person(name="Alice", age=30)
        ...     session.add(alice)
        ...     await session.commit()
    """

    def __init__(self, db: uni_db.AsyncUni) -> None:
        self._db = db
        self._db_session = db.session()
        self._schema_gen = SchemaGenerator()
        self._init_core()

    async def __aenter__(self) -> AsyncUniSession:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        self.close()

    @property
    def db(self) -> uni_db.AsyncUni:
        """Access the underlying uni_db.AsyncUni for low-level operations."""
        return self._db

    async def locy(self, program: str, params: dict[str, Any] | None = None) -> Any:
        """
        Evaluate a Locy program and return derived facts, stats, and warnings.

        Delegates to the underlying ``uni_db.AsyncSession.locy()``.
        """
        return await self._db_session.locy(program, params)

    def register(self, *models: type[UniNode] | type[UniEdge]) -> None:
        """Register model classes with the session (sync)."""
        self._schema_gen.register(*models)

    async def sync_schema(self) -> None:
        """Synchronize database schema with registered models."""
        await self._schema_gen.async_apply_to_database(self._db)

    def query(self, model: type[NodeT]) -> AsyncQueryBuilder[NodeT]:
        """Create an async query builder for the given model."""
        return AsyncQueryBuilder(self, model)

    async def get(
        self,
        model: type[NodeT],
        vid: int | None = None,
        uid: str | None = None,
        **kwargs: Any,
    ) -> NodeT | None:
        """Get an entity by ID or unique properties.

        Relationships declared ``eager=True`` are loaded on the result (one
        level). A node cannot be looked up by its content id, so ``uid`` raises
        ``QueryError``.
        """
        if uid is not None:
            refuse_uid_lookup(model)

        if vid is not None:
            cached = self._identity_map.get((model.__label__, vid))
            if cached is not None:
                return cached  # type: ignore[return-value]

        label = model.__label__
        params: dict[str, Any] = {}

        if vid is not None:
            cypher = f"MATCH (n:{label}) WHERE id(n) = $vid RETURN {_NODE_RETURN}"
            params["vid"] = vid
        elif kwargs:
            for k in kwargs:
                _validate_property(k, model)
            conditions = [f"n.{k} = ${k}" for k in kwargs]
            cypher = f"MATCH (n:{label}) WHERE {' AND '.join(conditions)} RETURN {_NODE_RETURN} LIMIT 1"
            params.update(kwargs)
        else:
            raise ValueError("Must provide vid or property filters")

        results = await self._db_session.query(cypher, params)
        if not results:
            return None

        node_data = _row_to_node_dict(results[0].to_dict())
        if node_data is None:
            return None
        instance = self._result_to_model(node_data, model)
        if instance is not None:
            eager = eager_relationship_names(model, [])
            if eager:
                await self._async_eager_load_relationships([instance], eager)
        return instance

    async def refresh(self, entity: UniNode) -> None:
        """As ``UniSession.refresh``."""
        if not entity.is_persisted:
            raise NotPersisted(entity)

        label = entity.__class__.__label__
        cypher = f"MATCH (n:{label}) WHERE id(n) = $vid RETURN {_NODE_RETURN}"
        results = await self._db_session.query(cypher, {"vid": entity._vid})

        row = _row_to_node_dict(results[0].to_dict()) if results else None
        self._reload(entity, row)

    async def commit(self) -> None:
        """Commit all pending changes as one database transaction.

        As ``UniSession.commit``: every change is applied or none is,
        ``before_*`` hooks run before anything is written, ``after_*`` hooks
        once the transaction has committed, and on failure the transaction is
        rolled back, the error propagates unchanged and the pending changes are
        kept for another ``commit()``.

        If the task is cancelled while the database commits, the outcome is
        awaited and recorded, and the ``after_*`` hooks run, before
        ``CancelledError`` is raised; an error a hook raised is its
        ``__cause__``. Cancelled earlier, the commit is rolled back.
        """
        work = self._take_work()
        if not work:
            await self._db.flush()
            return
        try:
            tx = await self._db_session.tx()
        except BaseException:
            self._undo(work)
            raise
        landing = _Uninterrupted()
        try:
            vids = [await self._insert_node(entity, tx) for entity in work.new]
            for entity in work.changed:
                await self._write_update(entity, tx)
            for entity in work.deleted:
                await self._write_delete(entity, tx)
            await landing.run(tx.commit())
        except BaseException as e:
            self._undo(work)
            await landing.run(self._roll_back(tx))
            landing.raise_cancelled(e)
            raise
        self._settle(work, vids)
        errors = self._run_after(work)
        try:
            await landing.run(self._db.flush())
        except Exception as error:
            errors.append(error)
        raise_first(errors, landing.cancelled)

    @staticmethod
    async def _roll_back(tx: uni_db.AsyncTransaction) -> None:
        """Roll ``tx`` back, unless a failed commit has ended it."""
        if not await tx.is_completed():
            await tx.rollback()

    async def rollback(self) -> None:
        """Discard all pending changes; as ``UniSession.rollback``."""
        self._drop_pending()
        for entity in list(self._changed.values()):
            try:
                await self.refresh(entity)
            except _Gone:
                self._forget(entity)

    async def transaction(self) -> AsyncUniTransaction:
        """Create an async transaction.

        Use as ``async with await session.transaction() as tx:``; the database
        transaction starts on entry.
        """
        return AsyncUniTransaction(self)

    async def begin(self) -> AsyncUniTransaction:
        """Begin a new transaction, already started; finish it with ``commit()``
        or ``rollback()``."""
        tx = AsyncUniTransaction(self)
        tx._tx = await self._db_session.tx()
        return tx

    async def cypher(
        self,
        query: str,
        params: dict[str, Any] | None = None,
        result_type: type[NodeT] | None = None,
    ) -> list[NodeT] | list[dict[str, Any]]:
        """Execute a raw Cypher query."""
        results = await self._db_session.query(query, params)

        if result_type is None:
            return [r.to_dict() for r in results]

        mapped: list[NodeT] = []
        node_models = self._schema_gen._node_models
        for raw_row in results:
            row = raw_row.to_dict()
            # Same column selection as `UniSession.cypher`.
            for value in row.values():
                target = _cypher_node_target(value, result_type, node_models)
                if target is None:
                    continue
                instance = self._result_to_model(*target)
                if instance is not None:
                    mapped.append(instance)
                    break
            else:
                first_value = next(iter(row.values()), None)
                if isinstance(first_value, dict) and "_label" not in first_value:
                    instance = self._result_to_model(first_value, result_type)
                    if instance is not None:
                        mapped.append(instance)

        return mapped

    async def create_edge(
        self,
        source: UniNode,
        edge_type: str,
        target: UniNode,
        properties: dict[str, Any] | UniEdge | None = None,
    ) -> None:
        """Create an edge between two nodes; as ``UniSession.create_edge``."""
        src_vid, dst_vid, src_label, dst_label = UniSession._validate_edge_endpoints(
            source, target, edge_type
        )
        pairs, prop_params = UniSession._edge_property_params(
            edge_type, properties, self._schema_gen._edge_models
        )
        cypher = UniSession._create_edge_cypher(src_label, edge_type, dst_label, pairs)
        async with await self._db_session.tx() as tx:
            await tx.execute(cypher, {"src": src_vid, "dst": dst_vid, **prop_params})
            await tx.commit()

    async def delete_edge(
        self, source: UniNode, edge_type: str, target: UniNode
    ) -> int:
        """Delete edges between two nodes. Returns the number of deleted edges."""
        src_vid, dst_vid, src_label, dst_label = UniSession._validate_edge_endpoints(
            source, target, edge_type
        )
        cypher = (
            f"MATCH (a:{src_label})-[r:{edge_type}]->(b:{dst_label}) "
            f"WHERE a._vid = $src AND b._vid = $dst "
            f"DELETE r RETURN count(r) as count"
        )
        async with await self._db_session.tx() as tx:
            results = await tx.query(cypher, {"src": src_vid, "dst": dst_vid})
            await tx.commit()
        return cast(int, results[0]["count"]) if results else 0

    async def update_edge(
        self,
        source: UniNode,
        edge_type: str,
        target: UniNode,
        properties: dict[str, Any],
    ) -> int:
        """Update properties on edges; as ``UniSession.update_edge``."""
        src_vid, dst_vid, src_label, dst_label = UniSession._validate_edge_endpoints(
            source, target, edge_type
        )
        pairs, prop_params = UniSession._edge_change_params(
            edge_type, properties, self._schema_gen._edge_models
        )
        cypher = UniSession._update_edge_cypher(src_label, edge_type, dst_label, pairs)
        params: dict[str, Any] = {"src": src_vid, "dst": dst_vid, **prop_params}
        async with await self._db_session.tx() as tx:
            results = await tx.query(cypher, params)
            await tx.commit()
        return cast(int, results[0]["count"]) if results else 0

    async def get_edge(
        self,
        source: UniNode,
        edge_type: str,
        target: UniNode,
        edge_model: type[EdgeT] | None = None,
    ) -> list[dict[str, Any]] | list[EdgeT]:
        """Get edges between two nodes. Returns dicts or edge model instances."""
        src_vid, dst_vid, src_label, dst_label = UniSession._validate_edge_endpoints(
            source, target, edge_type
        )
        cypher = (
            f"MATCH (a:{src_label})-[r:{edge_type}]->(b:{dst_label}) "
            f"WHERE a._vid = $src AND b._vid = $dst "
            f"RETURN properties(r) AS _props, id(r) AS _eid"
        )
        results = await self._db_session.query(cypher, {"src": src_vid, "dst": dst_vid})
        return UniSession._edges_from_rows(
            [r.to_dict() for r in results], src_vid, dst_vid, edge_model, self
        )

    async def bulk_add(self, entities: Sequence[UniNode]) -> list[int]:
        """Bulk-add entities using bulk_writer.

        One bulk load and one commit for every label; see the sync
        ``UniSession.bulk_add`` for the error contract.
        """
        if not entities:
            return []

        by_label = self._start_load(entities)
        stored = _Work()
        vids: list[int] = []
        landing = _Uninterrupted()
        landed = False
        errors: list[Exception] = []
        try:
            async with await self._db_session.tx() as tx:
                async with await tx.bulk_writer().build() as bw:
                    for label, group in by_label.items():
                        rows = self._load_rows(group)
                        vids += await bw.insert_vertices(label, rows)
                        stored.new += group
                    await landing.run(bw.commit())
                    landed = True
                await landing.run(tx.commit())
        except BaseException as e:
            if not landed:
                failure = self._undo_load(entities, e)
                landing.raise_cancelled(failure)
                if failure is e:
                    raise
                raise failure from e
            if isinstance(e, asyncio.CancelledError):
                landing.cancelled = e
            elif isinstance(e, Exception):
                errors.append(e)
            else:
                self._settle(stored, vids)
                raise

        self._settle(stored, vids)
        errors += self._run_after(stored)
        raise_first(errors, landing.cancelled)
        return vids

    async def explain(self, cypher: str) -> Any:
        """Get the query execution plan."""
        # See the sync twin in session.py: these live on the `query_with()`
        # builder, not on AsyncSession.
        return await self._db_session.query_with(cypher).explain()

    async def profile(self, cypher: str) -> Any:
        """Run the query with profiling and return results + stats."""
        return await self._db_session.query_with(cypher).profile()

    async def save_schema(self, path: str) -> None:
        """Save the database schema to a file."""
        await self._db.save_schema(path)

    async def load_schema(self, path: str) -> None:
        """Load a database schema from a file."""
        await self._db.load_schema(path)

    # ---- Internal methods ----

    @staticmethod
    async def _insert_node(entity: UniNode, tx: uni_db.AsyncTransaction) -> int:
        """Write ``entity`` as a new vertex in ``tx`` and return its vid."""
        label = entity.__class__.__label__
        pairs, params = UniSession._node_property_params(entity.to_properties())
        props_str = ", ".join(f"{k}: ${p}" for k, p in pairs)
        cypher = f"CREATE (n:{label} {{{props_str}}}) RETURN id(n) as vid"
        results = await tx.query(cypher, params)
        return cast(int, results[0]["vid"])

    async def _create_node_in_tx(
        self, entity: UniNode, tx: uni_db.AsyncTransaction
    ) -> None:
        """As ``UniSession._create_node_in_tx``."""
        self._start_create(entity)
        vid = await self._insert_node(entity, tx)
        self._track(entity, vid)

    async def _create_edge_in_tx(
        self,
        source: UniNode,
        edge_type: str,
        target: UniNode,
        properties: dict[str, Any] | UniEdge,
        tx: uni_db.AsyncTransaction,
    ) -> None:
        """As ``UniSession._create_edge_in_tx``."""
        src_vid, dst_vid, src_label, dst_label = UniSession._validate_edge_endpoints(
            source, target, edge_type
        )
        pairs, prop_params = UniSession._edge_property_params(
            edge_type, properties, self._schema_gen._edge_models
        )
        cypher = UniSession._create_edge_cypher(src_label, edge_type, dst_label, pairs)
        await tx.query(cypher, {"src": src_vid, "dst": dst_vid, **prop_params})

    @staticmethod
    async def _write_update(entity: UniNode, tx: uni_db.AsyncTransaction) -> None:
        """Write ``entity``'s dirty properties in ``tx``."""
        label = entity.__class__.__label__
        hints = _resolve_type_hints(type(entity))
        dirty_props = {}
        for name in entity._writing or ():
            value = getattr(entity, name)
            if name in hints:
                value = python_to_db_value(value, hints[name])
            dirty_props[name] = value
        if not dirty_props:
            return
        pairs, params = UniSession._node_property_params(dirty_props)
        set_clause = ", ".join(f"n.{k} = ${p}" for k, p in pairs)
        cypher = (
            f"MATCH (n:{label}) WHERE id(n) = $vid SET {set_clause} RETURN id(n) AS vid"
        )
        if not await tx.query(cypher, {"vid": entity._vid, **params}):
            raise _Gone(entity)

    @staticmethod
    async def _write_delete(entity: UniNode, tx: uni_db.AsyncTransaction) -> None:
        """Delete ``entity`` (and its edges) in ``tx``."""
        label = entity.__class__.__label__
        cypher = f"MATCH (n:{label}) WHERE id(n) = $vid DETACH DELETE n"
        await tx.execute(cypher, {"vid": entity._vid})

    def _load_relationship(
        self,
        entity: UniNode,
        descriptor: RelationshipDescriptor[Any],
    ) -> list[UniNode] | UniNode | None:
        """Sync relationship loading — raises error for async session.
        Use _async_load_relationship instead."""
        raise SessionError(
            "Cannot synchronously load relationships in an async session. "
            "Use eager_load() or access relationships via async queries."
        )

    async def _async_eager_load_relationships(
        self,
        entities: list[NodeT],
        relationships: list[str],
    ) -> None:
        """Eager load relationships for a list of entities of one class (async).

        The only relationship path an async session has: lazy access raises.

        Raises:
            RelationshipError: a name is not a relationship of the class.
            NotRegisteredError: a relationship's target model is not
                registered with this session.
        """
        if not entities:
            return

        model = type(entities[0])
        check_relationship_names(model, relationships)
        rel_configs = model.get_relationship_fields()
        vids = [e._vid for e in entities if e._vid is not None]

        for rel_name in relationships:
            config = rel_configs[rel_name]
            by_source: dict[int, list[Any]] = {}
            if vids:
                cypher = relationship_query(model.__label__, config, batch=True)
                result = await self._db_session.query(cypher, {"vids": vids})
                rows = [r.to_dict() for r in result]
                by_source = hydrate_relationship_rows(
                    self, model, rel_name, config, rows
                )
            _cache_related(model, rel_name, entities, by_source)
