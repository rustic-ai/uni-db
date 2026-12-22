# SPDX-License-Identifier: Apache-2.0
# Copyright 2024-2026 Dragonscale Team

"""Async session management for uni-pydantic OGM."""

from __future__ import annotations

from collections.abc import Sequence
from typing import (
    TYPE_CHECKING,
    Any,
    TypeVar,
    cast,
)
from weakref import WeakValueDictionary

from pydantic import ValidationError as PydanticValidationError

from .async_query import AsyncQueryBuilder
from .base import UniEdge, UniNode, _resolve_type_hints
from .exceptions import (
    BulkLoadError,
    NotPersisted,
    SessionError,
    TransactionError,
)
from .fields import RelationshipDescriptor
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
from .query import (
    _row_to_node_dict,
    _unhydratable,
    _validate_property,
    check_relationship_names,
    eager_relationship_names,
    hydrate_relationship_rows,
    relationship_query,
)
from .schema import SchemaGenerator
from .session import _NODE_RETURN, UniSession, _cache_related, _cypher_node_target
from .types import db_to_python_value, python_to_db_value

if TYPE_CHECKING:
    from types import TracebackType

    import uni_db

NodeT = TypeVar("NodeT", bound=UniNode)
EdgeT = TypeVar("EdgeT", bound=UniEdge)


class AsyncUniTransaction:
    """Async transaction context for atomic operations."""

    def __init__(self, session: AsyncUniSession) -> None:
        self._session = session
        self._tx: uni_db.AsyncTransaction | None = None
        self._pending_nodes: list[UniNode] = []
        self._pending_edges: list[tuple[UniNode, str, UniNode, UniEdge | None]] = []
        # Nodes this transaction's commit created, detached again on rollback.
        self._created_nodes: list[UniNode] = []
        self._committed = False
        self._rolled_back = False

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

    def add(self, entity: UniNode) -> None:
        """Add a node to be created in this transaction (sync — just collects)."""
        self._pending_nodes.append(entity)

    def create_edge(
        self,
        source: UniNode,
        edge_type: str,
        target: UniNode,
        properties: UniEdge | None = None,
    ) -> None:
        """Create an edge between two nodes in this transaction (sync — just collects)."""
        for node in (source, target):
            if not node.is_persisted and not self._is_pending(node):
                raise NotPersisted(node)
        self._pending_edges.append((source, edge_type, target, properties))

    def _is_pending(self, node: UniNode) -> bool:
        """Whether ``node`` was ``add``-ed to this transaction.

        Commit creates pending nodes before edges, so an edge may name one.
        """
        return any(pending is node for pending in self._pending_nodes)

    async def commit(self) -> None:
        """Commit the transaction."""
        if self._committed:
            raise TransactionError("Transaction already committed")
        if self._rolled_back:
            raise TransactionError("Transaction already rolled back")
        if self._tx is None:
            raise TransactionError("Transaction not started")

        try:
            for node in self._pending_nodes:
                was_persisted = node.is_persisted
                await self._session._create_node_in_tx(node, self._tx)
                if not was_persisted and node.is_persisted:
                    self._created_nodes.append(node)
            for source, edge_type, target, props in self._pending_edges:
                await self._session._create_edge_in_tx(
                    source, edge_type, target, props, self._tx
                )
            await self._tx.commit()
            self._committed = True
        except Exception as e:
            await self.rollback()
            raise TransactionError(f"Commit failed: {e}") from e

        # As `UniTransaction.commit`: `after_create` hooks run once committed.
        created = self._created_nodes
        self._created_nodes = []
        for node in created:
            run_hooks(node, _AFTER_CREATE)
        for node in self._pending_nodes:
            node._mark_clean()

    async def rollback(self) -> None:
        """Rollback the transaction.

        A no-op once the transaction has committed: an error raised after an
        explicit ``commit()`` inside the ``with`` block leaves the committed
        nodes as they are.
        """
        if self._rolled_back or self._committed:
            return
        try:
            if self._tx is not None:
                await self._tx.rollback()
        finally:
            self._rolled_back = True
            self._detach_created_nodes()
            self._pending_nodes.clear()
            self._pending_edges.clear()

    def _detach_created_nodes(self) -> None:
        """Drop the ids and identity-map entries of nodes the rollback undid."""
        identity_map = self._session._identity_map
        for node in self._created_nodes:
            if node._vid is not None:
                key = (node.__class__.__label__, node._vid)
                if identity_map.get(key) is node:
                    del identity_map[key]
            node._detach_session()
        self._created_nodes.clear()


class AsyncUniSession:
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
        self._identity_map: WeakValueDictionary[tuple[str, int], UniNode] = (
            WeakValueDictionary()
        )
        self._pending_new: list[UniNode] = []
        self._pending_delete: list[UniNode] = []

    async def __aenter__(self) -> AsyncUniSession:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        self.close()

    def close(self) -> None:
        """Close the session and clear pending state."""
        self._pending_new.clear()
        self._pending_delete.clear()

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

    def add(self, entity: UniNode) -> None:
        """Add a new entity to be persisted (sync — just collects)."""
        if entity.is_persisted:
            raise SessionError(f"Entity {entity!r} is already persisted")
        entity._session = self
        self._pending_new.append(entity)

    def add_all(self, entities: Sequence[UniNode]) -> None:
        """Add multiple entities (sync — just collects)."""
        for entity in entities:
            self.add(entity)

    def delete(self, entity: UniNode) -> None:
        """Mark an entity for deletion (sync — just collects)."""
        if not entity.is_persisted:
            raise NotPersisted(entity)
        self._pending_delete.append(entity)

    async def get(
        self,
        model: type[NodeT],
        vid: int | None = None,
        uid: str | None = None,
        **kwargs: Any,
    ) -> NodeT | None:
        """Get an entity by ID or unique properties.

        Relationships declared ``eager=True`` are loaded on the result (one
        level).
        """
        if vid is not None:
            cached = self._identity_map.get((model.__label__, vid))
            if cached is not None:
                return cached  # type: ignore[return-value]

        label = model.__label__
        params: dict[str, Any] = {}

        if vid is not None:
            cypher = f"MATCH (n:{label}) WHERE id(n) = $vid RETURN {_NODE_RETURN}"
            params["vid"] = vid
        elif uid is not None:
            cypher = f"MATCH (n:{label}) WHERE n._uid = $uid RETURN {_NODE_RETURN}"
            params["uid"] = uid
        elif kwargs:
            for k in kwargs:
                _validate_property(k, model)
            conditions = [f"n.{k} = ${k}" for k in kwargs]
            cypher = f"MATCH (n:{label}) WHERE {' AND '.join(conditions)} RETURN {_NODE_RETURN} LIMIT 1"
            params.update(kwargs)
        else:
            raise ValueError("Must provide vid, uid, or property filters")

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
        """Refresh an entity's properties from the database."""
        if not entity.is_persisted:
            raise NotPersisted(entity)

        label = entity.__class__.__label__
        cypher = f"MATCH (n:{label}) WHERE id(n) = $vid RETURN {_NODE_RETURN}"
        results = await self._db_session.query(cypher, {"vid": entity._vid})

        if not results:
            raise SessionError(f"Entity with vid={entity._vid} no longer exists")

        props = _row_to_node_dict(results[0].to_dict())
        if props is None:
            raise SessionError(f"Entity with vid={entity._vid} no longer exists")
        hints = _resolve_type_hints(type(entity))

        for field_name in entity.get_property_fields():
            if field_name in props:
                value = props[field_name]
                if field_name in hints:
                    value = db_to_python_value(value, hints[field_name])
                setattr(entity, field_name, value)

        entity._mark_clean()

    async def commit(self) -> None:
        """Commit all pending changes as one database transaction.

        As ``UniSession.commit``: every change is applied or none is,
        ``before_*`` hooks run before anything is written, ``after_*`` hooks
        once the transaction has committed, and on failure the transaction is
        rolled back, the error propagates unchanged and the pending changes are
        kept for another ``commit()``.
        """
        to_create = list(self._pending_new)
        to_update = [
            entity
            for entity in self._identity_map.values()
            if entity.is_dirty and entity.is_persisted
        ]
        to_delete = list(self._pending_delete)

        for entity in to_create:
            run_hooks(entity, _BEFORE_CREATE)
        for entity in to_update:
            run_hooks(entity, _BEFORE_UPDATE)
        for entity in to_delete:
            run_hooks(entity, _BEFORE_DELETE)

        created: list[tuple[UniNode, int | None]] = []
        tx = await self._db_session.tx()
        try:
            for entity in to_create:
                created.append((entity, await self._insert_node(entity, tx)))
            for entity in to_update:
                await self._write_update(entity, tx)
            for entity in to_delete:
                await self._write_delete(entity, tx)
            await tx.commit()
        except BaseException:
            if not await tx.is_completed():
                await tx.rollback()
            raise

        for entity, vid in created:
            if vid is not None:
                entity._attach_session(self, vid)
                self._identity_map[(entity.__class__.__label__, vid)] = entity
            run_hooks(entity, _AFTER_CREATE)
            entity._mark_clean()
        for entity in to_update:
            run_hooks(entity, _AFTER_UPDATE)
            entity._mark_clean()
        for entity in to_delete:
            self._forget_deleted(entity)
            run_hooks(entity, _AFTER_DELETE)

        self._pending_new.clear()
        self._pending_delete.clear()
        await self._db.flush()

    async def rollback(self) -> None:
        """Discard all pending changes."""
        for entity in self._pending_new:
            entity._session = None
        self._pending_new.clear()
        self._pending_delete.clear()
        for entity in list(self._identity_map.values()):
            if entity.is_dirty:
                await self.refresh(entity)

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
        """Create an edge between two nodes."""
        src_vid, dst_vid, src_label, dst_label = UniSession._validate_edge_endpoints(
            source, target
        )
        props = UniSession._normalize_edge_properties(properties)

        props_str = ", ".join(f"{k}: ${k}" for k in props)
        if props_str:
            cypher = f"MATCH (a:{src_label}), (b:{dst_label}) WHERE a._vid = $src AND b._vid = $dst CREATE (a)-[r:{edge_type} {{{props_str}}}]->(b)"
        else:
            cypher = f"MATCH (a:{src_label}), (b:{dst_label}) WHERE a._vid = $src AND b._vid = $dst CREATE (a)-[r:{edge_type}]->(b)"

        async with await self._db_session.tx() as tx:
            await tx.execute(cypher, {"src": src_vid, "dst": dst_vid, **props})
            await tx.commit()

    async def delete_edge(
        self, source: UniNode, edge_type: str, target: UniNode
    ) -> int:
        """Delete edges between two nodes. Returns the number of deleted edges."""
        src_vid, dst_vid, src_label, dst_label = UniSession._validate_edge_endpoints(
            source, target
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
        """Update properties on edges between two nodes. Returns the number of updated edges."""
        src_vid, dst_vid, src_label, dst_label = UniSession._validate_edge_endpoints(
            source, target
        )
        set_parts = [f"r.{k} = ${k}" for k in properties]
        params: dict[str, Any] = {"src": src_vid, "dst": dst_vid, **properties}
        cypher = (
            f"MATCH (a:{src_label})-[r:{edge_type}]->(b:{dst_label}) "
            f"WHERE a._vid = $src AND b._vid = $dst "
            f"SET {', '.join(set_parts)} "
            f"RETURN count(r) as count"
        )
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
            source, target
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

        by_label: dict[str, list[UniNode]] = {}
        for entity in entities:
            label = entity.__class__.__label__
            if label not in by_label:
                by_label[label] = []
            by_label[label].append(entity)

        import uni_db

        assigned: list[tuple[str, list[UniNode], list[int]]] = []
        try:
            tx = await self._db_session.tx()
            async with await tx.bulk_writer().build() as bw:
                for label, group in by_label.items():
                    for entity in group:
                        run_hooks(entity, _BEFORE_CREATE)
                    prop_dicts = [e.to_properties() for e in group]
                    vids = await bw.insert_vertices(label, prop_dicts)
                    assigned.append((label, group, vids))
                await bw.commit()
            await tx.commit()
        except (
            uni_db.UniBulkCommitIncompleteError,
            uni_db.UniBulkCommitOutcomeUnknownError,
        ):
            # Committed, or possibly committed: never a retry-inviting
            # BulkLoadError.
            raise
        except Exception as e:
            raise BulkLoadError(f"Bulk insert failed: {e}") from e

        all_vids: list[int] = []
        for label, group, vids in assigned:
            for entity, vid in zip(group, vids):
                entity._attach_session(self, vid)
                self._identity_map[(label, vid)] = entity
                run_hooks(entity, _AFTER_CREATE)
                entity._mark_clean()
            all_vids.extend(vids)
        return all_vids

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
    async def _insert_node(entity: UniNode, tx: uni_db.AsyncTransaction) -> int | None:
        """Write ``entity`` as a new vertex in ``tx`` and return its vid."""
        label = entity.__class__.__label__
        props = entity.to_properties()
        props_str = ", ".join(f"{k}: ${k}" for k in props)
        cypher = f"CREATE (n:{label} {{{props_str}}}) RETURN id(n) as vid"
        results = await tx.query(cypher, props)
        return cast(int, results[0]["vid"]) if results else None

    async def _create_node_in_tx(
        self, entity: UniNode, tx: uni_db.AsyncTransaction
    ) -> None:
        """As ``UniSession._create_node_in_tx``."""
        run_hooks(entity, _BEFORE_CREATE)
        vid = await self._insert_node(entity, tx)
        if vid is not None:
            entity._attach_session(self, vid)
            self._identity_map[(entity.__class__.__label__, vid)] = entity

    async def _create_edge_in_tx(
        self,
        source: UniNode,
        edge_type: str,
        target: UniNode,
        properties: UniEdge | None,
        tx: uni_db.AsyncTransaction,
    ) -> None:
        props = properties.to_properties() if properties else {}
        src_label = source.__class__.__label__
        dst_label = target.__class__.__label__
        props_str = ", ".join(f"{k}: ${k}" for k in props)
        if props_str:
            cypher = f"MATCH (a:{src_label}), (b:{dst_label}) WHERE a._vid = $src AND b._vid = $dst CREATE (a)-[:{edge_type} {{{props_str}}}]->(b)"
        else:
            cypher = f"MATCH (a:{src_label}), (b:{dst_label}) WHERE a._vid = $src AND b._vid = $dst CREATE (a)-[:{edge_type}]->(b)"
        params = {"src": source._vid, "dst": target._vid, **props}
        await tx.query(cypher, params)

    @staticmethod
    async def _write_update(entity: UniNode, tx: uni_db.AsyncTransaction) -> None:
        """Write ``entity``'s dirty properties in ``tx``."""
        label = entity.__class__.__label__
        hints = _resolve_type_hints(type(entity))
        dirty_props = {}
        for name in entity._dirty:
            value = getattr(entity, name)
            if name in hints:
                value = python_to_db_value(value, hints[name])
            dirty_props[name] = value
        if not dirty_props:
            return
        set_clause = ", ".join(f"n.{k} = ${k}" for k in dirty_props)
        cypher = f"MATCH (n:{label}) WHERE id(n) = $vid SET {set_clause}"
        await tx.execute(cypher, {"vid": entity._vid, **dirty_props})

    @staticmethod
    async def _write_delete(entity: UniNode, tx: uni_db.AsyncTransaction) -> None:
        """Delete ``entity`` (and its edges) in ``tx``."""
        label = entity.__class__.__label__
        cypher = f"MATCH (n:{label}) WHERE id(n) = $vid DETACH DELETE n"
        await tx.execute(cypher, {"vid": entity._vid})

    def _forget_deleted(self, entity: UniNode) -> None:
        """Drop a committed deletion's identity-map entry and database ids."""
        label = entity.__class__.__label__
        vid = entity._vid
        if vid is not None and (label, vid) in self._identity_map:
            del self._identity_map[(label, vid)]
        entity._vid = None
        entity._uid = None
        entity._session = None

    def _result_to_model(
        self,
        data: dict[str, Any],
        model: type[NodeT],
    ) -> NodeT | None:
        """Convert a query result row to a model instance (sync — pure dict processing)."""
        if not data:
            return None

        data = dict(data)
        data = run_class_hooks(model, _BEFORE_LOAD, data) or data

        vid = data.pop("_id", None)
        if vid is None:
            vid = data.pop("_vid", None)
        if vid is None:
            vid = data.pop("vid", None)
        if vid is not None and not isinstance(vid, int):
            vid = int(vid)
        data.pop("_label", None)

        try:
            instance = model.from_properties(data, vid=vid, session=self)
        except PydanticValidationError as exc:
            raise _unhydratable(model, vid, exc) from exc

        if vid is not None:
            existing = self._identity_map.get((model.__label__, vid))
            if existing is not None:
                return cast(NodeT, existing)
            self._identity_map[(model.__label__, vid)] = instance

        run_hooks(instance, _AFTER_LOAD)
        return instance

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
