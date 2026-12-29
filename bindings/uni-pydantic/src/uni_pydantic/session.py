# SPDX-License-Identifier: Apache-2.0
# Copyright 2024-2026 Dragonscale Team

"""Session management for uni-pydantic OGM."""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from contextlib import contextmanager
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
    edge_changes,
    new_edge,
    raise_first,
    refuse_uid_lookup,
    run_after,
)
from ._identifiers import bind_properties, validate_identifier
from .base import UniEdge, UniNode, _resolve_type_hints
from .exceptions import NotPersisted, TransactionError
from .fields import RelationshipDescriptor
from .hooks import _AFTER_CREATE
from .query import (
    QueryBuilder,
    _row_to_node_dict,
    _validate_property,
    check_relationship_names,
    eager_relationship_names,
    hydrate_relationship_rows,
    relationship_query,
)
from .schema import SchemaGenerator
from .types import python_to_db_value

if TYPE_CHECKING:
    from types import TracebackType

    import uni_db

    from .async_session import AsyncUniSession

NodeT = TypeVar("NodeT", bound=UniNode)
EdgeT = TypeVar("EdgeT", bound=UniEdge)

# Convenience alias: RETURN clause for a single node variable "n".
_NODE_RETURN = "properties(n) AS _props, id(n) AS _vid, labels(n) AS _labels"

# The node object a bare ``RETURN n`` yields (optional, like ``types.py``).
try:
    from uni_db import Node as _RustNode

    _DbNode: type[_RustNode] | None = _RustNode
except ImportError:  # pragma: no cover - uni_db is a hard dependency
    _DbNode = None


def _cypher_node_target[NodeT: UniNode](
    value: Any,
    result_type: type[NodeT],
    node_models: dict[str, type[UniNode]],
) -> tuple[dict[str, Any], type[NodeT]] | None:
    """Pick the node data and model to hydrate one ``cypher()`` column as.

    ``value`` is either a ``uni_db.Node`` (what ``RETURN n`` yields) or a dict
    carrying ``_label`` (a node-shaped map). The model is ``result_type`` when
    the node carries its label, else a registered subclass of ``result_type``
    for one of its labels. A node of an unrelated label is not a
    ``result_type`` and yields ``None`` -- it is never coerced into one.
    """
    if _DbNode is not None and isinstance(value, _DbNode):
        labels = list(value.labels)
        data = dict(value.properties)
        data["_id"] = int(value.id)
    elif isinstance(value, dict) and "_label" in value:
        labels = [value["_label"]]
        data = dict(value)
    else:
        return None

    if result_type.__label__ in labels:
        data["_label"] = result_type.__label__
        return data, result_type
    for label in labels:
        model = node_models.get(label)
        if model is not None and issubclass(model, result_type):
            data["_label"] = label
            return data, model
    return None


class UniTransaction(_TransactionCore):
    """
    Transaction context for atomic operations.

    Provides commit/rollback semantics for a group of operations.

    Example:
        >>> with session.transaction() as tx:
        ...     alice = Person(name="Alice")
        ...     tx.add(alice)
        ...     # Auto-commits on success, rolls back on exception
    """

    _session: UniSession
    _tx: uni_db.Transaction | None

    def __init__(self, session: UniSession) -> None:
        super().__init__(session)

    def __enter__(self) -> UniTransaction:
        self._tx = self._session._db_session.tx()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        if exc_type is not None:
            self.rollback()
            return
        if not self._committed and not self._rolled_back:
            self.commit()

    def commit(self) -> None:
        """Commit the transaction.

        Every ``after_create`` hook runs once it has committed; the first
        error one raises is raised then, with the others as its notes, and the
        nodes are stored all the same.
        """
        self._start_commit()
        tx = cast("uni_db.Transaction", self._tx)
        nodes, edges = 0, 0
        try:
            # Nodes before edges, since an edge may name a node of this
            # transaction. A `before_create` hook may add more of both.
            while nodes < len(self._pending_nodes) or edges < len(self._pending_edges):
                if nodes < len(self._pending_nodes):
                    node = self._pending_nodes[nodes]
                    self._session._create_node_in_tx(node, tx)
                    self._created(node)
                    nodes += 1
                else:
                    self._session._create_edge_in_tx(*self._pending_edges[edges], tx)
                    edges += 1
            self._sealed = True
            tx.commit()
        except BaseException as e:
            self._abandon()
            if not isinstance(e, Exception):
                raise
            raise TransactionError(f"Commit failed: {e}") from e

        # Committed: a later rollback has nothing to undo, and the creates are
        # final, so their `after_create` hooks run now and not before.
        raise_first(run_after(self._settle(), _AFTER_CREATE))

    def rollback(self) -> None:
        """Rollback the transaction.

        A no-op once the transaction has committed: an error raised after an
        explicit ``commit()`` inside the ``with`` block leaves the committed
        nodes as they are.
        """
        if self._starts_rollback():
            self._abandon()

    def _abandon(self) -> None:
        """Roll the database transaction back; its nodes are unsaved again."""
        try:
            # A failed commit has ended the database transaction.
            if self._tx is not None and not self._tx.is_completed():
                self._tx.rollback()
        finally:
            self._undo()


class UniSession(_SessionCore):
    """
    Session for interacting with the graph database using Pydantic models.

    The session manages model registration, schema synchronization,
    and provides CRUD operations and query building.

    Example:
        >>> from uni_db import Uni
        >>> from uni_pydantic import UniSession
        >>>
        >>> db = Uni.open("./my_graph")
        >>> session = UniSession(db)
        >>> session.register(Person, Company)
        >>> session.sync_schema()
        >>>
        >>> alice = Person(name="Alice", age=30)
        >>> session.add(alice)
        >>> session.commit()
    """

    def __init__(self, db: uni_db.Uni) -> None:
        self._db = db
        self._db_session = db.session()
        self._schema_gen = SchemaGenerator()
        self._init_core()

    def __enter__(self) -> UniSession:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        self.close()

    @property
    def db(self) -> uni_db.Uni:
        """Access the underlying uni_db.Uni for low-level operations."""
        return self._db

    def locy(
        self, program: str, params: dict[str, Any] | None = None
    ) -> uni_db.LocyResult:
        """
        Evaluate a Locy program and return derived facts, stats, and warnings.

        Delegates to the underlying ``uni_db.Session.locy()``.
        """
        return self._db_session.locy(program, params)

    def register(self, *models: type[UniNode] | type[UniEdge]) -> None:
        """
        Register model classes with the session.

        Registered models can be used for schema generation and queries.

        Args:
            *models: UniNode or UniEdge subclasses to register.
        """
        self._schema_gen.register(*models)

    def sync_schema(self) -> None:
        """
        Synchronize database schema with registered models.

        Creates labels, edge types, properties, and indexes as needed.
        This is additive-only; it won't remove existing schema elements.
        """
        self._schema_gen.apply_to_database(self._db)

    def query(self, model: type[NodeT]) -> QueryBuilder[NodeT]:
        """
        Create a query builder for the given model.

        Args:
            model: The UniNode subclass to query.

        Returns:
            A QueryBuilder for constructing queries.
        """
        return QueryBuilder(self, model)

    def get(
        self,
        model: type[NodeT],
        vid: int | None = None,
        uid: str | None = None,
        **kwargs: Any,
    ) -> NodeT | None:
        """
        Get an entity by ID or unique properties.

        Args:
            model: The model type to retrieve.
            vid: Vertex ID to look up.
            uid: Refused: a node cannot be looked up by its content id.
            **kwargs: Property equality filters.

        Returns:
            The model instance or None if not found. Relationships declared
            ``eager=True`` are loaded on it (one level).

        Raises:
            QueryError: ``uid`` is given.
        """
        if uid is not None:
            refuse_uid_lookup(model)

        # Check identity map first
        if vid is not None:
            cached = self._identity_map.get((model.__label__, vid))
            if cached is not None:
                return cached  # type: ignore[return-value]

        # Build query
        label = model.__label__
        params: dict[str, Any] = {}

        if vid is not None:
            cypher = f"MATCH (n:{label}) WHERE id(n) = $vid RETURN {_NODE_RETURN}"
            params["vid"] = vid
        elif kwargs:
            # Validate property names
            for k in kwargs:
                _validate_property(k, model)
            conditions = [f"n.{k} = ${k}" for k in kwargs]
            cypher = f"MATCH (n:{label}) WHERE {' AND '.join(conditions)} RETURN {_NODE_RETURN} LIMIT 1"
            params.update(kwargs)
        else:
            raise ValueError("Must provide vid or property filters")

        results = self._db_session.query(cypher, params)
        if not results:
            return None

        node_data = _row_to_node_dict(results[0].to_dict())
        if node_data is None:
            return None
        instance = self._result_to_model(node_data, model)
        if instance is not None:
            eager = eager_relationship_names(model, [])
            if eager:
                self._eager_load_relationships([instance], eager)
        return instance

    def refresh(self, entity: UniNode) -> None:
        """Give an entity the values stored now, as ``get`` would load it.

        Unsaved changes are discarded. The load hooks run.

        Raises:
            SessionError: The node is no longer stored.
        """
        if not entity.is_persisted:
            raise NotPersisted(entity)

        label = entity.__class__.__label__
        cypher = f"MATCH (n:{label}) WHERE id(n) = $vid RETURN {_NODE_RETURN}"
        results = self._db_session.query(cypher, {"vid": entity._vid})

        row = _row_to_node_dict(results[0].to_dict()) if results else None
        self._reload(entity, row)

    def commit(self) -> None:
        """
        Commit all pending changes as one database transaction.

        New entities are inserted, dirty tracked entities updated and marked
        entities deleted in a single transaction: every change is applied, or
        none is. ``before_*`` hooks run before anything is written, and
        ``after_*`` hooks only once the transaction has committed.

        If a hook, a write or the commit itself fails, the transaction is
        rolled back and the error propagates unchanged. The session keeps its
        pending changes -- new entities stay unpersisted, dirty entities stay
        dirty, deletions stay pending -- so the cause can be fixed and
        ``commit()`` called again.

        An update of a node that is no longer stored fails with
        ``SessionError``; ``rollback()`` forgets the node.

        Once the transaction has committed, every ``after_*`` hook runs. The
        first error one raises is raised after the last, with the others as
        its notes; the changes are stored all the same.
        """
        work = self._take_work()
        if not work:
            self._db.flush()
            return
        try:
            tx = self._db_session.tx()
        except BaseException:
            self._undo(work)
            raise
        try:
            vids = [self._insert_node(entity, tx) for entity in work.new]
            for entity in work.changed:
                self._write_update(entity, tx)
            for entity in work.deleted:
                self._write_delete(entity, tx)
            tx.commit()
        except BaseException:
            self._undo(work)
            if not tx.is_completed():
                tx.rollback()
            raise
        self._settle(work, vids)
        errors = self._run_after(work)
        try:
            self._db.flush()
        except Exception as error:
            errors.append(error)
        raise_first(errors)

    def rollback(self) -> None:
        """Discard all pending changes.

        Changed entities get their stored values back. One whose node is no
        longer stored becomes unsaved.
        """
        self._drop_pending()
        for entity in list(self._changed.values()):
            try:
                self.refresh(entity)
            except _Gone:
                self._forget(entity)

    @contextmanager
    def transaction(self) -> Iterator[UniTransaction]:
        """Create a transaction context."""
        tx = UniTransaction(self)
        with tx:
            yield tx

    def begin(self) -> UniTransaction:
        """Begin a new transaction."""
        tx = UniTransaction(self)
        tx._tx = self._db_session.tx()
        return tx

    def cypher(
        self,
        query: str,
        params: dict[str, Any] | None = None,
        result_type: type[NodeT] | None = None,
    ) -> list[NodeT] | list[dict[str, Any]]:
        """
        Execute a raw Cypher query.

        Args:
            query: Cypher query string.
            params: Query parameters.
            result_type: Optional model type for result mapping.

        Returns:
            List of results (model instances if result_type provided).
        """
        results = self._db_session.query(query, params)

        if result_type is None:
            return [r.to_dict() for r in results]

        # Map results to model instances
        mapped: list[NodeT] = []
        node_models = self._schema_gen._node_models
        for raw_row in results:
            row = raw_row.to_dict()
            # The first column holding a node of `result_type` (or a registered
            # subclass) is the row's entity.
            for value in row.values():
                target = _cypher_node_target(value, result_type, node_models)
                if target is None:
                    continue
                instance = self._result_to_model(*target)
                if instance is not None:
                    mapped.append(instance)
                    break
            else:
                # No node column: an unlabelled map in the first column is a
                # projection of `result_type`'s properties.
                first_value = next(iter(row.values()), None)
                if isinstance(first_value, dict) and "_label" not in first_value:
                    instance = self._result_to_model(first_value, result_type)
                    if instance is not None:
                        mapped.append(instance)

        return mapped

    @staticmethod
    def _validate_edge_endpoints(
        source: UniNode, target: UniNode, edge_type: str | None = None
    ) -> tuple[int, int, str, str]:
        """Validate the endpoints (and ``edge_type``) of an edge operation.

        Returns ``(src_vid, dst_vid, src_label, dst_label)``. The edge type and
        both labels are written into the Cypher text, so each must be a plain
        identifier (``CypherInjectionError`` otherwise).
        """
        if edge_type is not None:
            validate_identifier(edge_type, "edge type")
        # `is_persisted` is `_vid is not None`; test the ids themselves so the
        # returned vids are known to be ints.
        src_vid = source._vid
        if src_vid is None:
            raise NotPersisted(source)
        dst_vid = target._vid
        if dst_vid is None:
            raise NotPersisted(target)
        return (
            src_vid,
            dst_vid,
            validate_identifier(source.__class__.__label__, "label"),
            validate_identifier(target.__class__.__label__, "label"),
        )

    @staticmethod
    def _edge_property_params(
        edge_type: str,
        properties: dict[str, Any] | UniEdge | None,
        edge_models: dict[str, type[UniEdge]],
    ) -> tuple[list[tuple[str, str]], dict[str, Any]]:
        """Validate the properties of a new edge and bind their values.

        Every key must be a plain identifier; a dict is taken as the edge model
        registered for ``edge_type`` has it, when one is (see ``new_edge``).
        Values are bound under generated names (``$p0``, ...), apart from the
        statement's own ``$src`` / ``$dst``.
        """
        edge = new_edge(edge_type, properties, edge_models)
        props = edge.to_properties() if isinstance(edge, UniEdge) else edge
        for key in props:
            _validate_property(key)
        return bind_properties(props)

    @staticmethod
    def _edge_change_params(
        edge_type: str,
        properties: dict[str, Any],
        edge_models: dict[str, type[UniEdge]],
    ) -> tuple[list[tuple[str, str]], dict[str, Any]]:
        """As ``_edge_property_params``, for a change of stored edges."""
        return bind_properties(edge_changes(edge_type, properties, edge_models))

    @staticmethod
    def _create_edge_cypher(
        src_label: str, edge_type: str, dst_label: str, pairs: list[tuple[str, str]]
    ) -> str:
        """``CREATE`` of one edge between ``$src`` and ``$dst``."""
        rel = f"r:{edge_type}"
        if pairs:
            rel += " {" + ", ".join(f"{k}: ${p}" for k, p in pairs) + "}"
        return (
            f"MATCH (a:{src_label}), (b:{dst_label}) "
            f"WHERE a._vid = $src AND b._vid = $dst CREATE (a)-[{rel}]->(b)"
        )

    @staticmethod
    def _update_edge_cypher(
        src_label: str, edge_type: str, dst_label: str, pairs: list[tuple[str, str]]
    ) -> str:
        """``SET`` of edge properties between ``$src`` and ``$dst``."""
        if not pairs:
            raise ValueError(
                "update_edge: `properties` is empty; pass at least one property to set"
            )
        set_parts = ", ".join(f"r.{k} = ${p}" for k, p in pairs)
        return (
            f"MATCH (a:{src_label})-[r:{edge_type}]->(b:{dst_label}) "
            f"WHERE a._vid = $src AND b._vid = $dst "
            f"SET {set_parts} "
            f"RETURN count(r) as count"
        )

    @staticmethod
    def _node_property_params(
        props: dict[str, Any],
    ) -> tuple[list[tuple[str, str]], dict[str, Any]]:
        """Validate node property keys and bind values under generated names."""
        for key in props:
            _validate_property(key)
        return bind_properties(props)

    def create_edge(
        self,
        source: UniNode,
        edge_type: str,
        target: UniNode,
        properties: dict[str, Any] | UniEdge | None = None,
    ) -> None:
        """Create an edge between two nodes, in a transaction of its own.

        A dict of ``properties`` is checked against the edge model registered
        for ``edge_type``, when one is, and gets its defaults.

        Raises:
            CypherInjectionError: a key is no plain identifier, or no field of
                the model.
            pydantic.ValidationError: the model refuses the values.
        """
        src_vid, dst_vid, src_label, dst_label = self._validate_edge_endpoints(
            source, target, edge_type
        )
        pairs, prop_params = self._edge_property_params(
            edge_type, properties, self._schema_gen._edge_models
        )
        cypher = self._create_edge_cypher(src_label, edge_type, dst_label, pairs)
        params = {"src": src_vid, "dst": dst_vid, **prop_params}
        with self._db_session.tx() as tx:
            tx.execute(cypher, params)
            tx.commit()

    def delete_edge(
        self,
        source: UniNode,
        edge_type: str,
        target: UniNode,
    ) -> int:
        """Delete edges between two nodes. Returns the number of deleted edges."""
        src_vid, dst_vid, src_label, dst_label = self._validate_edge_endpoints(
            source, target, edge_type
        )
        cypher = (
            f"MATCH (a:{src_label})-[r:{edge_type}]->(b:{dst_label}) "
            f"WHERE a._vid = $src AND b._vid = $dst "
            f"DELETE r RETURN count(r) as count"
        )
        with self._db_session.tx() as tx:
            results = tx.query(cypher, {"src": src_vid, "dst": dst_vid})
            tx.commit()
        return cast(int, results[0]["count"]) if results else 0

    def update_edge(
        self,
        source: UniNode,
        edge_type: str,
        target: UniNode,
        properties: dict[str, Any],
    ) -> int:
        """Update properties on edges between two nodes. Returns the number of updated edges.

        Each value is checked against its field of the edge model registered
        for ``edge_type``, when one is. Properties not named keep their stored
        values: no defaults are filled in, and validators of the whole model do
        not run.

        Raises:
            CypherInjectionError: a key is no plain identifier, or no field of
                the model.
            pydantic.ValidationError: a field refuses its value.
        """
        src_vid, dst_vid, src_label, dst_label = self._validate_edge_endpoints(
            source, target, edge_type
        )
        pairs, prop_params = self._edge_change_params(
            edge_type, properties, self._schema_gen._edge_models
        )
        cypher = self._update_edge_cypher(src_label, edge_type, dst_label, pairs)
        params: dict[str, Any] = {"src": src_vid, "dst": dst_vid, **prop_params}
        with self._db_session.tx() as tx:
            results = tx.query(cypher, params)
            tx.commit()
        return cast(int, results[0]["count"]) if results else 0

    def get_edge(
        self,
        source: UniNode,
        edge_type: str,
        target: UniNode,
        edge_model: type[EdgeT] | None = None,
    ) -> list[dict[str, Any]] | list[EdgeT]:
        """Get edges between two nodes. Returns dicts or edge model instances."""
        src_vid, dst_vid, src_label, dst_label = self._validate_edge_endpoints(
            source, target, edge_type
        )
        cypher = (
            f"MATCH (a:{src_label})-[r:{edge_type}]->(b:{dst_label}) "
            f"WHERE a._vid = $src AND b._vid = $dst "
            f"RETURN properties(r) AS _props, id(r) AS _eid"
        )
        results = self._db_session.query(cypher, {"src": src_vid, "dst": dst_vid})
        return self._edges_from_rows(
            [r.to_dict() for r in results], src_vid, dst_vid, edge_model, self
        )

    @staticmethod
    def _edges_from_rows(
        rows: list[dict[str, Any]],
        src_vid: int,
        dst_vid: int,
        edge_model: type[EdgeT] | None,
        session: UniSession | AsyncUniSession,
    ) -> list[dict[str, Any]] | list[EdgeT]:
        """Turn ``get_edge`` rows into dicts, or ``edge_model`` instances."""
        if edge_model is None:
            edge_dicts: list[dict[str, Any]] = []
            for row in rows:
                props = row.get("_props", {})
                if isinstance(props, dict):
                    edge_dict = dict(props)
                    edge_dict["_eid"] = row.get("_eid")
                    edge_dicts.append(edge_dict)
            return edge_dicts

        edges = []
        for row in rows:
            r_data = row.get("_props", {})
            if isinstance(r_data, dict):
                edge = edge_model.from_properties(
                    r_data,
                    src_vid=src_vid,
                    dst_vid=dst_vid,
                    session=session,
                )
                edges.append(edge)
        return edges

    def bulk_add(self, entities: Sequence[UniNode]) -> list[int]:
        """
        Bulk-add entities using bulk_writer for performance.

        Every label goes into one bulk load with one commit, so the whole call
        is applied or not applied as a unit. Returns VIDs and attaches sessions.

        Args:
            entities: Sequence of UniNode instances to bulk-insert.

        Returns:
            List of assigned vertex IDs, in label-group order.

        Raises:
            BulkLoadError: The load failed before its commit point; nothing was
                applied and retrying is safe.
            uni_db.UniBulkCommitIncompleteError: The load is committed and the
                next open completes it. Do not retry.
            uni_db.UniBulkCommitOutcomeUnknownError: Whether the load committed
                is unknown; check ``bulk_load_applied(e.load_id)`` after
                reopening before retrying.
            SessionError: An entity is already stored, waits for a commit, or
                is given twice. Nothing was written.

        Any other error comes from after the commit of the load (an
        ``after_create`` hook, say): the entities are stored, and know it.
        """
        if not entities:
            return []

        by_label = self._start_load(entities)
        stored = _Work()
        vids: list[int] = []
        landed = False
        errors: list[Exception] = []
        try:
            with self._db_session.tx() as tx:
                with tx.bulk_writer().build() as bw:
                    for label, group in by_label.items():
                        vids += bw.insert_vertices(label, self._load_rows(group))
                        stored.new += group
                    bw.commit()
                    landed = True
                tx.commit()
        except BaseException as e:
            if not landed:
                failure = self._undo_load(entities, e)
                if failure is e:
                    raise
                raise failure from e
            if not isinstance(e, Exception):
                self._settle(stored, vids)
                raise
            errors.append(e)

        self._settle(stored, vids)
        errors += self._run_after(stored)
        raise_first(errors)
        return vids

    def explain(self, cypher: str) -> uni_db.ExplainOutput:
        """Get the query execution plan without running it."""
        # `explain`/`profile` live on the builder `query_with()` returns, not on
        # Session itself -- calling them on the session raised AttributeError.
        return self._db_session.query_with(cypher).explain()

    def profile(self, cypher: str) -> tuple[uni_db.QueryResult, uni_db.ProfileOutput]:
        """Run the query with profiling and return results + stats."""
        return self._db_session.query_with(cypher).profile()

    def save_schema(self, path: str) -> None:
        """Save the database schema to a file."""
        self._db.save_schema(path)

    def load_schema(self, path: str) -> None:
        """Load a database schema from a file."""
        self._db.load_schema(path)

    # -------------------------------------------------------------------------
    # Internal Methods
    # -------------------------------------------------------------------------

    @staticmethod
    def _insert_node(entity: UniNode, tx: uni_db.Transaction) -> int:
        """Write ``entity`` as a new vertex in ``tx`` and return its vid."""
        label = entity.__class__.__label__
        pairs, params = UniSession._node_property_params(entity.to_properties())
        props_str = ", ".join(f"{k}: ${p}" for k, p in pairs)
        cypher = f"CREATE (n:{label} {{{props_str}}}) RETURN id(n) as vid"
        results = tx.query(cypher, params)
        return cast(int, results[0]["vid"])

    def _create_node_in_tx(self, entity: UniNode, tx: uni_db.Transaction) -> None:
        """Create a node within a transaction and attach its id.

        The id is attached at once so edges later in the same transaction can
        name the node; the caller detaches it again if the transaction rolls
        back, and runs the ``after_create`` hooks once it commits.
        """
        self._start_create(entity)
        vid = self._insert_node(entity, tx)
        self._track(entity, vid)

    def _create_edge_in_tx(
        self,
        source: UniNode,
        edge_type: str,
        target: UniNode,
        properties: dict[str, Any] | UniEdge,
        tx: uni_db.Transaction,
    ) -> None:
        """Create an edge within a transaction."""
        src_vid, dst_vid, src_label, dst_label = self._validate_edge_endpoints(
            source, target, edge_type
        )
        pairs, prop_params = self._edge_property_params(
            edge_type, properties, self._schema_gen._edge_models
        )
        cypher = self._create_edge_cypher(src_label, edge_type, dst_label, pairs)
        tx.query(cypher, {"src": src_vid, "dst": dst_vid, **prop_params})

    @staticmethod
    def _write_update(entity: UniNode, tx: uni_db.Transaction) -> None:
        """Write ``entity``'s dirty properties in ``tx``."""
        label = entity.__class__.__label__

        # Convert dirty prop values via python_to_db_value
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
        if not tx.query(cypher, {"vid": entity._vid, **params}):
            raise _Gone(entity)

    @staticmethod
    def _write_delete(entity: UniNode, tx: uni_db.Transaction) -> None:
        """Delete ``entity`` (and its edges) in ``tx``."""
        label = entity.__class__.__label__
        # DETACH DELETE to also remove connected edges
        cypher = f"MATCH (n:{label}) WHERE id(n) = $vid DETACH DELETE n"
        tx.execute(cypher, {"vid": entity._vid})

    def _load_relationship(
        self,
        entity: UniNode,
        descriptor: RelationshipDescriptor[Any],
    ) -> list[Any] | Any | None:
        """Load a relationship for an entity.

        Returns target model instances, or ``(node, edge)`` pairs when the
        relationship declares an ``edge_model``.

        Raises:
            NotRegisteredError: the relationship's target model is not
                registered with this session.
        """
        if not entity.is_persisted:
            raise NotPersisted(entity)

        config = descriptor.config
        owner = type(entity)
        cypher = relationship_query(owner.__label__, config, batch=False)
        rows = [
            r.to_dict() for r in self._db_session.query(cypher, {"vid": entity._vid})
        ]
        related = hydrate_relationship_rows(
            self, owner, descriptor.field_name, config, rows
        ).get(entity._vid, [])  # type: ignore[arg-type]

        if not descriptor.is_list:
            return related[0] if related else None
        return related

    def _eager_load_relationships(
        self,
        entities: list[NodeT],
        relationships: list[str],
    ) -> None:
        """Eager load relationships for a list of entities of one class.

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
                rows = [
                    r.to_dict() for r in self._db_session.query(cypher, {"vids": vids})
                ]
                # Hydrated exactly as the lazy path does.
                by_source = hydrate_relationship_rows(
                    self, model, rel_name, config, rows
                )
            _cache_related(model, rel_name, entities, by_source)


def _cache_related(
    model: type[Any],
    rel_name: str,
    entities: list[Any],
    by_source: dict[int, list[Any]],
) -> None:
    """Cache loaded relationship results on every entity.

    Every entity gets a cache entry, including the ones with nothing attached.
    Leaving those unset sends the descriptor down the lazy path on first
    access -- which on an async session raises, telling the caller to use the
    ``eager_load()`` they already used.
    """
    descriptor = getattr(model, rel_name, None)
    is_list = getattr(descriptor, "is_list", True)
    cache_attr = f"_rel_cache_{rel_name}"
    for entity in entities:
        related = by_source.get(entity._vid, []) if entity._vid is not None else []
        if is_list:
            setattr(entity, cache_attr, related)
        else:
            setattr(entity, cache_attr, related[0] if related else None)
