# SPDX-License-Identifier: Apache-2.0
# Copyright 2024-2026 Dragonscale Team

"""Schema generation from Pydantic models to Uni database schema."""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from .base import UniEdge, UniNode, _resolve_type_hints
from .exceptions import SchemaError
from .fields import get_field_config
from .types import (
    get_sparse_vector_dimensions,
    get_vector_dimensions,
    is_optional,
    python_type_to_uni,
)

if TYPE_CHECKING:
    import uni_db


@dataclass
class PropertySchema:
    """Schema for a single property."""

    name: str
    data_type: str
    nullable: bool = False
    index_type: str | None = None
    unique: bool = False
    tokenizer: str | None = None
    metric: str | None = None


@dataclass
class LabelSchema:
    """Schema for a vertex label."""

    name: str
    properties: dict[str, PropertySchema] = field(default_factory=dict)


@dataclass
class EdgeTypeSchema:
    """Schema for an edge type."""

    name: str
    from_labels: list[str] = field(default_factory=list)
    to_labels: list[str] = field(default_factory=list)
    properties: dict[str, PropertySchema] = field(default_factory=dict)


@dataclass
class DatabaseSchema:
    """Complete database schema generated from models."""

    labels: dict[str, LabelSchema] = field(default_factory=dict)
    edge_types: dict[str, EdgeTypeSchema] = field(default_factory=dict)


class SchemaGenerator:
    """Generates Uni database schema from registered models."""

    def __init__(self) -> None:
        self._node_models: dict[str, type[UniNode]] = {}
        self._edge_models: dict[str, type[UniEdge]] = {}
        self._schema: DatabaseSchema | None = None

    def register_node(self, model: type[UniNode]) -> None:
        """Register a node model for schema generation."""
        label = model.__label__
        if not label:
            raise SchemaError(f"Model {model.__name__} has no __label__", model)
        self._node_models[label] = model
        self._schema = None  # Invalidate cached schema

    def register_edge(self, model: type[UniEdge]) -> None:
        """Register an edge model for schema generation."""
        edge_type = model.__edge_type__
        if not edge_type:
            raise SchemaError(f"Model {model.__name__} has no __edge_type__", model)
        self._edge_models[edge_type] = model
        self._schema = None

    def register(self, *models: type[UniNode] | type[UniEdge]) -> None:
        """Register multiple models."""
        for model in models:
            if issubclass(model, UniEdge):
                self.register_edge(model)
            elif issubclass(model, UniNode):
                self.register_node(model)
            else:
                raise SchemaError(
                    f"Model {model.__name__} must be a subclass of UniNode or UniEdge"
                )

    def _generate_property_schema(
        self,
        model: type[UniNode] | type[UniEdge],
        field_name: str,
        *,
        for_edge: bool = False,
    ) -> PropertySchema:
        """Generate schema for a single property field."""
        field_info = model.model_fields[field_name]

        # Get type hints with forward refs resolved. A bare `get_type_hints`
        # always raised here (NameError on the TYPE_CHECKING-only private-attr
        # annotations of UniNode/UniEdge), so only pydantic's annotation was
        # ever used; `_resolve_type_hints` supplies those names.
        type_hint = _resolve_type_hints(model).get(field_name, field_info.annotation)

        # Check for nullability
        is_nullable, inner_type = is_optional(type_hint)

        # Get Uni data type
        data_type, nullable = python_type_to_uni(type_hint, nullable=is_nullable)

        # Check for vector dimensions
        vec_dims = get_vector_dimensions(inner_type if is_nullable else type_hint)
        if vec_dims:
            data_type = f"vector:{vec_dims}"

        # Check for sparse-vector dimensions (vocabulary size)
        sparse_dims = get_sparse_vector_dimensions(
            inner_type if is_nullable else type_hint
        )
        if sparse_dims:
            data_type = f"sparse_vector:{sparse_dims}"

        # Get field config for index settings
        config = get_field_config(field_info)
        index_type = config.index if config else None
        unique = config.unique if config else False
        tokenizer = config.tokenizer if config else None
        metric = config.metric if config else None

        if metric is not None and index_type is None and not vec_dims:
            # Checked at class definition too, unless the annotation was a
            # forward reference then.
            raise SchemaError(
                f"{model.__name__}.{field_name}: metric={metric!r} applies only "
                "to a vector index, and the field is neither a Vector[N] nor "
                "declared with index='vector'.",
                model,
            )

        if index_type == "vector" and not (
            vec_dims or data_type.startswith("list:vector:")
        ):
            raise SchemaError(
                f"{model.__name__}.{field_name}: index='vector' needs a Vector[N] "
                f"(or list[Vector[N]]) field, not {data_type}.",
                model,
            )
        if index_type == "sparse" and not sparse_dims:
            raise SchemaError(
                f"{model.__name__}.{field_name}: index='sparse' needs a "
                f"SparseVector[N] field, not {data_type}.",
                model,
            )

        # Vertex labels only: uni-db builds no indexes on edge properties, and
        # UniEdge refuses explicit index options at class definition.
        if not for_edge:
            # Auto-create vector index for Vector fields
            if vec_dims and not index_type:
                index_type = "vector"

            # Auto-create sparse index for SparseVector fields
            if sparse_dims and not index_type:
                index_type = "sparse"

        return PropertySchema(
            name=field_name,
            data_type=data_type,
            nullable=nullable,
            index_type=index_type,
            unique=unique,
            tokenizer=tokenizer,
            metric=metric,
        )

    def _generate_label_schema(self, model: type[UniNode]) -> LabelSchema:
        """Generate schema for a node model."""
        label = model.__label__

        properties = {}
        for field_name in model.get_property_fields():
            prop_schema = self._generate_property_schema(model, field_name)
            properties[field_name] = prop_schema

        return LabelSchema(
            name=label,
            properties=properties,
        )

    def _generate_edge_type_schema(self, model: type[UniEdge]) -> EdgeTypeSchema:
        """Generate schema for an edge model."""
        edge_type = model.__edge_type__
        from_labels = model.get_from_labels()
        to_labels = model.get_to_labels()

        # If from/to not specified, allow any labels
        if not from_labels:
            from_labels = list(self._node_models.keys())
        if not to_labels:
            to_labels = list(self._node_models.keys())

        properties = {}
        for field_name in model.get_property_fields():
            prop_schema = self._generate_property_schema(
                model, field_name, for_edge=True
            )
            properties[field_name] = prop_schema

        return EdgeTypeSchema(
            name=edge_type,
            from_labels=from_labels,
            to_labels=to_labels,
            properties=properties,
        )

    def generate(self) -> DatabaseSchema:
        """Generate the complete database schema."""
        if self._schema is not None:
            return self._schema

        schema = DatabaseSchema()

        # Generate label schemas
        for label, model in self._node_models.items():
            schema.labels[label] = self._generate_label_schema(model)

        # Generate edge type schemas
        for edge_type_name, edge_model in self._edge_models.items():
            schema.edge_types[edge_type_name] = self._generate_edge_type_schema(
                edge_model
            )

        # Edge types implied by `Relationship(...)` fields, for which no
        # explicit `UniEdge` model was registered.
        #
        # These used to declare *every* registered label on both endpoints,
        # discarding the two things the declaration actually states: the model
        # that owns the field, and the model its annotation points at. That is
        # not merely imprecise -- an edge type whose endpoints span several
        # labels makes `properties(b)` on an unlabelled `b` come back empty, so
        # every relationship target loaded as a propertyless node.
        for model in self._node_models.values():
            for rel_name, rel_config in model.get_relationship_fields().items():
                edge_type = rel_config.edge_type
                if edge_type in self._edge_models:
                    # An explicit UniEdge model declares its own endpoints.
                    continue

                owner = model.__label__
                target = self._relationship_target_label(model, rel_name)
                if target is None:
                    # Unresolvable annotation (e.g. a forward reference to a
                    # model that was never registered). Fall back to the old
                    # permissive shape rather than guessing wrong.
                    src, dst = set(self._node_models), set(self._node_models)
                elif rel_config.direction == "incoming":
                    src, dst = {target}, {owner}
                elif rel_config.direction == "both":
                    src, dst = {owner, target}, {owner, target}
                else:
                    src, dst = {owner}, {target}

                existing = schema.edge_types.get(edge_type)
                if existing is None:
                    # An `edge_model=` on the field declares the edge's
                    # properties even when the model itself is not registered.
                    edge_props: dict[str, PropertySchema] = {}
                    if rel_config.edge_model is not None:
                        edge_props = {
                            f: self._generate_property_schema(
                                rel_config.edge_model, f, for_edge=True
                            )
                            for f in rel_config.edge_model.get_property_fields()
                        }
                    schema.edge_types[edge_type] = EdgeTypeSchema(
                        name=edge_type,
                        from_labels=sorted(src),
                        to_labels=sorted(dst),
                        properties=edge_props,
                    )
                else:
                    # Several models may declare the same edge type; the
                    # endpoint sets union.
                    existing.from_labels = sorted(set(existing.from_labels) | src)
                    existing.to_labels = sorted(set(existing.to_labels) | dst)

        self._schema = schema
        return schema

    def _relationship_target_label(self, model: type[Any], rel_name: str) -> str | None:
        """Resolve the label a relationship field points at.

        The descriptor carries `target_type` as either a model class or an
        unresolved forward-reference string; a string is matched against
        registered models by class name, since `__label__` may differ from it.
        Returns None when the target cannot be resolved.
        """
        descriptor = getattr(model, rel_name, None)
        target = getattr(descriptor, "target_type", None)
        if target is None:
            return None
        if isinstance(target, str):
            # A quoted annotation may be a bare name (`"Book"`) or a whole
            # expression the metaclass could not evaluate (`"Bio | None"`,
            # `"list[Book]"`). Pull identifiers out and match any of them
            # against registered models, skipping typing spelling.
            noise = {"None", "Optional", "Union", "list", "List", "set", "Set"}
            for token in re.findall(r"[A-Za-z_][A-Za-z0-9_]*", target):
                if token in noise:
                    continue
                for label, candidate in self._node_models.items():
                    if candidate.__name__ == token or label == token:
                        return label
            return None
        return getattr(target, "__label__", None)

    def _edge_endpoints(
        self,
        edge_schema: EdgeTypeSchema,
        stored: tuple[list[str], list[str]] | None,
    ) -> tuple[list[str], list[str]]:
        """Endpoints to declare an edge type with, given what is stored.

        A new edge type gets the models' endpoints. An existing one keeps its
        stored lists when they already admit every endpoint the models name
        (re-declaring them is then a no-op); uni-db cannot widen an edge
        type's endpoints in place, so a model that adds one is refused.
        """
        if stored is None:
            return edge_schema.from_labels, edge_schema.to_labels
        stored_from, stored_to = stored
        missing_from = sorted(set(edge_schema.from_labels) - set(stored_from))
        missing_to = sorted(set(edge_schema.to_labels) - set(stored_to))
        if missing_from or missing_to:
            model = self._edge_models.get(edge_schema.name)
            raise SchemaError(
                f"sync_schema: edge type {edge_schema.name!r} is stored with "
                f"from={stored_from} to={stored_to}; the registered models also "
                f"connect from={missing_from} to={missing_to}. uni-db cannot add "
                "endpoints to an existing edge type: drop the edge type and "
                "sync again, or use another edge type name.",
                model,
            )
        return list(stored_from), list(stored_to)

    def _declare(
        self,
        builder: Any,
        schema: DatabaseSchema,
        stored_edges: dict[str, tuple[list[str], list[str]]],
    ) -> Any:
        """Stage every label, edge type, property, index and constraint.

        Existing labels and edge types are declared too: an unchanged
        declaration is a no-op in the engine, and a new property, index or
        constraint on an existing label is added. Returns the builder to
        ``apply()`` once, so the whole sync is one atomic schema change.
        """
        for label, label_schema in schema.labels.items():
            lb = builder.label(label)
            for prop in label_schema.properties.values():
                where = f"{label}.{prop.name}"
                model = self._node_models.get(label)
                try:
                    # property()/property_nullable() parse "vector:N", so a
                    # `Vector[N] | None` field becomes a nullable vector column.
                    if prop.nullable:
                        lb = lb.property_nullable(prop.name, prop.data_type)
                    else:
                        lb = lb.property(prop.name, prop.data_type)
                    cfg = _index_config(prop)
                    if cfg is not None:
                        lb = lb.index(prop.name, cfg)
                    if prop.unique:
                        lb = lb.unique([prop.name])
                except Exception as e:
                    raise SchemaError(
                        f"sync_schema: cannot declare {where}: {e}", model
                    ) from e
            builder = lb.done()

        for edge_type, edge_schema in schema.edge_types.items():
            from_labels, to_labels = self._edge_endpoints(
                edge_schema, stored_edges.get(edge_type)
            )
            eb = builder.edge_type(edge_type, from_labels, to_labels)
            for prop in edge_schema.properties.values():
                try:
                    if prop.nullable:
                        eb = eb.property_nullable(prop.name, prop.data_type)
                    else:
                        eb = eb.property(prop.name, prop.data_type)
                    if prop.unique:
                        eb = eb.unique([prop.name])
                except Exception as e:
                    raise SchemaError(
                        f"sync_schema: cannot declare {edge_type}.{prop.name}: {e}",
                        self._edge_models.get(edge_type),
                    ) from e
            builder = eb.done()
        return builder

    def _apply_failed(self, schema: DatabaseSchema, e: Exception) -> SchemaError:
        names = sorted(schema.labels) + sorted(schema.edge_types)
        models = list(self._node_models.values()) + list(self._edge_models.values())
        return SchemaError(
            f"sync_schema failed; nothing was applied (labels and edge types: "
            f"{', '.join(names)}): {e}",
            models[0] if len(models) == 1 else None,
        )

    def apply_to_database(self, db: uni_db.Uni) -> None:
        """Apply the generated schema to a database in one atomic change.

        Declares every registered label and edge type, new or existing, with
        all of their properties, indexes (btree, hash, bitmap, inverted,
        fulltext, vector, sparse) and UNIQUE constraints, then applies once.
        Re-syncing an unchanged model changes nothing. Additive only: it
        never drops anything.

        Raises:
            SchemaError: The schema could not be applied (a type conflict
                with the stored schema, an index the column cannot hold, a
                UNIQUE constraint existing rows already break, a read-only
                database, ...). Nothing of the sync is applied; the uni-db
                exception is chained as ``__cause__``.
        """
        schema = self.generate()
        stored: dict[str, tuple[list[str], list[str]]] = {}
        for edge_type in schema.edge_types:
            info = db.get_edge_type_info(edge_type)
            if info is not None:
                stored[edge_type] = (
                    list(info.source_labels),
                    list(info.target_labels),
                )
        builder = self._declare(db.schema(), schema, stored)
        try:
            builder.apply()
        except Exception as e:
            raise self._apply_failed(schema, e) from e

    async def async_apply_to_database(self, db: uni_db.AsyncUni) -> None:
        """Apply the generated schema to an async database.

        Async variant of :meth:`apply_to_database`, with the same contract.
        """
        schema = self.generate()
        stored: dict[str, tuple[list[str], list[str]]] = {}
        for edge_type in schema.edge_types:
            info = await db.get_edge_type_info(edge_type)
            if info is not None:
                stored[edge_type] = (
                    list(info.source_labels),
                    list(info.target_labels),
                )
        builder = self._declare(db.schema(), schema, stored)
        try:
            await builder.apply()
        except Exception as e:
            raise self._apply_failed(schema, e) from e


def _index_config(prop: PropertySchema) -> str | dict[str, Any] | None:
    """The ``LabelBuilder.index`` argument for a property's index, if any."""
    kind = prop.index_type
    if kind is None:
        return None
    if kind == "vector":
        return {"type": "vector", "metric": prop.metric or "l2"}
    if kind == "sparse":
        cfg: dict[str, Any] = {"type": "sparse"}
        if prop.data_type.startswith("sparse_vector:"):
            cfg["dimensions"] = int(prop.data_type.split(":")[1])
        return cfg
    if kind == "fulltext":
        return {"type": "fulltext", "tokenizer": prop.tokenizer or "standard"}
    # btree / hash / bitmap / inverted: the plain string form.
    return kind


def generate_schema(*models: type[UniNode] | type[UniEdge]) -> DatabaseSchema:
    """Generate a database schema from the given models."""
    generator = SchemaGenerator()
    generator.register(*models)
    return generator.generate()
