# SPDX-License-Identifier: Apache-2.0
# Copyright 2024-2026 Dragonscale Team

"""Integration tests for uni-pydantic with actual database."""

from datetime import date, datetime

import pytest
from pydantic import field_validator

from uni_pydantic import (
    Btic,
    BulkLoadError,
    Field,
    Relationship,
    UniEdge,
    UniNode,
    UniSession,
    Vector,
    after_create,
    before_create,
    before_delete,
)

# Skip all tests if uni_db is not available
pytestmark = pytest.mark.skipif(
    not pytest.importorskip("uni_db", reason="uni_db not available"),
    reason="uni_db not available",
)


class Person(UniNode):
    """Test person model."""

    __label__ = "Person"

    name: str
    age: int | None = None
    email: str = Field(unique=True, index="btree")
    created_at: datetime | None = None

    friends: list["Person"] = Relationship("FRIEND_OF", direction="both")

    @before_create
    def set_created_at(self):
        self.created_at = datetime.now()


class Company(UniNode):
    """Test company model."""

    __label__ = "Company"

    name: str = Field(index="btree", unique=True)
    founded: date | None = None


class FriendshipEdge(UniEdge):
    """Test friendship edge."""

    __edge_type__ = "FRIEND_OF"
    __from__ = Person
    __to__ = Person

    since: date


class TestSessionCRUD:
    """Tests for session CRUD operations."""

    def test_add_and_commit(self, session):
        """Test adding and committing a node."""
        session.register(Person)
        session.sync_schema()

        alice = Person(name="Alice", email="alice@test.com")
        session.add(alice)
        session.commit()

        assert alice.is_persisted
        assert alice.vid is not None

    def test_add_multiple(self, session):
        """Test adding multiple nodes."""
        session.register(Person)
        session.sync_schema()

        people = [
            Person(name="Alice", email="alice@test.com"),
            Person(name="Bob", email="bob@test.com"),
            Person(name="Charlie", email="charlie@test.com"),
        ]
        session.add_all(people)
        session.commit()

        for person in people:
            assert person.is_persisted

    def test_get_by_vid(self, session):
        """Test getting entity by vid."""
        session.register(Person)
        session.sync_schema()

        alice = Person(name="Alice", email="alice@test.com")
        session.add(alice)
        session.commit()

        found = session.get(Person, vid=alice.vid)
        assert found is not None
        assert found.name == "Alice"

    def test_get_by_property(self, session):
        """Test getting entity by property."""
        session.register(Person)
        session.sync_schema()

        alice = Person(name="Alice", email="alice@test.com")
        session.add(alice)
        session.commit()

        found = session.get(Person, email="alice@test.com")
        assert found is not None
        assert found.name == "Alice"

    def test_update_entity(self, session):
        """Test updating an entity."""
        session.register(Person)
        session.sync_schema()

        alice = Person(name="Alice", age=30, email="alice@test.com")
        session.add(alice)
        session.commit()

        alice.age = 31
        session.commit()

        # Refresh and verify
        session.refresh(alice)
        assert alice.age == 31

    def test_update_converts_vector_and_btic_values(self, session):
        """Regression: the dirty-update path resolved type hints with a bare
        `typing.get_type_hints`, which always raised NameError on UniNode's
        TYPE_CHECKING-only private-attr annotations; the swallowed error left
        `hints == {}`, so no value was converted and updating a `Vector` or
        `Btic` field failed with "cannot convert Python object of type ...".
        """

        class VecBticDoc(UniNode):
            title: str
            emb: Vector[2]
            when: Btic | None = None

        session.register(VecBticDoc)
        session.sync_schema()
        doc = VecBticDoc(title="a", emb=Vector[2]([1.0, 0.0]), when=Btic("2020"))
        session.add(doc)
        session.commit()

        doc.emb = Vector[2]([0.0, 1.0])
        doc.when = Btic("2021")
        session.commit()

        session.refresh(doc)
        assert doc.emb == Vector[2]([0.0, 1.0])
        assert doc.when == Btic("2021")

    def test_delete_entity(self, session):
        """Test deleting an entity."""
        session.register(Person)
        session.sync_schema()

        alice = Person(name="Alice", email="alice@test.com")
        session.add(alice)
        session.commit()

        vid = alice.vid
        session.delete(alice)
        session.commit()

        found = session.get(Person, vid=vid)
        assert found is None


class TestContextManager:
    """Tests for session context manager."""

    def test_session_context_manager(self, db):
        """Test session works as context manager."""
        with UniSession(db) as session:
            session.register(Person)
            session.sync_schema()

            alice = Person(name="Alice", email="alice@test.com")
            session.add(alice)
            session.commit()

            assert alice.is_persisted

    def test_session_close(self, db):
        """Test session close clears pending state."""
        session = UniSession(db)
        session.register(Person)
        session.sync_schema()

        alice = Person(name="Alice", email="alice@test.com")
        session.add(alice)
        assert len(session._pending_new) == 1

        session.close()
        assert len(session._pending_new) == 0


class TestEdgeCRUD:
    """Tests for edge CRUD operations."""

    def test_create_and_get_edge(self, session):
        """Test creating and retrieving an edge."""
        session.register(Person)
        session.sync_schema()

        alice = Person(name="Alice", email="alice@test.com")
        bob = Person(name="Bob", email="bob@test.com")
        session.add_all([alice, bob])
        session.commit()

        session.create_edge(alice, "FRIEND_OF", bob, {"since": date.today()})
        session._db.flush()

        edges = session.get_edge(alice, "FRIEND_OF", bob)
        assert len(edges) >= 1

    def test_delete_edge(self, session):
        """Test deleting an edge."""
        session.register(Person)
        session.sync_schema()

        alice = Person(name="Alice", email="alice@test.com")
        bob = Person(name="Bob", email="bob@test.com")
        session.add_all([alice, bob])
        session.commit()

        session.create_edge(alice, "FRIEND_OF", bob)
        session._db.flush()

        count = session.delete_edge(alice, "FRIEND_OF", bob)
        assert count >= 1

    def test_update_edge(self, session):
        """Test updating edge properties."""
        session.register(Person)
        session.sync_schema()

        alice = Person(name="Alice", email="alice@test.com")
        bob = Person(name="Bob", email="bob@test.com")
        session.add_all([alice, bob])
        session.commit()

        session.create_edge(alice, "FRIEND_OF", bob, {"strength": 0.5})
        session._db.flush()

        count = session.update_edge(alice, "FRIEND_OF", bob, {"strength": 0.9})
        assert count >= 1


class TestBulkAdd:
    """Tests for bulk add operations."""

    def test_bulk_add(self, session):
        """Test bulk adding entities."""
        session.register(Person)
        session.sync_schema()

        people = [
            Person(name=f"Person{i}", email=f"person{i}@test.com") for i in range(10)
        ]

        vids = session.bulk_add(people)
        assert len(vids) == 10

        for person in people:
            assert person.is_persisted
            assert person.vid is not None

    def test_bulk_add_empty(self, session):
        """Test bulk add with empty list."""
        vids = session.bulk_add([])
        assert vids == []

    def test_bulk_add_is_one_load(self, session):
        """Every label goes into one load and one commit, so a failure can
        never leave an earlier label applied behind a retry-inviting error."""
        session.register(Person, Company)
        session.sync_schema()
        recorder = _RecordingDbSession(session._db_session)
        session._db_session = recorder
        entities = [Person(name=f"P{i}", email=f"p{i}@test.com") for i in range(3)]
        entities += [Company(name=f"C{i}") for i in range(2)]
        vids = session.bulk_add(entities)
        assert len(vids) == 5
        assert recorder.commits == 1
        assert all(e.is_persisted for e in entities)

    @pytest.mark.parametrize(
        "exc_name",
        ["UniBulkCommitIncompleteError", "UniBulkCommitOutcomeUnknownError"],
    )
    def test_bulk_add_propagates_committed_outcomes(self, session, exc_name):
        """A load that reached (or may have reached) its commit point must not
        surface as BulkLoadError, which tells the caller to retry."""
        import uni_db

        exc = getattr(uni_db, exc_name)
        session.register(Person)
        session.sync_schema()
        session._db_session = _FailingDbSession(exc("committed; do not retry"))
        people = [Person(name="A", email="a@test.com")]
        with pytest.raises(exc):
            session.bulk_add(people)
        assert not people[0].is_persisted

    def test_bulk_add_runs_auto_embedding(self, db, session):
        """bulk_add goes through the bulk writer, which auto-embeds as a
        Cypher CREATE does: with no embedding runtime configured the load is
        refused (it used to store a NULL vector) and nothing is applied."""

        class EmbDoc(UniNode):
            __label__ = "EmbDoc"
            title: str
            content: str
            emb: Vector[4] | None = None

        (
            db.schema()
            .label("EmbDoc")
            .property("title", "string")
            .property("content", "string")
            .vector("emb", 4)
            .index(
                "emb",
                {
                    "type": "vector",
                    "algorithm": "flat",
                    "embedding": {
                        "alias": "embed/missing",
                        "source_properties": ["content"],
                    },
                },
            )
            .done()
            .apply()
        )
        session.register(EmbDoc)
        doc = EmbDoc(title="t", content="a b c")
        with pytest.raises(BulkLoadError, match="runtime not configured"):
            session.bulk_add([doc])
        assert not doc.is_persisted
        rows = db.session().query("MATCH (d:EmbDoc) RETURN count(d) AS n")
        assert rows[0]["n"] == 0

    def test_bulk_add_failure_before_commit_point_is_bulk_load_error(self, session):
        """Any other failure means "not applied": BulkLoadError."""
        session.register(Person)
        session.sync_schema()
        session._db_session = _FailingDbSession(RuntimeError("disk full"))
        with pytest.raises(BulkLoadError):
            session.bulk_add([Person(name="A", email="a@test.com")])


class _RecordingWriter:
    def __init__(self, writer, owner):
        self._writer = writer
        self._owner = owner

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return self._writer.__exit__(*exc)

    def insert_vertices(self, label, rows):
        return self._writer.insert_vertices(label, rows)

    def commit(self):
        self._owner.commits += 1
        return self._writer.commit()


class _RecordingDbSession:
    """Wraps a real session, counting bulk-writer commits."""

    def __init__(self, inner):
        self._inner = inner
        self.commits = 0

    def tx(self):
        tx = self._inner.tx()
        owner = self

        class _Builder:
            def __init__(self, builder):
                self._builder = builder

            def build(self):
                return _RecordingWriter(self._builder.build(), owner)

        class _Tx:
            def __enter__(self):
                tx.__enter__()
                return self

            def __exit__(self, *exc):
                return tx.__exit__(*exc)

            def bulk_writer(self):
                return _Builder(tx.bulk_writer())

            def commit(self):
                return tx.commit()

        return _Tx()


class _FailingDbSession:
    """A session whose bulk writer's commit raises `error`."""

    def __init__(self, error):
        self._error = error

    def tx(self):
        error = self._error

        class _Writer:
            def __enter__(self):
                return self

            def __exit__(self, *exc):
                return False

            def insert_vertices(self, label, rows):
                return list(range(len(rows)))

            def commit(self):
                raise error

        class _Tx:
            def __enter__(self):
                return self

            def __exit__(self, *exc):
                return False

            def bulk_writer(self):
                class _B:
                    def build(self):
                        return _Writer()

                return _B()

            def commit(self):
                return None

        return _Tx()


class TestQueryBuilder:
    """Tests for query builder with database."""

    def test_query_all(self, session):
        """Test querying all entities."""
        session.register(Person)
        session.sync_schema()

        people = [
            Person(name="Alice", email="alice@test.com"),
            Person(name="Bob", email="bob@test.com"),
        ]
        session.add_all(people)
        session.commit()

        results = session.query(Person).all()
        assert len(results) >= 2

    def test_query_filter(self, session):
        """Test querying with filter."""
        session.register(Person)
        session.sync_schema()

        alice = Person(name="Alice", age=30, email="alice@test.com")
        bob = Person(name="Bob", age=25, email="bob@test.com")
        session.add_all([alice, bob])
        session.commit()

        results = session.query(Person).filter_by(name="Alice").all()
        assert len(results) == 1
        assert results[0].name == "Alice"

    def test_query_first(self, session):
        """Test query first."""
        session.register(Person)
        session.sync_schema()

        alice = Person(name="Alice", email="alice@test.com")
        session.add(alice)
        session.commit()

        result = session.query(Person).first()
        assert result is not None
        assert result.name == "Alice"

    def test_query_count(self, session):
        """Test query count."""
        session.register(Person)
        session.sync_schema()

        people = [
            Person(name=f"Person{i}", email=f"person{i}@test.com") for i in range(5)
        ]
        session.add_all(people)
        session.commit()

        count = session.query(Person).count()
        assert count >= 5

    def test_query_exists(self, session):
        """Test query exists."""
        session.register(Person)
        session.sync_schema()

        alice = Person(name="Alice", email="alice@test.com")
        session.add(alice)
        session.commit()

        assert session.query(Person).filter_by(name="Alice").exists()
        assert not session.query(Person).filter_by(name="NonExistent").exists()

    def test_query_limit(self, session):
        """Test query with limit."""
        session.register(Person)
        session.sync_schema()

        people = [
            Person(name=f"Person{i}", email=f"person{i}@test.com") for i in range(10)
        ]
        session.add_all(people)
        session.commit()

        results = session.query(Person).limit(3).all()
        assert len(results) == 3


class TestSchemaSync:
    """Tests for schema synchronization."""

    def test_sync_creates_label(self, session):
        """Test sync creates label."""
        session.register(Person)
        session.sync_schema()

        assert session._db.label_exists("Person")

    def test_sync_creates_edge_type(self, session):
        """Test sync creates edge type."""
        session.register(Person, FriendshipEdge)
        session.sync_schema()

        assert session._db.edge_type_exists("FRIEND_OF")

    def test_sync_is_idempotent(self, session):
        """Test sync can be called multiple times."""
        session.register(Person)
        session.sync_schema()
        session.sync_schema()  # Should not error

        assert session._db.label_exists("Person")


class TestRelationships:
    """Tests for relationship operations."""

    def test_create_edge(self, session):
        """Test creating an edge between nodes."""
        session.register(Person)
        session.sync_schema()

        alice = Person(name="Alice", email="alice@test.com")
        bob = Person(name="Bob", email="bob@test.com")
        session.add_all([alice, bob])
        session.commit()

        session.create_edge(alice, "FRIEND_OF", bob, {"since": date.today()})
        session._db.flush()

        # Verify via Cypher
        results = session.cypher(
            "MATCH (a:Person)-[:FRIEND_OF]->(b:Person) "
            "WHERE a.name = 'Alice' RETURN b.name as name"
        )
        assert len(results) == 1
        assert results[0]["name"] == "Bob"


class TestTransaction:
    """Tests for transaction handling."""

    def test_transaction_commit(self, session):
        """Test transaction commit."""
        session.register(Person)
        session.sync_schema()

        with session.transaction() as tx:
            alice = Person(name="Alice", email="alice@test.com")
            tx.add(alice)

        assert alice.is_persisted

    def test_transaction_rollback_on_error(self, session):
        """Test transaction rollback on error."""
        session.register(Person)
        session.sync_schema()

        try:
            with session.transaction() as tx:
                alice = Person(name="Alice", email="alice@test.com")
                tx.add(alice)
                raise ValueError("Test error")
        except ValueError:
            pass

        # Alice should not be persisted due to rollback
        found = session.get(Person, email="alice@test.com")
        assert found is None

    def test_rollback_after_commit_keeps_committed_nodes(self, session):
        """An error after an explicit commit does not detach committed nodes."""
        session.register(Person)
        session.sync_schema()

        with pytest.raises(ValueError, match="after commit"):
            with session.transaction() as tx:
                alice = Person(name="Alice", email="alice@test.com")
                tx.add(alice)
                tx.commit()
                raise ValueError("after commit")

        assert alice.is_persisted
        assert alice.vid is not None
        found = session.get(Person, email="alice@test.com")
        assert found is alice


class TestLifecycleHooks:
    """Tests for lifecycle hooks."""

    def test_before_create_hook(self, session):
        """Test before_create hook is called."""
        session.register(Person)
        session.sync_schema()

        alice = Person(name="Alice", email="alice@test.com")
        assert alice.created_at is None

        session.add(alice)
        session.commit()

        # before_create should have set created_at
        assert alice.created_at is not None


class TestMultiVectorField:
    """Tests for list[Vector[N]] (multi-vector / ColBERT) OGM fields."""

    def test_list_vector_roundtrip(self, session):
        """A list[Vector[N]] field persists and retrieves as list[Vector[N]]."""

        class Article(UniNode):
            __label__ = "Article"
            title: str
            tokens: list[Vector[2]]

        session.register(Article)
        session.sync_schema()

        article = Article(
            title="A",
            tokens=[Vector[2]([1.0, 0.0]), Vector[2]([0.0, 1.0])],
        )
        session.add(article)
        session.commit()

        found = session.get(Article, vid=article.vid)
        assert found is not None
        assert len(found.tokens) == 2
        assert all(isinstance(v, Vector) for v in found.tokens)
        assert found.tokens[0].values == [1.0, 0.0]
        assert found.tokens[1].values == [0.0, 1.0]


class MapNode(UniNode):
    """Model exercising typed MAP<STRING, V> properties (issue #105)."""

    __label__ = "MapNode"

    name: str = Field(unique=True, index="btree")
    scores: dict[str, float] = {}
    nested: dict[str, list[int]] = {}


class TestTypedMapProperty:
    """OGM round-trip for `dict[str, V]` -> typed MAP<STRING, V>."""

    def test_typed_map_roundtrip(self, session):
        session.register(MapNode)
        session.sync_schema()

        n = MapNode(
            name="a",
            scores={"x": 1.5, "y": 2.25},
            nested={"k": [1, 2, 3], "m": [4]},
        )
        session.add(n)
        session.commit()

        found = session.get(MapNode, vid=n.vid)
        assert found is not None
        assert found.scores == {"x": 1.5, "y": 2.25}
        assert found.nested == {"k": [1, 2, 3], "m": [4]}


# ---------------------------------------------------------------------------
# Hydration must not silently drop rows
# ---------------------------------------------------------------------------


class FalsyThing(UniNode):
    """A model that is legitimately falsy when empty.

    Defining ``__bool__`` is ordinary Python, and nothing documents that a
    model may not. Every hydration path gated on ``if instance:`` drops such a
    row on the floor, so ``.all()`` silently returns fewer rows than matched.
    """

    __label__ = "FalsyThing"

    name: str
    count: int = 0

    def __bool__(self) -> bool:
        return self.count > 0


class PickyThing(UniNode):
    """A model whose validator legitimately rejects some stored data."""

    __label__ = "PickyThing"

    name: str

    @field_validator("name")
    @classmethod
    def _reject_bad(cls, v: str) -> str:
        if v == "bad":
            raise ValueError("name must not be 'bad'")
        return v


class BuggyThing(UniNode):
    """A model whose validator raises a *non*-validation error.

    Stands in for any defect inside hydration -- a broken type coercion, a
    typo'd attribute in ``_convert_db_values``, a raising ``@field_validator``.
    ``except Exception: return None`` cannot tell this apart from data that
    genuinely failed validation, so the bug is invisible and the row vanishes.
    """

    __label__ = "BuggyThing"

    name: str

    @field_validator("name")
    @classmethod
    def _boom(cls, v: str) -> str:
        if v == "boom":
            raise RuntimeError("hydration bug, not a validation failure")
        return v


def _raw_create(session, cypher: str) -> None:
    """Insert nodes bypassing the ORM, so model validation runs only on load."""
    tx = session._db_session.tx()
    tx.execute(cypher)
    tx.commit()


class TestHydrationDoesNotDropRows:
    def test_falsy_instance_is_not_dropped(self, session):
        session.register(FalsyThing)
        session.sync_schema()

        _raw_create(
            session,
            "CREATE (:FalsyThing {name: 'empty', count: 0}) "
            "CREATE (:FalsyThing {name: 'full', count: 3})",
        )

        found = session.query(FalsyThing).all()
        names = sorted(f.name for f in found)
        assert names == ["empty", "full"], (
            f"a validly hydrated but falsy model was dropped; got {names}"
        )

    def test_hydration_bug_is_not_swallowed(self, session):
        session.register(BuggyThing)
        session.sync_schema()

        _raw_create(
            session,
            "CREATE (:BuggyThing {name: 'ok'}) CREATE (:BuggyThing {name: 'boom'})",
        )

        # A RuntimeError from inside hydration is a defect, not a data problem.
        # Silently returning one row instead of two hides it completely.
        with pytest.raises(RuntimeError, match="hydration bug"):
            session.query(BuggyThing).all()

    def test_validation_failure_raises_instead_of_vanishing(self, session):
        from uni_pydantic import ValidationError as UniValidationError

        session.register(PickyThing)
        session.sync_schema()

        _raw_create(
            session,
            "CREATE (:PickyThing {name: 'good'}) CREATE (:PickyThing {name: 'bad'})",
        )

        # Genuinely invalid stored data fails the query, naming the label and
        # vid: skipping it shrank the result set (all() shorter than count()).
        with pytest.raises(UniValidationError, match="PickyThing") as exc:
            session.query(PickyThing).all()
        assert exc.value.vid is not None
        assert exc.value.__cause__ is not None

    def test_valid_rows_are_unaffected(self, session):
        """Inverse guard: narrowing the except must not break ordinary loads."""
        session.register(Person)
        session.sync_schema()

        session.add_all(
            [
                Person(name="Alice", email="alice@drop.test"),
                Person(name="Bob", email="bob@drop.test"),
            ]
        )
        session.commit()

        found = session.query(Person).all()
        assert sorted(p.name for p in found) == ["Alice", "Bob"]


# ---------------------------------------------------------------------------
# eager_load() must hydrate models, exactly as lazy loading does
# ---------------------------------------------------------------------------


class Author(UniNode):
    """Owner of both a to-many and a to-one relationship."""

    __label__ = "Author"

    name: str

    books: list["Book"] = Relationship("WROTE")
    bio: "Bio | None" = Relationship("HAS_BIO")


class Book(UniNode):
    __label__ = "Book"

    title: str


class Bio(UniNode):
    __label__ = "Bio"

    summary: str


class TestEagerLoadHydratesModels:
    """`_eager_load_relationships` cached raw result dicts.

    The lazy path (`_load_relationship`) routes rows through
    `_result_to_model` and honours `descriptor.is_list`; the eager path did
    neither. `RelationshipDescriptor.__get__` returns whatever is cached
    verbatim, so eager loading handed back `list[dict]` where lazy loading
    hands back `list[Model]` — and a to-one relationship came back as a list.

    This is worse on the async session, where `_load_relationship` *raises*
    and tells the caller to use `eager_load()`. There, the broken path is the
    only relationship path there is.
    """

    def _seed(self, session):
        session.register(Author, Book, Bio)
        session.sync_schema()

        author = Author(name="Ursula")
        book = Book(title="A Wizard of Earthsea")
        bio = Bio(summary="Wrote about wizards.")
        session.add_all([author, book, bio])
        session.commit()

        session.create_edge(author, "WROTE", book, {})
        session.create_edge(author, "HAS_BIO", bio, {})
        session._db.flush()
        return author

    def test_to_many_yields_models_not_dicts(self, session):
        self._seed(session)

        found = session.query(Author).eager_load("books").all()
        assert len(found) == 1
        books = found[0].books

        assert len(books) == 1
        assert isinstance(books[0], Book), (
            f"eager_load cached a raw {type(books[0]).__name__}; "
            "attribute access on it fails where lazy loading works"
        )
        # The symptom a user actually hits.
        assert books[0].title == "A Wizard of Earthsea"

    def test_to_one_yields_a_model_not_a_list(self, session):
        self._seed(session)

        found = session.query(Author).eager_load("bio").all()
        bio = found[0].bio

        assert not isinstance(bio, list), (
            "a to-one relationship must not come back as a list; "
            "`descriptor.is_list` was ignored"
        )
        assert isinstance(bio, Bio)
        assert bio.summary == "Wrote about wizards."

    def test_eager_and_lazy_agree(self, session):
        """The two paths must produce the same thing for the same data."""
        self._seed(session)

        eager = session.query(Author).eager_load("books").all()[0].books
        lazy = session.query(Author).all()[0].books

        assert [type(b) for b in eager] == [type(b) for b in lazy]
        assert [b.title for b in eager] == [b.title for b in lazy]

    def test_no_related_rows_is_still_well_typed(self, session):
        """Inverse guard: an author with nothing attached."""
        session.register(Author, Book, Bio)
        session.sync_schema()

        session.add(Author(name="Nobody"))
        session.commit()
        session._db.flush()

        found = session.query(Author).eager_load("books", "bio").all()
        assert found[0].books == []
        assert found[0].bio is None


class TestExplainAndProfileReachTheBuilder:
    """`UniSession.explain`/`.profile` must route through ``query_with()``.

    Both used to call ``self._db_session.explain(cypher)`` directly, but
    ``explain``/``profile`` are not on ``uni_db.Session`` at all -- they live on
    the ``SessionQueryBuilder`` that ``query_with()`` returns. Every call raised
    ``AttributeError: 'builtins.Session' object has no attribute 'explain'``.
    Nothing caught it because no test exercised either method.
    """

    def test_explain_returns_a_plan(self, session):
        out = session.explain("MATCH (n) RETURN n")
        assert out is not None

    def test_profile_returns_results_and_stats(self, session):
        result, stats = session.profile("MATCH (n) RETURN n")
        assert result is not None
        assert stats is not None


class TestCypherResultType:
    """`cypher(..., result_type=M)` hydrates nodes of `M`, and only those.

    The mapper only recognised node-shaped *dicts*, but a bare ``RETURN n``
    yields a ``uni_db.Node`` object -- so the documented use returned ``[]``.
    And a labelled map of another label was hydrated as that label's registered
    model, handing a ``Company`` back from a call typed ``list[Person]``.
    """

    def _setup(self, session):
        session.register(Person, Company)
        session.sync_schema()
        session.add(Company(name="Acme"))
        session.commit()

    def test_return_node_hydrates_result_type(self, session):
        self._setup(session)
        found = session.cypher("MATCH (c:Company) RETURN c", result_type=Company)
        assert len(found) == 1
        assert isinstance(found[0], Company)
        assert found[0].name == "Acme"
        assert found[0].is_persisted
        assert found[0]._session is session

    def test_node_of_other_label_is_not_coerced(self, session):
        self._setup(session)
        assert session.cypher("MATCH (c:Company) RETURN c", result_type=Person) == []

    def test_labelled_map_of_other_label_is_not_returned(self, session):
        self._setup(session)
        query = "RETURN {_label: 'Company', name: 'Acme'} AS c"
        assert session.cypher(query, result_type=Person) == []
        found = session.cypher(query, result_type=Company)
        assert [type(c) for c in found] == [Company]
        assert found[0].name == "Acme"

    def test_unlabelled_map_is_a_projection_of_result_type(self, session):
        self._setup(session)
        found = session.cypher("RETURN {name: 'Acme'} AS c", result_type=Company)
        assert [c.name for c in found] == ["Acme"]

    def test_node_column_is_found_after_scalar_columns(self, session):
        self._setup(session)
        found = session.cypher(
            "MATCH (c:Company) RETURN c.name AS name, c", result_type=Company
        )
        assert [c.name for c in found] == ["Acme"]


def test_repr_treats_id_zero_as_saved():
    """vid/eid 0 is a real id; `__repr__` used to test truthiness and say "unsaved"."""
    node = Company.from_properties({"name": "Acme"}, vid=0)
    assert "vid=0" in repr(node)
    edge = FriendshipEdge.from_properties(
        {"since": date(2020, 1, 1)}, eid=0, src_vid=0, dst_vid=1
    )
    assert "eid=0" in repr(edge)


class TestOptionalVectorField:
    """`Vector[N] | None` is a nullable vector column."""

    def test_optional_vector_saves_null_and_value(self, session):
        class Note(UniNode):
            __label__ = "Note"
            title: str
            emb: Vector[2] | None = Field(default=None, metric="cosine")

        session.register(Note)
        session.sync_schema()

        bare = Note(title="bare")
        full = Note(title="full", emb=Vector[2]([1.0, 0.0]))
        session.add_all([bare, full])
        session.commit()
        session._db.flush()

        assert session.get(Note, vid=bare.vid).emb is None
        assert session.get(Note, vid=full.vid).emb == Vector[2]([1.0, 0.0])

        # The vector index still serves queries when some rows are null.
        hits = session.query(Note).vector_search("emb", [1.0, 0.0], k=2).all()
        assert [h.title for h in hits] == ["full"]


class TestSparseVectorField:
    """`SparseVector[N]` fields persist and round-trip."""

    def test_sparse_vector_roundtrip(self, session):
        from uni_pydantic import SparseVector

        class Doc(UniNode):
            __label__ = "SparseDoc"
            title: str
            terms: SparseVector[100]

        session.register(Doc)
        session.sync_schema()

        doc = Doc(title="a", terms={3: 1.5, 7: 0.5})
        session.add(doc)
        session.commit()
        session._db.flush()

        found = session.get(Doc, vid=doc.vid)
        assert found is not None
        assert found.terms == SparseVector[100]([3, 7], [1.5, 0.5])

        hits = session.query(Doc).sparse_search("terms", {3: 1.0}, k=1).all()
        assert [h.title for h in hits] == ["a"]

    def test_sparse_vector_without_binding_raises(self, monkeypatch):
        from uni_pydantic import SparseVector, types
        from uni_pydantic.exceptions import TypeMappingError

        monkeypatch.setattr(types, "_PySparseVector", None)
        with pytest.raises(TypeMappingError, match="SparseVector"):
            types.python_to_db_value(SparseVector[10]([1], [1.0]), SparseVector[10])


class TestTransactionEdges:
    """Edges between nodes added in the same transaction."""

    def test_create_edge_on_pending_nodes(self, session):
        session.register(Person)
        session.sync_schema()

        with session.transaction() as tx:
            alice = Person(name="Alice", email="alice@test.com")
            bob = Person(name="Bob", email="bob@test.com")
            tx.add(alice)
            tx.add(bob)
            tx.create_edge(alice, "FRIEND_OF", bob)

        assert alice.is_persisted and bob.is_persisted
        session._db.flush()
        rows = session.cypher(
            "MATCH (a:Person)-[:FRIEND_OF]->(b:Person) RETURN a.name AS a, b.name AS b"
        )
        assert [(r["a"], r["b"]) for r in rows] == [("Alice", "Bob")]

    def test_create_edge_rejects_node_outside_transaction(self, session):
        from uni_pydantic import NotPersisted

        session.register(Person)
        session.sync_schema()

        with session.transaction() as tx:
            alice = Person(name="Alice", email="alice@test.com")
            tx.add(alice)
            stranger = Person(name="Stranger", email="s@test.com")
            with pytest.raises(NotPersisted):
                tx.create_edge(alice, "FRIEND_OF", stranger)

    def test_failed_commit_detaches_created_nodes(self, session):
        from uni_pydantic import TransactionError

        session.register(Person)

        class Refused(UniNode):
            __label__ = "Refused"
            name: str

            @before_create
            def refuse(self):
                raise RuntimeError("refused")

        session.register(Refused)
        session.sync_schema()

        alice = Person(name="Alice", email="alice@test.com")
        bob = Person(name="Bob", email="bob@test.com")
        with pytest.raises(TransactionError):
            with session.transaction() as tx:
                tx.add(alice)
                tx.add(bob)
                tx.add(Refused(name="r"))

        assert not alice.is_persisted
        assert not bob.is_persisted
        assert not any(v is alice or v is bob for v in session._identity_map.values())
        assert session.get(Person, email="alice@test.com") is None


class Guarded(UniNode):
    """A node whose deletion can be refused, to fail a commit part-way."""

    __label__ = "Guarded"

    name: str
    score: int = 0

    @before_delete
    def refuse_protected(self):
        if self.name == "protected":
            raise RuntimeError("deletion refused")


class TestAtomicCommit:
    """`UniSession.commit()` applies every pending change, or none."""

    def test_a_failing_change_leaves_nothing_written(self, session):
        session.register(Guarded)
        session.sync_schema()
        kept = Guarded(name="kept")
        protected = Guarded(name="protected")
        session.add_all([kept, protected])
        session.commit()

        # One insert, one update and a deletion that its hook refuses.
        fresh = Guarded(name="fresh")
        session.add(fresh)
        kept.score = 5
        session.delete(protected)
        with pytest.raises(RuntimeError, match="deletion refused"):
            session.commit()

        rows = session.cypher(
            "MATCH (g:Guarded) RETURN g.name AS name, g.score AS score ORDER BY name"
        )
        assert rows == [
            {"name": "kept", "score": 0},
            {"name": "protected", "score": 0},
        ]
        # The session still holds every change, for another commit.
        assert not fresh.is_persisted
        assert kept.is_dirty
        assert protected.is_persisted

    def test_a_failing_write_leaves_nothing_written(self, session):
        """The engine refusing one write (a unique violation) rolls back all."""
        session.register(Person)
        session.sync_schema()
        bob = Person(name="Bob", email="bob@test.com")
        session.add(bob)
        session.commit()

        alice = Person(name="Alice", email="alice@test.com")
        clash = Person(name="Clash", email="bob@test.com")
        session.add_all([alice, clash])
        bob.age = 41
        with pytest.raises(Exception):
            session.commit()

        rows = session.cypher(
            "MATCH (p:Person) RETURN p.name AS name, p.age AS age ORDER BY name"
        )
        assert rows == [{"name": "Bob", "age": None}]
        assert not alice.is_persisted
        assert not clash.is_persisted

    def test_after_hooks_run_only_once_committed(self, session):
        """A rolled-back commit runs no `after_create` hook."""
        seen: list[str] = []

        class Hooked(UniNode):
            __label__ = "Hooked"

            name: str

            @after_create
            def record(self):
                seen.append(self.name)

        session.register(Guarded, Hooked)
        session.sync_schema()
        protected = Guarded(name="protected")
        session.add(protected)
        session.commit()

        session.add(Hooked(name="h"))
        session.delete(protected)
        with pytest.raises(RuntimeError):
            session.commit()
        assert seen == []


class TestRefusedAssignment:
    """A refused assignment changes nothing, dirty tracking included."""

    @pytest.mark.parametrize("bad", [("age", "not a number"), ("nope", 1)])
    def test_a_refused_assignment_leaves_the_entity_committable(self, session, bad):
        class RefusedAuthor(UniNode):
            __label__ = "RefusedAuthor"
            name: str
            age: int = 0

        session.register(RefusedAuthor)
        session.sync_schema()
        author = RefusedAuthor(name="ann", age=30)
        session.add(author)
        session.commit()

        name, value = bad
        with pytest.raises(ValueError):
            setattr(author, name, value)
        assert not author.is_dirty, "the refused assignment changed nothing"

        author.name = "bea"
        assert author._dirty == {"name"}
        session.commit()
        rows = session.db.session().query(
            "MATCH (a:RefusedAuthor) RETURN a.name AS name, a.age AS age, keys(a) AS k"
        )
        (row,) = [r.to_dict() for r in rows]
        assert (row["name"], row["age"]) == ("bea", 30)
        assert "nope" not in row["k"]


class ImportedDoc(UniNode):
    """A model that keeps an imported document as it came."""

    __label__ = "ImportedDoc"

    name: str
    meta: dict = {}


class TestImportedDocuments:
    """The keys of a document never make it a node or a relationship."""

    @pytest.mark.parametrize(
        "meta",
        [
            {"id": 7, "type": "user", "x": 1},
            {"_id": 7, "_type": "user", "x": 1},
            {"_id": "7", "_labels": ["A"], "properties": {"x": 1}},
            {"eid": 1, "src": 2, "dst": 3, "x": 1},
        ],
    )
    def test_every_document_is_loaded_as_it_was_stored(self, session, meta):
        session.register(ImportedDoc)
        session.sync_schema()
        session.add(ImportedDoc(name="plain", meta={"a": 1}))
        session.add(ImportedDoc(name="document", meta=meta))
        session.commit()

        assert session.query(ImportedDoc).count() == 2
        found = {doc.name: doc.meta for doc in session.query(ImportedDoc).all()}
        assert found == {"plain": {"a": 1}, "document": meta}
