# SPDX-License-Identifier: Apache-2.0
# Copyright 2024-2026 Dragonscale Team

"""Every model and query option is honoured or refused, never silently dropped.

Each test here pins one input the OGM used to accept and then ignore: a
``Field``/``Relationship`` option nothing read, a ``sync_schema`` step that
skipped existing labels or swallowed errors, a query-builder setting the
generated Cypher left out, a row hydration that warned and dropped the row.
"""

from __future__ import annotations

import warnings
from typing import Any, ClassVar

import pytest
import uni_db

from uni_pydantic import (
    CypherInjectionError,
    Field,
    NotRegisteredError,
    QueryError,
    Relationship,
    RelationshipError,
    SchemaError,
    UniEdge,
    UniNode,
    UniSession,
    ValidationError,
    Vector,
    after_create,
    before_create,
    before_load,
)
from uni_pydantic.hooks import get_hooks


def _run(db, cypher, params=None):
    tx = db.session().tx()
    tx.execute(cypher, params or {})
    tx.commit()


def _rows(db, cypher, params=None):
    return [r.to_dict() for r in db.session().query(cypher, params or {})]


def _constraint_names(db):
    return sorted(c["name"] for c in db.session().query("SHOW CONSTRAINTS"))


# ---------------------------------------------------------------------------
# Verify-first items
# ---------------------------------------------------------------------------


class Item(UniNode):
    __label__ = "Item"
    name: str
    rank: int = 0


def _seed_items(session, n=3):
    session.register(Item)
    session.sync_schema()
    for i in range(n):
        session.add(Item(name=f"i{i}", rank=i))
    session.commit()


class TestDeleteUpdateHonourTheirScope:
    def test_delete_honours_limit(self, session):
        _seed_items(session)
        assert session.query(Item).limit(1).delete() == 1
        assert session.query(Item).count() == 2

    def test_delete_honours_order_by_and_skip(self, session):
        _seed_items(session, 4)
        deleted = session.query(Item).order_by("rank").skip(1).limit(2).delete()
        assert deleted == 2
        left = sorted(i.rank for i in session.query(Item).all())
        assert left == [0, 3]

    def test_update_honours_limit(self, session):
        _seed_items(session)
        assert session.query(Item).order_by("rank").limit(1).update(name="x") == 1
        names = sorted(i.name for i in session.query(Item).all())
        assert names == ["i1", "i2", "x"]

    def test_update_honours_order_by_descending(self, session):
        _seed_items(session)
        session.query(Item).order_by("rank", descending=True).limit(1).update(name="t")
        top = session.query(Item).filter_by(name="t").one()
        assert top.rank == 2

    def test_delete_with_traversal_refused(self, session):
        _seed_items(session)
        with pytest.raises(QueryError, match="traverse"):
            session.query(Item).traverse("NEXT").delete()
        with pytest.raises(QueryError, match="traverse"):
            session.query(Item).traverse("NEXT").update(name="x")

    def test_delete_with_search_refused(self, session):
        _seed_items(session)
        q = session.query(Item).vector_search("name", [0.1], k=1)
        with pytest.raises(QueryError, match="search"):
            q.delete()
        with pytest.raises(QueryError, match="search"):
            q.update(name="x")

    def test_delete_honours_timeout(self, session):
        session.register(Item)
        session.sync_schema()
        _run(
            session.db, "UNWIND range(1, 5000) AS i CREATE (:Item {name: 'x', rank: i})"
        )
        q = session.query(Item).order_by("rank")
        with pytest.raises(uni_db.UniTimeoutError):
            q.timeout(1e-9).delete()
        assert session.query(Item).count() == 5000
        assert q.timeout(60.0).max_memory(1 << 30).delete() == 5000


class AliasNode(UniNode):
    __label__ = "AliasNode"
    n: str = Field(alias="name")


class TestAlias:
    def test_alias_field_round_trips(self, session):
        session.register(AliasNode)
        session.sync_schema()
        session.add(AliasNode(name="x"))
        session.commit()
        with warnings.catch_warnings():
            warnings.simplefilter("error")
            rows = session.query(AliasNode).all()
        assert [r.n for r in rows] == ["x"]


# ---------------------------------------------------------------------------
# Field / Relationship options refused at class definition
# ---------------------------------------------------------------------------


class TestFieldRefusals:
    def test_tokenizer_without_fulltext_refused(self):
        with pytest.raises(SchemaError, match="tokenizer"):
            Field(tokenizer="whitespace")

    def test_unknown_tokenizer_refused(self):
        with pytest.raises(SchemaError, match="english"):
            Field(index="fulltext", tokenizer="english")

    def test_generated_refused(self):
        with pytest.raises(SchemaError, match="generated"):

            class G(UniNode):
                total: int = Field(generated="a + b")

    def test_invalid_index_refused(self):
        with pytest.raises(SchemaError, match="btre"):
            Field(index="btre")  # type: ignore[arg-type]

    def test_invalid_metric_refused(self):
        with pytest.raises(SchemaError, match="euclid"):
            Field(index="vector", metric="euclid")  # type: ignore[arg-type]

    def test_metric_with_a_non_vector_index_refused(self):
        with pytest.raises(SchemaError, match="metric"):
            Field(index="btree", metric="l2")

    def test_metric_on_a_non_vector_field_refused(self):
        with pytest.raises(SchemaError, match="metric"):

            class M(UniNode):
                title: str = Field(metric="cosine")

    def test_metric_on_a_vector_field_accepted(self):
        class V(UniNode):
            emb: Vector[4] = Field(metric="cosine")

        assert "emb" in V.model_fields

    def test_index_on_edge_field_refused(self):
        with pytest.raises(SchemaError, match="index"):

            class E(UniEdge):
                weight: float = Field(index="btree")

    def test_metric_on_edge_field_refused(self):
        with pytest.raises(SchemaError, match="index"):

            class E2(UniEdge):
                emb: Vector[4] = Field(metric="l2")

    def test_unique_on_edge_field_accepted(self):
        class E3(UniEdge):
            ref: str = Field(unique=True)

        assert "ref" in E3.model_fields


class TestRelationshipRefusals:
    def test_cascade_delete_false_refused(self):
        with pytest.raises(SchemaError, match="cascade_delete"):
            Relationship("X", cascade_delete=False)

    def test_cascade_delete_true_deprecated(self):
        with pytest.warns(DeprecationWarning, match="cascade_delete"):
            Relationship("X", cascade_delete=True)

    def test_cascade_delete_omitted_is_silent(self):
        with warnings.catch_warnings():
            warnings.simplefilter("error")
            Relationship("X")

    def test_invalid_direction_refused(self):
        with pytest.raises(SchemaError, match="outgong"):
            Relationship("X", direction="outgong")  # type: ignore[arg-type]

    def test_relationship_on_edge_refused(self):
        with pytest.raises(SchemaError, match="Relationship"):

            class E(UniEdge):
                others: list[Item] = Relationship("X")

    def test_edge_model_must_be_an_edge(self):
        with pytest.raises(SchemaError, match="edge_model"):
            Relationship("X", edge_model=Item)  # type: ignore[arg-type]

    def test_edge_model_needs_a_tuple_annotation(self):
        class Rated(UniEdge):
            __edge_type__ = "RATED"
            stars: int

        with pytest.raises(SchemaError, match="tuple"):

            class Critic(UniNode):
                rated: list[Item] = Relationship("RATED", edge_model=Rated)

    def test_edge_model_edge_type_must_match(self):
        class Rated2(UniEdge):
            __edge_type__ = "RATED2"
            stars: int

        with pytest.raises(SchemaError, match="RATED2"):

            class Critic2(UniNode):
                rated: list[tuple[Item, Rated2]] = Relationship(
                    "OTHER", edge_model=Rated2
                )


class TestHookRefusals:
    def test_hook_on_edge_refused(self):
        with pytest.raises(SchemaError, match="hook"):

            class E(UniEdge):
                w: float = 0.0

                @after_create
                def log(self):
                    pass

    def test_before_load_instance_method_refused(self):
        with pytest.raises(SchemaError, match="before_load"):

            class N(UniNode):
                name: str

                @before_load
                def fix(self, props):
                    return props

    def test_before_load_classmethod_either_order_runs(self, session):
        calls = []

        class Loaded(UniNode):
            __label__ = "Loaded"
            name: str

            @before_load
            @classmethod
            def outer(cls, props):
                calls.append("outer")
                return props

        session.register(Loaded)
        session.sync_schema()
        session.add(Loaded(name="a"))
        session.commit()
        session._identity_map.clear()
        session.query(Loaded).all()
        assert calls == ["outer"]

    @pytest.mark.parametrize("method", ["_private", "__mangled", "_Dunder__"])
    def test_a_hook_runs_whatever_its_name(self, session, method):
        """The decorator makes a method a hook; its name says nothing."""
        calls = []

        def stamp(self):
            calls.append(self.name)

        class Named(UniNode):
            __label__ = "NamedHook"
            name: str
            locals()[method] = before_create(stamp)

        session.register(Named)
        session.sync_schema()
        session.add(Named(name="a"))
        session.commit()
        assert calls == ["a"]

    @pytest.mark.parametrize("method", ["log", "_log"])
    def test_a_private_hook_is_refused_as_a_public_one(self, method):
        def hook(self, *_args):
            pass

        with pytest.raises(SchemaError, match="hook"):

            class E(UniEdge):
                w: float = 0.0
                locals()[method] = after_create(hook)

        with pytest.raises(SchemaError, match="before_load"):

            class N(UniNode):
                name: str
                locals()[method] = before_load(hook)

    def test_an_override_without_the_decorator_is_no_hook(self):
        class Parent(UniNode):
            name: str

            @before_create
            def _stamp(self):
                pass

        class Child(Parent):
            def _stamp(self):
                pass

        assert len(get_hooks(Parent, "_uni_before_create")) == 1
        assert get_hooks(Child, "_uni_before_create") == []

    def test_looking_for_hooks_evaluates_nothing(self):
        """A property, or an object that answers every name, is no hook."""
        read = []

        class Anything:
            def __getattr__(self, name):
                read.append(name)
                return True

        class Model(UniNode):
            name: str
            helper: ClassVar[Any] = Anything()

            @property
            def costly(self):
                read.append("costly")
                return 1

        read.clear()
        assert get_hooks(Model, "_uni_before_create") == []
        assert read == []


def test_not_tracked_error_deprecated():
    import uni_pydantic

    with pytest.warns(DeprecationWarning, match="NotTrackedError"):
        uni_pydantic.NotTrackedError  # noqa: B018
    from uni_pydantic import exceptions

    with pytest.warns(DeprecationWarning, match="NotTrackedError"):
        exceptions.NotTrackedError  # noqa: B018


# ---------------------------------------------------------------------------
# unique= / tokenizer=
# ---------------------------------------------------------------------------


class Account(UniNode):
    __label__ = "Account"
    email: str = Field(unique=True)


class Member(UniNode):
    __label__ = "Member"
    name: str


class MemberOf(UniEdge):
    __edge_type__ = "MEMBER_OF"
    __from__ = Member
    __to__ = Member
    ref: str = Field(unique=True)


class TestUnique:
    def test_unique_field_creates_constraint(self, db):
        s = UniSession(db)
        s.register(Account)
        s.sync_schema()
        assert "Account_email_unique" in _constraint_names(db)

    def test_unique_field_rejects_duplicate(self, db):
        s = UniSession(db)
        s.register(Account)
        s.sync_schema()
        s.add(Account(email="a@x"))
        s.commit()
        s.add(Account(email="a@x"))
        with pytest.raises(uni_db.UniConstraintError):
            s.commit()
        assert s.query(Account).count() == 1

    def test_unique_edge_field_rejects_duplicate(self, db):
        s = UniSession(db)
        s.register(Member, MemberOf)
        s.sync_schema()
        assert "MEMBER_OF_ref_unique" in _constraint_names(db)
        a, b = Member(name="a"), Member(name="b")
        s.add_all([a, b])
        s.commit()
        s.create_edge(a, "MEMBER_OF", b, MemberOf(ref="r"))
        with pytest.raises(uni_db.UniConstraintError):
            s.create_edge(b, "MEMBER_OF", a, MemberOf(ref="r"))

    def test_unique_added_to_populated_label_with_duplicates_refused(self, db):
        class AccountV1(UniNode):
            __label__ = "Acct"
            email: str

        class AccountV2(UniNode):
            __label__ = "Acct"
            email: str = Field(unique=True)

        s1 = UniSession(db)
        s1.register(AccountV1)
        s1.sync_schema()
        s1.add_all([AccountV1(email="dup"), AccountV1(email="dup")])
        s1.commit()

        s2 = UniSession(db)
        s2.register(AccountV2)
        with pytest.raises(SchemaError, match="Acct") as exc:
            s2.sync_schema()
        assert isinstance(exc.value.__cause__, uni_db.UniConstraintError)
        assert _constraint_names(db) == []

    def test_unique_sync_is_idempotent(self, db):
        s = UniSession(db)
        s.register(Account, Member, MemberOf)
        s.sync_schema()
        before = db.metrics().schema_version
        s.sync_schema()
        s2 = UniSession(db)
        s2.register(Account, Member, MemberOf)
        s2.sync_schema()
        assert db.metrics().schema_version == before


class Note(UniNode):
    __label__ = "Note"
    body: str = Field(index="fulltext", tokenizer="whitespace")


class NoteStd(UniNode):
    __label__ = "NoteStd"
    body: str = Field(index="fulltext")


class TestTokenizer:
    def test_tokenizer_reaches_the_index(self, db):
        s = UniSession(db)
        s.register(Note, NoteStd)
        s.sync_schema()
        s.add_all([Note(body="foo-bar baz"), NoteStd(body="foo-bar baz")])
        s.commit()
        db.flush()
        q = "CALL uni.fts.query($l, 'body', 'foo', 10) YIELD node RETURN count(*) AS c"
        std = _rows(db, q, {"l": "NoteStd"})[0]["c"]
        ws = _rows(db, q, {"l": "Note"})[0]["c"]
        # The standard tokenizer splits on punctuation, whitespace does not.
        assert (std, ws) == (1, 0)


def test_binding_refuses_unknown_tokenizer():
    db = uni_db.Uni.in_memory()
    with pytest.raises(ValueError, match="english"):
        (
            db.schema()
            .label("Doc")
            .property("body", "string")
            .index("body", {"type": "fulltext", "tokenizer": "english"})
            .apply()
        )


# ---------------------------------------------------------------------------
# sync_schema
# ---------------------------------------------------------------------------


class TestSyncSchema:
    def test_sync_adds_property_to_existing_label(self, db):
        class V1(UniNode):
            __label__ = "Evolving"
            name: str

        class V2(UniNode):
            __label__ = "Evolving"
            name: str
            age: int | None = None

        s1 = UniSession(db)
        s1.register(V1)
        s1.sync_schema()
        s1.add(V1(name="a"))
        s1.commit()

        s2 = UniSession(db)
        s2.register(V2)
        s2.sync_schema()
        info = db.get_label_info("Evolving")
        assert "age" in {p.name for p in info.properties}
        s2.add(V2(name="b", age=7))
        s2.commit()
        assert s2.query(V2).filter_by(name="b").one().age == 7

    def test_sync_adds_btree_index_to_existing_label(self, db):
        class V1(UniNode):
            __label__ = "Indexed"
            code: str

        class V2(UniNode):
            __label__ = "Indexed"
            code: str = Field(index="btree")

        s1 = UniSession(db)
        s1.register(V1)
        s1.sync_schema()
        s2 = UniSession(db)
        s2.register(V2)
        s2.sync_schema()
        info = db.get_label_info("Indexed")
        assert [i.properties for i in info.indexes] == [["code"]]

    def test_sync_failure_is_atomic(self, db):
        class V1(UniNode):
            __label__ = "Conflicted"
            n: str

        class V2(UniNode):
            __label__ = "Conflicted"
            n: int  # conflicts with the stored STRING

        class Good(UniNode):
            __label__ = "GoodLabel"
            name: str = Field(index="btree")

        s1 = UniSession(db)
        s1.register(V1)
        s1.sync_schema()
        s2 = UniSession(db)
        s2.register(Good, V2)
        with pytest.raises(SchemaError):
            s2.sync_schema()
        assert not db.label_exists("GoodLabel")

    def test_vector_or_sparse_index_on_the_wrong_type_refused(self):
        with pytest.raises(SchemaError, match="Vector"):

            class BadVec(UniNode):
                title: str = Field(index="vector")

        with pytest.raises(SchemaError, match="SparseVector"):

            class BadSparse(UniNode):
                title: str = Field(index="sparse")

    def test_sync_type_conflict_raises(self, db):
        class V1(UniNode):
            __label__ = "Typed"
            n: str

        class V2(UniNode):
            __label__ = "Typed"
            n: int

        s1 = UniSession(db)
        s1.register(V1)
        s1.sync_schema()
        s2 = UniSession(db)
        s2.register(V2)
        with pytest.raises(SchemaError, match="Typed"):
            s2.sync_schema()

    def test_sync_new_endpoint_on_existing_edge_type_raises(self, db):
        class A(UniNode):
            __label__ = "EpA"
            name: str

        class B(UniNode):
            __label__ = "EpB"
            name: str

        class L1(UniEdge):
            __edge_type__ = "EP_LINK"
            __from__ = A
            __to__ = A

        class L2(UniEdge):
            __edge_type__ = "EP_LINK"
            __from__ = (A, B)
            __to__ = A

        s1 = UniSession(db)
        s1.register(A, L1)
        s1.sync_schema()
        s2 = UniSession(db)
        s2.register(A, B, L2)
        with pytest.raises(SchemaError, match="EpB"):
            s2.sync_schema()

    def test_sync_read_only_reports_error(self, tmp_path):
        path = str(tmp_path / "ro")
        db = uni_db.UniBuilder.open(path).build()
        s = UniSession(db)
        s.register(Member)
        s.sync_schema()
        db.flush()
        del s
        db.shutdown()
        del db

        class MemberV2(UniNode):
            __label__ = "Member"
            name: str
            emb: Vector[4] | None = None

        ro = uni_db.UniBuilder.open(path).read_only().build()
        s2 = UniSession(ro)
        s2.register(MemberV2)
        with pytest.raises(SchemaError):
            s2.sync_schema()


# ---------------------------------------------------------------------------
# eager= and edge_model=
# ---------------------------------------------------------------------------


class Book(UniNode):
    __label__ = "Book"
    title: str


class Author(UniNode):
    __label__ = "Author"
    name: str
    books: list[Book] = Relationship("WROTE", eager=True)


class Wrote(UniEdge):
    __edge_type__ = "WROTE_ON"
    year: int


class Writer(UniNode):
    __label__ = "Writer"
    name: str
    works: list[tuple[Book, Wrote]] = Relationship("WROTE_ON", edge_model=Wrote)
    latest: tuple[Book, Wrote] | None = Relationship("WROTE_ON", edge_model=Wrote)


def _seed_author(session):
    session.register(Author, Book)
    session.sync_schema()
    a = Author(name="a")
    b = Book(title="t")
    session.add_all([a, b])
    session.commit()
    session.create_edge(a, "WROTE", b)
    session._identity_map.clear()
    return a


class TestEager:
    def test_eager_true_loads_on_query(self, session):
        _seed_author(session)
        a = session.query(Author).one()
        a._session = None
        assert [b.title for b in a.books] == ["t"]

    def test_eager_true_honoured_by_get(self, session):
        a0 = _seed_author(session)
        a = session.get(Author, vid=a0.vid)
        a._session = None
        assert [b.title for b in a.books] == ["t"]


class TestEdgeModel:
    def test_edge_model_returns_tuples(self, session):
        session.register(Writer, Book, Wrote)
        session.sync_schema()
        w, b = Writer(name="w"), Book(title="t")
        session.add_all([w, b])
        session.commit()
        session.create_edge(w, "WROTE_ON", b, Wrote(year=2020))
        works = w.works
        assert len(works) == 1
        node, edge = works[0]
        assert isinstance(node, Book) and node.title == "t"
        assert isinstance(edge, Wrote) and edge.year == 2020
        assert edge.src_vid == w.vid and edge.dst_vid == b.vid
        latest = w.latest
        assert latest is not None and latest[1].year == 2020

    def test_edge_model_eager_load(self, session):
        session.register(Writer, Book, Wrote)
        session.sync_schema()
        w, b = Writer(name="w"), Book(title="t")
        session.add_all([w, b])
        session.commit()
        session.create_edge(w, "WROTE_ON", b, Wrote(year=2021))
        session._identity_map.clear()
        got = session.query(Writer).eager_load("works").one()
        got._session = None
        assert [(n.title, e.year) for n, e in got.works] == [("t", 2021)]


# ---------------------------------------------------------------------------
# Exceptions
# ---------------------------------------------------------------------------


class TestExceptions:
    def test_unregistered_target_raises(self, db):
        s = UniSession(db)
        s.register(Author, Book)
        s.sync_schema()
        a, b = Author(name="a"), Book(title="t")
        s.add_all([a, b])
        s.commit()
        s.create_edge(a, "WROTE", b)

        s2 = UniSession(db)
        s2.register(Author)
        with pytest.raises(NotRegisteredError, match="Book"):
            s2.query(Author).one()

    def test_unfit_row_raises_validation_error(self, session):
        # No sync_schema: the label is schemaless, so a row may lack a field
        # the model requires.
        session.register(Item)
        _run(session.db, "CREATE (:Item {rank: 1})")
        with pytest.raises(ValidationError, match="Item"):
            session.query(Item).all()


# ---------------------------------------------------------------------------
# Query builder
# ---------------------------------------------------------------------------


class TestQueryBuilder:
    def test_count_honours_limit_skip(self, session):
        _seed_items(session, 5)
        assert session.query(Item).limit(2).count() == 2
        assert session.query(Item).skip(4).count() == 1
        assert session.query(Item).skip(1).limit(10).count() == 4
        assert session.query(Item).limit(0).count() == 0
        assert not session.query(Item).limit(0).exists()
        assert not session.query(Item).skip(5).exists()

    def test_count_honours_distinct(self, session):
        _seed_items(session, 2)
        # i0 -> i1 and i1 -> i1: two traversal rows, one distinct target.
        _run(
            session.db,
            "MATCH (a:Item {name: 'i0'}), (b:Item {name: 'i1'}) "
            "CREATE (a)-[:NEXT]->(b), (b)-[:NEXT]->(b)",
        )
        q = session.query(Item).traverse("NEXT", Item)
        assert q.count() == 2
        assert len(q.all()) == 2
        assert q.distinct().count() == 1
        assert len(q.distinct().all()) == 1

    def test_second_search_refused(self, session):
        q = session.query(Item).vector_search("name", [0.1], k=1)
        with pytest.raises(QueryError, match="search"):
            q.sparse_search("name", {1: 1.0})
        with pytest.raises(QueryError, match="search"):
            q.vector_search("name", [0.2], k=1)
        with pytest.raises(QueryError, match="search"):
            q.hybrid_search(fts="name", query_text="x")

    def test_traverse_with_search_refused(self, session):
        q = session.query(Item).vector_search("name", [0.1], k=1)
        with pytest.raises(QueryError, match="traverse"):
            q.traverse("NEXT")
        t = session.query(Item).traverse("NEXT")
        with pytest.raises(QueryError, match="traverse"):
            t.vector_search("name", [0.1], k=1)

    def test_eager_load_unknown_name_raises(self, session):
        with pytest.raises(RelationshipError, match="boks"):
            session.query(Author).eager_load("boks")

    def test_traversal_hydrates_the_target_model(self, session):
        _seed_author(session)
        books = session.query(Author).traverse(Author.books, Book).all()
        assert [type(b) for b in books] == [Book]


class Doc(UniNode):
    __label__ = "CDoc"
    title: str
    rank: int
    emb: Vector[2]


def _seed_docs(session):
    session.register(Doc)
    session.sync_schema()
    for i, v in enumerate([[1.0, 0.0], [0.9, 0.1], [0.8, 0.2], [0.0, 1.0]]):
        session.add(Doc(title=f"d{i}", rank=10 - i, emb=v))
    session.commit()
    session.db.flush()


class TestSearchModes:
    def test_search_limit_zero(self, session):
        _seed_docs(session)
        q = session.query(Doc).vector_search("emb", [1.0, 0.0], k=3)
        assert q.limit(0).all() == []

    def test_search_skip(self, session):
        _seed_docs(session)
        q = session.query(Doc).vector_search("emb", [1.0, 0.0], k=3)
        assert [d.title for d in q.all()] == ["d0", "d1", "d2"]
        assert [d.title for d in q.skip(1).all()] == ["d1", "d2"]

    def test_search_order_by(self, session):
        _seed_docs(session)
        q = session.query(Doc).vector_search("emb", [1.0, 0.0], k=3)
        assert [d.title for d in q.order_by("rank").all()] == ["d2", "d1", "d0"]

    def test_search_count(self, session):
        _seed_docs(session)
        q = session.query(Doc).vector_search("emb", [1.0, 0.0], k=3)
        assert q.count() == 3
        assert q.limit(2).count() == 2
        assert q.exists()


# ---------------------------------------------------------------------------
# Names spliced into Cypher are identifiers; values are bound parameters
# ---------------------------------------------------------------------------


class Peer(UniNode):
    __label__ = "Peer"
    name: str


class Vouches(UniEdge):
    __edge_type__ = "VOUCHES"
    __from__ = Peer
    __to__ = Peer
    weight: int = 0


_INJECTED_TYPE = "KNOWS]->(x) DETACH DELETE x //"


class TestEdgeNamesAreIdentifiers:
    @pytest.fixture
    def pair(self, db):
        s = UniSession(db)
        s.register(Peer, Vouches)
        s.sync_schema()
        a, b = Peer(name="a"), Peer(name="b")
        s.add_all([a, b])
        s.commit()
        return s, a, b

    def test_edge_type_injection_is_refused(self, db, pair):
        s, a, b = pair
        with pytest.raises(CypherInjectionError, match="edge type"):
            s.create_edge(a, _INJECTED_TYPE, b)
        with pytest.raises(CypherInjectionError, match="edge type"):
            s.update_edge(a, _INJECTED_TYPE, b, {"w": 1})
        with pytest.raises(CypherInjectionError, match="edge type"):
            s.get_edge(a, _INJECTED_TYPE, b)
        with pytest.raises(CypherInjectionError, match="edge type"):
            s.delete_edge(a, _INJECTED_TYPE, b)
        assert _rows(db, "MATCH (p:Peer) RETURN count(p) AS c") == [{"c": 2}]

    def test_property_key_injection_is_refused(self, db, pair):
        s, a, b = pair
        s.create_edge(a, "KNOWS", b)
        bad = "w = 1 WITH r MATCH (x) DETACH DELETE x SET r.w"
        with pytest.raises(CypherInjectionError, match="property"):
            s.update_edge(a, "KNOWS", b, {bad: 2})
        with pytest.raises(CypherInjectionError, match="property"):
            s.create_edge(a, "KNOWS", b, {bad: 2})
        assert _rows(db, "MATCH (p:Peer) RETURN count(p) AS c") == [{"c": 2}]

    def test_a_property_named_src_does_not_clobber_the_endpoint(self, db, pair):
        s, a, b = pair
        s.create_edge(a, "KNOWS", b, {"dst": 7})
        assert s.update_edge(a, "KNOWS", b, {"src": 999}) == 1
        [edge] = s.get_edge(a, "KNOWS", b)
        assert (edge["src"], edge["dst"]) == (999, 7)

    def test_registered_edge_model_refuses_undeclared_keys(self, pair):
        s, a, b = pair
        s.create_edge(a, "VOUCHES", b, Vouches(weight=1))
        with pytest.raises(CypherInjectionError, match="not defined"):
            s.update_edge(a, "VOUCHES", b, {"undeclared": 1})
        assert s.update_edge(a, "VOUCHES", b, {"weight": 5}) == 1

    def test_a_label_that_is_not_an_identifier_is_refused_at_definition(self):
        with pytest.raises(CypherInjectionError, match="label"):

            class Bad(UniNode):
                __label__ = "Bad) DETACH DELETE (n"
                name: str

        with pytest.raises(CypherInjectionError, match="edge type"):

            class BadEdge(UniEdge):
                __edge_type__ = "BAD TYPE"

        with pytest.raises(CypherInjectionError, match="edge type"):
            Relationship("R]-(x")


class TestBuilderTextIsNotInjectable:
    """Names and numbers the query builder writes into the Cypher text."""

    def test_a_filter_expression_on_an_invalid_property_is_refused(self):
        from uni_pydantic import FilterExpr, FilterOp

        with pytest.raises(CypherInjectionError, match="property"):
            FilterExpr("name = 'a' OR true //", FilterOp.EQ, 1)

    def test_a_name_ending_in_a_newline_is_refused(self):
        from uni_pydantic import FilterExpr, FilterOp

        with pytest.raises(CypherInjectionError, match="property"):
            FilterExpr("name\n", FilterOp.EQ, 1)
        with pytest.raises(CypherInjectionError, match="label"):

            class Bad(UniNode):
                __label__ = "Bad\n"
                name: str

    def test_a_filter_expression_is_refused_before_it_runs(self, db):
        s = UniSession(db)
        s.register(Peer)
        s.sync_schema()
        s.add_all([Peer(name="a"), Peer(name="b")])
        s.commit()
        from uni_pydantic import FilterExpr, FilterOp

        with pytest.raises(CypherInjectionError):
            s.query(Peer).filter(
                FilterExpr("name IS NULL OR n.name", FilterOp.EQ, "a")
            ).all()

    @pytest.mark.parametrize(
        "kwargs",
        [
            {"k": "1) MATCH (x) DETACH DELETE x //"},
            {"k": True},
            {"threshold": "0 OR true"},
        ],
    )
    def test_vector_search_numbers_must_be_numbers(self, db, kwargs):
        class Emb(UniNode):
            __label__ = "Emb"
            v: Vector[2]

        s = UniSession(db)
        s.register(Emb)
        with pytest.raises(QueryError, match="must be"):
            s.query(Emb).vector_search("v", [1.0, 0.0], **kwargs)

    @pytest.mark.parametrize(
        "kwargs",
        [
            {"k": "3"},
            {"method": "weighted", "alpha": "0.5}) MATCH (x) DETACH DELETE x //"},
            {"rrf_k": 1.5},
            {"over_fetch": "2"},
            {"method": "weighted", "weights": [1.0, "x"]},
        ],
    )
    def test_hybrid_search_numbers_must_be_numbers(self, db, kwargs):
        class HDoc(UniNode):
            __label__ = "HDoc"
            v: Vector[2]
            body: str

        s = UniSession(db)
        s.register(HDoc)
        with pytest.raises(QueryError, match="must be"):
            s.query(HDoc).hybrid_search(
                vector=("v", [1.0, 0.0]), fts="body", query_text="q", **kwargs
            )


class TestTransactionCreateEdgeTakesNoStrayKeywords:
    """``tx.create_edge`` used to accept ``**kwargs`` and drop them."""

    def test_keyword_properties_are_refused(self, db):
        s = UniSession(db)
        s.register(Peer)
        s.sync_schema()
        a, b = Peer(name="a"), Peer(name="b")
        s.add_all([a, b])
        s.commit()
        with s.transaction() as tx:
            with pytest.raises(TypeError, match="since"):
                tx.create_edge(a, "KNOWS", b, since=2020)
        assert _rows(db, "MATCH ()-[r:KNOWS]->() RETURN count(r) AS c") == [{"c": 0}]
