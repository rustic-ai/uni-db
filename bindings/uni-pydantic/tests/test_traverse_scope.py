# SPDX-License-Identifier: Apache-2.0
# Copyright 2024-2026 Dragonscale Team

"""Which node a builder step refers to once ``traverse()`` moved the query on.

``filter()``, ``filter_by()`` and ``order_by()`` name properties; after a
traversal the query has several nodes that could own them. Filters always went
to the start node and orderings to the last one, so a filter on the traversed
model compared a property its node does not have and matched nothing.

Every case runs on the sync and on the async builder.
"""

from __future__ import annotations

import pytest

from uni_pydantic import (
    FilterExpr,
    FilterOp,
    QueryError,
    Relationship,
    UniEdge,
    UniNode,
)
from uni_pydantic.exceptions import CypherInjectionError


class TBook(UniNode):
    __label__ = "TBook"
    title: str
    year: int = 0
    sequels: list[TBook] = Relationship("SEQUEL", direction="outgoing")
    publisher: TPublisher | None = Relationship("PUBLISHED_BY", direction="outgoing")


class TPublisher(UniNode):
    __label__ = "TPublisher"
    name: str


class TAuthor(UniNode):
    __label__ = "TAuthor"
    name: str
    age: int = 0
    books: list[TBook] = Relationship("WROTE", direction="outgoing")


class TWrote(UniEdge):
    __edge_type__ = "WROTE"
    __from__ = TAuthor
    __to__ = TBook
    year: int = 0


MODELS = (TBook, TPublisher, TAuthor)


def _nodes():
    """ann(30) wrote old(1990) and new(2020); bob(50) wrote mid(2000)."""
    ann, bob = TAuthor(name="ann", age=30), TAuthor(name="bob", age=50)
    old, new = TBook(title="old", year=1990), TBook(title="new", year=2020)
    mid = TBook(title="mid", year=2000)
    acme = TPublisher(name="acme")
    edges = [
        (ann, "WROTE", old),
        (ann, "WROTE", new),
        (bob, "WROTE", mid),
        (old, "SEQUEL", new),
        (new, "PUBLISHED_BY", acme),
    ]
    return [ann, bob, old, new, mid, acme], edges


@pytest.fixture(params=["sync", "async"])
def run(request):
    """``run(build, op="all", **kw)``: ``build(session)`` then ``op`` on it."""
    nodes, edges = _nodes()
    if request.param == "sync":
        session = request.getfixturevalue("session")
        session.register(*MODELS)
        session.sync_schema()
        session.add_all(nodes)
        session.commit()
        for edge in edges:
            session.create_edge(*edge)
        session.commit()
        return lambda build, op="all": getattr(build(session), op)()

    import asyncio

    import uni_db

    from uni_pydantic import AsyncUniSession

    loop = asyncio.new_event_loop()
    request.addfinalizer(loop.close)

    async def seed():
        s = AsyncUniSession(await uni_db.AsyncUni.temporary())
        s.register(*MODELS)
        await s.sync_schema()
        s.add_all(nodes)
        await s.commit()
        for edge in edges:
            await s.create_edge(*edge)
        await s.commit()
        return s

    session = loop.run_until_complete(seed())

    async def call(build, op):
        return await getattr(build(session), op)()

    return lambda build, op="all": loop.run_until_complete(call(build, op))


def _books(s):
    return s.query(TAuthor).traverse(TAuthor.books, TBook)


def _titles(nodes):
    return sorted(n.title for n in nodes)


def test_filter_on_the_traversed_model(run):
    assert _titles(run(lambda s: _books(s).filter(TBook.title == "new"))) == ["new"]
    assert _titles(run(lambda s: _books(s).filter(TBook.year > 1995))) == [
        "mid",
        "new",
    ]
    assert run(lambda s: _books(s).filter(TBook.year > 1995), "count") == 2
    assert not run(lambda s: _books(s).filter(TBook.year > 2050), "exists")
    assert run(lambda s: _books(s).filter(TBook.title == "mid"), "one").title == "mid"


def test_filter_by_after_traverse(run):
    assert _titles(run(lambda s: _books(s).filter_by(title="new"))) == ["new"]
    # Before the traversal it names the start's property.
    got = run(lambda s: s.query(TAuthor).filter_by(name="bob").traverse(TAuthor.books))
    assert _titles(got) == ["mid"]


def test_target_model_from_the_relationship(run):
    def books(s):
        return s.query(TAuthor).traverse(TAuthor.books)

    assert _titles(run(lambda s: books(s).filter(TBook.title == "new"))) == ["new"]
    assert _titles(run(lambda s: books(s).filter_by(title="new"))) == ["new"]
    with pytest.raises(CypherInjectionError, match="TBook"):
        run(lambda s: books(s).filter_by(name="ann"))


def test_filter_on_the_start_model_after_traverse(run):
    """A property of the start model still restricts the start."""
    assert _titles(run(lambda s: _books(s).filter(TAuthor.name == "ann"))) == [
        "new",
        "old",
    ]
    both = run(lambda s: _books(s).filter(TAuthor.age < 40).filter(TBook.year > 1995))
    assert _titles(both) == ["new"]


def test_two_nodes_of_one_model_go_by_position(run):
    def sequels(s, title):
        return (
            s.query(TBook).filter(TBook.title == title).traverse(TBook.sequels, TBook)
        )

    assert _titles(run(lambda s: sequels(s, "old"))) == ["new"]
    got = run(lambda s: sequels(s, "old").filter(TBook.title == "new"))
    assert _titles(got) == ["new"]
    assert run(lambda s: sequels(s, "old").filter(TBook.title == "old")) == []


def test_each_step_of_a_chain(run):
    def publishers(s):
        return (
            s.query(TAuthor)
            .filter_by(name="ann")
            .traverse(TAuthor.books)
            .filter_by(title="new")
            .traverse(TBook.publisher)
        )

    assert [p.name for p in run(publishers)] == ["acme"]
    got = run(lambda s: publishers(s).filter_by(name="acme"))
    assert [p.name for p in got] == ["acme"]
    assert run(lambda s: publishers(s).filter(TBook.title == "old")) == []


def test_order_by_goes_by_the_same_rule(run):
    def ordered(prop, descending=False):
        return [b.title for b in run(lambda s: _books(s).order_by(prop, descending))]

    assert ordered("year") == ["old", "mid", "new"]
    assert ordered(TBook.year, True) == ["new", "mid", "old"]
    # bob (50) wrote mid; ordering by the author puts it at either end.
    assert ordered(TAuthor.age)[-1] == "mid"
    assert ordered(TAuthor.age, True)[0] == "mid"
    before = run(
        lambda s: (
            s.query(TAuthor)
            .order_by("age", descending=True)
            .traverse(TAuthor.books, TBook)
        )
    )
    assert before[0].title == "mid"


def test_an_expression_without_a_model_goes_by_position(run):
    expr = FilterExpr("title", FilterOp.EQ, "new")
    assert _titles(run(lambda s: _books(s).filter(expr))) == ["new"]


def test_a_step_of_unknown_model(run):
    """An edge type alone does not say which model it reaches."""

    def step(s):
        return s.query(TBook).traverse("SEQUEL")

    # Only the unknown node can be an author, and names go by position.
    assert run(lambda s: step(s).filter(TAuthor.name == "x")) == []
    assert _titles(run(lambda s: step(s).filter_by(title="new"))) == ["new"]
    # The start is a book and the end may be one: not a guess to make.
    with pytest.raises(QueryError, match="target_model"):
        run(lambda s: step(s).filter(TBook.title == "new"))
    with pytest.raises(QueryError, match="target_model"):
        run(lambda s: step(s).order_by(TBook.title))


def test_a_model_the_query_does_not_have(run):
    with pytest.raises(QueryError, match="TPublisher"):
        run(lambda s: _books(s).filter(TPublisher.name == "acme"))
    with pytest.raises(QueryError, match="TBook"):
        run(lambda s: s.query(TAuthor).filter(TBook.title == "new"))
    # The relationship's own properties are not a node's.
    with pytest.raises(QueryError, match="TWrote"):
        run(lambda s: _books(s).filter(TWrote.year > 2000))


def test_eager_load_checks_the_node_the_query_has_reached(run):
    from uni_pydantic import RelationshipError

    with pytest.raises(RelationshipError, match="TBook"):
        run(lambda s: s.query(TAuthor).traverse(TAuthor.books).eager_load("books"))
