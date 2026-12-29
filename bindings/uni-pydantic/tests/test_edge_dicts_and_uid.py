# SPDX-License-Identifier: Apache-2.0
# Copyright 2024-2026 Dragonscale Team

"""A dict of edge properties is what the edge model makes of it.

`create_edge(a, "RATES", b, {"since": ...})` stored the dict as it was: a field
with a default stayed empty, and the commit was refused for it. The same holds
for every call that takes such a dict, in the sync and in the async session.

And `get(Model, uid=...)`: no query finds a node by its content id, so the
call says so.
"""

from __future__ import annotations

import inspect
from datetime import date
from typing import Any

import pytest
from pydantic import Field, ValidationError, field_validator, model_validator

from uni_pydantic import (
    AsyncUniSession,
    CypherInjectionError,
    QueryError,
    UniEdge,
    UniNode,
    UniSession,
)


class EdgeUser(UniNode):
    __label__ = "EdgeUser"
    name: str


class Rates(UniEdge):
    __edge_type__ = "RATES"
    __from__ = EdgeUser
    __to__ = EdgeUser

    since: date
    stars: int = Field(default=3, ge=1, le=5)
    note: str = "none"
    until: date | None = None

    @field_validator("note")
    @classmethod
    def _trimmed(cls, note: str) -> str:
        return note.strip()

    @model_validator(mode="after")
    def _in_order(self) -> Rates:
        if self.until is not None and self.until < self.since:
            raise ValueError("until is before since")
        return self


DAY = date(2020, 1, 2)
FULL = {"since": DAY, "stars": 3, "note": "none", "until": None}


async def _done(result: Any) -> Any:
    """The result of a call of the sync or the async session."""
    return await result if inspect.isawaitable(result) else result


@pytest.fixture(params=["sync", "async"])
async def rated(request):
    """A session with two stored users, and the users."""
    import uni_db

    if request.param == "sync":
        session: Any = UniSession(uni_db.Uni.temporary())
    else:
        session = AsyncUniSession(await uni_db.AsyncUni.temporary())
    session.register(EdgeUser, Rates)
    await _done(session.sync_schema())
    a, b = EdgeUser(name="a"), EdgeUser(name="b")
    session.add_all([a, b])
    await _done(session.commit())
    yield session, a, b
    session.close()


async def _create(session: Any, route: str, a: Any, b: Any, properties: Any) -> None:
    """Create a `RATES` edge by the session itself or in a transaction of it."""
    if route == "session":
        await _done(session.create_edge(a, "RATES", b, properties))
        return
    tx = await _done(session.begin())
    try:
        tx.create_edge(a, "RATES", b, properties)
    except BaseException:
        await _done(tx.rollback())
        raise
    await _done(tx.commit())


async def _stored(session: Any, a: Any, b: Any) -> list[dict[str, Any]]:
    edges = await _done(session.get_edge(a, "RATES", b, edge_model=Rates))
    return [edge.model_dump() for edge in edges]


ROUTES = pytest.mark.parametrize("route", ["session", "transaction"])


@ROUTES
async def test_a_dict_gets_the_defaults_of_the_model(rated, route):
    session, a, b = rated
    await _create(session, route, a, b, {"since": DAY})
    assert await _stored(session, a, b) == [FULL]


@ROUTES
async def test_a_dict_and_an_instance_store_the_same(rated, route):
    session, a, b = rated
    given = {"since": DAY, "stars": 5, "note": " good "}
    await _create(session, route, a, b, given)
    await _create(session, route, b, a, Rates(**given))
    stored = await _stored(session, a, b)
    assert stored == [FULL | {"stars": 5, "note": "good"}]
    assert stored == await _stored(session, b, a)


@ROUTES
@pytest.mark.parametrize(
    "properties",
    [
        None,
        {},
        {"stars": 4},
        {"since": 2020},
        {"since": DAY, "stars": 9},
        {"since": DAY, "until": date(2019, 1, 1)},
    ],
)
async def test_a_dict_the_model_refuses_stores_nothing(rated, route, properties):
    session, a, b = rated
    with pytest.raises(ValidationError):
        await _create(session, route, a, b, properties)
    assert await _stored(session, a, b) == []


@ROUTES
async def test_a_key_that_is_no_field_is_refused(rated, route):
    session, a, b = rated
    with pytest.raises(CypherInjectionError, match="not defined"):
        await _create(session, route, a, b, {"since": DAY, "undeclared": 1})
    assert await _stored(session, a, b) == []


async def test_a_type_without_a_model_keeps_the_dict(rated):
    session, a, b = rated
    await _done(session.create_edge(a, "KNOWS", b, {"weight": 2}))
    [edge] = await _done(session.get_edge(a, "KNOWS", b))
    assert edge["weight"] == 2
    assert set(edge) == {"weight", "_eid"}


async def test_the_dict_of_the_caller_is_not_changed(rated):
    session, a, b = rated
    given = {"since": DAY}
    await _done(session.create_edge(a, "RATES", b, given))
    assert given == {"since": DAY}


async def test_an_update_changes_only_what_it_names(rated):
    session, a, b = rated
    await _create(session, "session", a, b, {"since": DAY, "stars": 5})
    # `until` alone: the rule over both dates cannot be asked without `since`.
    changes = {"note": " later ", "until": date(2021, 1, 1)}
    assert await _done(session.update_edge(a, "RATES", b, changes)) == 1
    assert await _stored(session, a, b) == [
        {"since": DAY, "stars": 5, "note": "later", "until": date(2021, 1, 1)}
    ]


@pytest.mark.parametrize("changes", [{"stars": 0}, {"since": 2020}, {"since": None}])
async def test_an_update_refuses_what_the_field_refuses(rated, changes):
    session, a, b = rated
    await _create(session, "session", a, b, {"since": DAY})
    with pytest.raises(ValidationError):
        await _done(session.update_edge(a, "RATES", b, changes))
    assert await _stored(session, a, b) == [FULL]


async def test_a_node_is_not_looked_up_by_its_content_id(rated):
    session, a, _ = rated
    for keys in ({"uid": "0" * 64}, {"uid": "0" * 64, "vid": a.vid}):
        with pytest.raises(QueryError, match="vid=.*ext_id.*unique property"):
            await _done(session.get(EdgeUser, **keys))
