# SPDX-License-Identifier: Apache-2.0
# Copyright 2024-2026 Dragonscale Team

"""Async twins of ``test_input_contract.py``: options honoured or refused."""

from __future__ import annotations

import pytest
import uni_db

from uni_pydantic import (
    AsyncUniSession,
    CypherInjectionError,
    Field,
    NotRegisteredError,
    QueryError,
    Relationship,
    SchemaError,
    UniEdge,
    UniNode,
    ValidationError,
)


class AItem(UniNode):
    __label__ = "AItem"
    name: str
    rank: int = 0


class ABook(UniNode):
    __label__ = "ABook"
    title: str


class AAuthor(UniNode):
    __label__ = "AAuthor"
    name: str
    books: list[ABook] = Relationship("A_WROTE", eager=True)


class AWrote(UniEdge):
    __edge_type__ = "A_WROTE_ON"
    year: int


class AWriter(UniNode):
    __label__ = "AWriter"
    name: str
    works: list[tuple[ABook, AWrote]] = Relationship("A_WROTE_ON", edge_model=AWrote)


class AAccount(UniNode):
    __label__ = "AAccount"
    email: str = Field(unique=True)


async def _seed_items(s, n=3):
    s.register(AItem)
    await s.sync_schema()
    for i in range(n):
        s.add(AItem(name=f"i{i}", rank=i))
    await s.commit()


async def _seed_author(s):
    s.register(AAuthor, ABook)
    await s.sync_schema()
    a, b = AAuthor(name="a"), ABook(title="t")
    s.add_all([a, b])
    await s.commit()
    await s.create_edge(a, "A_WROTE", b)
    s._identity_map.clear()
    return a


@pytest.mark.asyncio
class TestAsyncQueryScope:
    async def test_delete_honours_limit(self, async_session):
        await _seed_items(async_session)
        assert await async_session.query(AItem).limit(1).delete() == 1
        assert await async_session.query(AItem).count() == 2

    async def test_update_honours_limit(self, async_session):
        await _seed_items(async_session)
        q = async_session.query(AItem).order_by("rank").limit(1)
        assert await q.update(name="x") == 1
        names = sorted(i.name for i in await async_session.query(AItem).all())
        assert names == ["i1", "i2", "x"]

    async def test_delete_with_traversal_refused(self, async_session):
        await _seed_items(async_session)
        with pytest.raises(QueryError, match="traverse"):
            await async_session.query(AItem).traverse("NEXT").delete()

    async def test_count_honours_limit(self, async_session):
        await _seed_items(async_session, 5)
        assert await async_session.query(AItem).limit(2).count() == 2
        assert await async_session.query(AItem).skip(4).count() == 1


@pytest.mark.asyncio
class TestAsyncEager:
    async def test_eager_true_loads_on_async_query(self, async_session):
        await _seed_author(async_session)
        a = await async_session.query(AAuthor).one()
        assert [b.title for b in a.books] == ["t"]

    async def test_eager_true_honoured_by_async_get(self, async_session):
        a0 = await _seed_author(async_session)
        a = await async_session.get(AAuthor, vid=a0.vid)
        assert [b.title for b in a.books] == ["t"]

    async def test_edge_model_eager_load(self, async_session):
        s = async_session
        s.register(AWriter, ABook, AWrote)
        await s.sync_schema()
        w, b = AWriter(name="w"), ABook(title="t")
        s.add_all([w, b])
        await s.commit()
        await s.create_edge(w, "A_WROTE_ON", b, AWrote(year=2022))
        s._identity_map.clear()
        got = await s.query(AWriter).eager_load("works").one()
        assert [(n.title, e.year) for n, e in got.works] == [("t", 2022)]

    async def test_unregistered_target_raises(self, async_db):
        s = AsyncUniSession(async_db)
        await _seed_author(s)
        s2 = AsyncUniSession(async_db)
        s2.register(AAuthor)
        with pytest.raises(NotRegisteredError, match="ABook"):
            await s2.query(AAuthor).one()


@pytest.mark.asyncio
class TestAsyncSyncSchema:
    async def test_unique_rejects_duplicate(self, async_session):
        s = async_session
        s.register(AAccount)
        await s.sync_schema()
        s.add(AAccount(email="e"))
        await s.commit()
        s.add(AAccount(email="e"))
        with pytest.raises(uni_db.UniConstraintError):
            await s.commit()

    async def test_sync_adds_property_and_index_to_existing_label(self, async_db):
        class V1(UniNode):
            __label__ = "AEvolving"
            name: str

        class V2(UniNode):
            __label__ = "AEvolving"
            name: str = Field(index="btree")
            age: int | None = None

        s1 = AsyncUniSession(async_db)
        s1.register(V1)
        await s1.sync_schema()
        s2 = AsyncUniSession(async_db)
        s2.register(V2)
        await s2.sync_schema()
        info = await async_db.get_label_info("AEvolving")
        assert "age" in {p.name for p in info.properties}
        assert [i.properties for i in info.indexes] == [["name"]]

    async def test_sync_is_idempotent(self, async_session):
        s = async_session
        s.register(AAccount, AWriter, ABook, AWrote)
        await s.sync_schema()
        before = s.db.metrics().schema_version
        await s.sync_schema()
        assert s.db.metrics().schema_version == before

    async def test_sync_failure_is_atomic(self, async_db):
        class V1(UniNode):
            __label__ = "AConflicted"
            n: str

        class V2(UniNode):
            __label__ = "AConflicted"
            n: int

        class Good(UniNode):
            __label__ = "AGood"
            name: str

        s1 = AsyncUniSession(async_db)
        s1.register(V1)
        await s1.sync_schema()
        s = AsyncUniSession(async_db)
        s.register(Good, V2)
        with pytest.raises(SchemaError):
            await s.sync_schema()
        assert not await async_db.label_exists("AGood")

    async def test_unfit_row_raises_validation_error(self, async_session):
        s = async_session
        # No sync_schema: the label is schemaless, so a row may lack a field
        # the model requires.
        s.register(AItem)
        tx = await s.db.session().tx()
        await tx.execute("CREATE (:AItem {rank: 1})")
        await tx.commit()
        with pytest.raises(ValidationError, match="AItem"):
            await s.query(AItem).all()


# Async twins of ``TestEdgeNamesAreIdentifiers``.


class APeer(UniNode):
    __label__ = "APeer"
    name: str


class AVouches(UniEdge):
    __edge_type__ = "A_VOUCHES"
    __from__ = APeer
    __to__ = APeer
    weight: int = 0


_A_INJECTED_TYPE = "KNOWS]->(x) DETACH DELETE x //"


async def _apeer_count(db) -> int:
    rows = await db.session().query("MATCH (p:APeer) RETURN count(p) AS c")
    return rows[0]["c"]


class TestAsyncEdgeNamesAreIdentifiers:
    async def _pair(self, async_db):
        s = AsyncUniSession(async_db)
        s.register(APeer, AVouches)
        await s.sync_schema()
        a, b = APeer(name="a"), APeer(name="b")
        s.add_all([a, b])
        await s.commit()
        return s, a, b

    async def test_edge_type_injection_is_refused(self, async_db):
        s, a, b = await self._pair(async_db)
        with pytest.raises(CypherInjectionError, match="edge type"):
            await s.create_edge(a, _A_INJECTED_TYPE, b)
        with pytest.raises(CypherInjectionError, match="edge type"):
            await s.update_edge(a, _A_INJECTED_TYPE, b, {"w": 1})
        with pytest.raises(CypherInjectionError, match="edge type"):
            await s.get_edge(a, _A_INJECTED_TYPE, b)
        with pytest.raises(CypherInjectionError, match="edge type"):
            await s.delete_edge(a, _A_INJECTED_TYPE, b)
        assert await _apeer_count(async_db) == 2

    async def test_property_key_injection_is_refused(self, async_db):
        s, a, b = await self._pair(async_db)
        await s.create_edge(a, "KNOWS", b)
        bad = "w = 1 WITH r MATCH (x) DETACH DELETE x SET r.w"
        with pytest.raises(CypherInjectionError, match="property"):
            await s.update_edge(a, "KNOWS", b, {bad: 2})
        with pytest.raises(CypherInjectionError, match="property"):
            await s.create_edge(a, "KNOWS", b, {bad: 2})
        assert await _apeer_count(async_db) == 2

    async def test_a_property_named_src_does_not_clobber_the_endpoint(self, async_db):
        s, a, b = await self._pair(async_db)
        await s.create_edge(a, "KNOWS", b, {"dst": 7})
        assert await s.update_edge(a, "KNOWS", b, {"src": 999}) == 1
        [edge] = await s.get_edge(a, "KNOWS", b)
        assert (edge["src"], edge["dst"]) == (999, 7)

    async def test_registered_edge_model_refuses_undeclared_keys(self, async_db):
        s, a, b = await self._pair(async_db)
        await s.create_edge(a, "A_VOUCHES", b, AVouches(weight=1))
        with pytest.raises(CypherInjectionError, match="not defined"):
            await s.update_edge(a, "A_VOUCHES", b, {"undeclared": 1})
        assert await s.update_edge(a, "A_VOUCHES", b, {"weight": 5}) == 1


class TestAsyncTransactionCreateEdgeTakesNoStrayKeywords:
    async def test_keyword_properties_are_refused(self, async_db):
        s = AsyncUniSession(async_db)
        s.register(APeer)
        await s.sync_schema()
        a, b = APeer(name="a"), APeer(name="b")
        s.add_all([a, b])
        await s.commit()
        async with await s.transaction() as tx:
            with pytest.raises(TypeError, match="since"):
                tx.create_edge(a, "KNOWS", b, since=2020)
        rows = await async_db.session().query(
            "MATCH ()-[r:KNOWS]->() RETURN count(r) AS c"
        )
        assert rows[0]["c"] == 0
