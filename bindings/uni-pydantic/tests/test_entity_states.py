# SPDX-License-Identifier: Apache-2.0
# Copyright 2024-2026 Dragonscale Team

"""Every state of an entity against every operation, on both sessions.

An entity is unsaved, pending (it waits in one session or transaction), clean,
changed, or to be deleted. Each test puts entities into a state, runs one
operation, and compares the stored rows and the entity with what the reference
says. Expected values are counts and the assigned values themselves.

The tests run once on ``UniSession`` and once on ``AsyncUniSession``; those at
the end need a second task and are async only. A task is stopped at a gate
inside the stand-in for the database, so events decide the order, not time.
"""

from __future__ import annotations

import asyncio
import gc
import inspect
from collections.abc import Callable
from typing import Any

import pytest
import uni_db

from uni_pydantic import (
    AsyncUniSession,
    BulkLoadError,
    Field,
    NotPersisted,
    Relationship,
    SessionError,
    TransactionError,
    UniNode,
    UniSession,
    after_create,
    after_delete,
    after_load,
    after_update,
    before_create,
    before_delete,
    before_load,
    before_update,
)

# A hang is a failure, not a stuck test run. No result depends on it.
WATCHDOG = 60.0


class Person(UniNode):
    __label__ = "StatePerson"

    name: str
    age: int | None = None
    tags: list[str] = []
    friends: list[Person] = Relationship("STATE_KNOWS")


class Account(UniNode):
    __label__ = "StateAccount"

    code: str = Field(unique=True)


class Hooks:
    """What the hooks of ``Hooked`` do, and which of them ran."""

    calls: list[str] = []
    # Hook names, or ``hook:entity name``, that raise.
    failing: set[str] = set()
    actions: dict[str, Callable[[Any], None]] = {}

    @classmethod
    def reset(cls) -> None:
        cls.calls.clear()
        cls.failing.clear()
        cls.actions.clear()

    @classmethod
    def ran(cls, hook: str, entity: Hooked) -> None:
        call = f"{hook}:{entity.name}"
        cls.calls.append(call)
        if hook in cls.actions:
            cls.actions[hook](entity)
        if hook in cls.failing or call in cls.failing:
            raise HookError(call)


class HookError(Exception):
    pass


class Hooked(UniNode):
    __label__ = "StateHooked"

    name: str
    age: int | None = None

    @before_create
    def on_before_create(self) -> None:
        Hooks.ran("before_create", self)

    @after_create
    def on_after_create(self) -> None:
        Hooks.ran("after_create", self)

    @before_update
    def on_before_update(self) -> None:
        Hooks.ran("before_update", self)

    @after_update
    def on_after_update(self) -> None:
        Hooks.ran("after_update", self)

    @before_delete
    def on_before_delete(self) -> None:
        Hooks.ran("before_delete", self)

    @after_delete
    def on_after_delete(self) -> None:
        Hooks.ran("after_delete", self)


class Computed(UniNode):
    __label__ = "StateComputed"

    first: str
    full: str | None = None

    @after_load
    def fill_full(self) -> None:
        self.full = f"computed {self.first}"


class Stripped(UniNode):
    __label__ = "StateStripped"

    name: str

    @classmethod
    @before_load
    def strip_name(cls, data: dict[str, Any]) -> dict[str, Any]:
        return {**data, "name": data["name"].strip()}


MODELS = (Person, Account, Hooked, Computed, Stripped)


async def done(value: Any) -> Any:
    """The result of a call on either session."""
    return await value if inspect.isawaitable(value) else value


async def refusal(call: Callable[[], Any]) -> Exception | None:
    """Run ``call``; the error it raised, or ``None``."""
    try:
        await done(call())
    except Exception as error:
        return error
    return None


class Env:
    """A database, and one session on it."""

    def __init__(self, db: Any, session_type: type) -> None:
        self.db = db
        self._session_type = session_type
        self.session = self.new_session()

    def new_session(self) -> Any:
        session = self._session_type(self.db)
        session.register(*MODELS)
        return session

    async def rows(self, cypher: str) -> list[dict[str, Any]]:
        result = await done(self.db.session().query(cypher))
        return [row.to_dict() for row in result]

    async def count(self, model: type[UniNode]) -> int:
        rows = await self.rows(f"MATCH (n:{model.__label__}) RETURN count(n) AS c")
        return rows[0]["c"]

    async def ages(self, model: type[UniNode] = Person) -> list[int | None]:
        """The stored ages, in the order of the names."""
        label = model.__label__
        rows = await self.rows(
            f"MATCH (n:{label}) RETURN n.name AS name, n.age AS age ORDER BY name"
        )
        return [row["age"] for row in rows]

    async def execute(self, cypher: str) -> None:
        """Write past the session, as another program would."""
        tx = await done(self.db.session().tx())
        await done(tx.execute(cypher))
        await done(tx.commit())

    async def commit(self) -> None:
        await done(self.session.commit())

    async def stored(self, *entities: Any) -> Any:
        """Store the entities; the session then holds them clean."""
        self.session.add_all(entities)
        await self.commit()
        Hooks.calls.clear()
        return entities[0] if len(entities) == 1 else entities


@pytest.fixture(params=["sync", "async"])
async def env(request):
    Hooks.reset()
    if request.param == "sync":
        env = Env(uni_db.UniBuilder.temporary().build(), UniSession)
    else:
        env = Env(await uni_db.AsyncUni.temporary(), AsyncUniSession)
    await done(env.session.sync_schema())
    yield env
    Hooks.reset()


# ---------------------------------------------------------------------------
# add
# ---------------------------------------------------------------------------


async def test_add_and_commit_store_one_clean_node(env):
    person = Person(name="a")
    env.session.add(person)
    await env.commit()
    assert await env.count(Person) == 1
    assert (person.is_persisted, person.is_dirty) == (True, False)


async def test_adding_a_pending_entity_again_stores_it_once(env):
    person = Person(name="a")
    env.session.add(person)
    env.session.add(person)
    await env.commit()
    assert await env.count(Person) == 1


async def test_adding_a_stored_entity_is_refused(env):
    person = await env.stored(Person(name="a"))
    with pytest.raises(SessionError):
        env.session.add(person)
    await env.commit()
    assert await env.count(Person) == 1


async def test_a_deleted_entity_can_be_added_again(env):
    person = await env.stored(Person(name="a"))
    env.session.delete(person)
    await env.commit()
    assert await env.count(Person) == 0
    env.session.add(person)
    await env.commit()
    assert await env.count(Person) == 1


async def test_an_entity_waits_in_one_session_only(env):
    other = env.new_session()
    person = Person(name="a")
    env.session.add(person)
    refused = await refusal(lambda: other.add(person))
    await env.commit()
    await done(other.commit())
    assert await env.count(Person) == 1
    assert isinstance(refused, SessionError)


async def test_an_entity_pending_in_the_session_is_refused_by_a_transaction(env):
    person = Person(name="a")
    env.session.add(person)
    tx = await done(env.session.begin())
    refused = await refusal(lambda: tx.add(person))
    await done(tx.commit())
    await env.commit()
    assert await env.count(Person) == 1
    assert isinstance(refused, SessionError)


async def test_an_entity_pending_in_a_transaction_is_refused_by_the_session(env):
    person = Person(name="a")
    tx = await done(env.session.begin())
    tx.add(person)
    refused = await refusal(lambda: env.session.add(person))
    await done(tx.commit())
    await env.commit()
    assert await env.count(Person) == 1
    assert isinstance(refused, SessionError)


async def test_adding_to_a_transaction_twice_stores_once(env):
    person = Person(name="a")
    tx = await done(env.session.begin())
    tx.add(person)
    tx.add(person)
    await done(tx.commit())
    assert await env.count(Person) == 1


async def test_adding_a_stored_entity_to_a_transaction_is_refused(env):
    person = await env.stored(Person(name="a"))
    vid = person.vid
    tx = await done(env.session.begin())
    refused = await refusal(lambda: tx.add(person))
    await done(tx.commit())
    assert await env.count(Person) == 1
    assert person.vid == vid
    assert isinstance(refused, SessionError)


@pytest.mark.parametrize("end", ["commit", "rollback"])
async def test_a_finished_transaction_takes_no_more_work(env, end):
    """What it accepted then was never stored, without an error."""
    a, b = await env.stored(Person(name="a"), Person(name="b"))
    tx = await done(env.session.begin())
    await done(getattr(tx, end)())
    with pytest.raises(TransactionError):
        tx.add(Person(name="c"))
    with pytest.raises(TransactionError):
        tx.create_edge(a, "STATE_KNOWS", b)


async def test_a_before_create_hook_can_add_to_its_transaction(env):
    tx = await done(env.session.begin())
    friend = Person(name="friend")

    def add_friend(_: Hooked) -> None:
        tx.add(friend)
        tx.create_edge(friend, "STATE_KNOWS", friend)

    Hooks.actions["before_create"] = add_friend
    tx.add(Hooked(name="a"))
    await done(tx.commit())
    assert (await env.count(Hooked), await env.count(Person)) == (1, 1)
    rows = await env.rows("MATCH ()-[r:STATE_KNOWS]->() RETURN count(r) AS c")
    assert rows == [{"c": 1}]


async def test_a_refused_database_commit_is_a_transaction_error(env):
    """The database transaction has ended then; it is not rolled back again."""

    class Refuse:
        def before_commit(self, _ctx: Any) -> None:
            raise HookError("no")

    await done(env.session._db_session.add_hook("refuse", Refuse()))
    person = Person(name="a")
    tx = await done(env.session.begin())
    tx.add(person)
    with pytest.raises(TransactionError, match="Commit failed"):
        await done(tx.commit())
    assert (await env.count(Person), person.is_persisted) == (0, False)


async def test_a_node_created_in_a_transaction_is_tracked(env):
    person = Person(name="a", age=1)
    tx = await done(env.session.begin())
    tx.add(person)
    await done(tx.commit())
    person.age = 2
    await env.commit()
    assert await env.ages() == [2]


async def test_a_rolled_back_node_can_be_added_again(env):
    person = Person(name="a")
    tx = await done(env.session.begin())
    tx.add(person)
    await done(tx.rollback())
    assert (await env.count(Person), person.is_persisted) == (0, False)
    env.session.add(person)
    await env.commit()
    assert await env.count(Person) == 1


async def test_a_refused_transaction_leaves_its_nodes_unsaved(env):
    await env.stored(Account(code="x"))
    new, duplicate = Account(code="y"), Account(code="x")
    tx = await done(env.session.begin())
    tx.add(new)
    tx.add(duplicate)
    with pytest.raises(TransactionError):
        await done(tx.commit())
    assert (new.is_persisted, duplicate.is_persisted) == (False, False)
    assert await env.count(Account) == 1


# ---------------------------------------------------------------------------
# bulk_add
# ---------------------------------------------------------------------------


async def test_bulk_add_refuses_an_entity_given_twice(env):
    person = Person(name="a")
    refused = await refusal(lambda: env.session.bulk_add([person, person]))
    assert await env.count(Person) == 0
    assert isinstance(refused, SessionError)
    # Refused before anything was written, so it can be stored now.
    await done(env.session.bulk_add([person]))
    assert await env.count(Person) == 1


async def test_bulk_add_refuses_a_pending_entity(env):
    person = Person(name="a")
    env.session.add(person)
    refused = await refusal(lambda: env.session.bulk_add([person]))
    await env.commit()
    assert await env.count(Person) == 1
    assert isinstance(refused, SessionError)


async def test_bulk_add_refuses_a_stored_entity(env):
    person = await env.stored(Person(name="a"))
    refused = await refusal(
        lambda: env.session.bulk_add([Person(name="b"), person]),
    )
    assert await env.count(Person) == 1
    assert isinstance(refused, SessionError)


async def test_bulk_add_can_be_retried_after_a_before_create_error(env):
    a, b = Hooked(name="a"), Hooked(name="b")
    Hooks.failing.add("before_create:b")
    with pytest.raises(BulkLoadError):
        await done(env.session.bulk_add([a, b]))
    assert (a.is_persisted, b.is_persisted) == (False, False)
    assert await env.count(Hooked) == 0
    Hooks.failing.clear()
    await done(env.session.bulk_add([a, b]))
    assert await env.count(Hooked) == 2


async def test_bulk_add_knows_all_stored_nodes_when_after_create_raises(env):
    a, b = Hooked(name="a"), Hooked(name="b")
    Hooks.failing.add("after_create:a")
    with pytest.raises(HookError):
        await done(env.session.bulk_add([a, b]))
    assert await env.count(Hooked) == 2
    assert (a.is_persisted, b.is_persisted) == (True, True)
    assert Hooks.calls.count("after_create:b") == 1


async def test_a_refused_bulk_add_leaves_no_transaction_open(env):
    """The caller can write while it handles the error."""
    Hooks.failing.add("before_create")
    try:
        await done(env.session.bulk_add([Hooked(name="a")]))
    except BulkLoadError:
        env.session.add(Person(name="b"))
        await env.commit()
    assert (await env.count(Hooked), await env.count(Person)) == (0, 1)


# ---------------------------------------------------------------------------
# commit and hooks
# ---------------------------------------------------------------------------


async def test_commit_can_be_retried_after_a_before_create_error(env):
    env.session.add_all([Hooked(name="a"), Hooked(name="b")])
    Hooks.failing.add("before_create:b")
    with pytest.raises(HookError):
        await env.commit()
    assert await env.count(Hooked) == 0
    Hooks.failing.clear()
    await env.commit()
    assert await env.count(Hooked) == 2


async def test_commit_after_an_after_create_error_inserts_nothing_again(env):
    a, b = Hooked(name="a"), Hooked(name="b")
    env.session.add_all([a, b])
    Hooks.failing.add("after_create:a")
    with pytest.raises(HookError):
        await env.commit()
    Hooks.failing.clear()
    persisted = (a.is_persisted, b.is_persisted)
    await env.commit()
    assert await env.count(Hooked) == 2
    assert persisted == (True, True)


async def test_commit_after_an_after_update_error_writes_nothing_again(env):
    changed = await env.stored(Hooked(name="u", age=1))
    changed.age = 2
    env.session.add(Hooked(name="n"))
    Hooks.failing.add("after_update")
    with pytest.raises(HookError):
        await env.commit()
    Hooks.failing.clear()
    dirty = changed.is_dirty
    await env.commit()
    assert await env.count(Hooked) == 2
    assert not dirty, "the change is stored"
    assert Hooks.calls.count("after_update:u") == 1


async def test_commit_after_an_after_delete_error_deletes_nothing_again(env):
    deleted = await env.stored(Hooked(name="d"))
    env.session.delete(deleted)
    env.session.add(Hooked(name="n"))
    Hooks.failing.add("after_delete")
    with pytest.raises(HookError):
        await env.commit()
    Hooks.failing.clear()
    await env.commit()
    assert await env.count(Hooked) == 1
    assert Hooks.calls.count("after_delete:d") == 1


async def test_every_after_hook_runs_and_the_first_error_is_raised(env):
    """The commit has happened: one failing hook says nothing about the others."""
    changed, deleted = await env.stored(Hooked(name="u", age=1), Hooked(name="d"))
    changed.age = 2
    env.session.delete(deleted)
    env.session.add_all([Hooked(name="a"), Hooked(name="b")])
    Hooks.failing.update({"after_create:a", "after_update:u"})
    with pytest.raises(HookError) as caught:
        await env.commit()
    assert [call for call in Hooks.calls if call.startswith("after_")] == [
        "after_create:a",
        "after_create:b",
        "after_update:u",
        "after_delete:d",
    ]
    assert str(caught.value) == "after_create:a"


async def test_the_errors_of_further_after_hooks_are_notes(env):
    env.session.add_all([Hooked(name="a"), Hooked(name="b")])
    Hooks.failing.add("after_create")
    with pytest.raises(HookError) as caught:
        await env.commit()
    assert str(caught.value) == "after_create:a"
    assert caught.value.__notes__ == ["After that: HookError: after_create:b"]


@pytest.mark.parametrize("hook", ["before_update", "before_delete"])
async def test_commit_can_be_retried_after_a_before_hook_error(env, hook):
    entity = await env.stored(Hooked(name="a", age=1))
    if hook == "before_update":
        entity.age = 2
    else:
        env.session.delete(entity)
    Hooks.failing.add(hook)
    with pytest.raises(HookError):
        await env.commit()
    assert await env.ages(Hooked) == [1]
    Hooks.failing.clear()
    await env.commit()
    assert await env.ages(Hooked) == ([2] if hook == "before_update" else [])


async def test_a_transaction_is_committed_though_after_create_raises(env):
    a, b = Hooked(name="a"), Hooked(name="b")
    tx = await done(env.session.begin())
    tx.add(a)
    tx.add(b)
    Hooks.failing.add("after_create:a")
    with pytest.raises(HookError):
        await done(tx.commit())
    Hooks.failing.clear()
    assert (a.is_persisted, b.is_persisted) == (True, True)
    with pytest.raises(TransactionError):
        await done(tx.commit())
    assert await env.count(Hooked) == 2
    assert Hooks.calls.count("after_create:b") == 1


async def test_a_refused_commit_can_be_fixed_and_retried(env):
    await env.stored(Account(code="x"))
    duplicate = Account(code="x")
    env.session.add_all([Account(code="y"), duplicate])
    with pytest.raises(uni_db.UniError):
        await env.commit()
    assert await env.count(Account) == 1
    duplicate.code = "z"
    await env.commit()
    assert await env.count(Account) == 3


@pytest.mark.parametrize("way", ["commit", "transaction", "bulk_add"])
async def test_a_field_set_in_after_create_is_stored_by_the_next_commit(env, way):
    entity = Hooked(name="a")
    Hooks.actions["after_create"] = lambda e: setattr(e, "age", 7)
    if way == "commit":
        env.session.add(entity)
        await env.commit()
    elif way == "transaction":
        tx = await done(env.session.begin())
        tx.add(entity)
        await done(tx.commit())
    else:
        await done(env.session.bulk_add([entity]))
    dirty = entity.is_dirty
    await env.commit()
    assert entity.age == 7
    assert await env.ages(Hooked) == [7]
    assert dirty, "the change is not stored yet"
    assert not entity.is_dirty


async def test_a_field_set_in_after_update_is_stored_by_the_next_commit(env):
    entity = await env.stored(Hooked(name="a", age=1))

    def set_once(updated: Hooked) -> None:
        if updated.age != 7:
            updated.age = 7

    Hooks.actions["after_update"] = set_once
    entity.age = 2
    await env.commit()
    await env.commit()
    assert await env.ages(Hooked) == [7]


@pytest.mark.parametrize("hook", ["before_create", "after_create"])
async def test_an_entity_added_in_a_hook_is_stored(env, hook):
    """With the same commit from a ``before_*`` hook, else with the next."""
    Hooks.actions[hook] = lambda _: env.session.add(Person(name="audit"))
    env.session.add(Hooked(name="a"))
    await env.commit()
    Hooks.actions.clear()
    await env.commit()
    assert await env.count(Person) == 1
    assert await env.count(Hooked) == 1


async def test_an_entity_deleted_in_after_create_is_deleted(env):
    old = await env.stored(Person(name="old"))
    Hooks.actions["after_create"] = lambda _: env.session.delete(old)
    env.session.add(Hooked(name="a"))
    await env.commit()
    Hooks.actions.clear()
    await env.commit()
    assert await env.count(Person) == 0


# ---------------------------------------------------------------------------
# change
# ---------------------------------------------------------------------------


async def test_a_change_is_stored_though_the_caller_drops_the_entity(env):
    await env.stored(*[Person(name=f"p{i}", age=1) for i in range(4)])
    session = env.new_session()
    for person in await done(session.query(Person).all()):
        person.age += 1
    del person
    gc.collect()
    await done(session.commit())
    assert await env.ages() == [2, 2, 2, 2]


async def test_a_dropped_change_survives_a_refused_commit(env):
    await env.stored(Person(name="a", age=1), Account(code="x"))
    session = env.new_session()
    person = await done(session.get(Person, name="a"))
    person.age = 2
    duplicate = Account(code="x")
    session.add(duplicate)
    assert await refusal(session.commit) is not None
    del person
    gc.collect()
    duplicate.code = "y"
    await done(session.commit())
    assert await env.ages() == [2]


async def test_an_entity_only_read_is_not_kept_alive(env):
    """A session that reads a large graph must not hold all of it."""
    await env.stored(Person(name="a"))
    session = env.new_session()
    person = await done(session.get(Person, name="a"))
    vid = person.vid
    del person
    gc.collect()
    assert not any(e.vid == vid for e in session._identity_map.values())


async def test_an_assigned_list_is_stored(env):
    """How to store a list that was changed in place."""
    person = await env.stored(Person(name="a", tags=["x"]))
    person.tags.append("y")
    person.tags = person.tags
    await env.commit()
    label = Person.__label__
    assert await env.rows(f"MATCH (n:{label}) RETURN n.tags AS tags") == [
        {"tags": ["x", "y"]}
    ]


async def test_a_list_of_a_pending_entity_is_stored_as_it_is_at_commit(env):
    person = Person(name="a", tags=["x"])
    env.session.add(person)
    person.tags.append("y")
    await env.commit()
    label = Person.__label__
    assert await env.rows(f"MATCH (n:{label}) RETURN n.tags AS tags") == [
        {"tags": ["x", "y"]}
    ]


async def test_changing_a_copy_does_not_mark_the_original(env):
    person = await env.stored(Person(name="a", age=1))
    copied = person.model_copy()
    copied.age = 5
    assert (person.age, person.is_dirty) == (1, False)


@pytest.mark.parametrize("state", ["stored", "in a transaction"])
async def test_a_deep_copy_has_a_state_of_its_own(env, state):
    person = Person(name="a", age=1, tags=["x"])
    tx = await done(env.session.begin())
    if state == "stored":
        await done(tx.rollback())
        await env.stored(person)
    else:
        tx.add(person)
    copied = person.model_copy(deep=True)
    copied.tags.append("y")
    copied.age = 5
    assert (person.tags, person.age, person.is_dirty) == (["x"], 1, False)
    assert copied.vid == person.vid
    if state != "stored":
        # The copy waits nowhere, so it is a second new node.
        tx.add(copied)
        await done(tx.commit())
        assert await env.count(Person) == 2


async def test_updating_a_node_deleted_elsewhere_is_an_error(env):
    """Nothing of that commit is stored; it wrote nothing, without an error."""
    person = await env.stored(Person(name="a", age=1))
    await env.execute(f"MATCH (n:{Person.__label__}) DELETE n")
    person.age = 5
    env.session.add(Person(name="b"))
    refused = await refusal(env.session.commit)
    assert isinstance(refused, SessionError)
    assert await env.count(Person) == 0


# ---------------------------------------------------------------------------
# delete
# ---------------------------------------------------------------------------


async def test_deleting_a_changed_entity_runs_no_update(env):
    entity = await env.stored(Hooked(name="a", age=1))
    entity.age = 5
    env.session.delete(entity)
    await env.commit()
    assert await env.count(Hooked) == 0
    assert not entity.is_persisted
    assert Hooks.calls.count("before_delete:a") == 1
    assert Hooks.calls.count("after_delete:a") == 1


async def test_deleting_twice_runs_each_hook_once(env):
    entity = await env.stored(Hooked(name="a"))
    env.session.delete(entity)
    env.session.delete(entity)
    await env.commit()
    assert await env.count(Hooked) == 0
    assert Hooks.calls == ["before_delete:a", "after_delete:a"]


async def test_deleting_a_pending_entity_is_refused(env):
    person = Person(name="a")
    env.session.add(person)
    with pytest.raises(NotPersisted):
        env.session.delete(person)


async def test_a_node_deleted_through_another_session_is_forgotten(env):
    """Both sessions work on; neither has anything left to write for it."""
    person = await env.stored(Person(name="a", age=1))
    person.age = 5
    other = env.new_session()
    other.delete(person)
    await done(other.commit())
    assert not person.is_persisted
    await env.commit()
    assert await env.count(Person) == 0


# ---------------------------------------------------------------------------
# rollback, refresh, get
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("state", ["pending", "to delete"])
async def test_rollback_forgets_pending_work(env, state):
    person = Person(name="a")
    if state == "pending":
        env.session.add(person)
    else:
        await env.stored(person)
        env.session.delete(person)
    await done(env.session.rollback())
    await env.commit()
    assert await env.count(Person) == (0 if state == "pending" else 1)


@pytest.mark.parametrize("stored", [None, 1])
async def test_rollback_restores_the_stored_value(env, stored):
    person = await env.stored(Person(name="a", age=stored))
    person.age = 5
    await done(env.session.rollback())
    assert (person.age, person.is_dirty) == (stored, False)


async def test_rollback_goes_on_after_a_node_deleted_elsewhere(env):
    gone, kept = await env.stored(Person(name="a", age=1), Person(name="b", age=1))
    gone.age = kept.age = 5
    await env.execute(f"MATCH (n:{Person.__label__} {{name: 'a'}}) DELETE n")
    await done(env.session.rollback())
    assert (kept.age, kept.is_dirty) == (1, False)
    assert not gone.is_persisted
    # Nothing is left to write for either.
    await env.commit()
    assert await env.ages() == [1]


async def test_refresh_discards_a_change(env):
    person = await env.stored(Person(name="a", age=1))
    person.age = 5
    await done(env.session.refresh(person))
    assert (person.age, person.is_dirty) == (1, False)


async def test_refresh_reads_a_value_that_is_now_null(env):
    person = await env.stored(Person(name="a", age=1))
    await env.execute(f"MATCH (n:{Person.__label__}) REMOVE n.age")
    await done(env.session.refresh(person))
    assert (person.age, person.is_dirty) == (None, False)


async def test_refresh_runs_before_load(env):
    await env.execute(f"CREATE (:{Stripped.__label__} {{name: ' a '}})")
    entity = await done(env.session.query(Stripped).first())
    assert entity.name == "a"
    await done(env.session.refresh(entity))
    assert (entity.name, entity.is_dirty) == ("a", False)


async def test_refresh_runs_after_load_on_the_entity(env):
    """What the hook computes follows the stored value, and is no change."""
    entity = await env.stored(Computed(first="a"))
    await env.execute(f"MATCH (n:{Computed.__label__}) SET n.first = 'b'")
    await done(env.session.refresh(entity))
    assert (entity.first, entity.full) == ("b", "computed b")
    assert not entity.is_dirty


@pytest.mark.parametrize("by", ["vid", "name"])
async def test_get_returns_the_changed_entity_itself(env, by):
    person = await env.stored(Person(name="a", age=1))
    person.age = 5
    key = {"vid": person.vid} if by == "vid" else {"name": "a"}
    assert await done(env.session.get(Person, **key)) is person
    assert (person.age, person.is_dirty) == (5, True)


async def test_a_value_set_in_after_load_is_not_a_change(env):
    """Else a loop that only reads would write every node back."""
    await env.stored(Computed(first="a"))
    session = env.new_session()
    entity = await done(session.query(Computed).first())
    dirty = entity.is_dirty
    await done(session.commit())
    label = Computed.__label__
    assert await env.rows(f"MATCH (n:{label}) RETURN n.full AS full") == [
        {"full": None}
    ]
    assert (entity.full, dirty) == ("computed a", False)


# ---------------------------------------------------------------------------
# close
# ---------------------------------------------------------------------------


async def test_close_forgets_pending_and_changed_entities(env):
    """``close()`` clears all pending state."""
    person = await env.stored(Person(name="a", age=1))
    person.age = 5
    env.session.add(Person(name="b", age=2))
    env.session.close()
    await env.commit()
    assert await env.ages() == [1]


# ---------------------------------------------------------------------------
# A second task, and cancellation, while a commit waits (async only)
# ---------------------------------------------------------------------------


class Gate:
    """A point inside a database transaction where the task stops.

    ``before_write = n`` stops ahead of the n-th statement, ``after_commit``
    once the database has committed and before the session hears of it.
    ``refusal`` is raised instead of a commit. ``flushes`` counts.
    """

    flushes = 0
    refusal: Exception | None = None

    def __init__(self) -> None:
        self.before_write = 0
        self.after_commit = False
        self.reached = asyncio.Event()
        self.open = asyncio.Event()

    async def stop(self) -> None:
        self.reached.set()
        await self.open.wait()

    async def wait_reached(self) -> None:
        async with asyncio.timeout(WATCHDOG):
            await self.reached.wait()


class Standin:
    """Passes everything on to the object it stands in for."""

    def __init__(self, inner: Any, gate: Gate) -> None:
        self._inner = inner
        self._gate = gate

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


class GatedDatabase(Standin):
    def session(self) -> GatedSession:
        return GatedSession(self._inner.session(), self._gate)

    async def flush(self) -> None:
        self._gate.flushes += 1
        await self._inner.flush()


class GatedSession(Standin):
    async def tx(self) -> GatedTransaction:
        return GatedTransaction(await self._inner.tx(), self._gate)


class GatedTransaction(Standin):
    _writes = 0

    async def __aenter__(self) -> GatedTransaction:
        await self._inner.__aenter__()
        return self

    async def __aexit__(self, *error: Any) -> Any:
        return await self._inner.__aexit__(*error)

    async def _before_write(self) -> None:
        self._writes += 1
        if self._writes == self._gate.before_write:
            self._gate.before_write = 0
            await self._gate.stop()

    async def query(self, *args: Any) -> Any:
        await self._before_write()
        return await self._inner.query(*args)

    async def execute(self, *args: Any) -> Any:
        await self._before_write()
        return await self._inner.execute(*args)

    async def commit(self) -> Any:
        if self._gate.refusal is not None:
            raise self._gate.refusal
        result = await self._inner.commit()
        if self._gate.after_commit:
            self._gate.after_commit = False
            await self._gate.stop()
        return result


@pytest.fixture
async def gated():
    """An async session whose transactions stop at ``gate``."""
    Hooks.reset()
    gate = Gate()
    env = Env(GatedDatabase(await uni_db.AsyncUni.temporary(), gate), AsyncUniSession)
    await env.session.sync_schema()
    yield env, gate
    gate.open.set()
    Hooks.reset()


async def cancelled_at(gate: Gate, operation: Any) -> asyncio.CancelledError:
    """Cancel the task that runs ``operation`` while it stands at the gate."""
    task = asyncio.ensure_future(operation)
    await gate.wait_reached()
    task.cancel()
    gate.open.set()
    async with asyncio.timeout(WATCHDOG):
        with pytest.raises(asyncio.CancelledError) as caught:
            await task
    return caught.value


async def test_an_entity_added_while_a_commit_runs_stays_pending(gated):
    env, gate = gated
    env.session.add(Person(name="a"))
    gate.after_commit = True
    committing = asyncio.ensure_future(env.session.commit())
    await gate.wait_reached()
    env.session.add(Person(name="late"))
    gate.open.set()
    await committing
    await env.commit()
    assert await env.count(Person) == 2


async def test_a_change_made_while_a_commit_runs_stays_pending(gated):
    env, gate = gated
    person = await env.stored(Person(name="a", age=1))
    person.age = 2
    gate.after_commit = True
    committing = asyncio.ensure_future(env.session.commit())
    await gate.wait_reached()
    person.age = 3
    gate.open.set()
    await committing
    assert await env.ages() == [2]
    dirty = person.is_dirty
    await env.commit()
    assert await env.ages() == [3]
    assert dirty


async def test_a_second_commit_does_not_insert_what_the_first_writes(gated):
    env, gate = gated
    env.session.add(Person(name="a"))
    gate.before_write = 1
    first = asyncio.ensure_future(env.session.commit())
    await gate.wait_reached()
    # Refused, or with nothing left to write.
    await refusal(env.session.commit)
    gate.open.set()
    await first
    assert await env.count(Person) == 1


async def test_a_commit_cancelled_as_it_lands_is_not_repeated(gated):
    env, gate = gated
    person = Person(name="a")
    env.session.add(person)
    gate.after_commit = True
    await cancelled_at(gate, env.session.commit())
    assert await env.count(Person) == 1
    persisted = person.is_persisted
    await env.commit()
    assert await env.count(Person) == 1
    assert persisted


async def test_a_commit_cancelled_between_two_writes_stays_pending(gated):
    env, gate = gated
    env.session.add_all([Person(name="a"), Person(name="b")])
    gate.before_write = 2
    await cancelled_at(gate, env.session.commit())
    assert await env.count(Person) == 0
    await env.commit()
    assert await env.count(Person) == 2


async def test_a_transaction_cancelled_as_it_lands_is_committed(gated):
    env, gate = gated
    person = Person(name="a", age=1)
    tx = await env.session.begin()
    tx.add(person)
    gate.after_commit = True
    await cancelled_at(gate, tx.commit())
    assert await env.count(Person) == 1
    # A later rollback has nothing to undo.
    await tx.rollback()
    assert person.is_persisted
    person.age = 2
    await env.commit()
    assert await env.ages() == [2]


async def test_a_transaction_cancelled_between_two_writes_is_rolled_back(gated):
    env, gate = gated
    a, b = Person(name="a"), Person(name="b")
    tx = await env.session.begin()
    tx.add(a)
    tx.add(b)
    gate.before_write = 2
    await cancelled_at(gate, tx.commit())
    assert (a.is_persisted, b.is_persisted) == (False, False)
    assert await env.count(Person) == 0
    # No database transaction is left open, so the nodes can be stored now.
    env.session.add_all([a, b])
    await env.commit()
    assert await env.count(Person) == 2


async def test_a_bulk_add_cancelled_as_it_lands_knows_its_nodes(gated):
    env, gate = gated
    person = Person(name="a")
    gate.after_commit = True
    await cancelled_at(gate, env.session.bulk_add([person]))
    assert await env.count(Person) == 1
    assert person.is_persisted


async def test_a_cancelled_commit_runs_its_after_hooks_and_flushes(gated):
    """An error of a hook is the cause of the ``CancelledError``."""
    env, gate = gated
    env.session.add_all([Hooked(name="a"), Hooked(name="b")])
    Hooks.failing.add("after_create:a")
    gate.after_commit = True
    flushes = gate.flushes
    cancelled = await cancelled_at(gate, env.session.commit())
    assert isinstance(cancelled.__cause__, HookError)
    assert Hooks.calls[-2:] == ["after_create:a", "after_create:b"]
    assert gate.flushes == flushes + 1
    Hooks.failing.clear()
    await env.commit()
    assert await env.count(Hooked) == 2


@pytest.mark.parametrize("way", ["transaction", "bulk_add"])
async def test_a_hook_error_is_not_lost_when_the_task_is_cancelled(gated, way):
    env, gate = gated
    entity = Hooked(name="a")
    if way == "transaction":
        tx = await env.session.begin()
        tx.add(entity)
        operation = tx.commit()
    else:
        operation = env.session.bulk_add([entity])
    Hooks.failing.add("after_create")
    gate.after_commit = True
    cancelled = await cancelled_at(gate, operation)
    assert isinstance(cancelled.__cause__, HookError)
    assert entity.is_persisted


async def test_a_bulk_add_that_fails_after_its_load_knows_its_nodes(gated):
    """The load has a commit of its own, ahead of the transaction's.

    ``BulkLoadError`` would say that nothing was stored and invite a retry.
    """
    env, gate = gated
    a, b = Hooked(name="a"), Hooked(name="b")
    gate.refusal = RuntimeError("refused")
    refused = await refusal(lambda: env.session.bulk_add([a, b]))
    gate.refusal = None
    assert await env.count(Hooked) == 2
    assert (a.is_persisted, b.is_persisted) == (True, True)
    assert Hooks.calls[-2:] == ["after_create:a", "after_create:b"]
    assert refused is not None and not isinstance(refused, BulkLoadError)


async def test_a_transaction_takes_nothing_more_while_it_is_committed(gated):
    """What it accepted then was never stored, or stored twice."""
    env, gate = gated
    tx = await env.session.begin()
    person = Person(name="a")
    tx.add(person)
    gate.after_commit = True
    committing = asyncio.ensure_future(tx.commit())
    await gate.wait_reached()
    errors = [
        await refusal(lambda: tx.add(Person(name="b"))),
        await refusal(lambda: tx.create_edge(person, "STATE_KNOWS", person)),
        await refusal(tx.commit),
        await refusal(tx.rollback),
    ]
    gate.open.set()
    await committing
    assert await env.count(Person) == 1
    assert person.is_persisted
    assert [type(error) for error in errors] == [TransactionError] * 4
