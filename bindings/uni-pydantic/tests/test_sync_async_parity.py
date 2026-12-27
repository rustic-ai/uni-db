# SPDX-License-Identifier: Apache-2.0
# Copyright 2024-2026 Dragonscale Team

"""Sync/async parity guard for the OGM's session, transaction and query builder.

`AsyncUniSession` lacked `begin`, `update_edge` and `get_edge`, which
`UniSession` had, and nothing compared the two surfaces. Each pair below must
expose the same public methods; a deliberate difference is declared in
`ASYNC_ONLY` / `SYNC_ONLY` with its reason.
"""

from __future__ import annotations

import inspect

import pytest

from uni_pydantic import (
    AsyncQueryBuilder,
    AsyncUniSession,
    AsyncUniTransaction,
    QueryBuilder,
    UniSession,
    UniTransaction,
)

PAIRS = [
    (UniSession, AsyncUniSession),
    (UniTransaction, AsyncUniTransaction),
    (QueryBuilder, AsyncQueryBuilder),
]

# Public members present on only one side, and why.
SYNC_ONLY: dict[str, set[str]] = {}
ASYNC_ONLY: dict[str, set[str]] = {}


def _public(cls: type) -> set[str]:
    return {
        name
        for name, _ in inspect.getmembers(cls)
        if not name.startswith("_") and callable(getattr(cls, name))
    }


@pytest.mark.parametrize(("sync_cls", "async_cls"), PAIRS, ids=lambda c: c.__name__)
def test_sync_and_async_expose_the_same_methods(sync_cls, async_cls):
    sync_only = (
        _public(sync_cls) - _public(async_cls) - SYNC_ONLY.get(sync_cls.__name__, set())
    )
    async_only = (
        _public(async_cls)
        - _public(sync_cls)
        - ASYNC_ONLY.get(async_cls.__name__, set())
    )
    assert not sync_only, f"{async_cls.__name__} lacks {sorted(sync_only)}"
    assert not async_only, f"{sync_cls.__name__} lacks {sorted(async_only)}"


def test_parity_guard_is_not_vacuous():
    """Every pair has methods to compare, so a broken lookup cannot pass empty."""
    for sync_cls, async_cls in PAIRS:
        assert len(_public(sync_cls)) >= 3, sync_cls.__name__
        assert len(_public(async_cls)) >= 3, async_cls.__name__
