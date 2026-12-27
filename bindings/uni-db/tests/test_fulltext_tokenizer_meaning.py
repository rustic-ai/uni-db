# SPDX-License-Identifier: Apache-2.0
# Copyright 2024-2026 Dragonscale Team

"""A full-text tokenizer name means the same index from Python and from Cypher.

The schema builder's ``{"type": "fulltext", "tokenizer": t}`` and Cypher's
``CREATE FULLTEXT INDEX ... OPTIONS {tokenizer: t}`` used to build different
indexes for the same name: Cypher's n-gram index removed stop words and stemmed
its grams (so ``'the'`` stopped matching ``theory``) and used 3-grams where
Python used 2..4-grams, and Cypher's ``standard`` kept tokens longer than 40
bytes where Python's dropped them. Each tokenizer below is built both ways over
the same rows, and every probe must match the same rows on both.
"""

from __future__ import annotations

import pytest

import uni_db

LONG_TOKEN = "x" * 45

TEXTS = [
    (1, "theory of running dogs"),
    (2, "the quick brown fox"),
    (3, f"a {LONG_TOKEN} token"),
    (4, "Café crème"),
]

PROBES = ["the", "theo", "running", "run", "dogs", "dog", "fox", LONG_TOKEN, "cafe"]


def _matches(session, label: str, probe: str) -> set[int]:
    rows = session.query(
        f"CALL uni.fts.query('{label}', 'body', $q, 10) YIELD node "
        "RETURN node.id AS id",
        {"q": probe},
    )
    return {row["id"] for row in rows}


@pytest.mark.parametrize("tokenizer", ["standard", "whitespace", "ngram"])
def test_python_and_cypher_tokenizers_match_the_same_rows(tokenizer):
    db = uni_db.Uni.temporary()
    py_label, cy_label = f"PyDoc_{tokenizer}", f"CyDoc_{tokenizer}"
    (
        db.schema()
        .label(py_label)
        .property("id", "int")
        .property("body", "string")
        .index("body", {"type": "fulltext", "tokenizer": tokenizer})
        .done()
        .label(cy_label)
        .property("id", "int")
        .property("body", "string")
        .apply()
    )
    session = db.session()
    ddl = session.tx()
    ddl.execute(
        f"CREATE FULLTEXT INDEX cy_{tokenizer} FOR (d:{cy_label}) ON EACH [d.body] "
        f"OPTIONS {{tokenizer: '{tokenizer}'}}"
    )
    ddl.commit()
    tx = session.tx()
    for label in (py_label, cy_label):
        for doc_id, body in TEXTS:
            tx.execute(
                f"CREATE (:{label} {{id: $id, body: $body}})",
                {"id": doc_id, "body": body},
            )
    tx.commit()
    db.flush()
    db.indexes().rebuild(py_label, False)
    db.indexes().rebuild(cy_label, False)

    differing = {
        probe: (_matches(session, py_label, probe), _matches(session, cy_label, probe))
        for probe in PROBES
    }
    differing = {p: v for p, v in differing.items() if v[0] != v[1]}
    assert not differing, (
        f"tokenizer {tokenizer!r}: Python and Cypher indexes disagree "
        f"(probe: (python rows, cypher rows)): {differing}"
    )
