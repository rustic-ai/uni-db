# SPDX-License-Identifier: Apache-2.0
# Copyright 2024-2026 Dragonscale Team

"""Case matters in labels and relationship types, and a hint says so."""

from __future__ import annotations

import pytest

import uni_db


@pytest.fixture
def db():
    db = uni_db.Uni.temporary()
    db.schema().label("Paper").property_nullable("t", "string").done().edge_type(
        "KNOWS", ["Paper"], ["Paper"]
    ).done().apply()
    with db.session().tx() as tx:
        tx.execute("CREATE (:Paper {t: 'a'})-[:KNOWS]->(:Paper {t: 'b'})")
        tx.commit()
    return db


@pytest.mark.parametrize(
    ("query", "message"),
    [
        (
            "MATCH (n:paper) RETURN n",
            "There is no label `paper`; did you mean `Paper`?",
        ),
        (
            "MATCH ()-[r:knows]->() RETURN r",
            "There is no relationship type `knows`; did you mean `KNOWS`?",
        ),
    ],
)
def test_a_read_in_another_case_finds_nothing_and_warns(db, query, message):
    result = db.session().query(query)
    assert len(result) == 0
    assert [(w.code, w.message) for w in result.warnings] == [
        ("name_in_other_case", message)
    ]


def test_a_known_name_does_not_warn(db):
    result = db.session().query("MATCH (n:Paper) RETURN n")
    assert len(result) == 2
    assert result.warnings == []


def test_an_error_names_the_known_label(db):
    with db.session().tx() as tx:
        writer = tx.bulk_writer().build()
        with pytest.raises(uni_db.UniLabelNotFoundError, match="did you mean `Paper`"):
            writer.insert_vertices("paper", [{"t": "c"}])
