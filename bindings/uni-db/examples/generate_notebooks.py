#!/usr/bin/env python3
"""Generate the uni-db (Python) example notebooks.

The five use-case notebooks are written to two places with identical content:

- ``bindings/uni-db/examples/`` (next to this script)
- ``website/docs/examples/python/`` (the copy the documentation site renders)

The two fork notebooks (``forks``, ``forks_async``) are written to
``bindings/uni-db/examples/`` only.

Edit the cells here, never the ``.ipynb`` files, then regenerate. Code cells
are kept in ``ruff format`` style, because ``ruff format --check`` covers the
examples directory.

Usage:
    python3 generate_notebooks.py          # write both copies
    python3 generate_notebooks.py --check  # exit 1 if a copy differs
"""

import argparse
import hashlib
import json
import sys
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parents[2]
WEBSITE_DIR = REPO_ROOT / "website" / "docs" / "examples" / "python"


def _cell_id(notebook_key: str, index: int, cell_type: str) -> str:
    """Generate a deterministic cell ID from notebook key, index, and type."""
    raw = f"{notebook_key}:{index}:{cell_type}".encode()
    return hashlib.sha256(raw).hexdigest()[:32]


def create_notebook(notebook_key, cells):
    """Create a notebook structure with cells."""
    for i, cell in enumerate(cells):
        cell["id"] = _cell_id(notebook_key, i, cell["cell_type"])
    return {
        "cells": cells,
        "metadata": {
            "kernelspec": {
                "display_name": "Python 3",
                "language": "python",
                "name": "python3",
            },
            "language_info": {
                "codemirror_mode": {"name": "ipython", "version": 3},
                "file_extension": ".py",
                "mimetype": "text/x-python",
                "name": "python",
                "nbconvert_exporter": "python",
                "pygments_lexer": "ipython3",
                "version": "3.10.0",
            },
        },
        "nbformat": 4,
        "nbformat_minor": 5,
    }


def md_cell(lines):
    """Create a markdown cell; every line ends with a newline."""
    return {
        "cell_type": "markdown",
        "metadata": {},
        "source": [line + "\n" for line in lines],
    }


def code_cell(lines):
    """Create a code cell; the last line has no newline, as ruff writes it."""
    source = [line + "\n" for line in lines]
    source[-1] = source[-1][:-1]
    return {
        "cell_type": "code",
        "execution_count": None,
        "metadata": {},
        "outputs": [],
        "source": source,
    }


def render(notebook):
    """Serialize a notebook the way nbformat and ruff write it."""
    return json.dumps(notebook, indent=1, sort_keys=True, ensure_ascii=False)


NOTEBOOKS = {
    "supply_chain": create_notebook(
        "supply_chain",
        [
            md_cell(
                [
                    "# Supply Chain Management with Uni",
                    "",
                    "This notebook demonstrates how to model a supply chain graph to perform",
                    "BOM (Bill of Materials) explosion, cost rollup, and supplier risk analysis.",
                ]
            ),
            code_cell(
                [
                    "import os",
                    "import shutil",
                    "import tempfile",
                    "",
                    "import uni_db",
                ]
            ),
            code_cell(
                [
                    'db_path = os.path.join(tempfile.gettempdir(), "supply_chain_db")',
                    "if os.path.exists(db_path):",
                    "    shutil.rmtree(db_path)",
                    "db = uni_db.Uni.open(db_path)",
                    "session = db.session()",
                    'print(f"Opened database at {db_path}")',
                ]
            ),
            md_cell(
                [
                    "## 1. Define Schema",
                    "Parts, Suppliers, and Products with assembly and supply relationships.",
                ]
            ),
            code_cell(
                [
                    "(",
                    "    db.schema()",
                    '    .label("Part")',
                    '    .property("name", "string")',
                    '    .property("sku", "string")',
                    '    .property("cost", "float64")',
                    '    .index("sku", "hash")',
                    "    .done()",
                    '    .label("Supplier")',
                    '    .property("name", "string")',
                    "    .done()",
                    '    .label("Product")',
                    '    .property("name", "string")',
                    '    .property("price", "float64")',
                    "    .done()",
                    '    .edge_type("ASSEMBLED_FROM", ["Product", "Part"], ["Part"])',
                    "    .done()",
                    '    .edge_type("SUPPLIED_BY", ["Part"], ["Supplier"])',
                    "    .done()",
                    "    .apply()",
                    ")",
                    "",
                    'print("Schema created")',
                ]
            ),
            md_cell(
                [
                    "## 2. Ingest Data",
                    "Two products sharing common parts, supplied by multiple vendors.",
                ]
            ),
            code_cell(
                [
                    "tx = session.tx()",
                    "with tx.bulk_writer().build() as bw:",
                    "    # Parts: 7 components with different costs",
                    "    part_vids = bw.insert_vertices(",
                    '        "Part",',
                    "        [",
                    '            {"name": "Resistor 10K", "sku": "RES-10K", "cost": 0.05},',
                    '            {"name": "Capacitor 100uF", "sku": "CAP-100UF", "cost": 0.08},',
                    '            {"name": "Motherboard X1", "sku": "MB-X1", "cost": 50.0},',
                    '            {"name": "OLED Screen", "sku": "SCR-OLED", "cost": 30.0},',
                    '            {"name": "Battery 4000mAh", "sku": "BAT-4000", "cost": 15.0},',
                    '            {"name": "ARM Processor", "sku": "PROC-ARM", "cost": 80.0},',
                    '            {"name": "LCD Screen", "sku": "SCR-LCD", "cost": 20.0},',
                    "        ],",
                    "    )",
                    "    res10k, cap100uf, mbx1, scr_oled, bat4000, proc_arm, scr_lcd = part_vids",
                    "",
                    "    # Suppliers",
                    "    sup_vids = bw.insert_vertices(",
                    '        "Supplier",',
                    "        [",
                    '            {"name": "ResistorWorld"},',
                    '            {"name": "ScreenTech"},',
                    '            {"name": "CoreComponents"},',
                    "        ],",
                    "    )",
                    "    resistor_world, screen_tech, core_components = sup_vids",
                    "",
                    "    # Products",
                    "    prod_vids = bw.insert_vertices(",
                    '        "Product",',
                    "        [",
                    '            {"name": "Smartphone X", "price": 599.0},',
                    '            {"name": "TabletPro 10", "price": 799.0},',
                    "        ],",
                    "    )",
                    "    smartphone, tablet = prod_vids",
                    "",
                    "    # Assembly: Smartphone X -> OLED screen, shared parts",
                    "    bw.insert_edges(",
                    '        "ASSEMBLED_FROM",',
                    "        [",
                    "            (smartphone, mbx1, {}),",
                    "            (smartphone, scr_oled, {}),",
                    "            (smartphone, bat4000, {}),",
                    "            (smartphone, proc_arm, {}),",
                    "            (mbx1, res10k, {}),",
                    "            (mbx1, cap100uf, {}),",
                    "        ],",
                    "    )",
                    "",
                    "    # Assembly: TabletPro 10 -> LCD screen, shared parts",
                    "    bw.insert_edges(",
                    '        "ASSEMBLED_FROM",',
                    "        [",
                    "            (tablet, mbx1, {}),",
                    "            (tablet, scr_lcd, {}),",
                    "            (tablet, bat4000, {}),",
                    "            (tablet, proc_arm, {}),",
                    "        ],",
                    "    )",
                    "",
                    "    # Supply relationships",
                    "    bw.insert_edges(",
                    '        "SUPPLIED_BY",',
                    "        [",
                    "            (res10k, resistor_world, {}),",
                    "            (cap100uf, resistor_world, {}),",
                    "            (scr_oled, screen_tech, {}),",
                    "            (scr_lcd, screen_tech, {}),",
                    "            (mbx1, core_components, {}),",
                    "            (bat4000, core_components, {}),",
                    "            (proc_arm, core_components, {}),",
                    "        ],",
                    "    )",
                    "",
                    "    bw.commit()",
                    "tx.commit()",
                    'print("Data ingested")',
                ]
            ),
            md_cell(
                [
                    "## 3. BOM Explosion",
                    "Which products are affected if RES-10K is defective?",
                    "Traverses the assembly hierarchy upward.",
                ]
            ),
            code_cell(
                [
                    'query_bom = """',
                    "    MATCH (defective:Part {sku: 'RES-10K'})",
                    "    MATCH (product:Product)-[:ASSEMBLED_FROM*]->(defective)",
                    "    RETURN product.name AS name, product.price AS price",
                    "    ORDER BY product.price DESC",
                    '"""',
                    "results = session.query(query_bom)",
                    'print("Products affected by defective RES-10K:")',
                    "for r in results:",
                    "    print(f\"  {r['name']} (${r['price']})\")",
                    'assert len(results) == 2, f"Expected 2 affected products, got {len(results)}"',
                ]
            ),
            md_cell(
                [
                    "> **Bounded vs Unbounded Paths**: `[*]` writes no upper bound, so the planner",
                    "> supplies one — **100 hops**. That suits BOM explosion, where you want *every*",
                    "> affected product regardless of depth, as long as the hierarchy is shallower",
                    "> than 100: going past the bound returns a warning that results are incomplete. Use `[*1..5]`",
                    "> to cap traversal at a known depth, as shown in the queries below. Returning",
                    "> endpoints rather than a path variable also keeps these queries cheap — Uni",
                    "> only expands full paths when one is asked for.",
                ]
            ),
            md_cell(
                [
                    "## 4. Full BOM Listing",
                    "Every part in Smartphone X with its cost, ordered by cost descending.",
                ]
            ),
            code_cell(
                [
                    'query_parts = """',
                    "    MATCH (p:Product {name: 'Smartphone X'})-[:ASSEMBLED_FROM*1..5]->(part:Part)",
                    "    RETURN part.name AS part_name, part.sku AS sku, part.cost AS cost",
                    "    ORDER BY cost DESC",
                    '"""',
                    "results = session.query(query_parts)",
                    'print("Smartphone X BOM:")',
                    "for r in results:",
                    "    print(f\"  {r['part_name']} ({r['sku']}): ${r['cost']}\")",
                ]
            ),
            md_cell(
                [
                    "## 5. Cost Rollup",
                    "Total BOM cost per product — GROUP BY product with SUM of part costs.",
                ]
            ),
            code_cell(
                [
                    'query_rollup = """',
                    "    MATCH (p:Product)-[:ASSEMBLED_FROM*1..5]->(part:Part)",
                    "    RETURN p.name AS product, SUM(part.cost) AS total_bom_cost",
                    "    ORDER BY total_bom_cost DESC",
                    '"""',
                    "results = session.query(query_rollup)",
                    'print("BOM cost rollup per product:")',
                    "for r in results:",
                    "    print(f\"  {r['product']}: ${r['total_bom_cost']:.2f}\")",
                    'assert len(results) == 2, f"Expected 2 rows, got {len(results)}"',
                ]
            ),
            md_cell(
                [
                    "## 6. Supply Chain Risk",
                    "Which supplier is critical to the most products?",
                ]
            ),
            code_cell(
                [
                    'query_risk = """',
                    "    MATCH (p:Product)-[:ASSEMBLED_FROM*1..5]->(part:Part)-[:SUPPLIED_BY]->(s:Supplier)",
                    "    RETURN s.name AS supplier, COUNT(DISTINCT p) AS products_at_risk",
                    "    ORDER BY products_at_risk DESC",
                    '"""',
                    "results = session.query(query_risk)",
                    'print("Supplier risk analysis:")',
                    "for r in results:",
                    "    print(f\"  {r['supplier']}: {r['products_at_risk']} product(s) at risk\")",
                    'assert len(results) == 3, f"Expected 3 suppliers, got {len(results)}"',
                    "top = results[0]",
                    'assert top["products_at_risk"] == 2, f"Expected 2, got {top[\'products_at_risk\']}"',
                ]
            ),
        ],
    ),
    "recommendation": create_notebook(
        "recommendation",
        [
            md_cell(
                [
                    "# Recommendation Engine",
                    "",
                    "Collaborative filtering via graph traversal combined with semantic",
                    "vector search for book recommendations.",
                ]
            ),
            code_cell(
                [
                    "import os",
                    "import shutil",
                    "import tempfile",
                    "",
                    "import uni_db",
                ]
            ),
            code_cell(
                [
                    'db_path = os.path.join(tempfile.gettempdir(), "recommendation_db")',
                    "if os.path.exists(db_path):",
                    "    shutil.rmtree(db_path)",
                    "db = uni_db.Uni.open(db_path)",
                    "session = db.session()",
                    'print(f"Opened database at {db_path}")',
                ]
            ),
            md_cell(
                [
                    "## 1. Schema",
                    "Books with 4D semantic embeddings; users linked via PURCHASED edges.",
                ]
            ),
            code_cell(
                [
                    "(",
                    "    db.schema()",
                    '    .label("User")',
                    '    .property("name", "string")',
                    "    .done()",
                    '    .label("Book")',
                    '    .property("name", "string")',
                    '    .property("genre", "string")',
                    '    .vector("embedding", 4)',
                    "    .done()",
                    '    .edge_type("PURCHASED", ["User"], ["Book"])',
                    "    .done()",
                    "    .apply()",
                    ")",
                    "",
                    'print("Schema created")',
                ]
            ),
            md_cell(
                [
                    "## 2. Ingest Data",
                ]
            ),
            code_cell(
                [
                    "# 4D embeddings: [tech, fiction, history, science]",
                    "tx = session.tx()",
                    "with tx.bulk_writer().build() as bw:",
                    "    book_vids = bw.insert_vertices(",
                    '        "Book",',
                    "        [",
                    "            {",
                    '                "name": "Clean Code",',
                    '                "genre": "tech",',
                    '                "embedding": [0.95, 0.05, 0.0, 0.0],',
                    "            },",
                    "            {",
                    '                "name": "The Pragmatic Programmer",',
                    '                "genre": "tech",',
                    '                "embedding": [0.90, 0.10, 0.0, 0.0],',
                    "            },",
                    "            {",
                    '                "name": "Designing Data-Intensive Apps",',
                    '                "genre": "tech",',
                    '                "embedding": [0.85, 0.0, 0.0, 0.15],',
                    "            },",
                    '            {"name": "Dune", "genre": "fiction", "embedding": [0.0, 0.95, 0.0, 0.05]},',
                    "            {",
                    '                "name": "Foundation",',
                    '                "genre": "fiction",',
                    '                "embedding": [0.0, 0.85, 0.0, 0.15],',
                    "            },",
                    "            {",
                    '                "name": "Sapiens",',
                    '                "genre": "history",',
                    '                "embedding": [0.0, 0.05, 0.7, 0.25],',
                    "            },",
                    "        ],",
                    "    )",
                    "    clean_code, pragmatic, ddia, dune, foundation, sapiens = book_vids",
                    "",
                    "    user_vids = bw.insert_vertices(",
                    '        "User",',
                    "        [",
                    '            {"name": "Alice"},',
                    '            {"name": "Bob"},',
                    '            {"name": "Carol"},',
                    '            {"name": "Dave"},',
                    "        ],",
                    "    )",
                    "    alice, bob, carol, dave = user_vids",
                    "",
                    "    # Purchase history",
                    "    bw.insert_edges(",
                    '        "PURCHASED",',
                    "        [",
                    "            (alice, clean_code, {}),",
                    "            (alice, pragmatic, {}),",
                    "            (bob, clean_code, {}),",
                    "            (bob, dune, {}),",
                    "            (carol, pragmatic, {}),",
                    "            (carol, foundation, {}),",
                    "            (dave, dune, {}),",
                    "            (dave, foundation, {}),",
                    "            (dave, sapiens, {}),",
                    "        ],",
                    "    )",
                    "",
                    "    bw.commit()",
                    "tx.commit()",
                    "",
                    'print("Data ingested")',
                ]
            ),
            md_cell(
                [
                    "## 3. Collaborative Filtering",
                    "Books that users-who-bought-Alice's-books also bought (that Alice hasn't read).",
                ]
            ),
            code_cell(
                [
                    'query_collab = """',
                    "    MATCH (alice:User {name: 'Alice'})-[:PURCHASED]->(b:Book)<-[:PURCHASED]-(other:User)",
                    "    WHERE other._vid <> alice._vid",
                    "    MATCH (other)-[:PURCHASED]->(rec:Book)",
                    "    WHERE NOT (alice)-[:PURCHASED]->(rec)",
                    "    RETURN rec.name AS recommendation, COUNT(DISTINCT other) AS buyers",
                    "    ORDER BY buyers DESC",
                    '"""',
                    "results = session.query(query_collab)",
                    'print("Collaborative recommendations for Alice:")',
                    "for r in results:",
                    "    print(f\"  {r['recommendation']} (bought by {r['buyers']} similar user(s))\")",
                ]
            ),
            md_cell(
                [
                    "## 4. Semantic Vector Search",
                    "Find the 3 books most similar to a 'tech' query vector.",
                ]
            ),
            code_cell(
                [
                    "tech_query = [0.95, 0.05, 0.0, 0.0]",
                    "",
                    "results = session.query(",
                    '    """',
                    "    CALL uni.vector.query('Book', 'embedding', $vec, 3)",
                    "    YIELD node, distance",
                    "    RETURN node.name AS title, node.genre AS genre, distance",
                    "    ORDER BY distance",
                    '""",',
                    '    {"vec": tech_query},',
                    ")",
                    "",
                    'print("Top 3 books semantically similar to tech query:")',
                    "for r in results:",
                    "    print(f\"  [{r['distance']:.4f}] {r['title']} ({r['genre']})\")",
                    "",
                    "# All 3 results should be tech books",
                    'genres = [r["genre"] for r in results]',
                    'assert all(g == "tech" for g in genres), f"Expected all tech, got {genres}"',
                ]
            ),
            md_cell(
                [
                    "## 5. Hybrid: Vector + Graph",
                    "Vector search for fiction books, then find which users bought them. The query asks for the 3 nearest books and there are only two fiction titles, so the third hit is Sapiens (history), at a much larger distance.",
                ]
            ),
            code_cell(
                [
                    "fiction_query = [0.0, 0.95, 0.0, 0.05]",
                    "",
                    "results = session.query(",
                    '    """',
                    "    CALL uni.vector.query('Book', 'embedding', $vec, 3)",
                    "    YIELD node, distance",
                    "    MATCH (u:User)-[:PURCHASED]->(node)",
                    "    RETURN node.name AS book, u.name AS buyer, distance",
                    "    ORDER BY distance, buyer",
                    '""",',
                    '    {"vec": fiction_query},',
                    ")",
                    "",
                    'print("Fiction book buyers (via vector + graph):")',
                    "for r in results:",
                    "    print(f\"  {r['buyer']} bought '{r['book']}' (distance={r['distance']:.4f})\")",
                ]
            ),
            md_cell(
                [
                    "## 6. Discovery: Popular Books Outside Alice's Profile",
                    "Books Alice hasn't bought, ranked by how many users bought them.",
                ]
            ),
            code_cell(
                [
                    'query_discovery = """',
                    "    MATCH (alice:User {name: 'Alice'})",
                    "    MATCH (u:User)-[:PURCHASED]->(b:Book)",
                    "    WHERE NOT (alice)-[:PURCHASED]->(b) AND u._vid <> alice._vid",
                    "    RETURN b.name AS book, COUNT(DISTINCT u) AS buyers",
                    "    ORDER BY buyers DESC",
                    '"""',
                    "results = session.query(query_discovery)",
                    'print("Popular books Alice has not read:")',
                    "for r in results:",
                    "    print(f\"  {r['book']}: {r['buyers']} buyer(s)\")",
                ]
            ),
        ],
    ),
    "rag": create_notebook(
        "rag",
        [
            md_cell(
                [
                    "# Retrieval-Augmented Generation (RAG)",
                    "",
                    "Combining vector search with knowledge graph traversal for hybrid",
                    "retrieval over Python web framework documentation.",
                ]
            ),
            code_cell(
                [
                    "import os",
                    "import shutil",
                    "import tempfile",
                    "",
                    "import uni_db",
                ]
            ),
            code_cell(
                [
                    'db_path = os.path.join(tempfile.gettempdir(), "rag_db")',
                    "if os.path.exists(db_path):",
                    "    shutil.rmtree(db_path)",
                    "db = uni_db.Uni.open(db_path)",
                    "session = db.session()",
                    'print(f"Opened database at {db_path}")',
                ]
            ),
            md_cell(
                [
                    "## 1. Schema",
                    "Text chunks with embeddings, linked to named entities via MENTIONS edges.",
                ]
            ),
            code_cell(
                [
                    "(",
                    "    db.schema()",
                    '    .label("Chunk")',
                    '    .property("chunk_id", "string")',
                    '    .property("text", "string")',
                    '    .vector("embedding", 4)',
                    "    .done()",
                    '    .label("Entity")',
                    '    .property("name", "string")',
                    '    .property("type", "string")',
                    "    .done()",
                    '    .edge_type("MENTIONS", ["Chunk"], ["Entity"])',
                    "    .done()",
                    "    .apply()",
                    ")",
                    "",
                    'print("Schema created")',
                ]
            ),
            md_cell(
                [
                    "## 2. Ingest Data",
                    "8 documentation chunks across 4 topics, with 6 entities.",
                ]
            ),
            code_cell(
                [
                    "# 4D embeddings: [auth, routing, database, testing]",
                    "tx = session.tx()",
                    "with tx.bulk_writer().build() as bw:",
                    "    chunk_vids = bw.insert_vertices(",
                    '        "Chunk",',
                    "        [",
                    "            {",
                    '                "chunk_id": "c1",',
                    '                "text": "JWT tokens issued by /auth/login endpoint. Tokens expire after 1 hour.",',
                    '                "embedding": [1.0, 0.0, 0.0, 0.0],',
                    "            },",
                    "            {",
                    '                "chunk_id": "c2",',
                    '                "text": "Token refresh via /auth/refresh. Send expired token, receive new one.",',
                    '                "embedding": [0.95, 0.05, 0.0, 0.0],',
                    "            },",
                    "            {",
                    '                "chunk_id": "c3",',
                    '                "text": "Password hashing uses bcrypt with cost factor 12.",',
                    '                "embedding": [0.85, 0.0, 0.0, 0.15],',
                    "            },",
                    "            {",
                    '                "chunk_id": "c4",',
                    '                "text": "Routes defined with @app.route decorator. Supports GET, POST, PUT, DELETE.",',
                    '                "embedding": [0.0, 1.0, 0.0, 0.0],',
                    "            },",
                    "            {",
                    '                "chunk_id": "c5",',
                    '                "text": "Middleware intercepts requests before handlers. Register with app.use().",',
                    '                "embedding": [0.05, 0.9, 0.05, 0.0],',
                    "            },",
                    "            {",
                    '                "chunk_id": "c6",',
                    '                "text": "ConnectionPool manages DB connections. Max pool size defaults to 10.",',
                    '                "embedding": [0.0, 0.0, 1.0, 0.0],',
                    "            },",
                    "            {",
                    '                "chunk_id": "c7",',
                    '                "text": "ORM models inherit from BaseModel. Columns map to database fields.",',
                    '                "embedding": [0.0, 0.1, 0.9, 0.0],',
                    "            },",
                    "            {",
                    '                "chunk_id": "c8",',
                    '                "text": "TestClient simulates HTTP requests without starting a server.",',
                    '                "embedding": [0.0, 0.2, 0.0, 0.8],',
                    "            },",
                    "        ],",
                    "    )",
                    "    c1, c2, c3, c4, c5, c6, c7, c8 = chunk_vids",
                    "",
                    "    # Entities",
                    "    entity_vids = bw.insert_vertices(",
                    '        "Entity",',
                    "        [",
                    '            {"name": "JWT", "type": "technology"},',
                    '            {"name": "authentication", "type": "concept"},',
                    '            {"name": "routing", "type": "concept"},',
                    '            {"name": "database", "type": "concept"},',
                    '            {"name": "bcrypt", "type": "technology"},',
                    '            {"name": "ConnectionPool", "type": "class"},',
                    "        ],",
                    "    )",
                    "    jwt, auth_entity, routing_entity, db_entity, bcrypt_entity, pool_entity = (",
                    "        entity_vids",
                    "    )",
                    "",
                    "    # MENTIONS edges",
                    "    bw.insert_edges(",
                    '        "MENTIONS",',
                    "        [",
                    "            (c1, jwt, {}),",
                    "            (c1, auth_entity, {}),",
                    "            (c2, jwt, {}),",
                    "            (c2, auth_entity, {}),",
                    "            (c3, bcrypt_entity, {}),",
                    "            (c3, auth_entity, {}),",
                    "            (c4, routing_entity, {}),",
                    "            (c5, routing_entity, {}),",
                    "            (c6, db_entity, {}),",
                    "            (c6, pool_entity, {}),",
                    "            (c7, db_entity, {}),",
                    "        ],",
                    "    )",
                    "",
                    "    bw.commit()",
                    "tx.commit()",
                    "",
                    'print("Data ingested")',
                ]
            ),
            md_cell(
                [
                    "## 3. Pure Vector Search",
                    "Find the 3 chunks most similar to an authentication query.",
                ]
            ),
            code_cell(
                [
                    "auth_query = [1.0, 0.0, 0.0, 0.0]",
                    "",
                    "results = session.query(",
                    '    """',
                    "    CALL uni.vector.query('Chunk', 'embedding', $vec, 3)",
                    "    YIELD node, distance",
                    "    RETURN node.chunk_id AS chunk_id, node.text AS text, distance",
                    "    ORDER BY distance",
                    '""",',
                    '    {"vec": auth_query},',
                    ")",
                    "",
                    'print("Top 3 chunks for auth query:")',
                    "for r in results:",
                    "    print(f\"  [{r['distance']:.4f}] {r['chunk_id']}: {r['text'][:60]}...\")",
                    "",
                    'chunk_ids = [r["chunk_id"] for r in results]',
                    'assert set(chunk_ids) == {"c1", "c2", "c3"}, (',
                    '    f"Expected auth chunks c1/c2/c3, got {chunk_ids}"',
                    ")",
                ]
            ),
            md_cell(
                [
                    "## 4. Graph Expansion",
                    "Same vector seeds — now also show which entities each chunk mentions.",
                ]
            ),
            code_cell(
                [
                    "results = session.query(",
                    '    """',
                    "    CALL uni.vector.query('Chunk', 'embedding', $vec, 3)",
                    "    YIELD node, distance",
                    "    MATCH (node)-[:MENTIONS]->(e:Entity)",
                    "    RETURN node.chunk_id AS chunk_id, e.name AS entity, distance",
                    "    ORDER BY distance, entity",
                    '""",',
                    '    {"vec": auth_query},',
                    ")",
                    "",
                    'print("Entities mentioned by top auth chunks:")',
                    "for r in results:",
                    "    print(f\"  {r['chunk_id']} -> {r['entity']}\")",
                ]
            ),
            md_cell(
                [
                    "## 5. Entity Bridging",
                    "Find all chunks related to the auth seeds via shared entity mentions.",
                    "This is the graph RAG technique: expand context through shared concepts.",
                ]
            ),
            code_cell(
                [
                    "results = session.query(",
                    '    """',
                    "    CALL uni.vector.query('Chunk', 'embedding', $vec, 3)",
                    "    YIELD node AS anchor, distance",
                    "    MATCH (anchor)-[:MENTIONS]->(e:Entity)<-[:MENTIONS]-(related:Chunk)",
                    "    WHERE related._vid <> anchor._vid",
                    "    RETURN anchor.chunk_id AS anchor_id, e.name AS bridge_entity,",
                    "           related.chunk_id AS related_id",
                    "    ORDER BY anchor_id, bridge_entity",
                    '""",',
                    '    {"vec": auth_query},',
                    ")",
                    "",
                    'print("Entity bridges between auth chunks:")',
                    "for r in results:",
                    "    print(f\"  {r['anchor_id']} <-> {r['related_id']} (via {r['bridge_entity']})\")",
                ]
            ),
            md_cell(
                [
                    "## 6. Context Assembly",
                    "Full hybrid pipeline: vector seeds + graph bridging -> collect unique chunks",
                    "for the LLM context window.",
                ]
            ),
            code_cell(
                [
                    "results = session.query(",
                    '    """',
                    "    CALL uni.vector.query('Chunk', 'embedding', $vec, 3)",
                    "    YIELD node AS seed, distance",
                    "    MATCH (seed)-[:MENTIONS]->(e:Entity)<-[:MENTIONS]-(related:Chunk)",
                    "    RETURN seed.chunk_id AS seed_id, seed.text AS seed_text,",
                    "           related.chunk_id AS related_id, related.text AS related_text,",
                    "           e.name AS shared_entity",
                    "    ORDER BY seed_id, shared_entity",
                    '""",',
                    '    {"vec": auth_query},',
                    ")",
                    "",
                    "# Collect all unique chunk texts for LLM context",
                    "context_chunks = {}",
                    "for r in results:",
                    '    context_chunks[r["seed_id"]] = r["seed_text"]',
                    '    context_chunks[r["related_id"]] = r["related_text"]',
                    "",
                    'print(f"Assembled {len(context_chunks)} unique chunks for LLM context:")',
                    "for cid, text in sorted(context_chunks.items()):",
                    '    print(f"  [{cid}] {text[:70]}...")',
                ]
            ),
        ],
    ),
    "fraud_detection": create_notebook(
        "fraud_detection",
        [
            md_cell(
                [
                    "# Fraud Detection",
                    "",
                    "Detecting money laundering rings (3-cycles) and shared device anomalies",
                    "using graph pattern matching.",
                ]
            ),
            code_cell(
                [
                    "import os",
                    "import shutil",
                    "import tempfile",
                    "",
                    "import uni_db",
                ]
            ),
            code_cell(
                [
                    'db_path = os.path.join(tempfile.gettempdir(), "fraud_db")',
                    "if os.path.exists(db_path):",
                    "    shutil.rmtree(db_path)",
                    "db = uni_db.Uni.open(db_path)",
                    "session = db.session()",
                    'print(f"Opened database at {db_path}")',
                ]
            ),
            md_cell(
                [
                    "## 1. Schema",
                ]
            ),
            code_cell(
                [
                    "(",
                    "    db.schema()",
                    '    .label("User")',
                    '    .property("name", "string")',
                    '    .property("email", "string")',
                    '    .property_nullable("risk_score", "float32")',
                    "    .done()",
                    '    .label("Device")',
                    '    .property("device_id", "string")',
                    "    .done()",
                    '    .edge_type("SENT_MONEY", ["User"], ["User"])',
                    '    .property("amount", "float64")',
                    "    .done()",
                    '    .edge_type("USED_DEVICE", ["User"], ["Device"])',
                    "    .done()",
                    "    .apply()",
                    ")",
                    "",
                    'print("Schema created")',
                ]
            ),
            md_cell(
                [
                    "## 2. Ingestion",
                    "5 named users, 3 devices, a money ring, and suspicious cross-device links.",
                ]
            ),
            code_cell(
                [
                    "tx = session.tx()",
                    "with tx.bulk_writer().build() as bw:",
                    "    # 5 users: 3 in a ring, 2 high-risk fraudsters",
                    "    u_vids = bw.insert_vertices(",
                    '        "User",',
                    "        [",
                    '            {"name": "Alice", "email": "alice@example.com", "risk_score": 0.10},',
                    '            {"name": "Bob", "email": "bob@example.com", "risk_score": 0.15},',
                    '            {"name": "Carlos", "email": "carlos@example.com", "risk_score": 0.20},',
                    '            {"name": "Dana", "email": "dana@example.com", "risk_score": 0.92},',
                    '            {"name": "Eve", "email": "eve@example.com", "risk_score": 0.88},',
                    "        ],",
                    "    )",
                    "    alice, bob, carlos, dana, eve = u_vids",
                    "",
                    "    # 3 devices",
                    "    d_vids = bw.insert_vertices(",
                    '        "Device",',
                    "        [",
                    '            {"device_id": "device_A"},',
                    '            {"device_id": "device_B"},',
                    '            {"device_id": "device_C"},',
                    "        ],",
                    "    )",
                    "    device_a, device_b, device_c = d_vids",
                    "",
                    "    # Money ring: Alice -> Bob -> Carlos -> Alice",
                    "    bw.insert_edges(",
                    '        "SENT_MONEY",',
                    "        [",
                    '            (alice, bob, {"amount": 9500.0}),',
                    '            (bob, carlos, {"amount": 9000.0}),',
                    '            (carlos, alice, {"amount": 8750.0}),',
                    '            (dana, eve, {"amount": 15000.0}),  # Suspicious transfer',
                    "        ],",
                    "    )",
                    "",
                    "    # Device sharing: Alice+Dana on device_A, Bob+Eve on device_B, Carlos alone on device_C",
                    "    bw.insert_edges(",
                    '        "USED_DEVICE",',
                    "        [",
                    "            (alice, device_a, {}),",
                    "            (dana, device_a, {}),",
                    "            (bob, device_b, {}),",
                    "            (eve, device_b, {}),",
                    "            (carlos, device_c, {}),",
                    "        ],",
                    "    )",
                    "",
                    "    bw.commit()",
                    "tx.commit()",
                    'print("Data ingested")',
                ]
            ),
            md_cell(
                [
                    "## 3. Ring Detection",
                    "Find 3-cycles in the money transfer graph.",
                    "Deduplication: `a._vid < b._vid AND a._vid < c._vid` prevents each ring",
                    "appearing 3 times (once per starting node).",
                ]
            ),
            code_cell(
                [
                    'query_ring = """',
                    "    MATCH (a:User)-[:SENT_MONEY]->(b:User)-[:SENT_MONEY]->(c:User)-[:SENT_MONEY]->(a)",
                    "    WHERE a._vid < b._vid AND a._vid < c._vid",
                    "    RETURN a.name AS user_a, b.name AS user_b, c.name AS user_c,",
                    "           COUNT(*) AS rings",
                    '"""',
                    "results = session.query(query_ring)",
                    'print("Money laundering rings detected:")',
                    "for r in results:",
                    "    print(",
                    "        f\"  Ring: {r['user_a']} | {r['user_b']} | {r['user_c']} ({r['rings']} ring(s))\"",
                    "    )",
                    'assert len(results) == 1, f"Expected 1 ring, got {len(results)}"',
                ]
            ),
            md_cell(
                [
                    "## 4. Ring with Transfer Amounts",
                    "Same pattern, but also retrieve edge properties to show total cycled money.",
                ]
            ),
            code_cell(
                [
                    'query_amounts = """',
                    "    MATCH (a:User)-[r1:SENT_MONEY]->(b:User)-[r2:SENT_MONEY]->(c:User)-[r3:SENT_MONEY]->(a)",
                    "    WHERE a._vid < b._vid AND a._vid < c._vid",
                    "    RETURN a.name AS user_a, b.name AS user_b, c.name AS user_c,",
                    "           r1.amount AS leg1, r2.amount AS leg2, r3.amount AS leg3,",
                    "           r1.amount + r2.amount + r3.amount AS total_cycled",
                    '"""',
                    "results = session.query(query_amounts)",
                    "for r in results:",
                    "    print(f\"Ring: {r['user_a']} -> {r['user_b']} -> {r['user_c']} -> {r['user_a']}\")",
                    "    print(f\"  Leg amounts: ${r['leg1']:.0f}, ${r['leg2']:.0f}, ${r['leg3']:.0f}\")",
                    "    print(f\"  Total cycled: ${r['total_cycled']:,.0f}\")",
                ]
            ),
            md_cell(
                [
                    "## 5. Shared Device Risk",
                    "Find users who share a device with a high-risk user (risk > 0.8).",
                    "Carlos should NOT appear — he only uses device_C alone.",
                ]
            ),
            code_cell(
                [
                    'query_shared = """',
                    "    MATCH (u:User)-[:USED_DEVICE]->(d:Device)<-[:USED_DEVICE]-(fraudster:User)",
                    "    WHERE fraudster.risk_score > 0.8 AND u._vid <> fraudster._vid",
                    "    RETURN u.name AS user, d.device_id AS device, fraudster.name AS flagged_contact",
                    "    ORDER BY user",
                    '"""',
                    "results = session.query(query_shared)",
                    'print("Users sharing device with high-risk account:")',
                    "for r in results:",
                    "    print(f\"  {r['user']} shares {r['device']} with {r['flagged_contact']}\")",
                    "",
                    'names = [r["user"] for r in results]',
                    'assert "Carlos" not in names, f"Carlos should not appear, got {names}"',
                ]
            ),
            md_cell(
                [
                    "## 6. Combined Alert: Ring + Device Sharing",
                    "Users appearing in BOTH a money ring AND sharing a device with a fraudster",
                    "are the highest-priority investigation targets.",
                ]
            ),
            code_cell(
                [
                    "# Ring members",
                    'ring_query = """',
                    "    MATCH (a:User)-[:SENT_MONEY]->(b:User)-[:SENT_MONEY]->(c:User)-[:SENT_MONEY]->(a)",
                    "    WHERE a._vid < b._vid AND a._vid < c._vid",
                    "    RETURN a.name AS n UNION",
                    "    MATCH (a:User)-[:SENT_MONEY]->(b:User)-[:SENT_MONEY]->(c:User)-[:SENT_MONEY]->(a)",
                    "    WHERE a._vid < b._vid AND a._vid < c._vid",
                    "    RETURN b.name AS n UNION",
                    "    MATCH (a:User)-[:SENT_MONEY]->(b:User)-[:SENT_MONEY]->(c:User)-[:SENT_MONEY]->(a)",
                    "    WHERE a._vid < b._vid AND a._vid < c._vid",
                    "    RETURN c.name AS n",
                    '"""',
                    'ring_members = {r["n"] for r in session.query(ring_query)}',
                    "",
                    "# Device-sharing users",
                    'device_query = """',
                    "    MATCH (u:User)-[:USED_DEVICE]->(d:Device)<-[:USED_DEVICE]-(fraudster:User)",
                    "    WHERE fraudster.risk_score > 0.8 AND u._vid <> fraudster._vid",
                    "    RETURN u.name AS n",
                    '"""',
                    'device_risk = {r["n"] for r in session.query(device_query)}',
                    "",
                    "combined = ring_members & device_risk",
                    'print(f"Ring members: {sorted(ring_members)}")',
                    'print(f"Device-sharing users: {sorted(device_risk)}")',
                    'print(f"HIGH PRIORITY (both signals): {sorted(combined)}")',
                    'assert "Alice" in combined, f"Alice should be in combined alert, got {combined}"',
                ]
            ),
        ],
    ),
    "sales_analytics": create_notebook(
        "sales_analytics",
        [
            md_cell(
                [
                    "# Regional Sales Analytics",
                    "",
                    "Combining graph traversal with columnar aggregation across multiple",
                    "regions and product categories.",
                ]
            ),
            code_cell(
                [
                    "import os",
                    "import shutil",
                    "import tempfile",
                    "",
                    "import uni_db",
                ]
            ),
            code_cell(
                [
                    'db_path = os.path.join(tempfile.gettempdir(), "sales_db")',
                    "if os.path.exists(db_path):",
                    "    shutil.rmtree(db_path)",
                    "db = uni_db.Uni.open(db_path)",
                    "session = db.session()",
                    'print(f"Opened database at {db_path}")',
                ]
            ),
            md_cell(
                [
                    "## 1. Schema",
                    "Regions, Categories, and Orders with two edge types.",
                ]
            ),
            code_cell(
                [
                    "(",
                    "    db.schema()",
                    '    .label("Region")',
                    '    .property("name", "string")',
                    "    .done()",
                    '    .label("Category")',
                    '    .property("name", "string")',
                    "    .done()",
                    '    .label("Order")',
                    '    .property("amount", "float64")',
                    "    .done()",
                    '    .edge_type("SHIPPED_TO", ["Order"], ["Region"])',
                    "    .done()",
                    '    .edge_type("IN_CATEGORY", ["Order"], ["Category"])',
                    "    .done()",
                    "    .apply()",
                    ")",
                    "",
                    'print("Schema created")',
                ]
            ),
            md_cell(
                [
                    "## 2. Ingest Data",
                    "4 regions, 3 categories, 27 orders distributed non-uniformly.",
                ]
            ),
            code_cell(
                [
                    "tx = session.tx()",
                    "with tx.bulk_writer().build() as bw:",
                    "    # Regions",
                    "    region_vids = bw.insert_vertices(",
                    '        "Region",',
                    "        [",
                    '            {"name": "North"},',
                    '            {"name": "South"},',
                    '            {"name": "East"},',
                    '            {"name": "West"},',
                    "        ],",
                    "    )",
                    "    north, south, east, west = region_vids",
                    "",
                    "    # Categories",
                    "    cat_vids = bw.insert_vertices(",
                    '        "Category",',
                    "        [",
                    '            {"name": "Electronics"},',
                    '            {"name": "Apparel"},',
                    '            {"name": "Home & Garden"},',
                    "        ],",
                    "    )",
                    "    electronics, apparel, home_garden = cat_vids",
                    "",
                    "    # Orders: (amount, region_vid, category_vid)",
                    "    orders_data = [",
                    "        # East: high-value electronics",
                    "        (1200.0, east, electronics),",
                    "        (980.0, east, electronics),",
                    "        (450.0, east, apparel),",
                    "        (120.0, east, apparel),",
                    "        (85.0, east, apparel),",
                    "        (60.0, east, home_garden),",
                    "        # West: strong Home & Garden",
                    "        (890.0, west, home_garden),",
                    "        (620.0, west, home_garden),",
                    "        (450.0, west, home_garden),",
                    "        (340.0, west, home_garden),",
                    "        (500.0, west, electronics),",
                    "        (210.0, west, apparel),",
                    "        (180.0, west, apparel),",
                    "        # South: most electronics orders",
                    "        (750.0, south, electronics),",
                    "        (680.0, south, electronics),",
                    "        (590.0, south, electronics),",
                    "        (520.0, south, electronics),",
                    "        (480.0, south, electronics),",
                    "        (300.0, south, apparel),",
                    "        (250.0, south, home_garden),",
                    "        # North: balanced mix",
                    "        (400.0, north, electronics),",
                    "        (350.0, north, electronics),",
                    "        (280.0, north, apparel),",
                    "        (260.0, north, apparel),",
                    "        (240.0, north, apparel),",
                    "        (320.0, north, home_garden),",
                    "        (290.0, north, home_garden),",
                    "    ]",
                    "",
                    '    order_props = [{"amount": amt} for amt, _, _ in orders_data]',
                    '    order_vids = bw.insert_vertices("Order", order_props)',
                    "",
                    "    shipped_edges = [(ov, rv, {}) for ov, (_, rv, _) in zip(order_vids, orders_data)]",
                    "    category_edges = [(ov, cv, {}) for ov, (_, _, cv) in zip(order_vids, orders_data)]",
                    "",
                    '    bw.insert_edges("SHIPPED_TO", shipped_edges)',
                    '    bw.insert_edges("IN_CATEGORY", category_edges)',
                    "    bw.commit()",
                    "tx.commit()",
                    'print("Data ingested")',
                ]
            ),
            md_cell(
                [
                    "## 3. Revenue by Region",
                    "Total revenue and order count per region, ordered by revenue.",
                ]
            ),
            code_cell(
                [
                    'query_region = """',
                    "    MATCH (r:Region)<-[:SHIPPED_TO]-(o:Order)",
                    "    RETURN r.name AS region, COUNT(o) AS order_count, SUM(o.amount) AS total_revenue",
                    "    ORDER BY total_revenue DESC",
                    '"""',
                    "results = session.query(query_region)",
                    'print("Revenue by region:")',
                    "for r in results:",
                    "    print(",
                    "        f\"  {r['region']:10s}: {r['order_count']:3d} orders, ${r['total_revenue']:8.2f}\"",
                    "    )",
                    'assert len(results) == 4, f"Expected 4 regions, got {len(results)}"',
                ]
            ),
            md_cell(
                [
                    "## 4. Region × Category Breakdown",
                    "12-row breakdown showing revenue for every region/category pair.",
                ]
            ),
            code_cell(
                [
                    'query_breakdown = """',
                    "    MATCH (r:Region)<-[:SHIPPED_TO]-(o:Order)-[:IN_CATEGORY]->(c:Category)",
                    "    RETURN r.name AS region, c.name AS category,",
                    "           COUNT(o) AS orders, SUM(o.amount) AS revenue",
                    "    ORDER BY region, revenue DESC",
                    '"""',
                    "results = session.query(query_breakdown)",
                    'print("Region x Category breakdown:")',
                    "current_region = None",
                    "for r in results:",
                    '    if r["region"] != current_region:',
                    '        current_region = r["region"]',
                    '        print(f"  {current_region}:")',
                    "    print(f\"    {r['category']:15s}: {r['orders']} orders, ${r['revenue']:.2f}\")",
                    "assert len(results) == 12, (",
                    '    f"Expected 12 rows (4 regions x 3 categories), got {len(results)}"',
                    ")",
                ]
            ),
            md_cell(
                [
                    "## 5. Top Orders per Region",
                    "Highest-value orders in each region.",
                ]
            ),
            code_cell(
                [
                    "from collections import defaultdict",
                    "",
                    "# Query top 2 orders per region by fetching all and processing",
                    'query_top = """',
                    "    MATCH (r:Region)<-[:SHIPPED_TO]-(o:Order)",
                    "    RETURN r.name AS region, o.amount AS amount",
                    "    ORDER BY region, amount DESC",
                    '"""',
                    "all_orders = session.query(query_top)",
                    "",
                    "# Group by region, take top 2",
                    "region_orders = defaultdict(list)",
                    "for row in all_orders:",
                    '    region_orders[row["region"]].append(row["amount"])',
                    "",
                    'print("Top 2 orders per region:")',
                    "for region in sorted(region_orders):",
                    "    top2 = region_orders[region][:2]",
                    "    print(f\"  {region}: {[f'${v:.0f}' for v in top2]}\")",
                    "",
                    'assert region_orders["East"][0] == 1200.0, "East should lead with $1200"',
                ]
            ),
            md_cell(
                [
                    "## 6. Best Category per Region",
                    "The highest-revenue category for each region.",
                ]
            ),
            code_cell(
                [
                    'query_best_cat = """',
                    "    MATCH (r:Region)<-[:SHIPPED_TO]-(o:Order)-[:IN_CATEGORY]->(c:Category)",
                    "    RETURN r.name AS region, c.name AS category, SUM(o.amount) AS revenue",
                    "    ORDER BY region, revenue DESC",
                    '"""',
                    "results = session.query(query_best_cat)",
                    "",
                    "# Take first (highest revenue) category per region",
                    "best = {}",
                    "for r in results:",
                    '    if r["region"] not in best:',
                    '        best[r["region"]] = (r["category"], r["revenue"])',
                    "",
                    'print("Best category per region:")',
                    "for region, (cat, rev) in sorted(best.items()):",
                    '    print(f"  {region:10s}: {cat} (${rev:.2f})")',
                    "",
                    "# The best category varies across regions",
                    "best_cats = [cat for cat, _ in best.values()]",
                    'assert len(set(best_cats)) > 1, f"Expected variance across regions, got {best_cats}"',
                ]
            ),
        ],
    ),
}

BINDINGS_ONLY_NOTEBOOKS = {
    "forks": create_notebook(
        "forks",
        [
            md_cell(
                [
                    "# Forks: write-audit-publish (Python sync)",
                    "",
                    "Named, durable, isolated graph branches with structural diff and",
                    "promote-back semantics. This notebook walks the",
                    "**write-audit-publish** loop end to end:",
                    "",
                    "1. Seed primary with a small social graph.",
                    "2. Open a fork; derive new edges from a candidate rule.",
                    "3. Audit the result via `db.diff_fork_primary` before deciding.",
                    "4. Publish via `db.promote_from_fork` with mixed vertex + edge patterns.",
                    "5. Drop the fork; primary now has the new state.",
                    "",
                    "Identity is content-addressed UID for vertices and content-derived",
                    "edge UID for edges — unrelated forks with overlapping VIDs still",
                    "pair correctly, and parallel edges with different property bags",
                    "promote independently.",
                ]
            ),
            code_cell(
                [
                    "import uni_db",
                ]
            ),
            md_cell(
                [
                    "## 1. Open a database, define schema",
                    "",
                    "In-memory database with a `Person` label and two edge types:",
                    "`KNOWS` (the input social graph) and `FRIEND_OF_FRIEND`",
                    "(what our hypothesis will derive).",
                ]
            ),
            code_cell(
                [
                    "db = uni_db.Uni.builder().disable_fork_sweeper(True).build()",
                    "",
                    'db.schema().label("Person").property("name", "string").apply()',
                    'db.schema().edge_type("KNOWS", ["Person"], ["Person"]).apply()',
                    'db.schema().edge_type("FRIEND_OF_FRIEND", ["Person"], ["Person"]).apply()',
                    "",
                    'print("schema applied")',
                ]
            ),
            md_cell(
                [
                    "## 2. Seed primary with a small social graph",
                    "",
                    "Four people, three KNOWS edges in a chain:",
                    "`alice → bob → carol → dave`.",
                ]
            ),
            code_cell(
                [
                    "primary = db.session()",
                    "tx = primary.tx()",
                    "tx.execute(",
                    "    \"CREATE (alice:Person {name: 'alice'}),\"",
                    "    \"       (bob:Person {name: 'bob'}),\"",
                    "    \"       (carol:Person {name: 'carol'}),\"",
                    "    \"       (dave:Person {name: 'dave'}),\"",
                    '    "       (alice)-[:KNOWS]->(bob),"',
                    '    "       (bob)-[:KNOWS]->(carol),"',
                    '    "       (carol)-[:KNOWS]->(dave)"',
                    ")",
                    "tx.commit()",
                    "db.flush()",
                    "",
                    'print("seeded primary with 4 vertices + 3 KNOWS edges")',
                ]
            ),
            md_cell(
                [
                    "## 3. Stage a hypothesis on a fork",
                    "",
                    "Fork `hypothesis_a` and run a candidate rule: derive",
                    "`FRIEND_OF_FRIEND` edges where two people share a common",
                    "KNOWS neighbor (2-hop closure). The fork is fully",
                    "writable — same `tx.execute` API as primary.",
                ]
            ),
            code_cell(
                [
                    'fork = primary.fork("hypothesis_a").build()',
                    "tx = fork.tx()",
                    "tx.execute(",
                    '    "MATCH (a:Person)-[:KNOWS]->(b:Person)-[:KNOWS]->(c:Person) "',
                    '    "WHERE id(a) <> id(c) "',
                    '    "CREATE (a)-[:FRIEND_OF_FRIEND]->(c)"',
                    ")",
                    "tx.commit()",
                    "fork.flush()",
                    "del fork  # release the session before promote opens a fresh one",
                    "",
                    'print("hypothesis_a: staged 2-hop FRIEND_OF_FRIEND derivation")',
                ]
            ),
            md_cell(
                [
                    "## 4. Audit via `diff_fork_primary`",
                    "",
                    "Returns a `ForkDiff` describing what the fork added,",
                    "deleted, and changed relative to primary. Rows are",
                    "matched by content-addressed UID for vertices and",
                    "content-derived edge UID for edges. A row the fork",
                    "edited is reported in `changed` (a `VertexPropertyChange`",
                    "or `EdgePropertyChange`), not as an added+deleted pair:",
                    "a vertex pairs by `(label, ext_id)`, and a vertex or edge",
                    "the fork inherited from primary pairs by its id. This",
                    "hypothesis only adds edges, so `changed` stays empty.",
                ]
            ),
            code_cell(
                [
                    'diff = db.diff_fork_primary("hypothesis_a")',
                    "",
                    "print(",
                    '    f"diff: +{len(diff.vertices.added)} vertices, "',
                    '    f"+{len(diff.edges.added)} edges, "',
                    '    f"~{len(diff.vertices.changed)} changed"',
                    ")",
                    "",
                    "for e in diff.edges.added:",
                    "    short = e.edge_uid[-8:]",
                    '    print(f"  + (…{short}) [:{e.edge_type}] (between two Persons)")',
                ]
            ),
            md_cell(
                [
                    "## 5. Publish: `promote_from_fork`",
                    "",
                    "Pass both a vertex pattern and an edge pattern in one",
                    "call. All inserts run inside a single primary",
                    "transaction; vertices promoted by the first pattern are",
                    "visible as endpoint candidates to the second pattern via",
                    "an in-memory cache.",
                ]
            ),
            code_cell(
                [
                    "report = db.promote_from_fork(",
                    '    "hypothesis_a",',
                    "    [",
                    '        uni_db.PromotePattern.label("Person"),',
                    '        uni_db.PromotePattern.edge_type("FRIEND_OF_FRIEND"),',
                    "    ],",
                    ")",
                    "",
                    "print(",
                    '    f"inserted: {report.vertices_inserted} vertices, "',
                    '    f"{report.edges_inserted} edges "',
                    '    f"(skipped: {report.vertices_skipped_uid_conflict} UID conflicts, "',
                    '    f"{report.edges_skipped_duplicate} dup edges, "',
                    '    f"{report.edges_skipped_no_endpoint} orphans)"',
                    ")",
                ]
            ),
            md_cell(
                [
                    "## 6. Drop the fork; primary now has the new edges",
                ]
            ),
            code_cell(
                [
                    'db.drop_fork("hypothesis_a")',
                    "",
                    "rows = primary.query(",
                    '    "MATCH (a:Person)-[r]->(b:Person) "',
                    '    "RETURN a.name AS src, type(r) AS rel, b.name AS dst "',
                    '    "ORDER BY rel, src, dst"',
                    ").rows",
                    "",
                    "for row in rows:",
                    "    print(f\"  ({row.get('src')})-[:{row.get('rel')}]->({row.get('dst')})\")",
                ]
            ),
            md_cell(
                [
                    "## Wrap-up",
                    "",
                    "- **Isolation** — the fork's writes never touched primary",
                    "  until `promote_from_fork` was called.",
                    "- **Audit before publish** — `diff_fork_primary` lets",
                    "  you see exactly what the rule produced.",
                    "- **Atomic publish** — every pattern in",
                    "  `promote_from_fork` runs in one primary transaction.",
                    "- **Content-addressed identity** — UID dedup; parallel",
                    "  edges with different property bags are distinct.",
                    "",
                    "The same surface exists in Rust (`examples/rust/forks.ipynb`)",
                    "and against `uni_db.AsyncUni` (`forks_async.ipynb`).",
                ]
            ),
        ],
    ),
    "forks_async": create_notebook(
        "forks_async",
        [
            md_cell(
                [
                    "# Forks: write-audit-publish (Python async)",
                    "",
                    "Same scenario as `forks.ipynb` but built against",
                    "`uni_db.AsyncUni` so every database call is awaitable.",
                    "Useful for callers that already live in an asyncio event",
                    "loop (web servers, async agents).",
                    "",
                    "Jupyter's IPython kernel runs cells inside an event loop,",
                    "so we can `await` directly — no `asyncio.run(...)` needed",
                    "at the cell level. The companion `run_notebooks.py` test",
                    "harness uses `PyCF_ALLOW_TOP_LEVEL_AWAIT` to execute the",
                    "same code outside Jupyter.",
                ]
            ),
            code_cell(
                [
                    "import uni_db",
                ]
            ),
            md_cell(
                [
                    "## 1. Open a database, define schema",
                    "",
                    "`uni_db.AsyncUni.builder()` is the async-API entry point",
                    "— every subsequent call returns a coroutine. Builders",
                    "are constructed synchronously and only their terminal",
                    "`.build()` / `.apply()` are awaitable.",
                ]
            ),
            code_cell(
                [
                    "db = await uni_db.AsyncUni.builder().disable_fork_sweeper(True).build()",
                    "",
                    'await db.schema().label("Person").property("name", "string").apply()',
                    'await db.schema().edge_type("KNOWS", ["Person"], ["Person"]).apply()',
                    'await db.schema().edge_type("FRIEND_OF_FRIEND", ["Person"], ["Person"]).apply()',
                    "",
                    'print("schema applied")',
                ]
            ),
            md_cell(
                [
                    "## 2. Seed primary with a small social graph",
                ]
            ),
            code_cell(
                [
                    "primary = db.session()",
                    "tx = await primary.tx()",
                    "await tx.execute(",
                    "    \"CREATE (alice:Person {name: 'alice'}),\"",
                    "    \"       (bob:Person {name: 'bob'}),\"",
                    "    \"       (carol:Person {name: 'carol'}),\"",
                    "    \"       (dave:Person {name: 'dave'}),\"",
                    '    "       (alice)-[:KNOWS]->(bob),"',
                    '    "       (bob)-[:KNOWS]->(carol),"',
                    '    "       (carol)-[:KNOWS]->(dave)"',
                    ")",
                    "await tx.commit()",
                    "await db.flush()",
                    "",
                    'print("seeded primary with 4 vertices + 3 KNOWS edges")',
                ]
            ),
            md_cell(
                [
                    "## 3. Stage a hypothesis on a fork",
                ]
            ),
            code_cell(
                [
                    'fork = await primary.fork("hypothesis_a").build()',
                    "tx = await fork.tx()",
                    "await tx.execute(",
                    '    "MATCH (a:Person)-[:KNOWS]->(b:Person)-[:KNOWS]->(c:Person) "',
                    '    "WHERE id(a) <> id(c) "',
                    '    "CREATE (a)-[:FRIEND_OF_FRIEND]->(c)"',
                    ")",
                    "await tx.commit()",
                    "await fork.flush()",
                    "del fork  # release the session before promote opens a fresh one",
                    "",
                    'print("hypothesis_a: staged 2-hop FRIEND_OF_FRIEND derivation")',
                ]
            ),
            md_cell(
                [
                    "## 4. Audit via `diff_fork_primary`",
                ]
            ),
            code_cell(
                [
                    'diff = await db.diff_fork_primary("hypothesis_a")',
                    "",
                    "print(",
                    '    f"diff: +{len(diff.vertices.added)} vertices, "',
                    '    f"+{len(diff.edges.added)} edges, "',
                    '    f"~{len(diff.vertices.changed)} changed"',
                    ")",
                    "",
                    "for e in diff.edges.added:",
                    "    short = e.edge_uid[-8:]",
                    '    print(f"  + (…{short}) [:{e.edge_type}] (between two Persons)")',
                ]
            ),
            md_cell(
                [
                    "## 5. Publish: `promote_from_fork`",
                ]
            ),
            code_cell(
                [
                    "report = await db.promote_from_fork(",
                    '    "hypothesis_a",',
                    "    [",
                    '        uni_db.PromotePattern.label("Person"),',
                    '        uni_db.PromotePattern.edge_type("FRIEND_OF_FRIEND"),',
                    "    ],",
                    ")",
                    "",
                    "print(",
                    '    f"inserted: {report.vertices_inserted} vertices, "',
                    '    f"{report.edges_inserted} edges "',
                    '    f"(skipped: {report.vertices_skipped_uid_conflict} UID conflicts, "',
                    '    f"{report.edges_skipped_duplicate} dup edges, "',
                    '    f"{report.edges_skipped_no_endpoint} orphans)"',
                    ")",
                ]
            ),
            md_cell(
                [
                    "## 6. Drop the fork; primary now has the new edges",
                ]
            ),
            code_cell(
                [
                    'await db.drop_fork("hypothesis_a")',
                    "",
                    "result = await primary.query(",
                    '    "MATCH (a:Person)-[r]->(b:Person) "',
                    '    "RETURN a.name AS src, type(r) AS rel, b.name AS dst "',
                    '    "ORDER BY rel, src, dst"',
                    ")",
                    "",
                    "for row in result.rows:",
                    "    print(f\"  ({row.get('src')})-[:{row.get('rel')}]->({row.get('dst')})\")",
                ]
            ),
            md_cell(
                [
                    "## Wrap-up",
                    "",
                    "The async API mirrors the sync surface 1:1 — every",
                    "method returns a coroutine, builders construct",
                    "synchronously and await their terminal step. From an",
                    "async caller you get the full fork track without the",
                    "sync runtime blocking your event loop.",
                    "",
                    "Companions: `forks.ipynb` (Python sync) and",
                    "`examples/rust/forks.ipynb` (Rust via evcxr).",
                ]
            ),
        ],
    ),
}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--check",
        action="store_true",
        help="Report notebooks that differ from the generator; write nothing.",
    )
    args = parser.parse_args(argv)

    stale = []
    targets = [(name, nb, [SCRIPT_DIR, WEBSITE_DIR]) for name, nb in NOTEBOOKS.items()]
    targets += [
        (name, nb, [SCRIPT_DIR]) for name, nb in BINDINGS_ONLY_NOTEBOOKS.items()
    ]
    for name, notebook, out_dirs in targets:
        text = render(notebook)
        for out_dir in out_dirs:
            path = out_dir / f"{name}.ipynb"
            rel = path.relative_to(REPO_ROOT)
            if args.check:
                if not path.exists() or path.read_text(encoding="utf-8") != text:
                    stale.append(rel)
            else:
                path.write_text(text, encoding="utf-8")
                print(f"Generated {rel}")

    if args.check:
        if stale:
            for rel in stale:
                print(f"stale: {rel}", file=sys.stderr)
            print(
                "Run python3 bindings/uni-db/examples/generate_notebooks.py",
                file=sys.stderr,
            )
            return 1
        print("uni-db notebooks are up to date.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
