#!/usr/bin/env python3
"""Generate the Rust example notebooks (evcxr kernel).

The five use-case notebooks are written to two places:

- ``examples/rust/`` (next to this script)
- ``website/docs/examples/rust/`` (the copy the documentation site renders)

``forks.ipynb`` is written to ``examples/rust/`` only. The copies differ only
in the ``:dep`` paths, which evcxr resolves relative to the notebook's
directory, so each copy points at ``crates/uni`` from where it lives.

The kernel links every dependency into each cell. ``uni_notebook`` is a shared
library instead, so that all cells use one ``tokio`` and one ``uni-db``.

Edit the cells here, never the ``.ipynb`` files, then regenerate.

The notebooks use evcxr_jupyter as the Rust kernel. Install it with
``cargo install evcxr_jupyter && evcxr_jupyter --install``. evcxr runs
top-level ``.await`` and ``?`` in a cell on its own tokio runtime.

Usage:
    python3 generate_notebooks.py          # write every copy
    python3 generate_notebooks.py --check  # exit 1 if a copy differs
"""

import argparse
import hashlib
import json
import sys
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parents[1]
WEBSITE_DIR = REPO_ROOT / "website" / "docs" / "examples" / "rust"

# Marker replaced by the `:dep` cell for the directory being written.
DEPS = {"deps": True}


def _cell_id(notebook_key: str, index: int, cell_type: str) -> str:
    """Generate a deterministic cell ID from notebook key, index and cell type."""
    raw = f"{notebook_key}:{index}:{cell_type}".encode("utf-8")
    return hashlib.sha256(raw).hexdigest()[:32]


def md_cell(lines):
    return {"cell_type": "markdown", "metadata": {}, "source": "\n".join(lines)}


def code_cell(lines):
    return {
        "cell_type": "code",
        "execution_count": None,
        "metadata": {},
        "outputs": [],
        "source": "\n".join(lines),
    }


def deps_cell(out_dir: Path):
    """The evcxr `:dep` cell, with the crate path relative to `out_dir`."""
    crate = Path("..")
    for _ in out_dir.relative_to(REPO_ROOT).parts[1:]:
        crate = crate / ".."
    crate_path = (crate / "crates" / "uni").as_posix()
    shared_path = (crate / "examples" / "rust" / "uni_notebook").as_posix()
    return code_cell(
        [
            f':dep uni-db = {{ path = "{crate_path}" }}',
            ':dep tokio = { version = "1", features = ["full"] }',
            f':dep uni_notebook = {{ path = "{shared_path}" }}',
            "",
            "// Loads uni-db once for all cells; without it a later cell panics.",
            "extern crate uni_notebook;",
            "",
        ]
    )


def build_notebook(notebook_key, cells, out_dir: Path):
    built = []
    for i, cell in enumerate(cells):
        cell = deps_cell(out_dir) if cell is DEPS else dict(cell)
        cell["id"] = _cell_id(notebook_key, i, cell["cell_type"])
        built.append(cell)
    return {
        "cells": built,
        "metadata": {
            "kernelspec": {
                "display_name": "Rust",
                "language": "rust",
                "name": "rust",
            },
            "language_info": {
                "codemirror_mode": "rust",
                "file_extension": ".rs",
                "mimetype": "text/rust",
                "name": "Rust",
                "pygments_lexer": "rust",
                "version": "",
            },
        },
        "nbformat": 4,
        "nbformat_minor": 5,
    }


def render(notebook):
    return json.dumps(notebook, indent=2, ensure_ascii=False)


NOTEBOOKS = {
    "supply_chain": [
        md_cell(
            [
                "# Supply Chain Management with Uni (Rust)",
                "",
                "BOM explosion, cost rollup, and supplier risk analysis using Uni's native Rust API.",
            ]
        ),
        DEPS,
        code_cell(
            [
                "use uni_db::{Uni, DataType, IndexType, ScalarType, VectorMetric, VectorAlgo, VectorIndexCfg, Value};",
                "use std::collections::HashMap;",
                "",
            ]
        ),
        code_cell(
            [
                "let db_path = \"./supply_chain_db\";",
                "",
                "// Clean up any existing database",
                "if std::path::Path::new(db_path).exists() {",
                "    std::fs::remove_dir_all(db_path).unwrap();",
                "}",
                "",
                "let db = Uni::open(db_path).build().await?;",
                "println!(\"Opened database at {}\", db_path);",
                "",
            ]
        ),
        md_cell(
            [
                "## 1. Define Schema",
                "",
                "Parts (with name), Suppliers, and Products, along with ASSEMBLED_FROM and SUPPLIED_BY relationships.",
            ]
        ),
        code_cell(
            [
                "db.schema()",
                "    .label(\"Part\")",
                "        .property(\"name\", DataType::String)",
                "        .property(\"sku\",  DataType::String)",
                "        .property(\"cost\", DataType::Float64)",
                "        .index(\"sku\", IndexType::Scalar(ScalarType::Hash))",
                "    .label(\"Supplier\")",
                "        .property(\"name\", DataType::String)",
                "    .label(\"Product\")",
                "        .property(\"name\",  DataType::String)",
                "        .property(\"price\", DataType::Float64)",
                "    .edge_type(\"ASSEMBLED_FROM\", &[\"Product\", \"Part\"], &[\"Part\"])",
                "    .edge_type(\"SUPPLIED_BY\",    &[\"Part\"],             &[\"Supplier\"])",
                "    .apply()",
                "    .await?;",
                "",
                "println!(\"Schema created successfully\");",
            ]
        ),
        md_cell(
            [
                "## 2. Ingest Data",
                "",
                "7 parts, 3 suppliers, 2 products — same topology as the Python notebook.",
            ]
        ),
        code_cell(
            [
                "let session = db.session();",
                "let tx = session.tx().await?;",
                "",
                "// 7 parts",
                "let part_props: Vec<HashMap<String, Value>> = vec![",
                "    HashMap::from([(\"name\".to_string(), Value::from(\"Resistor 10K\")),    (\"sku\".to_string(), Value::from(\"RES-10K\")),   (\"cost\".to_string(), Value::from(0.05))]),",
                "    HashMap::from([(\"name\".to_string(), Value::from(\"Capacitor 100uF\")), (\"sku\".to_string(), Value::from(\"CAP-100UF\")), (\"cost\".to_string(), Value::from(0.08))]),",
                "    HashMap::from([(\"name\".to_string(), Value::from(\"Motherboard X1\")),  (\"sku\".to_string(), Value::from(\"MB-X1\")),     (\"cost\".to_string(), Value::from(50.0))]),",
                "    HashMap::from([(\"name\".to_string(), Value::from(\"OLED Screen\")),     (\"sku\".to_string(), Value::from(\"SCR-OLED\")),  (\"cost\".to_string(), Value::from(30.0))]),",
                "    HashMap::from([(\"name\".to_string(), Value::from(\"Battery 4000mAh\")), (\"sku\".to_string(), Value::from(\"BAT-4000\")),  (\"cost\".to_string(), Value::from(15.0))]),",
                "    HashMap::from([(\"name\".to_string(), Value::from(\"ARM Processor\")),   (\"sku\".to_string(), Value::from(\"PROC-ARM\")),  (\"cost\".to_string(), Value::from(80.0))]),",
                "    HashMap::from([(\"name\".to_string(), Value::from(\"LCD Screen\")),      (\"sku\".to_string(), Value::from(\"SCR-LCD\")),   (\"cost\".to_string(), Value::from(20.0))]),",
                "];",
                "",
                "let part_vids = tx.bulk_insert_vertices(\"Part\", part_props).await?;",
                "let (res10k, cap100uf, mbx1, scr_oled, bat4000, proc_arm, scr_lcd) =",
                "    (part_vids[0], part_vids[1], part_vids[2], part_vids[3], part_vids[4], part_vids[5], part_vids[6]);",
                "",
                "// 3 suppliers",
                "let sup_props: Vec<HashMap<String, Value>> = vec![",
                "    HashMap::from([(\"name\".to_string(), Value::from(\"ResistorWorld\"))]),",
                "    HashMap::from([(\"name\".to_string(), Value::from(\"ScreenTech\"))]),",
                "    HashMap::from([(\"name\".to_string(), Value::from(\"CoreComponents\"))]),",
                "];",
                "let sup_vids = tx.bulk_insert_vertices(\"Supplier\", sup_props).await?;",
                "let (resistor_world, screen_tech, core_components) = (sup_vids[0], sup_vids[1], sup_vids[2]);",
                "",
                "// 2 products",
                "let prod_props: Vec<HashMap<String, Value>> = vec![",
                "    HashMap::from([(\"name\".to_string(), Value::from(\"Smartphone X\")), (\"price\".to_string(), Value::from(599.0))]),",
                "    HashMap::from([(\"name\".to_string(), Value::from(\"TabletPro 10\")), (\"price\".to_string(), Value::from(799.0))]),",
                "];",
                "let prod_vids = tx.bulk_insert_vertices(\"Product\", prod_props).await?;",
                "let (smartphone, tablet) = (prod_vids[0], prod_vids[1]);",
                "",
                "// Smartphone X assembly",
                "tx.bulk_insert_edges(\"ASSEMBLED_FROM\", vec![",
                "    (smartphone, mbx1,     HashMap::new()),",
                "    (smartphone, scr_oled, HashMap::new()),",
                "    (smartphone, bat4000,  HashMap::new()),",
                "    (smartphone, proc_arm, HashMap::new()),",
                "    (mbx1,       res10k,   HashMap::new()),",
                "    (mbx1,       cap100uf, HashMap::new()),",
                "]).await?;",
                "",
                "// TabletPro 10 assembly",
                "tx.bulk_insert_edges(\"ASSEMBLED_FROM\", vec![",
                "    (tablet, mbx1,    HashMap::new()),",
                "    (tablet, scr_lcd, HashMap::new()),",
                "    (tablet, bat4000, HashMap::new()),",
                "    (tablet, proc_arm, HashMap::new()),",
                "]).await?;",
                "",
                "// Supply relationships",
                "tx.bulk_insert_edges(\"SUPPLIED_BY\", vec![",
                "    (res10k,   resistor_world,  HashMap::new()),",
                "    (cap100uf, resistor_world,  HashMap::new()),",
                "    (scr_oled, screen_tech,     HashMap::new()),",
                "    (scr_lcd,  screen_tech,     HashMap::new()),",
                "    (mbx1,     core_components, HashMap::new()),",
                "    (bat4000,  core_components, HashMap::new()),",
                "    (proc_arm, core_components, HashMap::new()),",
                "]).await?;",
                "",
                "tx.commit().await?;",
                "db.flush().await?;",
                "println!(\"Data ingested and flushed\");",
            ]
        ),
        md_cell(
            [
                "## 3. BOM Explosion",
                "",
                "Which products are affected if RES-10K is defective? Traverses the assembly hierarchy upward.",
            ]
        ),
        code_cell(
            [
                "let query = r#\"",
                "    MATCH (defective:Part {sku: 'RES-10K'})",
                "    MATCH (product:Product)-[:ASSEMBLED_FROM*]->(defective)",
                "    RETURN product.name AS name, product.price AS price",
                "    ORDER BY product.price DESC",
                "\"#;",
                "",
                "let results = session.query(query).await?;",
                "println!(\"Products affected by defective RES-10K:\");",
                "for row in results.rows() {",
                "    println!(\"  {:?}\", row);",
                "}",
                "assert!(results.len() == 2, \"Expected 2 affected products, got {}\", results.len());",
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
                "",
                "Every part in Smartphone X with its cost, ordered by cost descending.",
            ]
        ),
        code_cell(
            [
                "let query_parts = r#\"",
                "    MATCH (p:Product {name: 'Smartphone X'})-[:ASSEMBLED_FROM*1..5]->(part:Part)",
                "    RETURN part.name AS part_name, part.sku AS sku, part.cost AS cost",
                "    ORDER BY cost DESC",
                "\"#;",
                "",
                "let results = session.query(query_parts).await?;",
                "println!(\"Smartphone X BOM:\");",
                "for row in results.rows() {",
                "    println!(\"  {:?}\", row);",
                "}",
            ]
        ),
        md_cell(
            [
                "## 5. Cost Rollup",
                "",
                "Total BOM cost per product — GROUP BY product with SUM of part costs.",
            ]
        ),
        code_cell(
            [
                "let query_rollup = r#\"",
                "    MATCH (p:Product)-[:ASSEMBLED_FROM*1..5]->(part:Part)",
                "    RETURN p.name AS product, SUM(part.cost) AS total_bom_cost",
                "    ORDER BY total_bom_cost DESC",
                "\"#;",
                "",
                "let results = session.query(query_rollup).await?;",
                "println!(\"BOM cost rollup per product:\");",
                "for row in results.rows() {",
                "    println!(\"  {:?}\", row);",
                "}",
                "assert!(results.len() == 2, \"Expected 2 rows, got {}\", results.len());",
            ]
        ),
        md_cell(
            [
                "## 6. Supply Chain Risk",
                "",
                "Which supplier is critical to the most products?",
            ]
        ),
        code_cell(
            [
                "let query_risk = r#\"",
                "    MATCH (p:Product)-[:ASSEMBLED_FROM*1..5]->(part:Part)-[:SUPPLIED_BY]->(s:Supplier)",
                "    RETURN s.name AS supplier, COUNT(DISTINCT p) AS products_at_risk,",
                "           COUNT(DISTINCT part) AS parts_supplied",
                "    ORDER BY products_at_risk DESC, parts_supplied DESC",
                "\"#;",
                "",
                "let results = session.query(query_risk).await?;",
                "println!(\"Supplier risk analysis:\");",
                "for row in results.rows() {",
                "    println!(\"  {:?}\", row);",
                "}",
                "// All three suppliers reach both products; CoreComponents ranks first",
                "// because it supplies the most parts (mbx1, bat4000, proc_arm).",
                "println!(\"Top supplier: {:?}\", results.rows()[0]);",
            ]
        ),
    ],
    "recommendation": [
        md_cell(
            [
                "# Recommendation Engine (Rust)",
                "",
                "Collaborative filtering via graph traversal combined with semantic vector search for book recommendations.",
            ]
        ),
        DEPS,
        code_cell(
            [
                "use uni_db::{Uni, DataType, IndexType, ScalarType, VectorMetric, VectorAlgo, VectorIndexCfg, Value};",
                "use std::collections::HashMap;",
                "",
            ]
        ),
        code_cell(
            [
                "let db_path = \"./recommendation_db\";",
                "",
                "// Clean up any existing database",
                "if std::path::Path::new(db_path).exists() {",
                "    std::fs::remove_dir_all(db_path).unwrap();",
                "}",
                "",
                "let db = Uni::open(db_path).build().await?;",
                "println!(\"Opened database at {}\", db_path);",
                "",
            ]
        ),
        md_cell(
            [
                "## 1. Schema",
                "",
                "Books with 4D semantic embeddings (L2 metric); users linked via PURCHASED edges.",
            ]
        ),
        code_cell(
            [
                "db.schema()",
                "    .label(\"User\")",
                "        .property(\"name\", DataType::String)",
                "    .label(\"Book\")",
                "        .property(\"name\",      DataType::String)",
                "        .property(\"genre\",     DataType::String)",
                "        .property(\"embedding\", DataType::Vector { dimensions: 4 })",
                "        .index(\"embedding\", IndexType::Vector(VectorIndexCfg {",
                "            algorithm: VectorAlgo::Flat,",
                "            metric: VectorMetric::L2,",
                "            embedding: None,",
                "        }))",
                "    .edge_type(\"PURCHASED\", &[\"User\"], &[\"Book\"])",
                "    .apply()",
                "    .await?;",
                "",
                "println!(\"Schema created\");",
            ]
        ),
        md_cell(
            [
                "## 2. Ingest Data",
            ]
        ),
        code_cell(
            [
                "let session = db.session();",
                "let tx = session.tx().await?;",
                "",
                "// 4D embeddings: [tech, fiction, history, science]",
                "let books: Vec<HashMap<String, Value>> = vec![",
                "    HashMap::from([",
                "        (\"name\".to_string(),      Value::from(\"Clean Code\")),",
                "        (\"genre\".to_string(),     Value::from(\"tech\")),",
                "        (\"embedding\".to_string(), Value::Vector(vec![0.95, 0.05, 0.0,  0.0 ])),",
                "    ]),",
                "    HashMap::from([",
                "        (\"name\".to_string(),      Value::from(\"The Pragmatic Programmer\")),",
                "        (\"genre\".to_string(),     Value::from(\"tech\")),",
                "        (\"embedding\".to_string(), Value::Vector(vec![0.90, 0.10, 0.0,  0.0 ])),",
                "    ]),",
                "    HashMap::from([",
                "        (\"name\".to_string(),      Value::from(\"Designing Data-Intensive Apps\")),",
                "        (\"genre\".to_string(),     Value::from(\"tech\")),",
                "        (\"embedding\".to_string(), Value::Vector(vec![0.85, 0.0,  0.0,  0.15])),",
                "    ]),",
                "    HashMap::from([",
                "        (\"name\".to_string(),      Value::from(\"Dune\")),",
                "        (\"genre\".to_string(),     Value::from(\"fiction\")),",
                "        (\"embedding\".to_string(), Value::Vector(vec![0.0,  0.95, 0.0,  0.05])),",
                "    ]),",
                "    HashMap::from([",
                "        (\"name\".to_string(),      Value::from(\"Foundation\")),",
                "        (\"genre\".to_string(),     Value::from(\"fiction\")),",
                "        (\"embedding\".to_string(), Value::Vector(vec![0.0,  0.85, 0.0,  0.15])),",
                "    ]),",
                "    HashMap::from([",
                "        (\"name\".to_string(),      Value::from(\"Sapiens\")),",
                "        (\"genre\".to_string(),     Value::from(\"history\")),",
                "        (\"embedding\".to_string(), Value::Vector(vec![0.0,  0.05, 0.7,  0.25])),",
                "    ]),",
                "];",
                "",
                "let book_vids = tx.bulk_insert_vertices(\"Book\", books).await?;",
                "let (clean_code, pragmatic, ddia, dune, foundation, sapiens) =",
                "    (book_vids[0], book_vids[1], book_vids[2], book_vids[3], book_vids[4], book_vids[5]);",
                "",
                "// 4 users",
                "let users: Vec<HashMap<String, Value>> = vec![",
                "    HashMap::from([(\"name\".to_string(), Value::from(\"Alice\"))]),",
                "    HashMap::from([(\"name\".to_string(), Value::from(\"Bob\"))]),",
                "    HashMap::from([(\"name\".to_string(), Value::from(\"Carol\"))]),",
                "    HashMap::from([(\"name\".to_string(), Value::from(\"Dave\"))]),",
                "];",
                "let user_vids = tx.bulk_insert_vertices(\"User\", users).await?;",
                "let (alice, bob, carol, dave) = (user_vids[0], user_vids[1], user_vids[2], user_vids[3]);",
                "",
                "// Purchase history",
                "tx.bulk_insert_edges(\"PURCHASED\", vec![",
                "    (alice, clean_code,  HashMap::new()),",
                "    (alice, pragmatic,   HashMap::new()),",
                "    (bob,   clean_code,  HashMap::new()),",
                "    (bob,   dune,        HashMap::new()),",
                "    (carol, pragmatic,   HashMap::new()),",
                "    (carol, foundation,  HashMap::new()),",
                "    (dave,  dune,        HashMap::new()),",
                "    (dave,  foundation,  HashMap::new()),",
                "    (dave,  sapiens,     HashMap::new()),",
                "]).await?;",
                "",
                "tx.commit().await?;",
                "db.flush().await?;",
                "println!(\"Data ingested\");",
            ]
        ),
        md_cell(
            [
                "## 3. Collaborative Filtering",
                "",
                "Books that users-who-bought-Alice's-books also bought (that Alice hasn't read).",
            ]
        ),
        code_cell(
            [
                "let query_collab = r#\"",
                "    MATCH (alice:User {name: 'Alice'})-[:PURCHASED]->(b:Book)<-[:PURCHASED]-(other:User)",
                "    WHERE other._vid <> alice._vid",
                "    MATCH (other)-[:PURCHASED]->(rec:Book)",
                "    WHERE NOT (alice)-[:PURCHASED]->(rec)",
                "    RETURN rec.name AS recommendation, COUNT(DISTINCT other) AS buyers",
                "    ORDER BY buyers DESC",
                "\"#;",
                "",
                "let results = session.query(query_collab).await?;",
                "println!(\"Collaborative recommendations for Alice:\");",
                "for row in results.rows() {",
                "    println!(\"  {:?}\", row);",
                "}",
            ]
        ),
        md_cell(
            [
                "## 4. Semantic Vector Search",
                "",
                "Find the 3 books most similar to a 'tech' query vector using `CALL uni.vector.query`.",
            ]
        ),
        code_cell(
            [
                "let query_vec = r#\"",
                "    CALL uni.vector.query('Book', 'embedding', [0.95, 0.05, 0.0, 0.0], 3)",
                "    YIELD node, distance",
                "    RETURN node.name AS title, node.genre AS genre, distance",
                "    ORDER BY distance",
                "\"#;",
                "",
                "let results = session.query(query_vec).await?;",
                "println!(\"Top 3 books semantically similar to tech query:\");",
                "for row in results.rows() {",
                "    println!(\"  {:?}\", row);",
                "}",
                "// All 3 results should be tech books",
                "assert!(results.len() == 3, \"Expected 3 results, got {}\", results.len());",
            ]
        ),
        md_cell(
            [
                "## 5. Hybrid: Vector + Graph",
                "",
                "Vector search for fiction books, then find which users bought them.",
            ]
        ),
        code_cell(
            [
                "let query_hybrid = r#\"",
                "    CALL uni.vector.query('Book', 'embedding', [0.0, 0.95, 0.0, 0.05], 3)",
                "    YIELD node, distance",
                "    MATCH (u:User)-[:PURCHASED]->(node)",
                "    RETURN node.name AS book, u.name AS buyer, distance",
                "    ORDER BY distance, buyer",
                "\"#;",
                "",
                "let results = session.query(query_hybrid).await?;",
                "println!(\"Fiction book buyers (via vector + graph):\");",
                "for row in results.rows() {",
                "    println!(\"  {:?}\", row);",
                "}",
            ]
        ),
        md_cell(
            [
                "## 6. Discovery: Popular Books Alice Hasn't Read",
                "",
                "Books Alice hasn't bought, ranked by how many users bought them.",
            ]
        ),
        code_cell(
            [
                "let query_discovery = r#\"",
                "    MATCH (alice:User {name: 'Alice'})",
                "    MATCH (u:User)-[:PURCHASED]->(b:Book)",
                "    WHERE NOT (alice)-[:PURCHASED]->(b) AND u._vid <> alice._vid",
                "    RETURN b.name AS book, COUNT(DISTINCT u) AS buyers",
                "    ORDER BY buyers DESC",
                "\"#;",
                "",
                "let results = session.query(query_discovery).await?;",
                "println!(\"Popular books Alice has not read:\");",
                "for row in results.rows() {",
                "    println!(\"  {:?}\", row);",
                "}",
            ]
        ),
    ],
    "rag": [
        md_cell(
            [
                "# Retrieval-Augmented Generation (RAG) with Uni (Rust)",
                "",
                "Combining vector search with knowledge graph traversal for hybrid retrieval over Python web framework documentation.",
            ]
        ),
        DEPS,
        code_cell(
            [
                "use uni_db::{Uni, DataType, IndexType, ScalarType, VectorMetric, VectorAlgo, VectorIndexCfg, Value};",
                "use std::collections::HashMap;",
                "",
            ]
        ),
        code_cell(
            [
                "let db_path = \"./rag_db\";",
                "",
                "// Clean up any existing database",
                "if std::path::Path::new(db_path).exists() {",
                "    std::fs::remove_dir_all(db_path).unwrap();",
                "}",
                "",
                "let db = Uni::open(db_path).build().await?;",
                "println!(\"Opened database at {}\", db_path);",
                "",
            ]
        ),
        md_cell(
            [
                "## 1. Schema",
                "",
                "Chunks of text with embeddings, linked to named Entities via MENTIONS edges.",
            ]
        ),
        code_cell(
            [
                "db.schema()",
                "    .label(\"Chunk\")",
                "        .property(\"chunk_id\",  DataType::String)",
                "        .property(\"text\",      DataType::String)",
                "        .property(\"embedding\", DataType::Vector { dimensions: 4 })",
                "        .index(\"embedding\", IndexType::Vector(VectorIndexCfg {",
                "            algorithm: VectorAlgo::Flat,",
                "            metric: VectorMetric::L2,",
                "            embedding: None,",
                "        }))",
                "    .label(\"Entity\")",
                "        .property(\"name\", DataType::String)",
                "        .property(\"type\", DataType::String)",
                "    .edge_type(\"MENTIONS\", &[\"Chunk\"], &[\"Entity\"])",
                "    .apply()",
                "    .await?;",
                "",
                "println!(\"RAG schema created\");",
            ]
        ),
        md_cell(
            [
                "## 2. Ingest Data",
            ]
        ),
        code_cell(
            [
                "let session = db.session();",
                "let tx = session.tx().await?;",
                "",
                "// 4D embeddings: [auth, routing, database, testing]",
                "let chunks: Vec<HashMap<String, Value>> = vec![",
                "    HashMap::from([(\"chunk_id\".to_string(), Value::from(\"c1\")), (\"text\".to_string(), Value::from(\"JWT tokens issued by /auth/login endpoint. Tokens expire after 1 hour.\")),        (\"embedding\".to_string(), Value::Vector(vec![1.0,  0.0,  0.0,  0.0 ]))]),",
                "    HashMap::from([(\"chunk_id\".to_string(), Value::from(\"c2\")), (\"text\".to_string(), Value::from(\"Token refresh via /auth/refresh. Send expired token, receive new one.\")),         (\"embedding\".to_string(), Value::Vector(vec![0.95, 0.05, 0.0,  0.0 ]))]),",
                "    HashMap::from([(\"chunk_id\".to_string(), Value::from(\"c3\")), (\"text\".to_string(), Value::from(\"Password hashing uses bcrypt with cost factor 12.\")),                             (\"embedding\".to_string(), Value::Vector(vec![0.85, 0.0,  0.0,  0.15]))]),",
                "    HashMap::from([(\"chunk_id\".to_string(), Value::from(\"c4\")), (\"text\".to_string(), Value::from(\"Routes defined with @app.route decorator. Supports GET, POST, PUT, DELETE.\")),   (\"embedding\".to_string(), Value::Vector(vec![0.0,  1.0,  0.0,  0.0 ]))]),",
                "    HashMap::from([(\"chunk_id\".to_string(), Value::from(\"c5\")), (\"text\".to_string(), Value::from(\"Middleware intercepts requests before handlers. Register with app.use().\")),      (\"embedding\".to_string(), Value::Vector(vec![0.05, 0.9,  0.05, 0.0 ]))]),",
                "    HashMap::from([(\"chunk_id\".to_string(), Value::from(\"c6\")), (\"text\".to_string(), Value::from(\"ConnectionPool manages DB connections. Max pool size defaults to 10.\")),          (\"embedding\".to_string(), Value::Vector(vec![0.0,  0.0,  1.0,  0.0 ]))]),",
                "    HashMap::from([(\"chunk_id\".to_string(), Value::from(\"c7\")), (\"text\".to_string(), Value::from(\"ORM models inherit from BaseModel. Columns map to database fields.\")),            (\"embedding\".to_string(), Value::Vector(vec![0.0,  0.1,  0.9,  0.0 ]))]),",
                "    HashMap::from([(\"chunk_id\".to_string(), Value::from(\"c8\")), (\"text\".to_string(), Value::from(\"TestClient simulates HTTP requests without starting a server.\")),                 (\"embedding\".to_string(), Value::Vector(vec![0.0,  0.2,  0.0,  0.8 ]))]),",
                "];",
                "",
                "let chunk_vids = tx.bulk_insert_vertices(\"Chunk\", chunks).await?;",
                "let (c1, c2, c3, c4, c5, c6, c7, c8) =",
                "    (chunk_vids[0], chunk_vids[1], chunk_vids[2], chunk_vids[3],",
                "     chunk_vids[4], chunk_vids[5], chunk_vids[6], chunk_vids[7]);",
                "",
                "// 6 entities",
                "let entities: Vec<HashMap<String, Value>> = vec![",
                "    HashMap::from([(\"name\".to_string(), Value::from(\"JWT\")),            (\"type\".to_string(), Value::from(\"technology\"))]),",
                "    HashMap::from([(\"name\".to_string(), Value::from(\"authentication\")), (\"type\".to_string(), Value::from(\"concept\"))]),",
                "    HashMap::from([(\"name\".to_string(), Value::from(\"routing\")),        (\"type\".to_string(), Value::from(\"concept\"))]),",
                "    HashMap::from([(\"name\".to_string(), Value::from(\"database\")),       (\"type\".to_string(), Value::from(\"concept\"))]),",
                "    HashMap::from([(\"name\".to_string(), Value::from(\"bcrypt\")),         (\"type\".to_string(), Value::from(\"technology\"))]),",
                "    HashMap::from([(\"name\".to_string(), Value::from(\"ConnectionPool\")), (\"type\".to_string(), Value::from(\"class\"))]),",
                "];",
                "",
                "let entity_vids = tx.bulk_insert_vertices(\"Entity\", entities).await?;",
                "let (jwt, auth_entity, routing_entity, db_entity, bcrypt_entity, pool_entity) =",
                "    (entity_vids[0], entity_vids[1], entity_vids[2], entity_vids[3], entity_vids[4], entity_vids[5]);",
                "",
                "// MENTIONS edges",
                "tx.bulk_insert_edges(\"MENTIONS\", vec![",
                "    (c1, jwt,            HashMap::new()),",
                "    (c1, auth_entity,    HashMap::new()),",
                "    (c2, jwt,            HashMap::new()),",
                "    (c2, auth_entity,    HashMap::new()),",
                "    (c3, bcrypt_entity,  HashMap::new()),",
                "    (c3, auth_entity,    HashMap::new()),",
                "    (c4, routing_entity, HashMap::new()),",
                "    (c5, routing_entity, HashMap::new()),",
                "    (c6, db_entity,      HashMap::new()),",
                "    (c6, pool_entity,    HashMap::new()),",
                "    (c7, db_entity,      HashMap::new()),",
                "]).await?;",
                "",
                "tx.commit().await?;",
                "db.flush().await?;",
                "println!(\"RAG data ingested\");",
            ]
        ),
        md_cell(
            [
                "## 3. Pure Vector Search",
                "",
                "Find the 3 chunks most similar to an authentication query.",
            ]
        ),
        code_cell(
            [
                "let query_vec = r#\"",
                "    CALL uni.vector.query('Chunk', 'embedding', [1.0, 0.0, 0.0, 0.0], 3)",
                "    YIELD node, distance",
                "    RETURN node.chunk_id AS chunk_id, node.text AS text, distance",
                "    ORDER BY distance",
                "\"#;",
                "",
                "let results = session.query(query_vec).await?;",
                "println!(\"Top 3 chunks for auth query:\");",
                "for row in results.rows() {",
                "    println!(\"  {:?}\", row);",
                "}",
                "// Expected: c1, c2, c3 (auth chunks)",
                "assert!(results.len() == 3, \"Expected 3 results, got {}\", results.len());",
            ]
        ),
        md_cell(
            [
                "## 4. Graph Expansion",
                "",
                "Same vector seeds — also show which entities each chunk mentions.",
            ]
        ),
        code_cell(
            [
                "let query_expand = r#\"",
                "    CALL uni.vector.query('Chunk', 'embedding', [1.0, 0.0, 0.0, 0.0], 3)",
                "    YIELD node, distance",
                "    MATCH (node)-[:MENTIONS]->(e:Entity)",
                "    RETURN node.chunk_id AS chunk_id, e.name AS entity, distance",
                "    ORDER BY distance, entity",
                "\"#;",
                "",
                "let results = session.query(query_expand).await?;",
                "println!(\"Entities mentioned by top auth chunks:\");",
                "for row in results.rows() {",
                "    println!(\"  {:?}\", row);",
                "}",
            ]
        ),
        md_cell(
            [
                "## 5. Entity Bridging",
                "",
                "Find all chunks related to the auth seeds via shared entity mentions — the core graph RAG technique.",
            ]
        ),
        code_cell(
            [
                "let query_bridge = r#\"",
                "    CALL uni.vector.query('Chunk', 'embedding', [1.0, 0.0, 0.0, 0.0], 3)",
                "    YIELD node AS anchor, distance",
                "    MATCH (anchor)-[:MENTIONS]->(e:Entity)<-[:MENTIONS]-(related:Chunk)",
                "    WHERE related._vid <> anchor._vid",
                "    RETURN anchor.chunk_id AS anchor_id, e.name AS bridge_entity,",
                "           related.chunk_id AS related_id",
                "    ORDER BY anchor_id, bridge_entity",
                "\"#;",
                "",
                "let results = session.query(query_bridge).await?;",
                "println!(\"Entity bridges between auth chunks:\");",
                "for row in results.rows() {",
                "    println!(\"  {:?}\", row);",
                "}",
            ]
        ),
        md_cell(
            [
                "## 6. Context Assembly",
                "",
                "Full hybrid pipeline: vector seeds + graph bridging → collect unique chunks for the LLM context window.",
            ]
        ),
        code_cell(
            [
                "use std::collections::HashSet;",
                "",
                "let query_ctx = r#\"",
                "    CALL uni.vector.query('Chunk', 'embedding', [1.0, 0.0, 0.0, 0.0], 3)",
                "    YIELD node AS seed, distance",
                "    MATCH (seed)-[:MENTIONS]->(e:Entity)<-[:MENTIONS]-(related:Chunk)",
                "    RETURN seed.chunk_id AS seed_id, seed.text AS seed_text,",
                "           related.chunk_id AS related_id, related.text AS related_text,",
                "           e.name AS shared_entity",
                "    ORDER BY seed_id, shared_entity",
                "\"#;",
                "",
                "let results = session.query(query_ctx).await?;",
                "println!(\"Context assembly result:\");",
                "println!(\"  {} rows retrieved for LLM context window\", results.len());",
                "for row in results.rows() {",
                "    println!(\"  {:?}\", row);",
                "}",
            ]
        ),
    ],
    "fraud_detection": [
        md_cell(
            [
                "# Fraud Detection with Uni (Rust)",
                "",
                "Detecting money laundering rings (3-cycles) and shared device anomalies using Uni's native Rust API.",
            ]
        ),
        DEPS,
        code_cell(
            [
                "use uni_db::{Uni, DataType, IndexType, ScalarType, VectorMetric, VectorAlgo, VectorIndexCfg, Value};",
                "use std::collections::HashMap;",
                "",
            ]
        ),
        code_cell(
            [
                "let db_path = \"./fraud_db\";",
                "",
                "// Clean up any existing database",
                "if std::path::Path::new(db_path).exists() {",
                "    std::fs::remove_dir_all(db_path).unwrap();",
                "}",
                "",
                "let db = Uni::open(db_path).build().await?;",
                "println!(\"Opened database at {}\", db_path);",
                "",
            ]
        ),
        md_cell(
            [
                "## 1. Schema",
            ]
        ),
        code_cell(
            [
                "db.schema()",
                "    .label(\"User\")",
                "        .property(\"name\",  DataType::String)",
                "        .property(\"email\", DataType::String)",
                "        .property_nullable(\"risk_score\", DataType::Float32)",
                "    .label(\"Device\")",
                "        .property(\"device_id\", DataType::String)",
                "    .edge_type(\"SENT_MONEY\", &[\"User\"], &[\"User\"])",
                "        .property(\"amount\", DataType::Float64)",
                "    .edge_type(\"USED_DEVICE\", &[\"User\"], &[\"Device\"])",
                "    .apply()",
                "    .await?;",
                "",
                "println!(\"Fraud detection schema created\");",
            ]
        ),
        md_cell(
            [
                "## 2. Ingestion",
                "",
                "5 named users, 3 devices, a money ring, and suspicious cross-device links.",
            ]
        ),
        code_cell(
            [
                "let session = db.session();",
                "let tx = session.tx().await?;",
                "",
                "// 5 users: 3 in a ring, 2 high-risk fraudsters",
                "let users: Vec<HashMap<String, Value>> = vec![",
                "    HashMap::from([(\"name\".to_string(), Value::from(\"Alice\")),  (\"email\".to_string(), Value::from(\"alice@example.com\")),  (\"risk_score\".to_string(), Value::from(0.10))]),",
                "    HashMap::from([(\"name\".to_string(), Value::from(\"Bob\")),    (\"email\".to_string(), Value::from(\"bob@example.com\")),    (\"risk_score\".to_string(), Value::from(0.15))]),",
                "    HashMap::from([(\"name\".to_string(), Value::from(\"Carlos\")), (\"email\".to_string(), Value::from(\"carlos@example.com\")), (\"risk_score\".to_string(), Value::from(0.20))]),",
                "    HashMap::from([(\"name\".to_string(), Value::from(\"Dana\")),   (\"email\".to_string(), Value::from(\"dana@example.com\")),   (\"risk_score\".to_string(), Value::from(0.92))]),",
                "    HashMap::from([(\"name\".to_string(), Value::from(\"Eve\")),    (\"email\".to_string(), Value::from(\"eve@example.com\")),    (\"risk_score\".to_string(), Value::from(0.88))]),",
                "];",
                "",
                "let user_vids = tx.bulk_insert_vertices(\"User\", users).await?;",
                "let (alice, bob, carlos, dana, eve) =",
                "    (user_vids[0], user_vids[1], user_vids[2], user_vids[3], user_vids[4]);",
                "",
                "// 3 devices",
                "let devices: Vec<HashMap<String, Value>> = vec![",
                "    HashMap::from([(\"device_id\".to_string(), Value::from(\"device_A\"))]),",
                "    HashMap::from([(\"device_id\".to_string(), Value::from(\"device_B\"))]),",
                "    HashMap::from([(\"device_id\".to_string(), Value::from(\"device_C\"))]),",
                "];",
                "let device_vids = tx.bulk_insert_vertices(\"Device\", devices).await?;",
                "let (device_a, device_b, device_c) = (device_vids[0], device_vids[1], device_vids[2]);",
                "",
                "// Money ring: Alice -> Bob -> Carlos -> Alice",
                "tx.bulk_insert_edges(\"SENT_MONEY\", vec![",
                "    (alice,  bob,    HashMap::from([(\"amount\".to_string(), Value::from(9500.0))])),",
                "    (bob,    carlos, HashMap::from([(\"amount\".to_string(), Value::from(9000.0))])),",
                "    (carlos, alice,  HashMap::from([(\"amount\".to_string(), Value::from(8750.0))])),",
                "    (dana,   eve,    HashMap::from([(\"amount\".to_string(), Value::from(15000.0))])),  // Suspicious",
                "]).await?;",
                "",
                "// Device sharing: Alice+Dana on device_A, Bob+Eve on device_B, Carlos alone on device_C",
                "tx.bulk_insert_edges(\"USED_DEVICE\", vec![",
                "    (alice,  device_a, HashMap::new()),",
                "    (dana,   device_a, HashMap::new()),",
                "    (bob,    device_b, HashMap::new()),",
                "    (eve,    device_b, HashMap::new()),",
                "    (carlos, device_c, HashMap::new()),",
                "]).await?;",
                "",
                "tx.commit().await?;",
                "db.flush().await?;",
                "println!(\"Fraud data ingested\");",
            ]
        ),
        md_cell(
            [
                "## 3. Ring Detection",
                "",
                "Find 3-cycles in the money transfer graph. Deduplication: `a._vid < b._vid AND a._vid < c._vid`.",
            ]
        ),
        code_cell(
            [
                "let query_ring = r#\"",
                "    MATCH (a:User)-[:SENT_MONEY]->(b:User)-[:SENT_MONEY]->(c:User)-[:SENT_MONEY]->(a)",
                "    WHERE a._vid < b._vid AND a._vid < c._vid",
                "    RETURN a.name AS user_a, b.name AS user_b, c.name AS user_c,",
                "           COUNT(*) AS rings",
                "\"#;",
                "",
                "let results = session.query(query_ring).await?;",
                "println!(\"Money laundering rings detected:\");",
                "for row in results.rows() {",
                "    println!(\"  {:?}\", row);",
                "}",
                "assert!(results.len() == 1, \"Expected 1 ring, got {}\", results.len());",
            ]
        ),
        md_cell(
            [
                "## 4. Ring with Transfer Amounts",
                "",
                "Same pattern, but also retrieve edge properties to show total cycled money.",
            ]
        ),
        code_cell(
            [
                "let query_amounts = r#\"",
                "    MATCH (a:User)-[r1:SENT_MONEY]->(b:User)-[r2:SENT_MONEY]->(c:User)-[r3:SENT_MONEY]->(a)",
                "    WHERE a._vid < b._vid AND a._vid < c._vid",
                "    RETURN a.name AS user_a, b.name AS user_b, c.name AS user_c,",
                "           r1.amount AS leg1, r2.amount AS leg2, r3.amount AS leg3,",
                "           r1.amount + r2.amount + r3.amount AS total_cycled",
                "\"#;",
                "",
                "let results = session.query(query_amounts).await?;",
                "println!(\"Ring with transfer amounts:\");",
                "for row in results.rows() {",
                "    println!(\"  {:?}\", row);",
                "}",
            ]
        ),
        md_cell(
            [
                "## 5. Shared Device Risk",
                "",
                "Find users who share a device with a high-risk user (risk > 0.8). Carlos should NOT appear.",
            ]
        ),
        code_cell(
            [
                "let query_shared = r#\"",
                "    MATCH (u:User)-[:USED_DEVICE]->(d:Device)<-[:USED_DEVICE]-(fraudster:User)",
                "    WHERE fraudster.risk_score > 0.8 AND u._vid <> fraudster._vid",
                "    RETURN u.name AS user, d.device_id AS device, fraudster.name AS flagged_contact",
                "    ORDER BY user",
                "\"#;",
                "",
                "let results = session.query(query_shared).await?;",
                "println!(\"Users sharing device with high-risk account:\");",
                "for row in results.rows() {",
                "    println!(\"  {:?}\", row);",
                "}",
                "// Carlos should not appear - he only uses device_C alone",
                "println!(\"Note: Carlos uses device_C alone and should not appear above\");",
            ]
        ),
        md_cell(
            [
                "## 6. Combined Alert: Ring + Device Sharing",
                "",
                "Users appearing in BOTH a money ring AND sharing a device with a fraudster.",
            ]
        ),
        code_cell(
            [
                "let query_combined = r#\"",
                "    MATCH (a:User)-[:SENT_MONEY]->(b:User)-[:SENT_MONEY]->(c:User)-[:SENT_MONEY]->(a)",
                "    WHERE a._vid < b._vid AND a._vid < c._vid",
                "    MATCH (a)-[:USED_DEVICE]->(d:Device)<-[:USED_DEVICE]-(fraudster:User)",
                "    WHERE fraudster.risk_score > 0.8",
                "    RETURN DISTINCT a.name AS high_priority_user",
                "\"#;",
                "",
                "let results = session.query(query_combined).await?;",
                "println!(\"HIGH PRIORITY targets (ring + device-sharing):\");",
                "for row in results.rows() {",
                "    println!(\"  {:?}\", row);",
                "}",
                "// Alice is in the ring AND shares device_A with Dana (high risk)",
                "assert!(!results.is_empty(), \"Expected at least one combined alert\");",
            ]
        ),
    ],
    "sales_analytics": [
        md_cell(
            [
                "# Regional Sales Analytics with Uni (Rust)",
                "",
                "Combining graph traversal with columnar aggregation across multiple regions and product categories.",
            ]
        ),
        DEPS,
        code_cell(
            [
                "use uni_db::{Uni, DataType, IndexType, ScalarType, VectorMetric, VectorAlgo, VectorIndexCfg, Value};",
                "use std::collections::HashMap;",
                "",
            ]
        ),
        code_cell(
            [
                "let db_path = \"./sales_db\";",
                "",
                "// Clean up any existing database",
                "if std::path::Path::new(db_path).exists() {",
                "    std::fs::remove_dir_all(db_path).unwrap();",
                "}",
                "",
                "let db = Uni::open(db_path).build().await?;",
                "println!(\"Opened database at {}\", db_path);",
                "",
            ]
        ),
        md_cell(
            [
                "## 1. Schema",
            ]
        ),
        code_cell(
            [
                "db.schema()",
                "    .label(\"Region\")",
                "        .property(\"name\", DataType::String)",
                "    .label(\"Category\")",
                "        .property(\"name\", DataType::String)",
                "    .label(\"Order\")",
                "        .property(\"amount\", DataType::Float64)",
                "    .edge_type(\"SHIPPED_TO\",  &[\"Order\"], &[\"Region\"])",
                "    .edge_type(\"IN_CATEGORY\", &[\"Order\"], &[\"Category\"])",
                "    .apply()",
                "    .await?;",
                "",
                "println!(\"Sales analytics schema created\");",
            ]
        ),
        md_cell(
            [
                "## 2. Ingest Data",
                "",
                "4 regions, 3 categories, 27 orders distributed non-uniformly.",
            ]
        ),
        code_cell(
            [
                "let session = db.session();",
                "let tx = session.tx().await?;",
                "",
                "// Regions",
                "let region_props: Vec<HashMap<String, Value>> = vec![",
                "    HashMap::from([(\"name\".to_string(), Value::from(\"North\"))]),",
                "    HashMap::from([(\"name\".to_string(), Value::from(\"South\"))]),",
                "    HashMap::from([(\"name\".to_string(), Value::from(\"East\"))]),",
                "    HashMap::from([(\"name\".to_string(), Value::from(\"West\"))]),",
                "];",
                "let region_vids = tx.bulk_insert_vertices(\"Region\", region_props).await?;",
                "let (north, south, east, west) = (region_vids[0], region_vids[1], region_vids[2], region_vids[3]);",
                "",
                "// Categories",
                "let cat_props: Vec<HashMap<String, Value>> = vec![",
                "    HashMap::from([(\"name\".to_string(), Value::from(\"Electronics\"))]),",
                "    HashMap::from([(\"name\".to_string(), Value::from(\"Apparel\"))]),",
                "    HashMap::from([(\"name\".to_string(), Value::from(\"Home & Garden\"))]),",
                "];",
                "let cat_vids = tx.bulk_insert_vertices(\"Category\", cat_props).await?;",
                "let (electronics, apparel, home_garden) = (cat_vids[0], cat_vids[1], cat_vids[2]);",
                "",
                "// Orders: (amount, region_vid, category_vid)",
                "let orders_raw = vec![",
                "    // East: high-value electronics",
                "    (1200.0, east, electronics), (980.0, east, electronics),",
                "    (450.0,  east, apparel),     (120.0, east, apparel),",
                "    (85.0,   east, apparel),     (60.0,  east, home_garden),",
                "    // West: strong Home & Garden",
                "    (890.0, west, home_garden), (620.0, west, home_garden),",
                "    (450.0, west, home_garden), (340.0, west, home_garden),",
                "    (500.0, west, electronics), (210.0, west, apparel),",
                "    (180.0, west, apparel),",
                "    // South: most electronics",
                "    (750.0, south, electronics), (680.0, south, electronics),",
                "    (590.0, south, electronics), (520.0, south, electronics),",
                "    (480.0, south, electronics), (300.0, south, apparel),",
                "    (250.0, south, home_garden),",
                "    // North: balanced mix",
                "    (400.0, north, electronics), (350.0, north, electronics),",
                "    (280.0, north, apparel),     (260.0, north, apparel),",
                "    (240.0, north, apparel),     (320.0, north, home_garden),",
                "    (290.0, north, home_garden),",
                "];",
                "",
                "let order_props: Vec<_> = orders_raw.iter()",
                "    .map(|(amt, _, _)| HashMap::from([(\"amount\".to_string(), Value::from(*amt))]))",
                "    .collect();",
                "",
                "let order_vids = tx.bulk_insert_vertices(\"Order\", order_props).await?;",
                "",
                "let shipped_edges: Vec<_> = order_vids.iter().zip(orders_raw.iter())",
                "    .map(|(&ov, &(_, rv, _))| (ov, rv, HashMap::new()))",
                "    .collect();",
                "tx.bulk_insert_edges(\"SHIPPED_TO\", shipped_edges).await?;",
                "",
                "let category_edges: Vec<_> = order_vids.iter().zip(orders_raw.iter())",
                "    .map(|(&ov, &(_, _, cv))| (ov, cv, HashMap::new()))",
                "    .collect();",
                "tx.bulk_insert_edges(\"IN_CATEGORY\", category_edges).await?;",
                "",
                "tx.commit().await?;",
                "db.flush().await?;",
                "println!(\"Inserted {} orders\", order_vids.len());",
            ]
        ),
        md_cell(
            [
                "## 3. Revenue by Region",
                "",
                "Total revenue and order count per region, ordered by revenue.",
            ]
        ),
        code_cell(
            [
                "let query_region = r#\"",
                "    MATCH (r:Region)<-[:SHIPPED_TO]-(o:Order)",
                "    RETURN r.name AS region, COUNT(o) AS order_count, SUM(o.amount) AS total_revenue",
                "    ORDER BY total_revenue DESC",
                "\"#;",
                "",
                "let results = session.query(query_region).await?;",
                "println!(\"Revenue by region:\");",
                "for row in results.rows() {",
                "    println!(\"  {:?}\", row);",
                "}",
                "assert!(results.len() == 4, \"Expected 4 regions, got {}\", results.len());",
            ]
        ),
        md_cell(
            [
                "## 4. Region × Category Breakdown",
                "",
                "12-row breakdown showing revenue for every region/category pair.",
            ]
        ),
        code_cell(
            [
                "let query_breakdown = r#\"",
                "    MATCH (r:Region)<-[:SHIPPED_TO]-(o:Order)-[:IN_CATEGORY]->(c:Category)",
                "    RETURN r.name AS region, c.name AS category,",
                "           COUNT(o) AS orders, SUM(o.amount) AS revenue",
                "    ORDER BY region, revenue DESC",
                "\"#;",
                "",
                "let results = session.query(query_breakdown).await?;",
                "println!(\"Region x Category breakdown ({} rows):\", results.len());",
                "for row in results.rows() {",
                "    println!(\"  {:?}\", row);",
                "}",
                "assert!(results.len() == 12, \"Expected 12 rows (4x3), got {}\", results.len());",
            ]
        ),
        md_cell(
            [
                "## 5. Top Orders per Region",
                "",
                "Highest-value orders in each region.",
            ]
        ),
        code_cell(
            [
                "let query_top = r#\"",
                "    MATCH (r:Region)<-[:SHIPPED_TO]-(o:Order)",
                "    RETURN r.name AS region, o.amount AS amount",
                "    ORDER BY region, amount DESC",
                "\"#;",
                "",
                "let results = session.query(query_top).await?;",
                "println!(\"All orders by region (DESC):\");",
                "println!(\"  {} total order rows\", results.len());",
                "// East should lead with $1200",
                "println!(\"  First row (should be East $1200): {:?}\", results.rows().first());",
            ]
        ),
        md_cell(
            [
                "## 6. Best Category per Region",
                "",
                "The highest-revenue category for each region.",
            ]
        ),
        code_cell(
            [
                "let query_best = r#\"",
                "    MATCH (r:Region)<-[:SHIPPED_TO]-(o:Order)-[:IN_CATEGORY]->(c:Category)",
                "    RETURN r.name AS region, c.name AS category, SUM(o.amount) AS revenue",
                "    ORDER BY region, revenue DESC",
                "\"#;",
                "",
                "let results = session.query(query_best).await?;",
                "println!(\"Best category per region (first result per region):\");",
                "let mut seen_regions = std::collections::HashSet::new();",
                "for row in results.rows() {",
                "    // rows are sorted by region, revenue DESC — take first per region",
                "    if let Some(region_val) = row.values().first() {",
                "        let region_str = format!(\"{:?}\", region_val);",
                "        if seen_regions.insert(region_str.clone()) {",
                "            println!(\"  {}: {:?}\", region_str, row);",
                "        }",
                "    }",
                "}",
                "// Expected leaders: East and South Electronics, West Home & Garden, North Apparel",
            ]
        ),
    ],
}

# Written to examples/rust/ only.
EXAMPLES_ONLY_NOTEBOOKS = {
    "forks": [
        md_cell(
            [
                "# Forks: write-audit-publish (Rust)",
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
        DEPS,
        code_cell(
            [
                "use uni_db::{DataType, PromotePattern, Uni};",
                "",
            ]
        ),
        md_cell(
            [
                "## 1. Open an in-memory database, define schema",
                "",
                "Person label plus two edge types: `KNOWS` (the input social graph)",
                "and `FRIEND_OF_FRIEND` (what the hypothesis derives).",
            ]
        ),
        code_cell(
            [
                "let db = Uni::in_memory().build().await?;",
                "",
                "db.schema()",
                '    .label("Person")',
                '        .property("name", DataType::String)',
                '    .edge_type("KNOWS", &["Person"], &["Person"])',
                '    .edge_type("FRIEND_OF_FRIEND", &["Person"], &["Person"])',
                "    .apply()",
                "    .await?;",
                "",
                'println!("schema applied");',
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
                "let primary = db.session();",
                "",
                "let tx = primary.tx().await?;",
                "tx.execute(",
                "    \"CREATE (alice:Person {name: 'alice'}),\\",
                "            (bob:Person {name: 'bob'}),\\",
                "            (carol:Person {name: 'carol'}),\\",
                "            (dave:Person {name: 'dave'}),\\",
                "            (alice)-[:KNOWS]->(bob),\\",
                "            (bob)-[:KNOWS]->(carol),\\",
                '            (carol)-[:KNOWS]->(dave)",',
                ")",
                ".await?;",
                "tx.commit().await?;",
                "db.flush().await?;",
                "",
                'println!("seeded primary with 4 vertices + 3 KNOWS edges");',
            ]
        ),
        md_cell(
            [
                "## 3. Stage a hypothesis on a fork",
                "",
                "Fork `hypothesis_a` and run a candidate rule: derive",
                "`FRIEND_OF_FRIEND` edges where two people share a common KNOWS",
                "neighbor (2-hop closure). The fork is fully writable — same",
                "Cypher API as primary. The fork session is dropped at the end of",
                "the cell: `drop_fork` refuses a fork that a session still holds.",
            ]
        ),
        code_cell(
            [
                'let fork = primary.fork("hypothesis_a").await?;',
                "let tx = fork.tx().await?;",
                "tx.execute(",
                '    "MATCH (a:Person)-[:KNOWS]->(b:Person)-[:KNOWS]->(c:Person) \\',
                "     WHERE id(a) <> id(c) \\",
                '     CREATE (a)-[:FRIEND_OF_FRIEND]->(c)",',
                ")",
                ".await?;",
                "tx.commit().await?;",
                "fork.flush().await?;",
                "drop(fork);",
                "",
                'println!("hypothesis_a: staged 2-hop FRIEND_OF_FRIEND derivation");',
            ]
        ),
        md_cell(
            [
                "## 4. Audit via `diff_fork_primary`",
                "",
                "`db.diff_fork_primary(name)` returns a `ForkDiff` describing the",
                "delta between primary and the named fork: what the fork has",
                "added, deleted, and changed. A row the fork edited is reported in",
                "`changed` (a `VertexPropertyChange` or `EdgePropertyChange`), not",
                "as an added+deleted pair: a vertex pairs by `(label, ext_id)`, and",
                "a vertex or edge the fork inherited from primary pairs by its id.",
                "This hypothesis only adds edges, so `changed` stays empty.",
            ]
        ),
        code_cell(
            [
                'let diff = db.diff_fork_primary("hypothesis_a").await?;',
                "",
                "println!(",
                '    "diff: +{} vertices, +{} edges, ~{} changed vertices, ~{} changed edges",',
                "    diff.vertices.added.len(),",
                "    diff.edges.added.len(),",
                "    diff.vertices.changed.len(),",
                "    diff.edges.changed.len(),",
                ");",
                "",
                "for e in &diff.edges.added {",
                "    let uid = e.edge_uid.to_string();",
                "    let tail: String = uid.chars().rev().take(8).collect::<String>().chars().rev().collect();",
                '    println!("  + (…{}) [:{}] (between two Persons)", tail, e.edge_type);',
                "}",
            ]
        ),
        md_cell(
            [
                "## 5. Publish: `promote_from_fork`",
                "",
                "The audit looks right — two new FRIEND_OF_FRIEND edges",
                "(alice→carol, bob→dave). Promote them onto primary.",
                "",
                "Pass both a vertex and an edge pattern in one call: all inserts",
                "run inside a single primary transaction; vertices promoted by",
                "the first pattern are visible as endpoint candidates to the",
                "second pattern via an in-memory cache. The vertex pattern is",
                "a no-op here (no new Persons added) but it's good practice to",
                "include it.",
            ]
        ),
        code_cell(
            [
                "let report = db",
                "    .promote_from_fork(",
                '        "hypothesis_a",',
                "        &[",
                '            PromotePattern::label("Person"),',
                '            PromotePattern::edge_type("FRIEND_OF_FRIEND"),',
                "        ],",
                "    )",
                "    .await?;",
                "",
                "println!(",
                '    "inserted: {} vertices, {} edges (skipped: {} UID conflicts, {} dup edges, {} orphans)",',
                "    report.vertices_inserted,",
                "    report.edges_inserted,",
                "    report.vertices_skipped_uid_conflict,",
                "    report.edges_skipped_duplicate,",
                "    report.edges_skipped_no_endpoint,",
                ");",
            ]
        ),
        md_cell(["## 6. Drop the fork; primary now has the new edges"]),
        code_cell(
            [
                'db.drop_fork("hypothesis_a").await?;',
                "",
                "let rows = primary",
                "    .query(",
                '        "MATCH (a:Person)-[r]->(b:Person) \\',
                "         RETURN a.name AS src, type(r) AS rel, b.name AS dst \\",
                '         ORDER BY rel, src, dst",',
                "    )",
                "    .await?;",
                "",
                "for row in rows.rows() {",
                '    let s: String = row.get("src")?;',
                '    let t: String = row.get("rel")?;',
                '    let d: String = row.get("dst")?;',
                '    println!("  ({})-[:{}]->({})", s, t, d);',
                "}",
            ]
        ),
        md_cell(
            [
                "## Wrap-up",
                "",
                "What you saw:",
                "",
                "- **Isolation** — the fork's writes never touched primary until",
                "  `promote_from_fork` was called.",
                "- **Audit before publish** — `diff_fork_primary` lets you see",
                "  exactly what the rule produced before deciding to keep it.",
                "- **Atomic publish** — every pattern in `promote_from_fork`",
                "  runs in one primary transaction.",
                "- **Content-addressed identity** — a fork with the same",
                "  content as primary deduplicates via UID; parallel edges with",
                "  different property bags are distinct.",
                "",
                "The same surface exists in Python via `uni_db.Uni` (sync) and",
                "`uni_db.AsyncUni` (async) — see the companion notebooks under",
                "`bindings/uni-db/examples/`.",
            ]
        ),
    ],
}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--check",
        action="store_true",
        help="Report notebooks that differ from the generator; write nothing.",
    )
    args = parser.parse_args(argv)

    targets = [(name, cells, [SCRIPT_DIR, WEBSITE_DIR]) for name, cells in NOTEBOOKS.items()]
    targets += [(name, cells, [SCRIPT_DIR]) for name, cells in EXAMPLES_ONLY_NOTEBOOKS.items()]

    stale = []
    for name, cells, out_dirs in targets:
        for out_dir in out_dirs:
            text = render(build_notebook(name, cells, out_dir))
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
            print("Run python3 examples/rust/generate_notebooks.py", file=sys.stderr)
            return 1
        print("Rust example notebooks are up to date.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
