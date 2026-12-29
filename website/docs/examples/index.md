# Interactive Examples

This section contains interactive Jupyter notebooks demonstrating Uni's capabilities across various use cases.

## Available Examples

We provide examples in **Python**, **Python with Pydantic OGM**, and **Rust** to match your preferred development style.

### Use Cases

| Use Case | Description | Python | Pydantic OGM | Rust |
|----------|-------------|--------|--------------|------|
| **Supply Chain** | BOM explosion, cost rollup, defect tracking | [Python](python/supply_chain.ipynb) | [Pydantic](pydantic/supply_chain.ipynb) | [Rust](rust/supply_chain.ipynb) |
| **Recommendation** | Collaborative filtering, vector similarity | [Python](python/recommendation.ipynb) | [Pydantic](pydantic/recommendation.ipynb) | [Rust](rust/recommendation.ipynb) |
| **RAG** | Knowledge graph + vector search for LLM context | [Python](python/rag.ipynb) | [Pydantic](pydantic/rag.ipynb) | [Rust](rust/rag.ipynb) |
| **Fraud Detection** | Cycle detection, shared device analysis | [Python](python/fraud_detection.ipynb) | [Pydantic](pydantic/fraud_detection.ipynb) | [Rust](rust/fraud_detection.ipynb) |
| **Sales Analytics** | Graph traversal with columnar aggregations | [Python](python/sales_analytics.ipynb) | [Pydantic](pydantic/sales_analytics.ipynb) | [Rust](rust/sales_analytics.ipynb) |

### Locy Use Cases

| Locy Use Case | Description | Python | Rust |
|---------------|-------------|--------|------|
| **Compliance Remediation** | Infer exposed vulnerable services with recursive dependency reasoning | [Python](python/locy_compliance_remediation.ipynb) | [Rust](rust/locy_compliance_remediation.ipynb) |
| **RBAC Priority** | Deny-overrides-allow policy modeling using prioritized rules | [Python](python/locy_rbac_priority.ipynb) | [Rust](rust/locy_rbac_priority.ipynb) |
| **Infrastructure Blast Radius** | Recursive impact propagation across service call graph | [Python](python/locy_infrastructure_blast_radius.ipynb) | [Rust](rust/locy_infrastructure_blast_radius.ipynb) |
| **Supply Chain Provenance** | Multi-hop upstream supplier traceability | [Python](python/locy_supply_chain_provenance.ipynb) | [Rust](rust/locy_supply_chain_provenance.ipynb) |
| **Fraud Risk Propagation** | Recursive risk spread and clean-account derivation | [Python](python/locy_fraud_risk_propagation.ipynb) | [Rust](rust/locy_fraud_risk_propagation.ipynb) |
| **Semiconductor Yield Excursion Triage** | Real-data manufacturing triage using DERIVE, ASSUME, ABDUCE, and EXPLAIN | [Python](python/locy_semiconductor_yield_excursion.ipynb) | - |
| **Pharma Batch Genealogy (Flagship #2)** | Batch-risk propagation and risk-first intervention optimization | [Python](python/locy_pharma_batch_genealogy.ipynb) | - |
| **Cyber Exposure Twin (Flagship #3)** | Hybrid search + columnar analytics + Locy remediation decisioning | [Python](python/locy_cyber_exposure_twin.ipynb) | - |
| **Adverse Drug Reaction** | Signal detection over drug/event/patient graphs with probabilistic rules | [Python](python/locy_adverse_drug_reaction.ipynb) | [Rust](rust/locy_adverse_drug_reaction.ipynb) |
| **Drug-Drug Interaction** | Interaction inference across co-prescription and mechanism paths | [Python](python/locy_drug_drug_interaction.ipynb) | [Rust](rust/locy_drug_drug_interaction.ipynb) |
| **Drug Repurposing** | Candidate discovery by multi-hop target/pathway reasoning | [Python](python/locy_drug_repurposing.ipynb) | - |
| **Patent FTO** | Freedom-to-operate analysis over claim and citation graphs | [Python](python/locy_patent_fto.ipynb) | - |
| **Predictive Maintenance** | Failure-propagation reasoning across asset dependency graphs | [Python](python/locy_predictive_maintenance.ipynb) | [Rust](rust/locy_predictive_maintenance.ipynb) |
| **Probabilistic Risk Scoring** | PROB-weighted derivation with calibrated confidence | [Python](python/locy_probabilistic_risk_scoring.ipynb) | [Rust](rust/locy_probabilistic_risk_scoring.ipynb) |
| **Regulatory Impact** | Rule-change impact propagation across obligations and controls | [Python](python/locy_regulatory_impact.ipynb) | - |

## Choosing an API

| API | Best For | Key Features |
|-----|----------|--------------|
| **Python (uni_db)** | Direct database access, max flexibility | Raw Cypher, bulk operations |
| **Pydantic OGM** | Type-safe models, IDE autocomplete | Pydantic validation, query builder, ORM patterns |
| **Rust** | Performance-critical applications | Zero-cost abstractions, compile-time safety |

## Running the Notebooks

### Python Notebooks

The Python bindings are a Rust extension, so a source checkout builds them first.
This needs a Rust toolchain and [uv](https://docs.astral.sh/uv/):

```bash
# Build and install uni-db into the project's virtual environment
cd bindings/uni-db
uv sync --group dev
uv run maturin develop

# Run Jupyter in that environment
uv run --with jupyter jupyter notebook examples/
```

### Pydantic OGM Notebooks

```bash
# Install uni-pydantic; uv builds the local uni-db (../uni-db) as an editable dependency
cd bindings/uni-pydantic
uv sync --group dev

# Run Jupyter in that environment
uv run --with jupyter jupyter notebook examples/
```

### Rust Notebooks

Rust notebooks require the `evcxr_jupyter` kernel. Each notebook loads the `uni-db`
crate from the checkout with an evcxr `:dep` path relative to the notebook's directory,
so open them from inside the repository:

```bash
# Install the Rust Jupyter kernel
cargo install evcxr_jupyter
evcxr_jupyter --install

# Run Jupyter from the repository root
jupyter notebook website/docs/examples/rust/
```

The first cell compiles `uni-db` and all it depends on, which takes many minutes. If the kernel dies at the
start with `dlopen failed`, it did not find Rust's standard library; start Jupyter with its folder named:

```bash
LD_LIBRARY_PATH="$(rustc --print target-libdir)" jupyter notebook website/docs/examples/rust/
```

Keep the `:dep uni_notebook` and `extern crate uni_notebook;` lines in notebooks of your own. The kernel
links every dependency into each cell; this helper loads `uni-db` once for all of them. Without it, a cell
that uses a database opened in an earlier cell panics with `there is no reactor running`.

`examples/rust/` holds the same five use-case notebooks plus `forks.ipynb`, a fork
write-audit-publish walkthrough.

## What You'll Learn

Each notebook demonstrates:

- **Schema Design** - Defining labels, edge types, and properties
- **Data Ingestion** - Bulk loading vertices and edges
- **Cypher Queries** - Pattern matching, filtering, aggregations
- **Graph Algorithms** - Traversals, path finding, cycle detection
- **Vector Search** - Semantic similarity with embeddings

The Pydantic OGM notebooks additionally show:

- **Type-Safe Models** - Defining nodes and edges as Pydantic classes
- **Automatic Schema Sync** - Generating database schema from models
- **Query Builder** - Fluent API for building queries
- **Relationships** - Declaring and traversing graph relationships

## Source Code

The notebook source files are also available in the repository:

- Python: [`bindings/uni-db/examples/`](https://github.com/rustic-ai/uni-db/tree/main/bindings/uni-db/examples)
- Pydantic OGM: [`bindings/uni-pydantic/examples/`](https://github.com/rustic-ai/uni-db/tree/main/bindings/uni-pydantic/examples)
- Rust: [`examples/rust/`](https://github.com/rustic-ai/uni-db/tree/main/examples/rust)
