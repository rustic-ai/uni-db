# Vector Search Guide

<!-- doc-run: cypher -->

Uni treats vector search as a first-class citizen, deeply integrated with the graph traversal engine. This guide covers schema design, index configuration, query patterns, and performance optimization for semantic similarity search.

## Overview

Vector search enables finding similar items based on high-dimensional embeddings:

```
Query: "papers about attention mechanisms"
         │
         ▼
    ┌───────────────────┐
    │  Embed Query      │
    │  → [0.12, -0.34,  │
    │     0.56, ...]    │
    └─────────┬─────────┘
              │
              ▼
    ┌───────────────────┐
    │  Vector Index     │
    │  (HNSW / IVF_PQ)  │
    └─────────┬─────────┘
              │
              ▼
    ┌───────────────────┐
    │  Top-K Results    │
    │  - Attention...   │
    │  - Transformer... │
    │  - BERT...        │
    └───────────────────┘
```

---

## Setting Up Vector Search

The examples on this page build on each other. Open a database to follow along:

```python
import uni_db

db = uni_db.Uni.temporary()  # or Uni.open("./my-graph")
session = db.session()
```

Run a Cypher statement with `session.run(text)`. Where it takes a parameter such as
`$query_vector`, pass the Python variable of that name:
`session.query(text, {"query_vector": query_vector})`.

### Step 1: Define Vector Schema

Declare each vector property as `VECTOR(N)`, where `N` is the embedding width. A vector index can only be created on a declared `VECTOR(N)` property; on anything else `CREATE VECTOR INDEX` is refused.

```cypher
CREATE LABEL Paper (
  title STRING NOT NULL,
  abstract STRING,
  year INT,
  venue STRING,
  citations INT,
  embedding VECTOR(768)
)

CREATE LABEL Document (
  title STRING NOT NULL,
  content STRING,
  embedding VECTOR(384),
  sparse_emb SPARSE_VECTOR(30522),   // learned-sparse term weights
  tokens LIST<VECTOR(96)>            // one vector per token (ColBERT)
)

CREATE LABEL Product (
  name STRING NOT NULL,
  description STRING,
  category STRING,
  price FLOAT,
  desc_embedding VECTOR(384),
  image_embedding VECTOR(512)
)
```

Run each statement separately. The schema builder does the same from code: `.label("Paper").property("title", DataType::String).property_nullable("embedding", DataType::Vector { dimensions: 768 })` in Rust, or `.label("Paper").property("title", "string").property_nullable("embedding", DataType.vector(768))` in Python. `.property()` and the shorthand `.vector("embedding", 768)` declare a required value, `.property_nullable()` an optional one.

Declared dimensions are **enforced** (since 2.5.0): writing a vector of the wrong length into a declared `VECTOR(dim)` property fails with a `TypeError` naming the declared and actual lengths — on Cypher `CREATE`/`SET`, the bulk insert APIs (whether or not the bulk writer validates constraints), and auto-embed output (a model whose output width differs from the declared dimension errors, naming the embedding alias). Multi-vector `LIST<VECTOR(dim)>` columns enforce the dimension of every token vector. Previously such values were silently accepted and nulled at flush.

**Dimension Guidelines:**

| Model | Dimensions | Use Case |
|-------|------------|----------|
| all-MiniLM-L6-v2 | 384 | General text, fast |
| BGE-base-en-v1.5 | 768 | High quality text |
| OpenAI text-embedding-3-small | 1536 | Commercial, high quality |
| CLIP ViT-B/32 | 512 | Image + text |

### Step 2: Create Vector Index

Create an index for efficient similarity search:

**IVF_PQ (Default — recommended for most cases):**

```cypher
CREATE VECTOR INDEX paper_embeddings
FOR (p:Paper)
ON p.embedding
OPTIONS {
  type: "ivf_pq"
}
```

If you omit `type`, the index defaults to IVF_PQ with cosine distance.

**HNSW (Lower latency for mid-size datasets):**

```cypher
CREATE VECTOR INDEX document_embeddings
FOR (d:Document)
ON d.embedding
OPTIONS {
  type: "hnsw"
}
```

A property has one vector index. To change its type, metric or embedding model, `DROP INDEX` it and create it anew.

Text search and hybrid search need a full-text index on the text:

```cypher
CREATE FULLTEXT INDEX paper_text FOR (p:Paper) ON EACH [p.abstract]

CREATE FULLTEXT INDEX document_text FOR (d:Document) ON EACH [d.content]
```

### Step 3: Import Data with Embeddings

Your import data should include embedding vectors:

```json
{"id": "paper_001", "title": "Attention Is All You Need", "embedding": [0.12, -0.34, 0.56, ...]}
{"id": "paper_002", "title": "BERT: Pre-training of Deep Bidirectional Transformers", "embedding": [0.08, -0.21, 0.42, ...]}
```

Read such a file and write its records with one `UNWIND` statement per batch. (`uni import` reads only its own demo format, which names each record by `vid`; see [Data Ingestion](data-ingestion.md#input-file-format).) The records below are given in the code, and `embed` stands in for your embedding model:

```python
import random

def embed(text, dim=768):
    """Stand-in for a model: the same text always gives the same vector."""
    rng = random.Random(text)
    return [rng.gauss(0, 1) for _ in range(dim)]

# or: papers = [json.loads(line) for line in open("papers.jsonl")]
papers = [
    {"id": "paper_001", "title": "Attention Is All You Need", "year": 2017,
     "venue": "NeurIPS", "citations": 900, "abstract": "transformer attention mechanisms"},
    {"id": "paper_002", "title": "BERT", "year": 2020,
     "venue": "NeurIPS", "citations": 700, "abstract": "bidirectional transformers"},
    {"id": "paper_003", "title": "Capsule Networks", "year": 2021,
     "venue": "ICML", "citations": 50, "abstract": "neural networks with capsules"},
]
for paper in papers:
    paper["embedding"] = embed(paper["abstract"])

documents = [
    {"id": "d1", "title": "Tuning a graph database", "content": "graph database optimization"},
    {"id": "d2", "title": "Learning to rank", "content": "machine learning for ranking"},
]
for doc in documents:
    doc["embedding"] = embed(doc["content"], 384)
    doc["sparse_emb"] = uni_db.SparseVector([42, 9001], [0.8, 0.6])
    doc["tokens"] = [embed(word, 96) for word in doc["content"].split()]

products = [
    {"name": "Runner", "description": "affordable running shoes", "category": "sport", "price": 80.0},
    {"name": "Phone", "description": "a phone with two cameras", "category": "electronics", "price": 600.0},
]
for product in products:
    product["desc_embedding"] = embed(product["description"], 384)
    product["image_embedding"] = embed(product["name"], 512)

with session.tx() as tx:
    tx.execute("UNWIND $rows AS row CREATE (p:Paper) SET p = row", {"rows": papers})
    tx.execute("UNWIND $rows AS row CREATE (d:Document) SET d = row", {"rows": documents})
    tx.execute("UNWIND $rows AS row CREATE (p:Product) SET p = row", {"rows": products})
    tx.execute(
        "MATCH (a:Paper {id: 'paper_001'}), (b:Paper {id: 'paper_002'}), (c:Paper {id: 'paper_003'}) "
        "CREATE (a)-[:CITES]->(b)-[:CITES]->(c), "
        "(a)-[:AUTHORED_BY]->(:Author {name: 'Ashish Vaswani'})"
    )
    tx.execute("MATCH (p:Product {name: 'Runner'}) CREATE (:User {id: 'u1'})-[:VIEWED]->(p)")
    tx.execute("CREATE (:Question {text: 'graph database'}), (:Question {text: 'machine learning'})")
    tx.commit()
```

---

## Preparing Uni-Xervo for Auto Embedding

Auto-embedding requires a Uni-Xervo catalog with an alias that matches the vector index configuration. Define that alias when you open the database (for example with `Uni::temporary().xervo_catalog(vec![ModelAliasSpec { alias: "embed/default", task: ModelTask::Embed, ... }])` in Rust, or `UniBuilder.xervo_catalog_from_str(json)` in Python). Every vector index that sets `embedding.alias` must point to one of these catalog entries; when Uni writes nodes (Cypher `CREATE`/`SET`, `bulk_insert_vertices`, the bulk writer, the streaming appender and the Python OGM's `bulk_add` alike), the writer calls the alias, batches text inputs (at most 256 per model call), and stores the returned embeddings in the indexed property. Every label of a multi-label node that declares an embedding config is embedded. A value the write supplies for the property is kept. A write that needs an embedding fails when no runtime is configured.

### Using the Uni-Xervo Runtime Directly

`Uni::xervo()` exposes the underlying runtime so you can generate ad-hoc embeddings, run text generation, or pre-load models at startup:

```rust
let xervo = db.xervo();

// Best practice: prefetch models at startup to avoid cold-start latency
xervo.prefetch(&["embed/default", "llm/default"]).await?;

// Embed text directly
let vectors = xervo.embed("embed/default", &["some query text"]).await?;

// Text generation with structured messages (uni-xervo 0.2.0+)
use uni_db::xervo::{Message, GenerationOptions};
let result = xervo.generate("llm/default", &[
    Message::system("You are a helpful assistant."),
    Message::user("Summarize this document."),
], GenerationOptions::default()).await?;
println!("{}", result.text);

// Convenience: generate from plain strings (each treated as a user message)
let result = xervo.generate_text(
    "llm/default",
    &["Summarize this document."],
    GenerationOptions::default(),
).await?;
```

The `generate` method accepts structured `Message` objects with explicit roles (`System`, `User`, `Assistant`) and supports multimodal content blocks (text and images). The `generate_text` convenience method wraps plain strings as user messages for simpler use cases.

## Querying Vectors

### Basic KNN Search

Find the K nearest neighbors to a query vector:

```python
query_vector = embed("attention mechanisms")
```

```cypher
CALL uni.vector.query('Paper', 'embedding', $query_vector, 10)
YIELD node, score
RETURN node.title, score
ORDER BY score DESC
```

**Parameters:**
- `'Paper'`: Label to search
- `'embedding'`: Vector property name
- `$query_vector`: Query vector (list of floats) OR text string for auto-embedding
- `10`: Number of results (K)
- (optional) `filter`: Pre-filter clause
- (optional) `threshold`: Minimum score

**Yields:**
- `node`: Full node object with all properties
- `vid`: Vertex ID (for efficient joins)
- `score`: Similarity score, higher is better: 0 to 1 on a cosine or L2 index, the dot product itself on a dot-product index (see [Score Conversion](#score-conversion))

The query vector's length must match the property's declared dimension — a mismatch errors with "vector dimension mismatch" instead of silently returning 0 rows (since 2.5.0). The same check applies to the dense arm of hybrid search (`uni.search`).

### Auto-Embed Text Queries

When your vector index has an embedding configuration, you can pass text directly:

<!-- doc-run: skip reason="needs an embedding model" -->
```cypher
// The index auto-embeds the text query
CALL uni.vector.query('Paper', 'embedding', 'attention mechanisms in transformers', 10)
YIELD node, score
RETURN node.title, score
ORDER BY score DESC
```

This requires an embedding configuration on the index. An index gets it when it is created, so the `paper_embeddings` index of Step 2 has to go first:

<!-- doc-run: skip reason="needs an embedding model" -->
```cypher
DROP INDEX paper_embeddings

CREATE VECTOR INDEX paper_embed FOR (p:Paper) ON (p.embedding)
OPTIONS {
    metric: 'cosine',
    embedding: {
        alias: 'embed/default',
        source: ['abstract'],
        batch_size: 32
    }
}
```

### Operator Form (`~=`)

The `~=` (approximate equality) operator is shorthand for a **top-K vector index scan**. It desugars to `uni.vector.query` under the hood:

```cypher
MATCH (p:Paper)
WHERE p.embedding ~= $query_vector
RETURN p.title, p._score AS score
ORDER BY score DESC
LIMIT 10
```

#### How many neighbours `~=` returns

`~=` is a top-K search, so `K` is part of what it means:

- **`K` is the query's `LIMIT` (plus `SKIP`)** when the search feeds that
  `LIMIT` directly — through `RETURN`/`WITH` projections, and through an
  `ORDER BY` whose first key is the node's `_score`, descending (later keys only
  order ties). `RETURN p.title LIMIT 500` returns 500 rows; `SKIP 10 LIMIT 5`
  fetches 15 neighbours and skips 10. A `WITH ... LIMIT n` counts too, and each
  `UNION` branch is sized by its own `LIMIT`.
- **Otherwise `K` is `vector_knn_default_k`** (default 100, see
  [Configuration](../reference/configuration.md)). That covers no `LIMIT` at
  all, an `ORDER BY` on anything but the score, `DISTINCT`, a traversal or join
  after the search, and — the case to watch — a **residual filter**:

  ```cypher
  MATCH (p:Paper) WHERE p.embedding ~= $query_vector AND p.year > 2020
  RETURN p.title LIMIT 5
  ```

  The filter runs on the `K` nearest neighbours. Sizing `K` from the `LIMIT`
  would filter 5 neighbours and could return fewer than 5 rows, so the default
  applies instead: the answer is the first 5 papers after 2020 among the 100
  nearest.
- **When a defaulted search returns exactly `K` rows, the result carries a
  warning** (`result.warnings`) naming `vector_knn_default_k`: rows past the
  cap may have qualified. Add a `LIMIT` the search feeds directly, or raise the
  setting.

`~=` must replace the node's own label scan, so it is refused at planning (with
an error that points to `vector_similarity`) when it cannot: on a variable bound
by an earlier clause or after a `LIMIT` (`MATCH (n) WITH n LIMIT 5 WHERE
n.emb ~= $q`), on a relationship pattern's endpoint, with a query vector that
depends on the row, or under an `OR`.

Under `OPTIONAL MATCH`, `~=` on a node the clause creates still uses the index,
and the clause yields one NULL row when nothing qualifies (for example, an empty
label).

`~=` is **vector-only** — it cannot do FTS or hybrid search. For hybrid, use `similar_to()` with multi-source arrays (see [below](#similar_to-expression-function)).

!!! note "`=~` is regex, `~=` is vector similarity"
    These are unrelated operators that look similar. `n.name =~ '(?i)john.*'` is a regex match (over the whole string). `n.embedding ~= $vec` is a vector similarity scan.

### With a Minimum Score Threshold

Keep only results whose score reaches a minimum:

```cypher
CALL uni.vector.query('Paper', 'embedding', $query_vector, 100, NULL, 0.3)
YIELD node, score
RETURN node.title, score
ORDER BY score DESC
LIMIT 10
```

The threshold parameter (6th argument) filters results to only those with a similarity score ≥ 0.3 (higher = more similar).

### Hybrid Search: Pre-Filtering

Pre-filter at the vector index level for efficient hybrid search:

```cypher
// Filter BEFORE vector search (efficient!)
CALL uni.vector.query(
  'Paper',
  'embedding',
  $query_vector,
  10,
  'year >= 2020 AND venue IN (''NeurIPS'', ''ICML'')'  // Lance/DataFusion filter
)
YIELD node, distance, score
RETURN node.title, node.year, distance, score
ORDER BY distance
```

**Pre-filtering** searches only within the filtered subset, unlike post-filtering which searches all nodes then filters.

The filter must be one complete SQL expression over the label's columns, without comments; anything else fails with `UniError::InvalidArgument`. Write `''` for a quote inside a string.

A property the schema does not declare (on a schemaless label, or an undeclared property of a declared label) can still be searched, by `uni.vector.query` and `uni.fts.query` alike. Every row of the label is scored by brute force, before and after a flush. Such a search does not accept a pre-filter, because the filter's columns do not exist for those rows; it returns an error instead. Post-filter in Cypher, or declare the property. Full-text scores on an undeclared property are the fraction of query terms the text contains, not BM25.

Search results include rows that are not yet flushed. The pre-filter applies to them too, and full-text scores for them are the BM25 scores they will have once flushed, so a ranking does not change when a flush happens.

### Post-Filtering (Alternative)

Combine vector search with property filtering after search:

```cypher
CALL uni.vector.query('Paper', 'embedding', $query_vector, 50)
YIELD node AS paper, distance
WHERE paper.year >= 2020 AND paper.venue IN ['NeurIPS', 'ICML']
RETURN paper.title, paper.year, distance
ORDER BY distance
LIMIT 10
```

**Note:** Pre-filtering (above) is more efficient when the filter is selective.

### Filter + Threshold Together

Combine both for maximum control:

```python
product_vector = embed("running shoes", 384)
```

```cypher
CALL uni.vector.query(
  'Product',
  'desc_embedding',
  $product_vector,
  100,
  'category = ''electronics'' AND price < 1000',  // Pre-filter
  0.5  // Similarity threshold
)
YIELD node, distance, score
RETURN node.name, node.price, distance, score
ORDER BY score DESC  // Use normalized score for ranking
LIMIT 10
```

---

## Hybrid Graph + Vector Queries

The real power comes from combining graph traversal with vector search.

### Pattern 1: Vector Search → Graph Expansion

Find similar papers, then explore their citations:

```cypher
// Find papers similar to query
CALL uni.vector.query('Paper', 'embedding', $query_vector, 10)
YIELD node AS seed, distance
// Expand to citations
MATCH (seed)-[:CITES]->(cited:Paper)
RETURN seed.title AS source, cited.title AS cited_paper, distance
ORDER BY distance, cited.year DESC
```

### Pattern 2: Graph Context → Vector Search

Start from a known node, find similar neighbors:

```cypher
// Start from a specific paper
MATCH (seed:Paper {title: 'Attention Is All You Need'})
// Get its embedding
WITH seed, seed.embedding AS seed_embedding
// Find papers cited by seed that are similar to seed
MATCH (seed)-[:CITES]->(cited:Paper)
WHERE similar_to(seed_embedding, cited.embedding) > 0.8
RETURN cited.title, cited.year
```

### Pattern 3: Multi-Hop with Similarity Filter

Find papers in citation chain with semantic similarity:

```cypher
MATCH (start:Paper {title: 'Attention Is All You Need'})
MATCH (start)-[:CITES]->(hop1:Paper)-[:CITES]->(hop2:Paper)
WHERE similar_to(start.embedding, hop2.embedding) > 0.7
RETURN DISTINCT hop2.title, hop2.year
ORDER BY hop2.year DESC
LIMIT 20
```

### Pattern 4: Author's Similar Papers

Find an author's papers similar to a query:

```cypher
// Vector search for similar papers
CALL uni.vector.query('Paper', 'embedding', $query_vector, 100)
YIELD node AS paper, distance
// Filter to specific author
MATCH (paper)-[:AUTHORED_BY]->(a:Author {name: 'Ashish Vaswani'})
RETURN paper.title, paper.year, distance
ORDER BY distance
LIMIT 10
```

---

## `similar_to` Expression Function

`similar_to()` is a unified similarity scoring function that works as an expression — in `WHERE`, `RETURN`, `WITH`, `ORDER BY`, and Locy rule bodies. Unlike `CALL` procedures, it scores one already-bound node against a query (point computation, not top-K scan).

Scoring is **metric-aware**: `similar_to()` automatically uses the distance metric configured on the vector index (Cosine, L2, or Dot Product). You don't need to specify the metric — it's that of the vector index on the property, for the label the row's node has. If the property has no index, it's cosine similarity.

```
similar_to(sources, queries [, options]) → FLOAT  // range depends on the metric: see Score Conversion
```

A `SparseVector` property scored against a sparse query (a `SparseVector`
parameter, or an `{indices: [...], values: [...]}` map) gives their dot product.
A multi-vector property (`LIST<VECTOR(N)>`) scored against a list of vectors
gives their MaxSim: for each query vector, its best similarity to any of the
property's vectors, summed.

```python
sparse_query = uni_db.SparseVector([42, 9001], [1.0, 0.5])
query_tokens = [embed("graph", 96), embed("database", 96)]  # as wide as the stored tokens
```

```cypher
MATCH (d:Document)
RETURN d.title,
       similar_to(d.sparse_emb, $sparse_query) AS lexical,
       similar_to(d.tokens, $query_tokens) AS maxsim
```

### Single Vector Source

Score a bound node's embedding against a pre-computed vector:

```cypher
// Pre-computed vector query
MATCH (p:Paper)-[:CITES]->(cited:Paper)
WHERE similar_to(cited.embedding, $query_vector) > 0.8
RETURN cited.title, similar_to(cited.embedding, $query_vector) AS score
```

or against text, which the embedding model of the property's index embeds:

<!-- doc-run: skip reason="needs an embedding model" -->
```cypher
// Auto-embed text query (uses the index's embedding model)
MATCH (p:Paper)
WHERE similar_to(p.embedding, 'attention mechanisms in transformers') > 0.6
RETURN p.title
```

### Single FTS Source

Score a string property with a full-text index using BM25:

```cypher
MATCH (d:Document)
RETURN d.title, similar_to(d.content, 'graph database optimization') AS relevance
ORDER BY relevance DESC
```

BM25 scores are normalized to `[0, 1]` using a saturation function: `score / (score + fts_k)` where `fts_k` defaults to `1.0`. A document that shares no term with the query scores `0.0`.

The source must be a property of a node, covered by a full-text index of one of the node's labels. Text with no such index is an error, not a score.

### A Query per Row

The query may differ from row to row. Each row is scored with its own query, and each distinct text is embedded or searched for once per batch of rows:

```cypher
MATCH (d:Document), (q:Question)
RETURN q.text, d.title, similar_to(d.content, q.text) AS relevance
ORDER BY relevance DESC
```

### Multi-Source Hybrid

Combine vector and FTS scoring in a single expression:

<!-- doc-run: skip reason="needs an embedding model" -->
```cypher
// Broadcast: same query applied to both sources
MATCH (d:Document)
RETURN d.title,
  similar_to([d.embedding, d.content], 'machine learning') AS relevance
ORDER BY relevance DESC

// Per-source queries: different query per source
MATCH (p:Product)
RETURN p.name, similar_to(
  [p.image_embedding, p.desc_embedding, p.description],
  [$photo_vec, 'red sneakers', 'affordable running shoes']
) AS relevance
```

### Options

The optional third argument controls fusion behavior. `method` selects the
fusion, and a key the chosen method does not read is refused
(`UniError::InvalidArgument`, Python `UniInvalidArgumentError`) with a message
naming it. Every evaluator of `similar_to` checks the options, including Locy
rule bodies and constant expressions.

| Key | Values | Read when | Description |
|-----|--------|-----------|-------------|
| `method` | `'mean'` (default), `'weighted'`, `'rrf'` | always | Fusion of the per-source scores |
| `weights` | List of floats, one per source, summing to 1.0 | `method: 'weighted'` (required there) | Per-source weights |
| `fts_k` | Float > 0 (default: 1.0) | a full-text source | BM25 saturation constant |

- `'mean'` averages the per-source scores with equal weights.
- `'rrf'` (Reciprocal Rank Fusion) needs ranked lists, and `similar_to` scores
  one row at a time, so `'rrf'` with more than one source is refused: use
  `'mean'`, `'weighted'` with `weights`, or `CALL uni.search` for rank fusion.
  With one source there is nothing to fuse and `'rrf'` is accepted.
- `k` is refused: it was documented as an RRF constant, but `similar_to` never
  ranks, so it was never read.
- `fts_k` with no full-text source is refused, since no BM25 score is computed.

<!-- doc-run: skip reason="needs an embedding model" -->
```cypher
// Weighted fusion: favor vector similarity 70/30
MATCH (d:Document)
RETURN d.title, similar_to([d.embedding, d.content], 'query',
  {method: 'weighted', weights: [0.7, 0.3]}) AS score
ORDER BY score DESC
```

### Correct vs Incorrect Hybrid

Always use a **single** `similar_to` call with multi-source arrays:

```python
document_vector = embed("graph optimization", 384)
document_text = "graph optimization"
```

```cypher
// ✅ CORRECT: single call with fusion and BM25 normalization
MATCH (d:Document)
RETURN d.title,
  similar_to([d.embedding, d.content], [$document_vector, $document_text]) AS score
ORDER BY score DESC

// ❌ INCORRECT: naive addition mixes incompatible score scales
MATCH (d:Document)
RETURN d.title,
  (similar_to(d.embedding, $document_vector) + similar_to(d.content, $document_text)) AS score
ORDER BY score DESC
```

Adding two separate `similar_to` calls adds scores of different ranges: cosine similarity lies in `[-1, 1]`, a text score in `[0, 1)` (BM25 normalized via `score / (score + fts_k)`). The sum has no fixed range and gives neither source a chosen weight. The multi-source form computes the mean, or the weights you state.

### `~=` Operator vs `similar_to()`

| Syntax | Operation | Capabilities |
|---|---|---|
| `n.embedding ~= $q` | Top-K index scan (desugars to `uni.vector.query`) | Vector only |
| `similar_to(n.embedding, $q)` | Per-row scoring on bound nodes | Vector, Auto-Embed, FTS, sparse (dot product), multi-vector (MaxSim) |
| `similar_to([sources], [queries])` | Multi-source hybrid fusion | Vector + FTS, mean or weighted |

Use `~=` to **find** candidates; use `similar_to()` to **score** or **fuse** on bound nodes.

A threshold such as `WHERE vector_similarity(d.embedding, $q) > 0.8` is a
per-row filter: it returns **every** node whose cosine similarity to `$q`
exceeds 0.8, and only those, whether or not a vector index exists — the index
is not consulted, and there is no top-K cap. That makes it exact but a full
label scan. To use the index, ask for the nearest neighbours with `~=` or
`uni.vector.query` and filter their scores. `vector_similarity` returns NULL
when either vector is NULL, so nodes without the property never match.

### Procedures vs `similar_to`

| | `CALL uni.search(...)` | `similar_to()` |
|---|---|---|
| **Operation** | Scan index, return top-K | Score one bound node |
| **Use in WHERE** | No | Yes |
| **Use in Locy rules** | No | Yes |
| **Best for** | "Find top 10 from millions" | "Score this matched node" |

Both are needed. Use `CALL` procedures to find candidates from a full label, then `similar_to` to score or filter nodes already bound by `MATCH`.

### Execution Paths and Locy

`similar_to()` runs through different execution engines depending on context:

| Context | Engine | Vector | Auto-Embed | FTS | Multi-Source |
|---------|--------|--------|------------|-----|-------------|
| Cypher `MATCH ... WHERE/RETURN` | DataFusion | :white_check_mark: | :white_check_mark: | :white_check_mark: | :white_check_mark: |
| Locy rule `WHERE / YIELD / ALONG / FOLD` | DataFusion | :white_check_mark: | :white_check_mark: | :white_check_mark: | :white_check_mark: |
| Locy command `DERIVE / ABDUCE / ASSUME WHERE` | In-memory | :white_check_mark: | :x: | :x: | :x: |

In Cypher queries and Locy **rule bodies**, `similar_to()` runs inside DataFusion with full access to storage, schema, and embedding models. All scoring modes work, and the distance metric is automatically resolved from the vector index (Cosine, L2, or Dot Product).

In Locy **command** WHERE clauses (`DERIVE ... WHERE`, `ABDUCE ... WHERE`), `similar_to()` falls back to a pure vector cosine computation — no auto-embedding, FTS, metric resolution, or multi-source fusion. This is because commands execute after strata converge on already-materialized row data. In practice this is rarely limiting: rule WHERE clauses (which have full capability) handle the semantic filtering, while command WHERE clauses typically apply simple scalar filters on already-derived columns.

---

## Generating Embeddings

### Auto-Embedding via Index Options

Uni can auto-generate embeddings on insert when you configure an embedding alias in the index options. A property has one vector index, so drop the one it has first:

<!-- doc-run: skip reason="needs an embedding model" -->
```cypher
DROP INDEX document_embeddings

CREATE VECTOR INDEX doc_embed_idx
FOR (d:Document) ON d.embedding
OPTIONS {
  type: "hnsw",
  embedding: {
    alias: "embed/default",
    source: ["content"]
  }
}
```

The `alias` field references a model alias from your Uni-Xervo catalog configuration.

**Supported Providers:**

| Provider | Feature flag | Type | Description |
|----------|-------------|------|-------------|
| `Candle` | `provider-candle` | Local | Native HuggingFace Candle models (optional, pulls in `tokenizers` + `candle` crates). |
| `ONNX` | `provider-onnx` | Local | ONNX Runtime — raw tensor execution, cross-encoder rerank, dense embeddings. Replaces the retired `provider-fastembed`; the same FastEmbed alias strings still work via the `local/onnx` Embed task. |
| `OpenAI` | `provider-openai` | Remote | OpenAI embedding and generation APIs (configure via `OPENAI_API_KEY`). |
| `Gemini` | `provider-gemini` | Remote | Google Gemini API (requires network access and credentials). |
| `Anthropic` | `provider-anthropic` | Remote | Anthropic Claude API for generation tasks. |
| `Vertex AI` | `provider-vertexai` | Remote | Google Cloud Vertex AI API. |
| `Mistral` | `provider-mistral` | Remote | Mistral AI hosted API. |
| `Cohere` | `provider-cohere` | Remote | Cohere embedding and generation APIs. |
| `Voyage AI` | `provider-voyageai` | Remote | Voyage AI embedding API. |
| `Azure OpenAI` | `provider-azure-openai` | Remote | Azure-hosted OpenAI API. |
| `llama.cpp` | `provider-llamacpp` | Remote (self-hosted) | A `llama-server` you run: embeddings, cross-encoder rerank, text + vision generation, document extraction. Replaces the removed `local/mistralrs` for local generation. |

**Default wheels vs. custom Rust builds.** The Python wheels bundle providers based on the wheel variant: the default `uni-db` (and its `-cuda` / `-metal` siblings) ship 11 providers: Candle, ONNX, the 8 hosted APIs and the llama.cpp server adapter; the slim `uni-db-onnx` (and its GPU siblings) drop Candle and ship 10. The Rust crate also enables these providers by default. Use `default-features = false` with `lance-backend` and the provider features you need for a smaller build.

**Embedding Model Recommendation:**
For local CPU auto-embedding, point your catalog alias at a lightweight embedding model such as `BGESmallENV15` (384-d, ~130 MB) or `nomic-embed-text-v1.5` (768-d). The `local/onnx` provider supports all 25 FastEmbed alias strings out of the box, runs well on an 8-core laptop, and provides high-quality vectors for RAG tasks. ONNX dispatch handles the cold tokenize → ORT → pool → L2-normalize pipeline; its vectors match those of `fastembed-rs`, whose alias strings it keeps.

### Using External APIs

For production, you might use external embedding APIs. This one gives 1536 floats, so the property has to be declared `VECTOR(1536)`:

<!-- doc-run: skip reason="needs an embedding provider" -->
```python
import json

from openai import OpenAI  # openai >= 1.0

client = OpenAI()  # reads OPENAI_API_KEY

# Generate embeddings
def embed_text(text):
    response = client.embeddings.create(
        input=text,
        model="text-embedding-3-small",
    )
    return response.data[0].embedding

# Prepare JSONL with embeddings
papers = [
    {"id": "p1", "title": "Paper 1", "embedding": embed_text("Paper 1 abstract")},
    {"id": "p2", "title": "Paper 2", "embedding": embed_text("Paper 2 abstract")},
]

with open("papers.jsonl", "w") as f:
    for paper in papers:
        f.write(json.dumps(paper) + "\n")
```

Load the file as [Step 3](#step-3-import-data-with-embeddings) does.

### Understanding Yields

The `uni.vector.query` procedure returns multiple values:

```cypher
CALL uni.vector.query('Product', 'desc_embedding', $product_vector, 10)
YIELD node, vid, distance, score
RETURN node.name, vid, distance, score
```

| Yield | Type | Description | Use When |
|-------|------|-------------|----------|
| `node` | Object | Full node with all properties | Need immediate property access |
| `vid` | Integer | Vertex ID for efficient joins | Joining with other queries |
| `distance` | Float | Raw distance (lower = better) | Need exact distance values |
| `score` | Float | Similarity, higher = better: 0 to 1 for cosine and L2, the dot product for a dot-product index | Ranking by similarity |

**Performance tip:** Use `YIELD vid` when you only need IDs - it's much faster than `YIELD node` for large result sets since it skips property loading.

```cypher
// Fast: Only loads IDs
CALL uni.vector.query('Product', 'desc_embedding', $product_vector, 1000)
YIELD vid, distance
WHERE distance < 0.5
RETURN vid

// Slower: Loads all properties for 1000 nodes
CALL uni.vector.query('Product', 'desc_embedding', $product_vector, 1000)
YIELD node, distance
WHERE distance < 0.5
RETURN node
```

---

## Distance Metrics

### Cosine Similarity

Best for normalized embeddings (most text models):

```
similarity = A · B / (||A|| × ||B||)
distance = 1 - similarity
```

- Range: 0 (identical) to 2 (opposite)
- Use when: Magnitude doesn't matter, only direction

### L2 (Euclidean) Distance

Best for embeddings where magnitude matters:

```
distance = √Σ(aᵢ - bᵢ)²
```

- Range: 0 (identical) to ∞
- Use when: Absolute position in space matters

### Dot Product

Best for unnormalized embeddings:

```
similarity = A · B
distance = -similarity (negated for ranking)
```

- Range: -∞ to +∞
- Use when: Embeddings have meaningful magnitudes

### Score Conversion

`uni.vector.query`, `uni.search`, and `similar_to()` all return **similarity scores** (higher = more similar), not raw distances. The conversion is metric-aware:

| Metric | Raw Distance Range | `similar_to()` Score | `uni.vector.query` / `uni.search` Score |
|---|---|---|---|
| Cosine | [0, 2] | Cosine similarity `[-1, 1]` | `(2 - d) / 2` → `[0, 1]` |
| L2 | [0, ∞) | `1 / (1 + d)` → `(0, 1]` | `1 / (1 + d)` → `(0, 1]` |
| Dot | (-∞, +∞) | Dot product (actual `A · B`) | The same dot product `A · B`; `distance` is its negative |

`similar_to()` resolves the metric from the vector index at compile time. For Cosine, it returns raw cosine similarity; for L2, it normalizes to `(0, 1]`; for Dot Product, it returns the actual dot product value. If no vector index is found for a property, it defaults to cosine similarity.

**The two functions agree for L2 and dot product but not for cosine.** On a cosine index, `uni.vector.query` and `uni.search` yield `(1 + cos) / 2` while `similar_to()` yields `cos` itself, so the same node scores, say, `0.92` from one and `0.85` from the other. A threshold tuned on one does not carry over: convert with `vector_query_score = (1 + similar_to) / 2`, or `similar_to = 2 * vector_query_score - 1`. Dot product scores are unbounded and should only be compared within the same metric.

---

## Index Tuning

DDL supports selecting the index type and tuning parameters directly. To change them, drop the property's index and create it again:

```cypher
DROP INDEX paper_embeddings

// IVF-PQ (the default algorithm) with custom parameters
CREATE VECTOR INDEX paper_embeddings FOR (p:Paper) ON p.embedding
OPTIONS { type: 'ivf_pq', partitions: 64, sub_vectors: 16 }
```

Other `OPTIONS` maps:

| `OPTIONS` | Use |
|---|---|
| `{ type: 'hnsw_sq', m: 32, ef_construction: 200 }` | HNSW-SQ with custom parameters |
| `{ type: 'hnsw_flat', m: 16, ef_construction: 200 }` | HNSW without quantization loss |
| `{ type: 'ivf_rq', partitions: 256 }` | IVF-RQ (RaBitQ), a good accuracy/compression trade-off |
| `{ type: 'hnsw_sq', partitions: 32 }` | HNSW-SQ with IVF partitions for very large datasets (>1M vectors) |

**Partitions and `nprobes`.** A search of an IVF index reads the `nprobes` partitions nearest to the query, not all of them. More partitions make each one smaller, so a search is faster, and with the same `nprobes` it finds *less*. Measured on 5,000 random vectors of 16 dimensions with the default `nprobes`: recall@10 of 1.00 with 4 partitions, 0.78 with 64 and 0.585 with 256. Raise `nprobes` along with `partitions`; it is an option of the query:

```cypher
CALL uni.vector.query('Paper', 'embedding', $query_vector, 10, null, null,
  { nprobes: 32, refine_factor: 4 })
YIELD node, score
RETURN node.title, score
ORDER BY score DESC
```

`refine_factor: 4` ranks the best 4 × k candidates again by their exact distance, which makes up for the loss of PQ. HNSW indexes read `ef_search` instead.

Or via the Rust schema builder:

```rust
use uni_db::{DataType, IndexType, VectorAlgo, VectorIndexCfg, VectorMetric};

db.schema()
    .label("Paper")
        .property_nullable("embedding", DataType::Vector { dimensions: 768 })
        .index("embedding", IndexType::Vector(VectorIndexCfg {
            algorithm: VectorAlgo::HnswSq { m: 32, ef_construction: 200, partitions: None },
            metric: VectorMetric::Cosine,
            embedding: None,
        }))
    .apply()
    .await?;
```

All 8 single-vector algorithms are available: `Flat`, `IvfFlat`, `IvfSq`, `IvfPq` (default), `IvfRq`, `HnswFlat`, `HnswSq`, `HnswPq` — plus `Muvera` for multi-vector (ColBERT) columns. See [Indexing Concepts](../concepts/indexing.md) for the full parameter reference, query-time tuning (`nprobes`/`refine_factor`), and MUVERA.

---

## Multi-Vector (ColBERT) Search

Late-interaction retrieval stores **many vectors per row** (one per token) and scores by MaxSim. The full model is covered in [Vector Search — Multi-Vector](../features/vector-search.md#multi-vector-search-colbert-late-interaction); here is the end-to-end how-to.

**1. Declare a multi-vector property** — a `LIST<VECTOR(dim)>`. It must be schema-declared. `Document` has one since [Step 1](#step-1-define-vector-schema), `tokens`, which holds one 96-dimensional vector per token; its `embedding` is the dense vector the re-rank example in step 3 uses for its first stage. A label that exists gets such a property with `ALTER LABEL`:

```cypher
ALTER LABEL Paper ADD PROPERTY tokens LIST<VECTOR(96)>
```

**2. (Optional) Add a MUVERA index** for fast first-stage retrieval over the tokens:

```cypher
CREATE VECTOR INDEX doc_tokens FOR (d:Document) ON d.tokens
OPTIONS { type: 'muvera', k_sim: 4, reps: 20, d_proj: 16 }
```

**3. Query** — either re-rank a dense candidate set, or query the tokens directly:

Every query token vector must have the declared width (96 here); a token of another width is refused with a dimension mismatch. `$query_tokens` is a list of 96-float lists and `$document_vector` a 384-float list.

```cypher
// Direct multi-vector query: score is the exact MaxSim similarity
CALL uni.vector.query('Document', 'tokens', $query_tokens, 10)
YIELD node, score
RETURN node.title, score
ORDER BY score DESC

// Or: dense first stage, then MaxSim re-rank
CALL uni.vector.query('Document', 'embedding', $document_vector, 50, null, null,
  { reranker: 'maxsim', reranker_property: 'tokens',
    maxsim_query: $query_tokens })
YIELD node, rerank_score
RETURN node.title, rerank_score
ORDER BY rerank_score DESC
```

The MUVERA defaults (`k_sim=4, reps=20, d_proj=16`) are unvalidated for any specific corpus; measure recall on your own data and tune `reps`/`k_sim`. Because the final stage is always an exact MaxSim re-rank, a weak FDE only costs recall, never precision.

---

## Performance Optimization

### Pre-filtering Strategy

For hybrid queries, choose the right filtering strategy:

```cypher
// ✅ BEST: Pre-filter at index level (most efficient)
CALL uni.vector.query(
  'Paper',
  'embedding',
  $query_vector,
  10,
  'year >= 2020 AND venue = ''NeurIPS'''  // Filter pushed to Lance
)
YIELD node AS paper, distance
RETURN paper.title, distance
ORDER BY distance

// ✅ GOOD: Vector search first, then post-filter
CALL uni.vector.query('Paper', 'embedding', $query_vector, 100)
YIELD node AS paper, distance
WHERE paper.year >= 2020  // Filter after vector search
RETURN paper.title, distance
ORDER BY distance
LIMIT 10

// ⚠️ OK: Over-fetch for selective filters (less efficient)
CALL uni.vector.query('Paper', 'embedding', $query_vector, 500)
YIELD node AS paper, distance
WHERE paper.year >= 2020 AND paper.venue = 'NeurIPS'
RETURN paper.title, distance
ORDER BY distance
LIMIT 10
```

**When to use pre-filtering:**
- Filter is selective (reduces search space significantly)
- You need fewer results than the filtered set size
- The filter column is indexed in Lance

**When to use post-filtering:**
- Filter is not very selective
- You need many results
- Complex Cypher expressions not expressible in SQL

### Batch Queries

There is no batch vector-search call. Run one parameterized query per vector:

```rust
let queries: Vec<Vec<f32>> = vec![query1, query2, query3];
let mut results = Vec::new();
for q in queries {
    let rows = session
        .query_with(
            "CALL uni.vector.query('Paper', 'embedding', $q, 10) \
             YIELD node, distance RETURN node.title AS title, distance",
        )
        .param("q", q) // k = 10 per query
        .fetch_all()
        .await?;
    results.push(rows);
}
```

### Caching Query Vectors

Pre-compute and cache frequent query embeddings:

```python
precomputed_embedding = embed("transformer architectures")
```

```cypher
// Store computed query embedding
CREATE (q:Query {
  text: 'transformer architectures',
  embedding: $precomputed_embedding,
  created_at: datetime()
})

// Reuse later
MATCH (q:Query {text: 'transformer architectures'})
CALL uni.vector.query('Paper', 'embedding', q.embedding, 10)
YIELD node, distance
RETURN node.title, distance
```

---

## Use Cases

### Semantic Document Search

```cypher
// Find documents similar to a natural language query
WITH $document_vector AS query_vec
CALL uni.vector.query('Document', 'embedding', query_vec, 20)
YIELD node AS doc, distance
RETURN doc.title, doc.content, distance
ORDER BY distance
LIMIT 10
```

### Recommendation System

```python
user_id = "u1"
```

```cypher
// Find products similar to what user viewed
// (uses Product.desc_embedding VECTOR(384) from Step 1)
MATCH (u:User {id: $user_id})-[:VIEWED]->(viewed:Product)
WITH u, COLLECT(viewed.desc_embedding) AS viewed_embeddings
// Average the embeddings (simplified); `u` is carried through every WITH
WITH u, reduce(sum = [i IN range(0, 383) | 0.0], e IN viewed_embeddings |
  [i IN range(0, 383) | sum[i] + e[i]]) AS summed,
  size(viewed_embeddings) AS count
WITH u, [x IN summed | x / count] AS avg_embedding
CALL uni.vector.query('Product', 'desc_embedding', avg_embedding, 20)
YIELD node AS product, distance
WHERE NOT EXISTS { (u)-[:VIEWED]->(product) }  // Exclude already viewed
RETURN product.name, product.price, distance
LIMIT 10
```

### Duplicate Detection

```cypher
// Find near-duplicate documents
MATCH (d:Document)
CALL uni.vector.query('Document', 'embedding', d.embedding, 5)
YIELD node AS similar, distance
WHERE similar.id <> d.id AND distance < 0.1  // Very similar
RETURN d.title, similar.title, distance
```

### Clustering via Vector Search

```cypher
// Find clusters of similar papers
MATCH (seed:Paper)
WHERE seed.citations > 100  // Start from influential papers
CALL uni.vector.query('Paper', 'embedding', seed.embedding, 20)
YIELD node AS similar, distance
WHERE distance < 0.3
RETURN seed.title AS cluster_center, COLLECT(similar.title) AS cluster_members
```

---

## Troubleshooting

### Low Recall

**Symptoms:** Missing expected results

**Solutions:**
1. Increase `k` and post-filter
2. Use HNSW (higher recall) instead of IVF_PQ
3. Check embedding model consistency (same model for indexing and querying)
4. Verify dimensions match the schema
5. Raise the query-time options `nprobes` and `refine_factor` (IVF) or `ef_search` (HNSW)
6. Increase HNSW `m` / `ef_construction` or IVF_PQ `sub_vectors` (Cypher `OPTIONS` or the schema builder, see [Index Tuning](#index-tuning)). More IVF `partitions` do not help: they lower recall unless `nprobes` grows with them

### Slow Queries

**Symptoms:** High latency on vector search

**Solutions:**
1. Reduce `k` or add a minimum-score `threshold`
2. Use IVF_PQ instead of HNSW for large datasets
3. Pre-filter with `uni.vector.query(..., filter)` when possible
4. Ensure a vector index exists (`SHOW INDEXES`)

### Memory Issues

**Symptoms:** OOM during indexing or queries

**Solutions:**
1. Switch to IVF_PQ (compressed vectors)
2. Reduce HNSW `m` / `ef_construction`
3. Reduce IVF_PQ `sub_vectors`
4. Consider smaller embeddings or fewer indexed labels

---

## Hybrid Search

For queries that benefit from both semantic similarity and keyword matching, use `uni.search`:

```cypher
CALL uni.search(
    'Paper',
    {vector: 'embedding', fts: 'abstract'},
    'transformer attention mechanisms',
    $query_vector,  // null embeds the text, with an embedding configuration on the index
    10
)
YIELD node, score, vector_score, fts_score
RETURN node.title, score, vector_score, fts_score
```

Hybrid search combines vector and full-text results using Reciprocal Rank Fusion (RRF) or weighted fusion. See the [Hybrid Search feature page](../features/hybrid-search.md) for details.

### Full-Text Search Procedure

For keyword-only search with BM25 scoring:

```cypher
CALL uni.fts.query('Paper', 'abstract', 'neural networks', 20)
YIELD node, score
RETURN node.title, score
ORDER BY score DESC
```

---

## Next Steps

- [Indexing](../concepts/indexing.md) — All index types and configuration
- [Hybrid Search](../features/hybrid-search.md) — Combined vector + FTS search
- [Performance Tuning](performance-tuning.md) — Optimization strategies
- [Data Ingestion](data-ingestion.md) — Import data with embeddings
