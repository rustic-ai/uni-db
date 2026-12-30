# Vector, Hybrid & Full-Text Search Reference

Quick reference for Uni DB's vector similarity, full-text, and hybrid search capabilities.

---

## 1. Vector Search -- `uni.vector.query`

<!-- doc-check: skip reason="signature notation, not a query" -->
```cypher
CALL uni.vector.query(label, property, query_vector, k [, filter] [, threshold] [, options])
YIELD node, score, distance, rerank_score, vid
```

| Parameter | Type | Required | Description |
|---|---|---|---|
| `label` | String | Yes | Vertex label to search |
| `property` | String | Yes | Vector property name |
| `query_vector` | List\<Float\> or String | Yes | Embedding vector, or text string (auto-embedded when index has embedding config) |
| `k` | Integer | Yes | Number of results |
| `filter` | String | No | Lance/DataFusion WHERE predicate for **pre-filtering** |
| `threshold` | Float | No | Minimum similarity on the yielded `score` scale ([0, 1] for cosine and L2 indexes); results below are excluded |
| `options` | Map | No | ANN tuning (`nprobes`, `refine_factor`, `ef_search` / alias `ef`; `over_fetch` for multi-vector) plus reranker configuration (see [ANN tuning](#ann-tuning-knobs) and [Section 12](#12-cross-encoder-reranking)) |

| YIELD Column | Type | Description |
|---|---|---|
| `node` | Object | Full node with all properties (slower for large k) |
| `vid` | Integer | Vertex ID for efficient joins (faster than `node`) |
| `score` | Float | Normalized similarity 0-1, or reranker score when reranker is active |
| `distance` | Float | Raw distance (lower = closer; metric-dependent) |
| `rerank_score` | Float | Cross-encoder score (null when reranker is not configured) |

The examples in this section assume `CREATE LABEL Document (title STRING, category STRING, year INTEGER, embedding VECTOR(384))` and a vector index on `Document.embedding` (DDL in [Section 7](#7-creating-vector-indexes)).

**Basic search:**
```cypher
CALL uni.vector.query('Document', 'embedding', $query_vector, 10)
YIELD node, score
RETURN node.title, score
ORDER BY score DESC
```

**With pre-filter and threshold:**
```cypher
CALL uni.vector.query('Document', 'embedding', $query_vector, 20,
    'category = "tech" AND year >= 2023', 0.5)
YIELD node, score
RETURN node.title, score
```

**Auto-embed text query (requires embedding config on index):**
```cypher
CALL uni.vector.query('Document', 'embedding', 'graph databases for beginners', 5)
YIELD node, score
RETURN node.title, score
```

**Multi-vector (late-interaction) search:** when `property` is a `LIST<VECTOR(N)>` column, pass a **list of query vectors** (or a string, auto-embedded through the index's model). `score` is exact MaxSim similarity (each query vector's best match, summed); the index generates `k * over_fetch` candidates (default `over_fetch` 4) and they are re-ranked exactly. There is no cross-encoder stage on this path.

```cypher
CALL uni.vector.query('Passage', 'tokens', $query_token_vectors, 10, NULL, NULL, { over_fetch: 8 })
YIELD node, score
RETURN node.text, score
```

### ANN tuning knobs

| Option | Applies to | Effect |
|---|---|---|
| `refine_factor` | IVF-PQ / IVF-SQ / IVF-RQ, multi-vector | Re-score `refine_factor x k` candidates against the original vectors |
| `nprobes` | all IVF families | How many IVF partitions to probe |
| `ef_search` | HNSW families | Search beam width |

**Since 4.0 a product-quantized index (IVF-PQ, HNSW-PQ) applies a `refine_factor` by default**, derived
from its compression ratio (scalar and RaBitQ indexes get none, except in a multi-vector search, which
refines by 12 over any index type since 7.0); pass one explicitly to tune, or `refine_factor: 1` to
opt out. The reason it exists: IVF-PQ is the *default* algorithm and stores lossy
codes, so ranking on approximate distances alone caps recall — with no error and
nothing unusual in the output. Measured on SIFT-1M (1M x 128-d, L2, K=10, against the dataset's own
ground truth):

| index | knob | recall@10 | QPS |
|---|---|---:|---:|
| ivf_pq | `nprobes=64` (no refine) | 0.562 | 50.8 |
| ivf_pq | `nprobes=128` (no refine) | 0.562 | 45.4 |
| ivf_pq | `nprobes=64, refine_factor=5` | 0.926 | 52.3 |
| ivf_pq | `nprobes=64, refine_factor=20` | **0.992** | 49.1 |
| hnsw | `ef_search=50` | 0.980 | 32.6 |
| flat | exact | 1.000 | 6.3 |

Raising `nprobes` alone does not help — recall is flat from 64 to 128, because
the ceiling is quantization precision, not search breadth. With the default in
place that `nprobes=64` cell measures **0.978**.

`sub_vectors` is also dimension-aware since 4.0: it was a fixed 16, which
compressed 192x at 768-d and 384x at 1536-d. It now targets ~32x by picking the
smallest divisor of `dim` at or above `dim/8` (768-d -> 96), and never fewer than
16 or, if smaller, `dim`. An explicit value that does not divide `dim` is refused.

```cypher
CALL uni.vector.query('Document', 'embedding', $q, 10, NULL, NULL,
    { nprobes: 64, refine_factor: 20 })
YIELD node, score
RETURN node.title, score
```

For HNSW, `ef_search` recall saturates at ~50 and throughput declines after it;
25-50 is the useful band. The underlying default (`1.5 x k`) is usually too low
for recall-sensitive work.

Source: `crates/uni/benches/ann_pareto.rs`, analysis in
`docs/perf/ann-2026-08-25.md`. One machine, one corpus — treat as a starting
band, not a guarantee.

---

## 2. Sparse Vector Search -- `uni.sparse.query`

Sparse vectors (SPLADE / learned-sparse, BM25-style term weights) are stored as a `{indices, values}` pair over a fixed term space. Scoring is **dot product** (higher = more similar), computed exactly and MVCC/L0-aware (sees unflushed writes, exact rescoring).

### Property Type

| Type | Cypher DDL | Description |
|---|---|---|
| `DataType::SparseVector { dimensions }` | `sparse_vector(N)` | `dimensions` = term-space cardinality (max term id + 1) |

Write values as a `{indices: [...], values: [...]}` map literal (`CREATE (:Document {sparse_embedding: {indices: [3, 17], values: [0.5, 0.5]}})`) or a native sparse vector parameter: Python `uni_db.SparseVector(indices, values)`, e.g. `tx.execute("CREATE (:Document {sparse_embedding: $sv})", {"sv": uni_db.SparseVector([3, 17], [0.5, 0.5])})`. Both are stored as the same canonical sparse vector (ids sorted, repeated ids summed); a map of any other shape is a `TypeError`.

### Sparse Index DDL

```cypher
// The property must be declared SPARSE_VECTOR(N); N = term-space size
CREATE LABEL Document (title STRING, sparse_embedding SPARSE_VECTOR(30522))

// Sparse index (8-bit weight quantization by default)
CREATE VECTOR INDEX idx_sparse FOR (d:Document) ON (d.sparse_embedding)
OPTIONS { type: 'sparse' }

// Lossless f32 weights (quantize: false)
CREATE VECTOR INDEX idx_sparse FOR (d:Document) ON (d.sparse_embedding)
OPTIONS { type: 'sparse', quantize: false }
```

`quantize` defaults **TRUE** (8-bit weight quantization); set `false` for lossless f32 weights. `idf: true` reweights query terms by inverse document frequency (default `false`). A sparse index on a property that is not declared `SPARSE_VECTOR(N)` is refused ("is not a SparseVector column").

Procedure path:
```cypher
CALL uni.schema.createIndex('Document', 'sparse_embedding',
    {type: 'SPARSE'})
```

### Query Procedure

<!-- doc-check: skip reason="signature notation, not a query" -->
```cypher
CALL uni.sparse.query(label, property, query, k [, filter] [, threshold] [, options])
YIELD vid, score, rerank_score
```

| Parameter | Type | Required | Description |
|---|---|---|---|
| `label` | String | Yes | Vertex label to search |
| `property` | String | Yes | Sparse vector property name |
| `query` | Map or sparse vector | Yes | `{indices, values}` (equal-length lists) or a native sparse vector |
| `k` | Integer | Yes | Number of results |
| `filter` | String | No | Pre-filter WHERE predicate |
| `threshold` | Float | No | Minimum score |
| `options` | Map | No | Supports `over_fetch` |

| YIELD Column | Type | Description |
|---|---|---|
| `vid` | Integer | Vertex ID |
| `score` | Float | Dot product (higher = more similar) |
| `rerank_score` | Float | Cross-encoder score (null when reranker not configured) |

> **Note:** the YIELD columns are exactly `vid, score, rerank_score`. `node` may also be yielded (the vertex, materialized from `vid`). There is **no** `sparse_score` and **no** `distance` column on `uni.sparse.query` (`score` *is* the dot product). `sparse_score` only appears on `uni.search` (Section 5).

### Example

```cypher
// query is a {indices, values} map over the term space
CALL uni.sparse.query('Document', 'sparse_embedding',
    {indices: [3, 17, 482], values: [0.7, 0.4, 0.9]}, 10)
YIELD vid, score
RETURN vid, score
ORDER BY score DESC
```

---

## 3. `similar_to()` Expression Function

<!-- doc-check: skip reason="signature notation, not a query" -->
```cypher
similar_to(source, query [, options]) -> Float
```

A per-row expression for `WHERE`, `RETURN`, `ORDER BY`, and Locy rule bodies. Scores one already-bound node (not a top-K scan like `CALL` procedures).

### `~=` Operator vs `similar_to()` Function

| Syntax | What It Does | Best For |
|---|---|---|
| `n.embedding ~= $query` | **Top-K index scan** — desugars to `uni.vector.query`, returns nearest neighbors from vector index | "Find top 10 from millions" |
| `similar_to(n.embedding, $q)` | **Per-row scoring** — evaluates inline, scores each already-bound node | "Score this matched node" |
| `similar_to([sources], [queries])` | **Multi-source fusion** — combines vector + FTS per row; the default `'mean'` averages the per-source scores (see gotcha below) | "Rank by semantic + keyword" |

`~=` is **vector-only** (no FTS, no hybrid). For hybrid, use `similar_to()` with multi-source arrays.

> **`=~` is regex** (`n.name =~ '(?i)john'`), **`~=` is vector similarity** — unrelated operators.

### Scoring Modes (auto-detected)

| Source Type | Query Type | Mode | Behavior |
|---|---|---|---|
| Vector property | Vector literal | **Vector** | Metric-aware similarity per row |
| Vector property (with embedding config) | String literal | **AutoEmbed** | Embeds query once, then vector similarity per row |
| String property (with FTS index) | String literal | **FTS** | BM25 score normalized via `score / (score + fts_k)` |
| Sparse-vector property | Sparse vector (or `{indices, values}` map) | **Sparse** | Dot product per row (unbounded, not normalized) |
| `LIST<VECTOR(N)>` property (multi-vector) | List of vectors | **MultiVector** | MaxSim per row: each query vector's best match, summed |
| Vector literal | Vector literal | **Vector** | One comparison; no index and no property needed |

Metric is resolved from the vector index at compile time. Defaults to cosine if no index found.

### Single-Source Examples

```cypher
// Vector-to-vector
MATCH (d:Doc)
RETURN d.title, similar_to(d.embedding, $query_vector) AS score

// Auto-embed text
MATCH (d:Doc)
WHERE similar_to(d.embedding, 'attention mechanisms') > 0.6
RETURN d.title

// FTS (BM25)
MATCH (d:Doc)
RETURN d.title, similar_to(d.content, 'distributed systems') AS score
```

### Multi-Source Fusion

```cypher
// Broadcast: same query applied to vector + FTS sources
MATCH (d:Doc)
RETURN d.title,
  similar_to([d.embedding, d.content], 'machine learning') AS score

// Per-source queries with weighted fusion
MATCH (p:Product)
RETURN p.name, similar_to(
  [p.image_embedding, p.desc_embedding, p.description],
  [$photo_vec, 'red sneakers', 'affordable running shoes'],
  {method: 'weighted', weights: [0.4, 0.3, 0.3]}
) AS score
```

### Options Map

| Option | Type | Default | Description |
|---|---|---|---|
| `method` | String | `'mean'` | `'mean'` (equal-weight average), `'weighted'`, or `'rrf'` (one source only) |
| `weights` | List\<Float\> | — | Per-source weights, one per source, summing to 1.0 (±0.01). **Required** with `method: 'weighted'` and refused with any other method |
| `fts_k` | Float > 0 | `1.0` | BM25 saturation constant: `score / (score + fts_k)`; refused when no source is full-text |

Every other key is refused (`InvalidArgument`), including `k`, which was once
documented as an RRF constant but never read.

**Gotcha -- no RRF in point context:** `similar_to()` scores one node at a time (no ranked list), so `method: 'rrf'` with more than one source is refused. The default `'mean'` averages the scores; use `method: 'weighted'` for explicit weights, or `CALL uni.search` for rank fusion.

### Correct vs Incorrect Hybrid Search

**Correct — single `similar_to` with multi-source arrays:**
```cypher
// Default method ('mean') = equal-weight averaging per row; BM25 normalized
MATCH (d:Doc)
RETURN d.title,
  similar_to([d.embedding, d.content], [$qvec, $qtxt]) AS score
ORDER BY score DESC
```

**Incorrect — naive addition of two separate calls:**
```cypher
// DON'T: mixes incompatible scales (raw cosine [-1,1] vs unbounded BM25)
MATCH (d:Doc)
RETURN d.title,
  (similar_to(d.embedding, $qvec) + similar_to(d.content, $qtxt)) AS score
```
The multi-source form normalizes BM25 via `score / (score + fts_k)` before fusion. Raw addition skips this.

### Execution Path Capability

| Context | Vector | Auto-Embed | FTS | Multi-Source |
|---|---|---|---|---|
| Cypher `MATCH ... WHERE/RETURN` | Yes | Yes | Yes | Yes |
| Locy rule `WHERE / YIELD / ALONG / FOLD` | Yes | Yes | Yes | Yes |
| Locy command `DERIVE / ABDUCE / ASSUME WHERE` | Yes | No | No | No |

### Procedures vs `similar_to`

| | `CALL uni.vector.query / uni.search` | `similar_to()` |
|---|---|---|
| **Operation** | Scan index, return top-K | Score one bound node |
| **Use in WHERE** | No (standalone CALL) | Yes |
| **Use in Locy rules** | No | Yes |
| **Best for** | "Find top 10 from millions" | "Score this matched node" |

---

## 4. Full-Text Search -- `uni.fts.query`

<!-- doc-check: skip reason="signature notation, not a query" -->
```cypher
CALL uni.fts.query(label, property, search_term, k [, filter] [, threshold] [, options])
YIELD node, score, rerank_score, vid
```

| Parameter | Type | Required | Description |
|---|---|---|---|
| `label` | String | Yes | Node label |
| `property` | String | Yes | Text property with fulltext index |
| `search_term` | String | Yes | Search query |
| `k` | Integer | Yes | Number of results |
| `filter` | String | No | Pre-filter predicate |
| `threshold` | Float | No | Minimum `score` |
| `options` | Map | No | `fts_k` (BM25 saturation, default 1.0) plus reranker configuration (see [Section 12](#12-cross-encoder-reranking)) |

`score` is BM25 squashed to `[0, 1)` as `bm25 / (bm25 + fts_k)`; it is not relative to the top match. A plain list of words is OR-ed (a document matching any term is returned). The query also takes `AND`, `OR`, `NOT word` / `-word`, `"quoted phrases"` and parentheses; `AND` binds tighter than `OR` and adjacency, and the operators are recognised only in upper case. Negated terms exclude but do not score. A blank query returns nothing; a query (or group) of only negated terms, an unbalanced quote or parenthesis, or a dangling operator is an error; a phrase on an index without positions (n-gram) is an error. Flushed, unflushed and schemaless rows get the same semantics.

```cypher
CALL uni.fts.query('Article', 'content', 'distributed graph database', 10)
YIELD node, score
RETURN node.title, score
ORDER BY score DESC
```

**Immediate write visibility:** FTS queries see unflushed writes from the in-memory L0 buffer. Data is searchable immediately after write, no flush needed.

---

## 5. Hybrid Search -- `uni.search`

```cypher
CALL uni.search(label, properties, query_text, query_vector, k, filter, options)
YIELD vid, score, rerank_score, vector_score, fts_score, sparse_score, distance
```

| Parameter | Type | Required | Description |
|---|---|---|---|
| `label` | String | Yes | Node label |
| `properties` | Map or String | Yes | `{vector, fts, sparse}` map. A bare string = same prop for vector + fts (sparse off) |
| `query_text` | String or null | Yes | Read by the fts arm, by auto-embedding a null `query_vector`, and by a cross-encoder without `reranker_query`. `null` when none of these reads it: an unread text is refused (`InvalidArgument`), and so is a null/empty text one of them needs |
| `query_vector` | List or null | Yes | Pre-computed vector; `null` = auto-embed `query_text` |
| `k` | Integer | Yes | Number of results. No default — omitting it is an error |
| `filter` | String | No | WHERE clause for pre-filtering |
| `options` | Map | No | Fusion options (see below) |

The `properties` map keys are `{vector, fts, sparse}`.

### 3-Way (dense + FTS + sparse)

The sparse arm is **opt-in** and requires **both** halves — either alone is refused:
1. `sparse: 'prop'` in the `properties` map (the sparse vector property), AND
2. `options.sparse_query` — a `{indices, values}` map or a native sparse vector.

### Fusion Options

| Option | Values | Default | Description |
|---|---|---|---|
| `method` | `'rrf'`, `'weighted'`, `'relative_score'` (alias `'rsf'`), `'dbsf'` | `'rrf'` | Fusion algorithm. `relative_score` min-max normalizes each source then takes the weighted sum; `dbsf` z-score normalizes each source then sums. Any other value is refused |
| `alpha` | 0.0 - 1.0 | 0.5 | Vector/FTS blend weight (**`weighted`, 2-way only**; refused with `weights` or a sparse arm) |
| `weights` | List\<Float\> | equal | `[vector, fts]`, or `[vector, fts, sparse]` when a sparse arm is configured (`weighted`, `relative_score`, `dbsf`); non-negative, not all zero, 0 for an unconfigured arm. Two-way weighted `[w_v, w_f]` = `alpha w_v/(w_v+w_f)` |
| `rrf_k` | Integer | 60 | RRF constant (`rrf` only) |
| `over_fetch` | Float >= 1 | 2.0 | Over-fetch factor; each branch retrieves `k * over_fetch` |
| `nprobes` / `refine_factor` / `ef_search` (`ef`) | Integer >= 1 | Lance default | ANN tuning for the vector arm (needs a `vector` arm) |
| `sparse_query` | Map or sparse vector | `null` | `{indices, values}`; enables the sparse arm (with `sparse:` key) |
| `reranker` | String | `null` | Xervo alias for cross-encoder, OR the literal `'maxsim'` for ColBERT MaxSim rerank (see [Section 12](#12-cross-encoder-reranking)) |
| `reranker_property` | String | FTS property (cross-encoder); **required** with `'maxsim'` | Text property for a cross-encoder; the multi-vector property for MaxSim |
| `reranker_k` | Integer | `k * 3` | Over-fetch for reranking; must be between `k` and `max(k, 1000)` |
| `reranker_query` | String | `query_text` | Override query text for cross-encoder (refused with `'maxsim'`) |
| `maxsim_query` | List\<Vector\> | — | Multivector query (required with, and only with, `reranker: 'maxsim'`) |
| `maxsim_metric` | String | `'cosine'` | `'cosine'`, `'dot'`, `'l2'`/`'euclidean'` (only with `reranker: 'maxsim'`) |

A key the chosen method or the configured arms do not read is refused with
`InvalidArgument` naming it, as is an unknown `properties` key or a
`query_vector` without a `vector` arm.

### YIELD Columns

| Column | Type | Description |
|---|---|---|
| `vid` | Integer | Vertex ID |
| `score` | Float | Fused score (or reranker score when reranking is active) |
| `rerank_score` | Float | Cross-encoder / MaxSim score (null when no reranker) |
| `vector_score` | Float | Dense branch score |
| `fts_score` | Float | FTS (BM25) branch score |
| `sparse_score` | Float | Sparse branch score (only populated when the sparse arm is active) |
| `distance` | Float | Raw dense distance |

### Fusion Formulas

**RRF (default):** `score = sum(1 / (60 + rank))` per result across branches. Robust, no score normalization needed.

**Weighted:** `score = alpha * vector_score + (1 - alpha) * fts_score`

| `alpha` | Behavior |
|---|---|
| `0.7` | Favor semantic similarity |
| `0.5` | Equal weight |
| `0.3` | Favor keyword matching |

```cypher
// RRF (default)
CALL uni.search('Document', {vector: 'embedding', fts: 'content'},
    'graph databases', null, 10)
YIELD node, score
RETURN node.title, score

// Weighted fusion favoring semantics, with pre-filter
CALL uni.search('Document', {vector: 'embedding', fts: 'content'},
    'deep learning', null, 10,
    'category = "technology" AND year >= 2023',
    {method: 'weighted', alpha: 0.7})
YIELD node, score, vector_score, fts_score
RETURN node.title, score, vector_score, fts_score

// 3-way: dense + FTS + sparse (sparse needs BOTH the `sparse:` key
// AND options.sparse_query — either alone is refused)
CALL uni.search('Document',
    {vector: 'embedding', fts: 'content', sparse: 'sparse_embedding'},
    'graph databases', null, 10, null,
    {method: 'weighted',
     weights: [0.5, 0.2, 0.3],
     sparse_query: {indices: [3, 17, 482], values: [0.7, 0.4, 0.9]}})
YIELD vid, score, vector_score, fts_score, sparse_score
RETURN vid, score, vector_score, fts_score, sparse_score
ORDER BY score DESC
```

**Prerequisites:** Hybrid search requires both a vector index and a fulltext index on the respective properties. The vector index needs an embedding config only when the procedure is to embed the query text itself; a `query_vector` works without one. The 3-way form additionally needs a sparse index on the `sparse:` property.

---

## 6. Vector Index Configuration

### Index Type Decision Tree

| Dataset Size | Recommended | Notes |
|---|---|---|
| < 10k vectors | **Flat** | Exact brute-force; no tuning needed |
| 10k - 1M vectors | **HNSW-SQ** (recommended) | Best recall-latency tradeoff with scalar quantization |
| > 1M vectors, high recall | **HNSW-PQ** | Graph-based with product quantization for memory savings |
| > 1M vectors, memory-constrained | **IVF-PQ** | Partition-based with product quantization, smallest footprint |
| > 1M vectors, quality priority | **IVF-SQ** | Partition-based with scalar quantization, better recall than PQ |

> **No-type default = IVF-PQ.** `CREATE VECTOR INDEX ... OPTIONS { metric: 'cosine' }` with no `type` produces **IVF-PQ** (256 partitions / dimension-derived sub_vectors / 8 bits), not HNSW-SQ. HNSW-SQ is a *recommended* choice for the 10k–1M band, but it is never the implicit default — request it explicitly with `type: 'hnsw_sq'`.

### Algorithm Variants

All 8 single-vector algorithms available, grouped by architecture (plus `type: 'muvera'` for multi-vector columns, below):

**Flat (no index structure):**

| Type | Quantization | Parameters | Best For |
|---|---|---|---|
| **Flat** | None | — | < 10k vectors, exact results |

**IVF (Inverted File — partition-based):**

| Type | Quantization | Parameters | Best For |
|---|---|---|---|
| **IVF-Flat** | None | `partitions` | Medium datasets, exact within partitions |
| **IVF-SQ** | Scalar (int8) | `partitions` | Large datasets, good recall/memory tradeoff |
| **IVF-PQ** | Product | `partitions`, `sub_vectors`, `num_bits` | Very large datasets, minimum memory |
| **IVF-RQ** | RaBitQ (1-bit) | `partitions`, `num_bits` | Better accuracy than PQ at similar compression |

**HNSW (Hierarchical Navigable Small World — graph-based):**

| Type | Quantization | Parameters | Best For |
|---|---|---|---|
| **HNSW-Flat** | None | `m`, `ef_construction`, `partitions` | Exact graph search, no compression loss |
| **HNSW-SQ** | Scalar (int8) | `m`, `ef_construction`, `partitions` | Recommended for 10k–1M. Best recall-latency tradeoff |
| **HNSW-PQ** | Product | `m`, `ef_construction`, `sub_vectors`, `partitions` | Large datasets needing graph-speed with memory savings |

**MUVERA (multi-vector, `LIST<VECTOR(N)>` columns):** `type: 'muvera'` encodes each row's vectors into one fixed-dimensional encoding (FDE) and indexes that with an inner ANN (`inner`, any type above; default IVF-PQ). Parameters `k_sim` (default 4), `reps` (20), `d_proj` (16), `seed`. The defaults are starting points, not tuned for recall on any corpus. Queries re-rank candidates by exact MaxSim (Section 1).

```cypher
CREATE LABEL Passage (text STRING, tokens LIST<VECTOR(128)>)
CREATE VECTOR INDEX idx_tokens FOR (p:Passage) ON (p.tokens)
OPTIONS { type: 'muvera', inner: 'hnsw_sq', metric: 'cosine' }
```

### Parameter Reference

| Parameter | Applies To | Default | Description |
|---|---|---|---|
| `partitions` | All IVF variants, all HNSW variants | 256 (IVF) / 1 (HNSW) | Number of Voronoi partitions. HNSW default 1 = single global graph. Increase for >1M vectors. |
| `sub_vectors` | IVF-PQ, HNSW-PQ | derived from dimension (~32x compression; at least 16, or the dimension itself if smaller) | Number of PQ sub-quantizers; must divide the dimension. More = better recall, more memory |
| `num_bits` | IVF-PQ, IVF-RQ | 8 (PQ) / 1 (RQ) | Bits per subvector (PQ) or per dimension (RQ/RaBitQ). RQ: 1=classic RaBitQ, 2/4/8 for higher fidelity |
| `m` | All HNSW variants | 16 | Edges per node in HNSW graph. Higher = better recall, more memory |
| `ef_construction` | All HNSW variants | 200 | Build-time search width. Higher = better graph quality, slower build |

### Distance Metrics

| Metric | Raw Distance Range | Score Conversion | Similarity Range | Best For |
|---|---|---|---|---|
| `Cosine` | [0, 2] (`1 - cos(a,b)`) | `(2 - d) / 2` | [0, 1] | Normalized embeddings (most text models) |
| `L2` | [0, inf) (squared Euclidean) | `1 / (1 + d)` | (0, 1] | Raw embeddings, spatial data |
| `Dot` | (-inf, +inf) (negative dot) | Pass-through | Unbounded | Maximum inner product search |

`metric` also accepts `euclidean` (= `l2`), `l1` / `manhattan`, and `hamming` / `jaccard` (for `BINARY_VECTOR(N)` columns, which are searched exactly and build no ANN index). Any other value is an error.

Score conversion is **metric-aware**. `uni.vector.query` and `uni.search` use the table above. `similar_to()` matches it for L2, returns the actual dot product for Dot, and returns **raw cosine in [-1, 1]** for Cosine, not `(2 - d) / 2`: the same node scores `(1 + cos) / 2` from `uni.vector.query` but `cos` from `similar_to()`. Convert thresholds with `vector_query_score = (1 + similar_to) / 2`.

---

## 7. Creating Vector Indexes

### Cypher DDL

```cypher
// The indexed property must be declared VECTOR(N); an undeclared one is refused
CREATE LABEL Document (title STRING, content STRING, embedding VECTOR(384))

// HNSW-SQ (recommended for 10k–1M; must be requested explicitly)
CREATE VECTOR INDEX idx_embed FOR (d:Document) ON (d.embedding)
OPTIONS { type: 'hnsw_sq', metric: 'cosine' }

// HNSW-PQ for large datasets needing graph speed + compression
CREATE VECTOR INDEX idx_embed FOR (d:Document) ON (d.embedding)
OPTIONS { type: 'hnsw_pq', metric: 'cosine', m: 16, ef_construction: 200, sub_vectors: 8 }

// IVF-PQ for very large datasets, minimum memory
CREATE VECTOR INDEX idx_embed FOR (d:Document) ON (d.embedding)
OPTIONS { type: 'ivf_pq', metric: 'l2', partitions: 256, sub_vectors: 16 }

// IVF-SQ for large datasets, better recall than PQ
CREATE VECTOR INDEX idx_embed FOR (d:Document) ON (d.embedding)
OPTIONS { type: 'ivf_sq', metric: 'cosine', partitions: 256 }

// IVF-RQ (RaBitQ quantization — 1 bit per dimension by default)
CREATE VECTOR INDEX idx_embed FOR (d:Document) ON (d.embedding)
OPTIONS { type: 'ivf_rq', metric: 'cosine', partitions: 256 }

// IVF-RQ with higher fidelity (4 bits per dimension)
CREATE VECTOR INDEX idx_embed FOR (d:Document) ON (d.embedding)
OPTIONS { type: 'ivf_rq', metric: 'cosine', partitions: 256, num_bits: '4' }

// HNSW-Flat (graph search, no quantization — exact results)
CREATE VECTOR INDEX idx_embed FOR (d:Document) ON (d.embedding)
OPTIONS { type: 'hnsw_flat', metric: 'cosine', m: 16, ef_construction: 200 }

// HNSW-SQ with IVF partitions (for very large datasets >1M)
CREATE VECTOR INDEX idx_embed FOR (d:Document) ON (d.embedding)
OPTIONS { type: 'hnsw_sq', metric: 'cosine', m: 16, ef_construction: 200, partitions: '32' }

// IVF-Flat (no quantization, exact within partitions)
CREATE VECTOR INDEX idx_embed FOR (d:Document) ON (d.embedding)
OPTIONS { type: 'ivf_flat', metric: 'cosine', partitions: 128 }

// Flat (brute-force, exact)
CREATE VECTOR INDEX idx_embed FOR (d:Document) ON (d.embedding)
OPTIONS { type: 'flat', metric: 'cosine' }

// With auto-embedding config (works with any algorithm)
CREATE VECTOR INDEX doc_embed FOR (d:Document) ON (d.embedding)
OPTIONS {
    metric: 'cosine',
    embedding: {
        alias: 'embed/default',
        source: ['content'],
        batch_size: 32
    }
}

// No type given → IVF-PQ (256 partitions / dimension-derived sub_vectors / 8 bits)
CREATE VECTOR INDEX idx_embed FOR (d:Document) ON (d.embedding)
OPTIONS { metric: 'cosine' }
```

### Rust API

```rust
use uni_db::{DataType, IndexType, VectorAlgo, VectorIndexCfg, VectorMetric};

db.schema()
    .label("Document")
        .property("title", DataType::String)
        .property("embedding", DataType::Vector { dimensions: 384 })
        .index("embedding", IndexType::Vector(VectorIndexCfg {
            algorithm: VectorAlgo::HnswSq { m: 16, ef_construction: 200, partitions: None },
            metric: VectorMetric::Cosine,
            embedding: None,
        }))
    .apply()
    .await?;

// All algorithm variants:
// VectorAlgo::Flat
// VectorAlgo::IvfFlat { partitions: 256 }
// VectorAlgo::IvfPq { partitions: 256, sub_vectors: 16 }
// VectorAlgo::IvfSq { partitions: 256 }
// VectorAlgo::IvfRq { partitions: 256, num_bits: None }           // RaBitQ (default 1-bit)
// VectorAlgo::HnswFlat { m: 16, ef_construction: 200, partitions: None }  // no quantization
// VectorAlgo::Hnsw { m: 16, ef_construction: 200, partitions: None }      // alias for HnswSq
// VectorAlgo::HnswSq { m: 16, ef_construction: 200, partitions: None }
// VectorAlgo::HnswPq { m: 16, ef_construction: 200, sub_vectors: 16, partitions: None }
```

### Python API

<!-- doc-run: setup
from uni_db import Uni

db = Uni.temporary()
-->
```python
db.schema() \
    .label("Document") \
        .property("title", "string") \
        .vector("embedding", 384) \
        .index("embedding", "vector") \
        .done() \
    .apply()
```

---

## 8. Full-Text Index Configuration

### BM25 Fulltext Index

```cypher
CREATE FULLTEXT INDEX idx_content FOR (a:Article) ON EACH [a.content]

// Multi-property
CREATE FULLTEXT INDEX doc_fts FOR (d:Doc) ON EACH [d.title, d.body]
```

A search of any property of a multi-property index (`uni.fts.query('Doc', 'body', ...)`) uses it. The index is built automatically on creation over existing data. No manual `rebuild_indexes()` needed.

`OPTIONS` (unknown keys are refused; a value of the wrong type, gram bounds without `tokenizer: 'ngram'`, or both spellings of one option is refused too):

| Option | Values | Default |
|---|---|---|
| `analyzer` (alias `tokenizer`) | `'standard'`/`'simple'`, `'whitespace'`, `'raw'`/`'keyword'`, `'ngram'` (with `ngram_min`, `ngram_max`; default 3-grams), or a backend-native tokenizer name. A name means the same index as the Python schema builder's `{"tokenizer": ...}` | standard |
| `language` | `'english'`, `'french'`, `'german'`, ... | `'english'` |
| `stemmer` (alias `stem`), `lower_case`, `ascii_folding` | Boolean | `true` (`stemmer` is `false` for `ngram`) |
| `stopwords` (alias `stop_words`) | Boolean, or a list of stop words | `true` (`false` for `ngram`) |
| `max_token_length` | Integer, at least 1 | 40 (longer tokens are not indexed) |
| `with_positions` | Boolean (needed for phrase queries) | `true` |

```cypher
CREATE FULLTEXT INDEX idx_body FOR (a:Article) ON EACH [a.content]
OPTIONS { language: 'french', stopwords: ['le', 'la'], with_positions: true }
```

### JSON FTS Index

```cypher
CREATE JSON FULLTEXT INDEX idx_meta FOR (d:Data) ON metadata
```

Indexes the string values of the `JSON` property (optionally only those under `OPTIONS { paths: [...] }`) in a derived text column. `uni.fts.query('Data', 'metadata', ...)` searches it, and `d.metadata.path CONTAINS 'x'` is prefiltered from it, with the predicate re-applied.

### CONTAINS Predicate

```cypher
MATCH (d:Doc) WHERE d.body CONTAINS 'vector' RETURN d.title
```

---

## 9. Auto-Embedding / Xervo

### Embedding Config on Vector Index

```cypher
CREATE LABEL Document (title STRING, content STRING, embedding VECTOR(384))  // N = the model's output width
CREATE VECTOR INDEX doc_embed FOR (d:Document) ON (d.embedding)
OPTIONS {
    metric: 'cosine',
    embedding: {
        alias: 'embed/default',
        source: ['title', 'content'],
        batch_size: 32
    }
}
```

- **On write:** The writer auto-embeds text from `source` properties using the `alias` model, stores result in the vector property.
- **On query:** `uni.vector.query` and `similar_to()` auto-embed string query arguments using the same alias.

### Supported Providers

| Provider | Type | Feature Flag |
|---|---|---|
| Candle | Local | `provider-candle` |
| ONNX (raw / rerank / embed) | Local | `provider-onnx` |
| OpenAI | Remote | `provider-openai` |
| Gemini | Remote | `provider-gemini` |
| Anthropic | Remote | `provider-anthropic` |
| Vertex AI | Remote | `provider-vertexai` |
| Mistral | Remote | `provider-mistral` |
| Cohere | Remote | `provider-cohere` |
| Voyage AI | Remote | `provider-voyageai` |
| Azure OpenAI | Remote | `provider-azure-openai` |
| llama.cpp server | Remote (self-hosted) | `provider-llamacpp` |

### Direct Xervo API

```rust
let xervo = db.xervo();

// Embed
let vectors = xervo.embed("embed/default", &["query text"]).await?;
// -> Vec<Vec<f32>>

// Generate (structured messages)
let result = xervo.generate("llm/default", &[
    Message::system("You are a helpful assistant."),
    Message::user("Summarize this document."),
], GenerationOptions::default()).await?;
```

<!-- doc-run: skip reason="needs an embedding model" -->
```python
xervo = db.xervo()
vectors = xervo.embed("embed/default", ["graph databases", "neural search"])
# -> list[list[float]]
```

---

## 10. Best Practices

### Metric Matching
- Use **Cosine** for most text embedding models (they output normalized vectors).
- Use **L2** for raw/unnormalized embeddings or spatial data.
- Use **Dot** for maximum inner product search. Check your model's documentation.

### Index Type Selection
- **< 10k rows:** Flat (exact). Graph/partition-based indexes need minimum data to be effective.
- **10k - 1M rows:** HNSW-SQ (recommended, best recall-latency tradeoff with scalar quantization). Request explicitly with `type: 'hnsw_sq'` — the no-type default is IVF-PQ.
- **> 1M rows, quality priority:** HNSW-PQ or IVF-SQ (graph speed or good recall with moderate compression).
- **> 1M rows, memory-constrained:** IVF-PQ (most aggressive compression, smallest footprint).
- **Experimental:** IVF-RQ (RaBitQ quantization, potentially better accuracy than PQ at same compression).

### Hybrid Search Tuning
- Start with **RRF** (robust default, no tuning needed).
- Switch to **weighted** when you want explicit semantic vs keyword balance.
- `over_fetch: 2.0` is usually sufficient; increase for highly selective pre-filters.

### Pre-Filtering vs Post-Filtering
- **Pre-filter** (`filter` param in `uni.vector.query`): Pushed to Lance, searches only the filtered subset. Use when filter is selective.
- **Post-filter** (`WHERE` after `YIELD`): Searches all nodes, then filters. Use for complex Cypher expressions not expressible in SQL, or non-selective filters.
- Pre-filtering is more efficient when it significantly reduces the search space.

### `similar_to` vs CALL Procedures
- Use `CALL uni.vector.query` / `uni.search` to **find** top-K candidates from a full label.
- Use `similar_to()` to **score** nodes already bound by `MATCH` (e.g., after graph traversal).

### Performance Tips
- `YIELD vid` is much faster than `YIELD node` for large result sets (skips property loading).
- Ensure embedding dimensions match between model and schema.
- Ensure the same model is used for indexing and querying.

---

## 11. Examples

### RAG Pipeline End-to-End

```cypher
// 1. Setup: schema + indexes (VECTOR(N) width must match the 'embed/default' model)
CREATE LABEL Document (title STRING, content STRING, embedding VECTOR(384))
CREATE VECTOR INDEX doc_embed FOR (d:Document) ON (d.embedding)
OPTIONS {
    metric: 'cosine',
    embedding: { alias: 'embed/default', source: ['content'], batch_size: 32 }
}

CREATE FULLTEXT INDEX doc_fts FOR (d:Document) ON EACH [d.content]

// 2. Ingest (auto-embeds on write)
CREATE (d:Document {title: 'Graph DBs 101', content: 'Graph databases store...'})

// 3. Retrieve (auto-embeds the query text)
CALL uni.vector.query('Document', 'embedding', 'how do graph databases work', 5)
YIELD node, score
RETURN node.title, node.content, score
ORDER BY score DESC
```

### Semantic Search with Graph Context

```cypher
// Find similar papers, then expand citations
CALL uni.vector.query('Paper', 'embedding', $query_vector, 10)
YIELD node AS seed, score

MATCH (seed)-[:CITES]->(cited:Paper)
RETURN seed.title AS source, cited.title AS cited_paper, score
ORDER BY score DESC, cited.year DESC
```

### Multi-Hop with Similarity Filter

```cypher
MATCH (start:Paper {title: 'Attention Is All You Need'})
MATCH (start)-[:CITES]->(hop1:Paper)-[:CITES]->(hop2:Paper)
WHERE similar_to(start.embedding, hop2.embedding) > 0.7
RETURN DISTINCT hop2.title, hop2.year
ORDER BY hop2.year DESC
LIMIT 20
```

### Hybrid Search Setup

```cypher
// Prerequisites: a VECTOR(N) property and both index types
CREATE LABEL Document (title STRING, content STRING, embedding VECTOR(384))
CREATE VECTOR INDEX doc_embed FOR (d:Document) ON (d.embedding)
OPTIONS {
    metric: 'cosine',
    embedding: { alias: 'embed/default', source: ['content'] }
}

CREATE FULLTEXT INDEX doc_fts FOR (d:Document) ON EACH [d.content]

// Hybrid query with score transparency
CALL uni.search('Document', {vector: 'embedding', fts: 'content'},
    'transformer attention mechanisms', null, 10)
YIELD node, score, vector_score, fts_score
RETURN node.title, score, vector_score, fts_score
ORDER BY score DESC
```

### Expression-Based Hybrid Scoring

```cypher
MATCH (d:Document)
RETURN d.title,
  similar_to([d.embedding, d.content], 'machine learning',
    {method: 'weighted', weights: [0.7, 0.3]}) AS relevance
ORDER BY relevance DESC
LIMIT 20
```

---

## 12. Cross-Encoder Reranking

All three search procedures (`uni.vector.query`, `uni.fts.query`, `uni.search`) support an optional **cross-encoder reranking** stage. A cross-encoder jointly attends to a (query, document) pair to produce a more accurate relevance score than bi-encoder similarity or BM25, but is too expensive to run on the full corpus. By running it on a small over-fetched candidate set, you get fast retrieval with high-precision final ranking.

### How It Works

```
Retrieval (vector/FTS/hybrid)  ->  Over-fetch reranker_k candidates  ->  Cross-encoder scores each (query, doc) pair  ->  Top k returned
```

Reranking is **opt-in** — enabled by adding `reranker` to the options map.

### Reranker Options

Added to the options map (last argument) of any search procedure:

| Option | Type | Default | Description |
|---|---|---|---|
| `reranker` | String | `null` (disabled) | Xervo model alias for the cross-encoder (e.g. `'rerank/minilm'`). Enables reranking when present. |
| `reranker_property` | String | FTS property (hybrid/FTS) or **required** (vector, and with `reranker: 'maxsim'` everywhere) | Node property whose text is fed as the "document" side of the cross-encoder; under `'maxsim'` the declared `LIST<VECTOR(N)>` property to score; any other is refused. A missing one is refused when the options are read. |
| `reranker_k` | Integer | `k * 3` (at most `max(k, 1000)`) | Number of candidates to over-fetch for reranking. Must be between `k` and `max(k, 1000)`; a value outside is refused. |
| `reranker_query` | String | Query arg | Override query text for the cross-encoder. **Required** when `uni.vector.query` receives a pre-computed vector (not text). |

### YIELD Columns

When reranking is enabled, a new column is available:

| Column | Type | Description |
|---|---|---|
| `rerank_score` | Float | Sigmoid-normalized cross-encoder relevance score (0-1). `null` when reranker is not configured. |

When reranking is active, the `score` column reflects the **reranker score** (not the retrieval/fusion score). This means `ORDER BY score DESC` always gives the best available relevance signal regardless of whether reranking is on.

### Examples

**Vector search with reranking (text query):**
```cypher
CALL uni.vector.query('Document', 'embedding', 'graph database architecture', 10,
    null, null,
    {reranker: 'rerank/minilm', reranker_property: 'content'})
YIELD node, score, rerank_score, distance
RETURN node.title, score, rerank_score
ORDER BY score DESC
```

**Vector search with reranking (pre-computed vector — must provide reranker_query):**
```cypher
CALL uni.vector.query('Document', 'embedding', $query_vector, 10,
    null, null,
    {reranker: 'rerank/minilm', reranker_property: 'content',
     reranker_query: 'graph database architecture'})
YIELD node, score
RETURN node.title, score
```

**FTS search with reranking (reranker_property defaults to FTS property):**
```cypher
CALL uni.fts.query('Article', 'body', 'machine learning transformers', 10,
    null, null,
    {reranker: 'rerank/minilm'})
YIELD node, score, rerank_score
RETURN node.title, score
```

**Hybrid search with reranking:**
```cypher
CALL uni.search('Document', {vector: 'embedding', fts: 'content'},
    'quantum computing applications', null, 10, null,
    {method: 'rrf', reranker: 'rerank/minilm', reranker_property: 'content'})
YIELD node, score, rerank_score, vector_score, fts_score
RETURN node.title, score, vector_score, fts_score
```

**Controlling over-fetch:**
```cypher
// Reranker sees 30 candidates, returns top 10
CALL uni.vector.query('Document', 'embedding', 'search query', 10,
    null, null,
    {reranker: 'rerank/minilm', reranker_property: 'content', reranker_k: 30})
YIELD node, score
RETURN node.title, score
```

### Available Reranker Providers

| Provider | Provider ID | Model Example | Type |
|---|---|---|---|
| ONNX (local) | `local/onnx` | `cross-encoder/ms-marco-MiniLM-L6-v2` | Local CPU/GPU inference |
| Cohere | `remote/cohere` | `rerank-english-v3.0` | Remote API |
| Voyage AI | `remote/voyageai` | `rerank-2` | Remote API |

**Catalog configuration example:**
```json
[
  {
    "alias": "rerank/minilm",
    "task": "rerank",
    "provider_id": "local/onnx",
    "model_id": "cross-encoder/ms-marco-MiniLM-L6-v2"
  }
]
```

The local ONNX provider (`local/onnx`) requires the `provider-onnx` feature flag. It downloads the model and tokenizer from HuggingFace on first use and caches them locally.

### Reranking Does NOT Apply to `similar_to()`

`similar_to()` is a per-row scalar expression — it scores every row DataFusion hands it and has no bounded candidate set. Cross-encoders are only effective on small candidate sets (tens to hundreds), so reranking is limited to the three search procedures which control their own retrieval and top-k.

### Direct Reranker API

```rust
let scored = db.xervo().rerank(
    "rerank/minilm",
    "How does Rust handle memory safety?",
    &["Rust uses ownership and borrowing.", "Python uses garbage collection."],
).await?;
// scored: Vec<ScoredDoc> sorted by relevance descending
```

The direct reranker API is Rust-only; the Python `Xervo` facade has no `rerank`. From Python, rerank through the search procedures' `reranker` option.
