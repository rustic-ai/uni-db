# Hybrid Search

Uni provides hybrid search that combines vector similarity and full-text search using rank fusion algorithms. Get the best of both semantic understanding and keyword matching.

## What It Provides

- Combined vector + FTS search in a single procedure.
- Reciprocal Rank Fusion (RRF) for robust result merging.
- Weighted fusion for tunable semantic vs keyword balance.
- Pre-filtering applied to both search branches.
- Individual score transparency when needed.

<!-- doc-run: cypher -->
<!-- doc-run: setup
import uni_db

db = uni_db.Uni.in_memory()
session = db.session()
-->

## Prerequisites

Hybrid search needs an index for each arm it searches:

1. A **vector index**, with an embedding configuration if the query text is to be embedded for you (`alias` names a model in the [Uni-Xervo catalog](vector-search.md))
2. A **full-text index** on the text property
3. For the optional third arm, a **sparse vector index**

The indexes need the label declared first, with each property an index or a filter names. The vector property is a `VECTOR(N)`, with `N` equal to the embedding model's output width (384 here). All examples on this page use this schema:

```cypher
// Declare the label and its properties
CREATE LABEL Document (
    title STRING,
    content STRING,
    category STRING,
    year INT,
    embedding VECTOR(384),
    terms SPARSE_VECTOR(30522),      // for the three-way search
    tokens LIST<VECTOR(96)>          // for MaxSim reranking
)

// Vector index with auto-embed
CREATE VECTOR INDEX doc_embed FOR (d:Document) ON (d.embedding)
OPTIONS {
    metric: 'cosine',
    embedding: {alias: 'embed/default', source: ['content']}
}

// Fulltext index
CREATE FULLTEXT INDEX doc_fts FOR (d:Document) ON EACH [d.content]

// Sparse index, for the three-way search only
CREATE VECTOR INDEX doc_terms FOR (d:Document) ON (d.terms)
OPTIONS {type: 'sparse'}
```

## Example

These examples assume the `Document` label and the indexes from [Prerequisites](#prerequisites), and a runtime with the model `embed/default`: `null` in place of the query vector asks it to embed the query text.

=== "Cypher"
    <!-- doc-run: skip reason="needs an embedding model" -->
    ```cypher
    // Hybrid search with auto-embedding
    CALL uni.search(
        'Document',
        {vector: 'embedding', fts: 'content'},
        'machine learning optimization',
        null,  // auto-embed the query text
        10
    )
    YIELD node, score
    RETURN node.title, score
    ORDER BY score DESC
    ```

=== "Rust"
    ```rust
    use uni_db::Uni;

    let db = Uni::open("./my_db").build().await?;
    let session = db.session();

    let rows = session.query(r#"
        CALL uni.search(
            'Document',
            {vector: 'embedding', fts: 'content'},
            'neural network architectures',
            null,
            10
        )
        YIELD node, score, vector_score, fts_score
        RETURN node.title, score, vector_score, fts_score
    "#).await?;

    println!("{:?}", rows);
    ```

=== "Python"
    <!-- doc-run: skip reason="needs an embedding model" -->
    ```python
    import uni_db

    db = uni_db.Uni.open("./my_db")
    session = db.session()

    rows = session.query("""
        CALL uni.search(
            'Document',
            {vector: 'embedding', fts: 'content'},
            'neural network architectures',
            null,
            10
        )
        YIELD node, score
        RETURN node.title, score
    """)
    print(rows)
    ```

## Procedure Signature

<!-- doc-check: skip reason="signature notation, not a query" -->
<!-- doc-run: skip reason="a signature, not a statement" -->
```cypher
CALL uni.search(label, properties, query_text, query_vector, k [, filter] [, options])
YIELD vid, score, node [, rerank_score] [, vector_score] [, fts_score] [, sparse_score] [, distance]
```

Arguments are positional. `k` is the fifth, so `query_vector` cannot be dropped to reach it —
pass `null` to auto-embed `query_text` instead. A positional argument of the wrong type (a
string `k`, a negative `k`, a non-string `query_text`) is refused with
`UniError::InvalidArgument` (Python `UniInvalidArgumentError`) naming the argument.

**Parameters:**

| Parameter | Type | Required | Description |
|-----------|------|----------|-------------|
| `label` | String | Yes | Node label to search |
| `properties` | Map | Yes | `{vector: 'prop', fts: 'prop', sparse: 'prop'}` — a bare string means same prop for vector + fts, sparse off |
| `query_text` | String or null | Yes | Text for the fts arm, for auto-embedding a null `query_vector`, and for a cross-encoder reranker without `reranker_query`. Pass `null` when none of these reads it: a text nothing reads is refused, and so is a null (or empty) text one of them needs |
| `query_vector` | List or null | Yes | Pre-computed dense vector; `null` auto-embeds `query_text` |
| `k` | Integer | Yes | Number of results. **No default** — omitting it is an error |
| `filter` | String | No | WHERE clause for pre-filtering |
| `options` | Map | No | Fusion options |

**Fusion Options:**

`method` selects the fusion, and each other option belongs to particular methods
or arms. An option the call does not read is refused (`UniError::InvalidArgument`,
Python `UniInvalidArgumentError`) with a message naming it; nothing is silently
dropped. The same holds for an unknown `method`, a misspelled key in the
`properties` map, and a value of the wrong type or range.

| Option | Values | Read when | Description |
|--------|--------|-----------|-------------|
| `method` | `'rrf'` (default), `'weighted'`, `'relative_score'` (alias `'rsf'`), `'dbsf'` | always | Fusion algorithm; any other value is refused |
| `rrf_k` | Integer ≥ 0 | `method: 'rrf'` | RRF constant (default: 60) |
| `alpha` | 0.0 - 1.0 | `method: 'weighted'`, no sparse arm | Vector weight for **2-way** weighted fusion (default: 0.5) |
| `weights` | `[vector, fts]` or `[vector, fts, sparse]` | `'weighted'`, `'relative_score'`/`'rsf'`, `'dbsf'` | Per-arm weights, non-negative, not all zero. Three entries when a sparse arm is configured, else two. An entry for an arm the call does not configure must be 0. Two-way `'weighted'` weights `[w_v, w_f]` mean `alpha = w_v / (w_v + w_f)`. Default: equal weights. Giving both `alpha` and `weights` is refused |
| `over_fetch` | Float ≥ 1.0 | always | Over-fetch factor per arm (default: 2.0) |
| `nprobes` / `refine_factor` / `ef_search` (alias `ef`) | Integer ≥ 1 | a vector arm | ANN tuning for the vector arm, as in `uni.vector.query`. `ef` and `ef_search` together are refused |
| `sparse_query` | Map or sparse vector | a sparse arm (required there) | `{indices, values}` query for the sparse arm (see below) |
| `reranker` | String | always | `'maxsim'` for in-process late-interaction, or a Xervo alias for a cross-encoder model (see [Reranking](#reranking-cross-encoder-maxsim)) |
| `reranker_property` | String | `reranker` given | Node property: text for a cross-encoder (default: the fts arm's property), or the multi-vector property for MaxSim (required with `'maxsim'`: the fts property is text, never a usable default) |
| `reranker_k` | Integer, `k` to `max(k, 1000)` | `reranker` given | Candidates for reranking (default: `min(k×3, max(k, 1000))`); a value outside the range is refused |
| `reranker_query` | String | a cross-encoder `reranker` | Override query text for a cross-encoder; refused with `'maxsim'`, which scores against `maxsim_query` |
| `maxsim_query` | List of vectors | `reranker: 'maxsim'` (required there) | Per-token query embeddings, e.g. `[[...], [...]]` |
| `maxsim_metric` | `'cosine'` (default), `'dot'`, `'l2'` (alias `'euclidean'`) | `reranker: 'maxsim'` | MaxSim similarity metric; any other value is refused |

The `properties` map accepts the keys `vector`, `fts` and `sparse` (at least one).
A `query_vector` needs a `vector` arm, and its elements must all be numbers.
Which arms are configured, not which ones return hits, decides between two-way and
three-way fusion.

## Fusion Methods

### RRF (Reciprocal Rank Fusion) - Default

Best for general use. Combines rankings without requiring score normalization:

```
score = Σ 1/(k + rank)  where k=60
```

### Weighted Fusion

Use when you want to tune the balance between semantic and keyword matching:

```
score = alpha × vector_score + (1 - alpha) × fts_score
```

- `alpha = 0.7` → Favor semantic similarity
- `alpha = 0.3` → Favor keyword matching
- `alpha = 0.5` → Equal weight (default)

### Relative-Score and Distribution-Based Fusion

`method: 'relative_score'` (or `'rsf'`) normalizes each arm's scores and sums them with `weights`. `method: 'dbsf'` (Distribution-Based Score Fusion) z-score normalizes each arm before the weighted sum, so one outlier score does not stretch a whole list.

## Examples

### With Pre-Filter

The filter names declared properties of the label only (`category` and `year` here); one on an undeclared property fails.

<!-- doc-run: skip reason="needs an embedding model" -->
```cypher
CALL uni.search(
    'Document',
    {vector: 'embedding', fts: 'content'},
    'graph databases',
    null,
    10,
    'category = "technology" AND year >= 2023'
)
YIELD node, score
RETURN node.title, score
```

### With Your Own Vectors

Without an embedding model, pass the query vector and give each node its own: a vector you supply for a node is kept, and no model is asked. This continues the Python example.

```python
near, far = [1.0] + [0.0] * 383, [0.0] * 383 + [1.0]

with session.tx() as tx:
    tx.execute(
        """
        UNWIND $docs AS d
        CREATE (:Document {title: d.title, content: d.content, category: 'technology',
                           year: 2024, embedding: d.embedding, tokens: d.tokens})
        """,
        params={"docs": [
            {"title": "Indexes", "content": "graph database indexes",
             "embedding": near, "tokens": [[1.0] + [0.0] * 95]},
            {"title": "Bread", "content": "baking bread at home",
             "embedding": far, "tokens": [[0.0] * 95 + [1.0]]},
        ]},
    )
    tx.commit()

rows = session.query(
    """
    CALL uni.search('Document', {vector: 'embedding', fts: 'content'},
                    'graph database', $qvec, 10, 'year >= 2023')
    YIELD node, score, vector_score, fts_score
    RETURN node.title AS title, score, vector_score, fts_score
    ORDER BY score DESC
    """,
    params={"qvec": near},
)
for row in rows:
    print(row["title"], row["score"])
```

### Weighted Fusion (Favor Semantics)

<!-- doc-run: skip reason="needs an embedding model" -->
```cypher
CALL uni.search(
    'Document',
    {vector: 'embedding', fts: 'content'},
    'deep learning',
    null,
    10,
    null,
    {method: 'weighted', alpha: 0.7}
)
YIELD node, score
RETURN node.title, score
```

### Score Transparency

<!-- doc-run: skip reason="needs an embedding model" -->
```cypher
CALL uni.search(
    'Document',
    {vector: 'embedding', fts: 'content'},
    'transformer models',
    null,
    10
)
YIELD node, score, vector_score, fts_score
RETURN node.title, score, vector_score, fts_score
```

### 3-Way: Dense + FTS + Sparse

`uni.search` can fuse a third arm — **learned-sparse** (SPLADE / BGE-M3 sparse). The sparse arm is **opt-in**: it activates only when you supply **both** a `sparse:` key in the `properties` map **and** an `options.sparse_query`. Either one alone is refused with `UniError::InvalidArgument` (Python `UniInvalidArgumentError`). The property is a `SPARSE_VECTOR` with an index of `type: 'sparse'`, as in [Prerequisites](#prerequisites); without that index the call fails.

<!-- doc-run: skip reason="needs an embedding model" -->
```cypher
CALL uni.search(
    'Document',
    {vector: 'embedding', fts: 'content', sparse: 'terms'}, // all three arms
    'machine learning optimization',
    null,                                                    // auto-embed dense
    10,
    null,
    {
        method: 'weighted',
        weights: [0.4, 0.2, 0.4],                            // [vector, fts, sparse]
        sparse_query: {indices: [42, 9001], values: [1.0, 0.5]}
    }
)
YIELD node, score, vector_score, fts_score, sparse_score
RETURN node.title, score, vector_score, fts_score, sparse_score
ORDER BY score DESC
```

- `properties` map keys are `{vector, fts, sparse}`. A bare string in place of the map uses that one property for vector + FTS, with the sparse arm off.
- `options.sparse_query` is a `{indices, values}` map (equal-length lists) or a native sparse vector.
- `weights` is `[vector, fts, sparse]` for 3-way weighted fusion and requires a `method` that reads it; under RRF (the default) `weights` is refused.
- The `sparse_score` YIELD column exposes the per-arm sparse dot-product score (higher = more similar).

!!! note
    ANN-tuning knobs (`nprobes`/`refine_factor`/`ef_search`) reach the vector arm.

For the headline end-to-end pattern — one BGE-M3 pass filling a dense, sparse, and multi-vector column, then a 3-way search with MaxSim re-rank — see the [BGE-M3 Hybrid Retrieval guide](../guides/bge-m3-hybrid-retrieval.md) and the [Sparse Vector Search guide](../guides/sparse-vectors.md).

## Expression Form: `similar_to`

For scoring already-bound nodes (rather than top-K retrieval), use the `similar_to()` expression function. It works in `WHERE`, `RETURN`, `ORDER BY`, and Locy rule bodies:

<!-- doc-run: skip reason="needs an embedding model" -->
```cypher
// Hybrid scoring as an expression
MATCH (d:Document)
RETURN d.title,
  similar_to([d.embedding, d.content], 'machine learning') AS relevance
ORDER BY relevance DESC
LIMIT 20

// With weighted fusion
MATCH (d:Document)
WHERE similar_to([d.embedding, d.content], 'deep learning',
  {method: 'weighted', weights: [0.7, 0.3]}) > 0.5
RETURN d.title
```

`similar_to` fuses the per-source scores of one node at a time, with an equal-weight mean (default) or explicit weights; rank fusion (RRF) needs ranked lists and belongs to `uni.search`. Vector scoring is metric-aware — it automatically uses the index's configured distance metric (Cosine, L2, or Dot Product).

!!! note "No rank fusion in point computation"
    Because `similar_to()` scores one node at a time (no ranked list), the default fusion is `method: 'mean'` (equal weights). `method: 'rrf'` with more than one source is refused, as are `weights` without `method: 'weighted'`. See the [Vector Search guide](../guides/vector-search.md#options) for the option table.

### One Call or Several

A single `similar_to` call with several sources and the sum of two calls rank nodes the same way, as long as the weights are equal: `similar_to` on a text property already answers with a BM25 score brought into the range 0 to 1 (`score / (score + fts_k)`), and the default fusion is the mean of the sources.

<!-- doc-run: skip reason="needs an embedding model" -->
```cypher
// One call: the mean of the two scores
MATCH (d:Document)
RETURN d.title,
  similar_to([d.embedding, d.content], [$qvec, $qtxt]) AS score
ORDER BY score DESC
```

Prefer the one call for what it adds: explicit weights (`{method: 'weighted', weights: [0.7, 0.3]}`), a score that stays in the range of its sources, so a threshold in `WHERE` keeps its meaning, and a query text given once.

See the [Vector Search guide](../guides/vector-search.md#similar_to-expression-function) for full documentation.

## Reranking (Cross-Encoder & MaxSim)

Every search procedure (`uni.search`, `uni.vector.query` on dense and multi-vector properties, `uni.fts.query`, `uni.sparse.query`) supports an optional reranking stage that re-scores a small over-fetched candidate set for higher-precision final ranking. Two modes are available:

- **Cross-encoder** — a neural model that jointly attends to a (query, document) text pair.
- **MaxSim** — in-process, model-free late-interaction (ColBERT) scoring over a stored multi-vector property.

Both share the same over-fetch path: retrieval fetches `reranker_k` candidates (default `k×3`, at most `max(k, 1000)`), the reranker re-scores them, and the top `k` are returned. When reranking is active, `score` reflects the reranker score; original retrieval scores remain available via `vector_score` and `fts_score`, and `rerank_score` is `null` when no reranker is configured.

### Cross-Encoder

A cross-encoder is too expensive to run on the full corpus, so it runs only on the over-fetched candidate set.

```
Retrieval (vector/FTS/hybrid) → Over-fetch reranker_k candidates → Cross-encoder re-scores → Top k returned
```

### Example

<!-- doc-run: skip reason="needs an embedding model" -->
```cypher
CALL uni.search(
    'Document',
    {vector: 'embedding', fts: 'content'},
    'transformer attention mechanisms',
    null,
    10,
    null,
    {reranker: 'rerank/minilm', reranker_property: 'content'}
)
YIELD node, score, rerank_score, vector_score, fts_score
RETURN node.title, score
ORDER BY score DESC
```

When reranking is active, `score` reflects the reranker score. Original retrieval scores remain available via `vector_score` and `fts_score`. The `rerank_score` column is `null` when no reranker is configured.

### Available Providers

| Provider | Provider ID | Model | Type |
|----------|-------------|-------|------|
| ONNX (local) | `local/onnx` | `cross-encoder/ms-marco-MiniLM-L6-v2` | Local CPU, `provider-onnx` feature |
| Cohere | `remote/cohere` | `rerank-english-v3.0` | Remote API |
| Voyage AI | `remote/voyageai` | `rerank-2` | Remote API |

### MaxSim (Late-Interaction / ColBERT)

MaxSim is an in-process, model-free reranker. Instead of a neural model it scores each candidate by the exact **MaxSim** of its stored per-token vectors against the query's per-token vectors:

```
MaxSim = Σ_i max_j  similarity(query_token_i, doc_token_j)
```

It is fast (pure CPU over pre-stored embeddings) and requires no model runtime — just a multi-vector (`LIST<VECTOR(dim)>`) property and a per-token query. Set `reranker: 'maxsim'` and pass the query tokens via `maxsim_query`:

<!-- doc-run: setup
dense_query_vector = near
query_tokens = [[1.0] + [0.0] * 95]
-->
```cypher
CALL uni.vector.query(
    'Document',
    'embedding',                                   // dense property for first-stage ANN
    $dense_query_vector,
    50,                                            // over-fetch candidates to re-rank
    null,
    null,
    {
        reranker: 'maxsim',
        reranker_property: 'tokens',               // the LIST<VECTOR> property to score
        maxsim_query: $query_tokens,               // per-token query vectors, each as wide as the tokens' VECTOR(dim)
        maxsim_metric: 'cosine'                    // optional; default 'cosine'
    }
)
YIELD node, score, rerank_score
RETURN node.title, rerank_score
ORDER BY rerank_score DESC
```

MaxSim works identically inside `uni.fts.query` and `uni.search` (re-rank FTS or hybrid candidates by late interaction). The query property storing the tokens must be declared as a multi-vector type — see [Multi-Vector Search](vector-search.md#multi-vector-search-colbert-late-interaction).

!!! note "Reranking does not apply to `similar_to()`"
    `similar_to()` is a per-row expression with no bounded candidate set. Reranking (cross-encoder or MaxSim) is only effective on small candidate sets, so it is limited to the four search procedures.

## Use Cases

- **RAG applications**: Combine semantic retrieval with keyword boosting.
- **E-commerce search**: Match product descriptions semantically while respecting exact brand/model queries.
- **Document search**: Find relevant documents even when terminology varies.
- **Knowledge bases**: Surface answers that are both semantically relevant and contain key terms.

## When To Use

Use hybrid search when:

- Users might use different terminology than your content
- Some queries are keyword-specific (product names, codes) while others are conceptual
- You want robust search without tuning
- You need to combine the precision of keywords with the recall of semantics

See also: [Vector Search](vector-search.md) | [Full-Text Search](full-text-json-search.md)
