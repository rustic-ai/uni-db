# Recommendation Engines

Modern recommendation systems are hybrids: they use **collaborative filtering** (graph-based: "users like you bought...") and **content-based filtering** (vector-based: "products similar to this..."). Uni handles both in a single query engine.

## Why Uni for RecSys?

| Challenge | Traditional Approach | Uni Approach |
|-----------|----------------------|--------------|
| **Cold Start** | Graph algorithms fail for new items (no edges). | **Vector Search**: Find items similar to user's interest description. |
| **Diversity** | Vector search returns near-duplicates. | **Graph Expansion**: Boost score if item is in a cluster "liked" by friends. |
| **Real-time** | Pre-compute recommendations batch (stale). | **On-demand**: Generate candidates at query time using live history. |

---

## Scenario: E-Commerce Personalization

We want to recommend products to a user based on:
1.  **Semantic Match**: Products matching their search query (Vector).
2.  **Social Proof**: Products purchased by other users who bought the *same* items as the target user (Graph).

### 1. Schema Definition

**Schema (Rust example):**
```rust
use uni_db::{DataType, IndexType, ScalarType, VectorAlgo, VectorIndexCfg, VectorMetric};

db.schema()
    .label("User")
        .property("id", DataType::String)
        .property("name", DataType::String)
        .index("id", IndexType::Scalar(ScalarType::BTree))
        .done()
    .label("Product")
        .property("name", DataType::String)
        .property("price", DataType::Float64)
        .vector("embedding", 384)
        .index("embedding", IndexType::Vector(VectorIndexCfg {
            algorithm: VectorAlgo::IvfPq { partitions: 1024, sub_vectors: 16 },
            metric: VectorMetric::Cosine,
            embedding: None,
        }))
        .done()
    // Declared so that `name` is a typed, required column. An edge type may
    // also point at a label that is not declared: its vertices are then stored
    // without a schema.
    .label("Category")
        .property("name", DataType::String)
        .done()
    .edge_type("VIEWED", &["User"], &["Product"])
        .done()
    .edge_type("PURCHASED", &["User"], &["Product"])
        .done()
    .edge_type("IN_CATEGORY", &["Product"], &["Category"])
        .done()
    .apply()
    .await?;
```

### 2. Configuration

We use **IVF_PQ** for the vector index to reduce memory usage, allowing us to keep a larger portion of the graph in the **Adjacency Cache**.

**Rust config example:**
```rust
use uni_db::UniConfig;

let mut config = UniConfig::default();
config.cache_size = 2_000_000_000; // Cache large parts of user-product graph
config.parallelism = 16; // Parallelize scoring across candidates

let db = Uni::open("./recsys")
    .config(config)
    .build()
    .await?;
```

### 3. Hybrid Query

This query performs a "Vector-to-Graph" re-ranking pipeline for the user `$user_id`.

1.  **Candidate Generation**: Find 50 products semantically similar to the user's current search (e.g., "running shoes").
2.  **Scoring**:
    *   Base score = Vector similarity (`score`, larger is better).
    *   Boost = Number of *similar* users, who bought something this user bought, that also bought the product (Collaborative Filtering signal).

The purchases are matched with `OPTIONAL MATCH`. A plain `MATCH` would drop every product no similar user has bought, which is every product for a new user and every new product for all users.

<!-- doc-run: cypher -->
<!-- doc-run: setup
import uni_db
db = uni_db.Uni.temporary()
(
    db.schema()
    .label("User").property("id", "string").property("name", "string").done()
    .label("Product").property("name", "string").property("price", "float")
    .vector("embedding", 384)
    .index("embedding", {"type": "vector", "metric": "cosine"}).done()
    .edge_type("PURCHASED", ["User"], ["Product"]).done()
    .apply()
)
user_id, search_embedding = "u1", [0.1] * 384
-->
```cypher
// 1. Generate Candidates (Content-Based)
CALL uni.vector.query('Product', 'embedding', $search_embedding, 50)
YIELD node AS product, score

// 2. Calculate Social Score (Collaborative)
// Find users who share a purchase with this user and bought this product
OPTIONAL MATCH (me:User {id: $user_id})-[:PURCHASED]->(:Product)<-[:PURCHASED]-(peer:User)-[:PURCHASED]->(product)
WHERE peer <> me

// 3. Aggregate and Re-rank
WITH product, score, COUNT(DISTINCT peer) AS peers
RETURN
    product.name AS name,
    product.price AS price,
    score AS semantic_score,
    peers AS social_score,
    // Final score: similarity plus the log of the social score
    score + LOG(1 + peers) * 0.5 AS final_score
ORDER BY final_score DESC
LIMIT 10
```

### Key Advantages

*   **No ETL**: You don't need to export data to Spark to run collaborative filtering. It happens in the DB.
*   **Vector-Native**: Unlike Lucene-based search engines, the vector index is part of the query planner, allowing seamless joining with graph data.
*   **Flexibility**: You can tweak the weighting formula (`0.5` in the example) instantly without retraining models.
