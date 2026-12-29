# Developer Guides

Practical guides for building applications with Uni.

<div class="feature-grid">

<div class="feature-card">

### [Cypher Querying](cypher-querying.md)
Complete OpenCypher reference with pattern matching, filtering, and aggregations.

</div>

<div class="feature-card">

### [Temporal Intervals](temporal-intervals.md)
BTIC temporal intervals with granularity, certainty, and Allen's interval algebra.

</div>

<div class="feature-card">

### [Vector Search](vector-search.md)
Semantic similarity search with HNSW and IVF_PQ indexes.

</div>

<div class="feature-card">

### [Data Ingestion](data-ingestion.md)
Bulk import, streaming writes, and ETL patterns.

</div>

<div class="feature-card">

### [Schema Design](schema-design.md)
Best practices for modeling your data as a property graph.

</div>

<div class="feature-card">

### [Pydantic OGM](pydantic-ogm.md)
Type-safe Python models with automatic schema generation.

</div>

<div class="feature-card">

### [Performance Tuning](performance-tuning.md)
Optimization strategies for queries, indexes, and storage.

</div>

<div class="feature-card">

### [Sparse Vectors](sparse-vectors.md)
Learned-sparse (SPLADE) retrieval: schema, indexing, and `uni.sparse.query`.

</div>

<div class="feature-card">

### [BGE-M3 Hybrid Retrieval](bge-m3-hybrid-retrieval.md)
Dense + lexical + learned-sparse fusion end to end with BGE-M3.

</div>

<div class="feature-card">

### [Upgrading](upgrading.md)
Moving a store to a new release: what to back up, check and re-apply.

</div>

<div class="feature-card">

### [Operations](operations.md)
Running a store: backup and restore, forks, monitoring and security.

</div>

<div class="feature-card">

### [AI Skill](ai-skill.md)
Using the packaged `uni-db` skill to drive coding agents against this API.

</div>

</div>

## Common Tasks

### Query Your Graph

<!-- doc-run: cypher -->
<!-- doc-run: setup
import uni_db
db = uni_db.Uni.temporary()
query_vector = [1.0, 0.0]
with db.session().tx() as tx:
    tx.execute("CREATE LABEL Paper (title STRING, year INT, embedding VECTOR(2))")
    tx.execute(
        "CREATE (:Paper {title: 'A', year: 2021, embedding: [1.0, 0.0]})"
        "-[:CITES]->(:Paper {title: 'B', year: 2019, embedding: [0.0, 1.0]})"
    )
    tx.commit()
-->
```cypher
MATCH (p:Paper)-[:CITES]->(cited:Paper)
WHERE p.year > 2020
RETURN cited.title, COUNT(*) as citations
ORDER BY citations DESC
LIMIT 10
```

### Vector Similarity Search

```cypher
CALL uni.vector.query('Paper', 'embedding', $query_vector, 10)
YIELD node, score
RETURN node.title, score
```

### Bulk Data Import

```bash
uni import semantic-scholar \
  --papers papers.jsonl \
  --citations edges.jsonl \
  --output ./storage
```

## Next Steps

- New to graph queries? Start with [Cypher Querying](cypher-querying.md)
- Building AI features? See [Vector Search](vector-search.md)
- Loading large datasets? Check [Data Ingestion](data-ingestion.md)
- Running a store in production? Read [Operations](operations.md) and, before a new release, [Upgrading](upgrading.md)
