# Demo Walkthrough: One Query to Rule Them All

This document outlines the step-by-step flow for presenting the **Uni** demo. Every command and query in it runs with the current CLI and Python package. (`spec.md` is the early design the demo grew from; its syntax is not the product's.)

## Act 1: The Setup

**Narrative**: "We are starting from scratch. No complex infrastructure, just a raw dataset and the Uni engine."

### Step 1: Generate Data
Show that we are creating a synthetic dataset with papers, citations and embeddings. It needs `faker` and `numpy`. The embeddings are random numbers, so similarity has no meaning in this data.

```bash
cargo build --release -p uni-cli   # from the repository root
cd demos/demo01
python3 generate_data.py
# Output: Generated 5000 papers...
```

### Step 2: Import Data
**Narrative**: "Uni handles the complexity of ingesting relationships, properties and vectors in one go."

```bash
# Clean previous state
rm -rf storage

# Run Import
../../target/release/uni import semantic-scholar \
  --papers data/papers.jsonl \
  --citations data/citations.jsonl \
  --output storage
```

**Talking Points**:
- "Notice we didn't spin up a graph database, then Pinecone, then MongoDB."
- "The import process builds:
    1.  **Adjacency tables** for the graph
    2.  **Lance datasets** for properties and vectors"
- The importer stores `title`, `year`, `citation_count` and `embedding`. The generated `abstract` and `_doc` fields (venue, authors) are not imported.

## Act 2: The "Hero" Query

**Narrative**: "Now for the core promise: replacing 2,000 lines of glue code with **One Query**."

We will run a Hybrid Query that combines:
1.  **Graph Traversal**: Finding papers cited by a seed paper.
2.  **Property Filtering**: Filtering by title/year.

### Command
```bash
../../target/release/uni query \
  "MATCH (seed:Paper)-[:CITES]->(cited:Paper) \
   WHERE seed.title = 'Attention Is All You Need' \
   RETURN cited.title, cited.year \
   LIMIT 5" \
  --path storage
```

**Explanation of the Query**:
- `MATCH (seed)-[:CITES]->(cited)`: This is the **Graph** part. We traverse edges.
- `WHERE seed.title = ...`: This is the **Filter** part (simulating an exact lookup, which could also be a Vector Similarity search).
- `RETURN ...`: Reading properties of the target nodes.

### Result
```
+-------------+------------+
| cited.title | cited.year |
+-------------+------------+
| ...         | ...        |
+-------------+------------+
5 rows in ...
```

**Talking Points**:
- "In a traditional stack, you'd query the graph DB for IDs, then fetch metadata from a Doc DB."
- "Here, one query walks the graph and reads the properties."

## Act 3: The Vector Search

**Narrative**: "With the Python package we add the third pillar: vector search." A vector of 768 numbers is too long for a command line, so this step uses Python (`pip install uni-db`), in the same folder.

```python
from uni_db import Uni

db = Uni.open("storage")
session = db.session()

seed = session.query(
    "MATCH (p:Paper {title: 'Attention Is All You Need'}) RETURN p.embedding AS e"
)[0]["e"]

rows = session.query(
    """MATCH (p:Paper)
       WITH p, vector_similarity(p.embedding, $seed) AS score
       ORDER BY score DESC LIMIT 10
       MATCH (p)-[:CITES*1..2]->(cited:Paper)
       WHERE cited.year >= 2020
       RETURN DISTINCT cited.title AS title, cited.citation_count AS citations
       ORDER BY citations DESC LIMIT 5""",
    {"seed": seed},
)
for row in rows:
    print(row["title"], row["citations"])
db.shutdown()
```

**Talking Points**:
- "The query takes the ten papers closest to the seed, follows their citations for one or two hops, and filters by year."
- "Vector similarity, graph and properties in one statement. Zero glue code."
- With many papers, create a vector index and start from `uni.vector.query` instead: the query above compares every paper.

## Act 4: Conclusion

**Narrative**:
1.  **One System**: 47 lines of Python glue -> 8 lines of Cypher.
2.  **One Storage**: Local filesystem / S3 (Lance format).
3.  **One Latency**: No network hops between DBs.

"Uni is the database for the AI engineer who wants to build features, not pipelines."

