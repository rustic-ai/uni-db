# Full-Text + JSON Search

Uni supports full-text search over string properties and JSON documents, plus JSON path predicates for nested fields.

## What It Provides

- Full-text indexes for string properties.
- JSON full-text search with path targeting.
- [Predicates on JSON paths](#predicates-on-json-paths): `=`, `CONTAINS` and others on a nested value.
- `CALL uni.fts.query(...)` for BM25-scored search with relevance ranking.

`uni.fts.query` also searches undeclared string properties. It computes BM25
over the documents visible to the current session, using the same tokenizer
as an unindexed declared property. Buffered replacements and deletes are
applied before scoring; flushing does not change the ranking or scores.
This path scans the visible corpus rather than using a persistent text index.
Schemaless search does not accept a pushed-down property filter.

<!-- doc-run: cypher -->

## Example

=== "Rust"
    ```rust
    use uni_db::Uni;

    let db = Uni::open("./my_db").build().await?;
    let session = db.session();

    let tx = session.tx().await?;
    // A full-text index needs its label declared first.
    tx.execute("CREATE LABEL Doc (title STRING, body STRING)").await?;
    tx.execute("CREATE FULLTEXT INDEX doc_fts FOR (d:Doc) ON EACH [d.title, d.body]")
        .await?;
    tx.commit().await?;

    let rows = session.query(
        "MATCH (d:Doc) WHERE d.body CONTAINS 'vector' RETURN d.title"
    ).await?;

    println!("{:?}", rows);
    ```

=== "Python"
    ```python
    import uni_db

    db = uni_db.Uni.open("./my_db")
    session = db.session()

    tx = session.tx()
    # A full-text index needs its label declared first.
    tx.execute("CREATE LABEL Doc (title STRING, body STRING)")
    tx.execute("CREATE FULLTEXT INDEX doc_fts FOR (d:Doc) ON EACH [d.title, d.body]")
    tx.commit()

    rows = session.query(
        "MATCH (d:Doc) WHERE d.body CONTAINS 'vector' RETURN d.title"
    )
    print(rows)
    ```

## FTS Query Procedure

For BM25-scored search with normalized relevance scores:

```cypher
// Declare the label first: an index on an undeclared one is refused with
// "index '..': label '..' is not declared; declare the label before its index"
CREATE LABEL Article (title STRING, content STRING, doc JSON)

// Create a fulltext index
CREATE FULLTEXT INDEX article_content FOR (a:Article) ON EACH [a.content]

// Query with relevance scoring
CALL uni.fts.query('Article', 'content', 'database optimization', 20)
YIELD node, score
RETURN node.title, score
ORDER BY score DESC
```

The search string takes the full-text query syntax: words are OR'd, and `AND`, `OR`, `NOT word` or `-word`, `"quoted phrases"` and parentheses are interpreted (see [Indexing: Full-Text Query Syntax](../concepts/indexing.md#full-text-query-syntax)):

```cypher
CALL uni.fts.query('Article', 'content', '"query planner" AND (cost OR statistics) -draft', 20)
YIELD node, score
RETURN node.title, score
```

On a `JSON` column with a JSON full-text index, `uni.fts.query` searches the document's string values (`Article.doc` is declared `JSON` in the first snippet of this section):

```cypher
CREATE JSON FULLTEXT INDEX article_doc FOR (a:Article) ON doc

CALL uni.fts.query('Article', 'doc', 'graph -vector', 10)
YIELD node, score
RETURN node.title, score
```

A full-text index can cover several properties, `ON EACH [a.title, a.content]`. A search names one of them and uses the index.

**Parameters:**

- `label` - Node label to search
- `property` - Text property with inverted index
- `search_term` - Search query string
- `k` - Number of results
- `filter` (optional) - Pushdown filter expression (string); pass `null` to skip it
- `threshold` (optional) - Minimum score (0-1)
- `options` (optional) - Map of reranker and extra options

Arguments are positional: to set `threshold`, pass `null` for `filter` first, for example `uni.fts.query('Article', 'content', 'graph', 10, null, 0.5)`.

**Yields:**

- `vid` - Vertex ID
- `score` - Normalized BM25 score (0-1)
- `rerank_score` - Reranker score; `null` when no reranker is configured
- `node` - Full node with properties

## Predicates on JSON Paths

A path into a `JSON` property works like any property in `WHERE`, `RETURN` and `ORDER BY`; list elements are reached with `[i]`:

```cypher
CREATE (:Article {
  title: 'Planner notes',
  doc: {author: {name: 'Ada'}, body: 'a graph query planner', tags: ['graph', 'planner']}
})

MATCH (a:Article)
WHERE a.doc.author.name = 'Ada' AND a.doc.body CONTAINS 'planner'
RETURN a.title, a.doc.tags[0] AS first_tag
```

`CONTAINS` compares one string, so it needs the path to a string. On the whole document it finds nothing: `a.doc CONTAINS 'planner'` is null for a map. To search all strings of a document, use `uni.fts.query` with a JSON full-text index as above. That index also speeds up `CONTAINS` on a path, see [Querying with CONTAINS](../concepts/indexing.md#querying-with-contains).

## How It Works

### Auto-Build on Index Creation

When you run `CREATE FULLTEXT INDEX`, Uni automatically builds the FTS index over existing data. There is no need to call `db.indexes().rebuild()` manually — the index is ready to query immediately after creation.

```cypher
// This both creates AND builds the index in one step
// (Article is declared in the FTS Query Procedure section above)
CREATE FULLTEXT INDEX article_content FOR (a:Article) ON EACH [a.content]
```

### Immediate Write Visibility (L0 Buffer)

FTS queries see unflushed writes from the in-memory L0 buffer. This means data is searchable immediately after a write, without waiting for a flush to persistent storage. The query engine merges L0 buffer results with on-disk index results transparently.

```cypher
// Write and search in the same session — no flush needed
CREATE (a:Article {title: 'New Article', content: 'graph database optimization'})

// This will find the article even before flush
CALL uni.fts.query('Article', 'content', 'optimization', 10)
YIELD node, score
RETURN node.title, score
```

## Use Cases

- Search across documents, notes, or product descriptions.
- JSON documents with nested fields.
- Hybrid filters that combine text search with graph structure.

## When To Use

Use full-text or JSON search when keyword matching and relevance ranking matter more than exact equality on fields.

See also: [Vector Search](vector-search.md) | [Hybrid Search](hybrid-search.md)
