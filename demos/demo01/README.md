# Demo 01: One Query to Rule Them All

This demo showcases the capabilities of **Uni**, specifically:
1.  **Hybrid Storage**: Storing graph, property and vector data together.
2.  **Cypher Query**: Executing queries that combine property filtering and graph traversal.
3.  **CLI Loading**: Importing data from JSONL files.

## Prerequisites

- Rust (cargo)
- Python 3
- `pip install faker numpy`

## Running the Demo

Run the shell script, from any folder:

```bash
bash demos/demo01/run_demo.sh
```

This will:
1.  Generate synthetic data (papers and citations) in `demos/demo01/data/`.
2.  Build the `uni` command line tool.
3.  Import the data into `demos/demo01/storage/`, replacing an earlier import.
4.  Execute sample queries.

`DEMO_WALKTHROUGH.md` has the same steps by hand, with a vector search in Python.
`spec.md` is the early design of the demo, not a guide.

## Data Schema

- **Vertices**: `Paper`
    - Properties: `title`, `year`, `citation_count`, `embedding` (768d vector)
    - The generated files also hold `abstract` and `_doc` (venue, authors, keywords), which the importer does not store.
- **Edges**: `CITES` (Paper -> Paper)
