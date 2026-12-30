# Locy Quickstart

This walkthrough shows non-recursive and recursive reasoning, then explains one inferred result.

## Rust Example

```rust
use uni_db::Uni;

let db = Uni::in_memory().build().await?;
let session = db.session();

let tx = session.tx().await?;
tx.execute("CREATE (:Node {name: 'A'})-[:EDGE]->(:Node {name: 'B'})-[:EDGE]->(:Node {name: 'C'})").await?;
tx.commit().await?;

let program = r#"
CREATE RULE reachable AS
MATCH (a:Node)-[:EDGE]->(b:Node)
YIELD KEY a, KEY b

CREATE RULE reachable AS
MATCH (a:Node)-[:EDGE]->(mid:Node)
WHERE mid IS reachable TO b
YIELD KEY a, KEY b

QUERY reachable WHERE a.name = 'A' RETURN b.name AS target
"#;

let result = session.locy(program).await?;
println!("rows = {:?}", result.rows());
```

## Python Example

```python
import uni_db

db = uni_db.Uni.temporary()
session = db.session()

tx = session.tx()
tx.execute("""
CREATE (:Node {name: 'A'})-[:EDGE]->(:Node {name: 'B'})-[:EDGE]->(:Node {name: 'C'})
""")
tx.commit()

# Not recursive: one hop
direct = """
CREATE RULE linked AS
MATCH (a:Node)-[:EDGE]->(b:Node)
YIELD KEY a, KEY b

QUERY linked RETURN a.name AS source, b.name AS target
"""
print(session.locy(direct).rows())       # A-B and B-C

# Recursive: any number of hops
rules = """
CREATE RULE reachable AS
MATCH (a:Node)-[:EDGE]->(b:Node)
YIELD KEY a, KEY b

CREATE RULE reachable AS
MATCH (a:Node)-[:EDGE]->(mid:Node)
WHERE mid IS reachable TO b
YIELD KEY a, KEY b
"""
out = session.locy(rules + "QUERY reachable WHERE a.name = 'A' RETURN b.name AS target")
print(out.rows())                        # B and C
print(len(out.derived["reachable"]))     # 3 facts: A-B, B-C, A-C
```

## Explain a Derivation

```locy
EXPLAIN RULE reachable WHERE a.name = 'A' AND b.name = 'C'
```

The command returns a derivation tree. In Python, after the example above:

```python
goal = "EXPLAIN RULE reachable WHERE a.name = 'A' AND b.name = 'C'"
tree = session.locy(rules + goal).command_results[0].tree

fact = tree["children"][0]               # A reaches C, by the recursive clause
print(fact["clause_index"], fact["graph_fact"])
print(fact["children"][0]["graph_fact"]) # because B reaches C
```

Use this when you need proof-style traceability for compliance or debugging. The fields of the tree
are listed in [Rule Semantics](rule-semantics.md#explain-rule).

## Next

- [Language Guide](language-guide.md)
- [Rule Semantics](rule-semantics.md)
