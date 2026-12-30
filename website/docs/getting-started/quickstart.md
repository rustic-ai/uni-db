# Quick Start

> Build structured memory, encode domain physics, simulate consequences, and get explainable decisions — all in under 5 minutes.

You have a chain of services exposed to the internet, some with known vulnerabilities. Which services are non-compliant? What if you patch one? Why is a particular service flagged? What change would fix it? Uni answers all four questions with a single data model.

## Prerequisites

- Python 3.12 or newer
- The Python package: `pip install uni-db` (see [Installation](installation.md))

Every step below continues the one before it. Paste the blocks into one Python session or notebook, or run the [whole script](#the-whole-script) at the end. The [CLI](cli-reference.md) is optional.

---

## Step 1: Build Structured Memory

**Cognitive Pillar: Structured Memory** — a typed property graph is your agent's world model.

Open a store and declare what it holds. `.property()` declares a **required** value: a write without it fails. `.property_nullable()` declares an optional one.

```python
import uni_db

db = uni_db.Uni.open("./security-quickstart")

db.schema() \
    .label("Internet") \
        .property("name", "string") \
        .done() \
    .label("Service") \
        .property("name", "string") \
        .property_nullable("cve_score", "float") \
        .done() \
    .label("Advisory") \
        .property("text", "string") \
        .index("text", "fulltext") \
        .done() \
    .edge_type("EXPOSES", ["Internet"], ["Service"]).done() \
    .edge_type("DEPENDS_ON", ["Service"], ["Service"]).done() \
    .edge_type("AFFECTS", ["Advisory"], ["Service"]).done() \
    .apply()
```

Now create four connected nodes, and two security advisories that point at them:

```
public ──EXPOSES──▸ api (9.1) ──DEPENDS_ON──▸ worker (4.0) ──DEPENDS_ON──▸ db (8.4)
```

```python
session = db.session()

with session.tx() as tx:
    tx.execute("""
        CREATE (public:Internet {name: 'public'}),
               (api:Service {name: 'api', cve_score: 9.1}),
               (worker:Service {name: 'worker', cve_score: 4.0}),
               (store:Service {name: 'db', cve_score: 8.4}),
               (public)-[:EXPOSES]->(api),
               (api)-[:DEPENDS_ON]->(worker),
               (worker)-[:DEPENDS_ON]->(store),
               (:Advisory {text: 'Remote code execution in the request parser'})
                   -[:AFFECTS]->(api),
               (:Advisory {text: 'SQL injection in the query builder'})
                   -[:AFFECTS]->(store)
    """)
    tx.commit()
```

A write goes through a transaction and takes effect at `commit()`. The graph is now on disk in `./security-quickstart` and survives restarts. Running this block twice creates everything twice; to start over, close Python and delete the directory.

---

## Step 2: Query Relationships

Find direct dependencies:

```python
for row in session.query("""
    MATCH (a:Service)-[:DEPENDS_ON]->(b:Service)
    RETURN a.name AS service, b.name AS depends_on
    ORDER BY service
"""):
    print(row["service"], "depends on", row["depends_on"])
```

```
api depends on worker
worker depends on db
```

Find what's directly exposed to the internet:

```python
for row in session.query("""
    MATCH (i:Internet)-[:EXPOSES]->(s:Service)
    RETURN i.name AS source, s.name AS exposed_service
"""):
    print(row["source"], "exposes", row["exposed_service"])
```

```
public exposes api
```

These queries find **direct** relationships — one hop at a time. But `db` is also exposed, transitively, through `api → worker → db`. Step 4 encodes that as a rule.

??? note "The same queries with the CLI"

    If you built the [CLI](installation.md#cli-build-from-source), it reads the same store. One process holds a store at a time, so run `db.shutdown()` in Python first (and open the store again for the next step).

    ```bash
    uni query "MATCH (a:Service)-[:DEPENDS_ON]->(b:Service) \
      RETURN a.name AS service, b.name AS depends_on" \
      --path ./security-quickstart
    ```

    ```
    +---------+------------+
    | service | depends_on |
    +---------+------------+
    | api     | worker     |
    +---------+------------+
    | worker  | db         |
    +---------+------------+
    2 rows in 1.84ms
    ```

    The timing varies from run to run.

---

## Step 3: Recall by Content

**Cognitive Pillar: Associative Recall** — find entities by what they say, then follow their relationships.

Someone reports an injection problem. Search the advisories by relevance, and walk from each hit to the service it affects, in one query:

```python
for row in session.query("""
    CALL uni.fts.query('Advisory', 'text', 'injection', 5)
    YIELD node, score
    MATCH (node)-[:AFFECTS]->(s:Service)
    RETURN node.text AS advisory, s.name AS service
    ORDER BY score DESC
"""):
    print(row["service"], "-", row["advisory"])
```

```
db - SQL injection in the query builder
```

This is the keyword half of associative recall. The other half, search by meaning, needs an embedding model: see [Vector Search](../guides/vector-search.md), and [Hybrid Search](../features/hybrid-search.md) for `uni.search`, which fuses the two.

---

## Step 4: Encode Domain Physics

**Cognitive Pillar: Domain Physics** — declarative rules that define how your domain actually works.

Write the rules in [Locy](../locy/language-guide.md), Uni's rule language, and query what they derive:

```python
RULES = r'''
CREATE RULE depends_on AS
MATCH (a:Service)-[:DEPENDS_ON]->(b:Service)
YIELD KEY a, KEY b

CREATE RULE depends_on AS
MATCH (a:Service)-[:DEPENDS_ON]->(mid:Service)
WHERE mid IS depends_on TO b
YIELD KEY a, KEY b

CREATE RULE exposed AS
MATCH (i:Internet)-[:EXPOSES]->(s:Service)
YIELD KEY s

CREATE RULE exposed AS
MATCH (i:Internet)-[:EXPOSES]->(entry:Service)
WHERE entry IS depends_on TO s
YIELD KEY s

CREATE RULE vulnerable AS
MATCH (s:Service)
WHERE s.cve_score >= 7.0
YIELD KEY s

CREATE RULE non_compliant AS
MATCH (s:Service)
WHERE s IS vulnerable, s IS exposed
YIELD KEY s
'''

out = session.locy(RULES + "QUERY non_compliant RETURN s.name AS service")

for row in out.command_results[0].rows:
    print(row["service"])
```

```
api
db
```

Four rules (six clauses), evaluated in a single pass:

| Rule | What it encodes |
|------|-----------------|
| `depends_on` (2 clauses) | Transitive dependency — if A→B→C, then A depends on C |
| `exposed` (2 clauses) | Transitive exposure — if the internet reaches A and A depends on B, then B is exposed |
| `vulnerable` | CVE score ≥ 7.0 |
| `non_compliant` | Conjunction: vulnerable AND exposed |

`api` and `db` are both non-compliant. `worker` is exposed but not vulnerable (CVE 4.0), so it passes. These aren't queries — they're **derived facts**, recomputed from the graph every time the rules run.

---

## Step 5: Simulate a What-If

**Cognitive Pillar: Mental Simulation** — test hypothetical changes without touching real data.

What happens if you patch `api` down to CVE 3.0?

```python
out = session.locy(RULES + r'''
ASSUME {
  MATCH (s:Service {name: 'api'})
  SET s.cve_score = 3.0
} THEN {
  QUERY non_compliant RETURN s.name AS service
}
''')

for row in out.command_results[0].rows:
    print(row["service"])
```

```
db
```

The `ASSUME` block creates a hypothetical world where `api.cve_score = 3.0`, evaluates the rules inside `THEN`, then **rolls back** the change. `api` drops off the non-compliant list, but `db` remains — its own CVE score (8.4) still exceeds the threshold, and it's still transitively exposed.

---

## Step 6: Explain a Decision

**Cognitive Pillar: Explainable Decisions** — trace exactly why the engine reached a conclusion.

Why is `db` flagged as non-compliant?

```python
out = session.locy(RULES + "EXPLAIN RULE non_compliant WHERE s.name = 'db'")

def show(node, depth=0):
    facts = ", ".join(v.properties["name"] for _, v in sorted(node["bindings"].items()))
    print("  " * depth + f"{node['rule']}({facts})")
    for child in node["children"]:
        show(child, depth + 1)

for proof in out.command_results[0].tree["children"]:
    show(proof)
```

```
non_compliant(db)
  vulnerable(db)
  exposed(db)
    depends_on(api, db)
      depends_on(worker, db)
```

The engine returns a derivation tree showing the complete chain of reasoning:

- **non_compliant(db)** holds because:
    - **vulnerable(db)** — `db.cve_score = 8.4 ≥ 7.0`
    - **exposed(db)** — `public` EXPOSES `api`, `api` depends on `worker`, `worker` depends on `db`

This isn't a log or a confidence score — it's a formal proof trace. Every step is a rule application you can inspect and audit.

---

## Step 7: Find a Fix

**Cognitive Pillar: Explainable Decisions** — abductive reasoning searches backward from a desired outcome.

Instead of asking *why is `db` flagged?*, ask *what change would make `db` compliant?*

```python
out = session.locy(RULES + "ABDUCE NOT non_compliant WHERE s.name = 'db'")
abduce = out.command_results[0]

done = set()
for candidate in abduce.modifications:
    change = candidate["modification"]
    if not candidate["validated"]:
        continue  # tried, but it does not reach the goal
    if change["type"] == "change_property":
        text = f"set {change['property']} of vertex {change['vid']} to {change['new_value']}"
    else:
        text = f"remove {change['edge_type']} from vertex {change['source_vid']} to {change['target_vid']}"
    if text not in done:  # one change can be found through several rules
        done.add(text)
        print(candidate["cost"], text)
```

```
0.5 set cve_score of vertex 3 to 0.0
1.0 remove EXPOSES from vertex 0 to 1
1.0 remove DEPENDS_ON from vertex 1 to 2
1.0 remove DEPENDS_ON from vertex 2 to 3
```

The result is a list of **alternatives**: each entry is one change that is enough on its own, and the engine has tried each on the graph and rolled it back. Those that reach the goal come first, cheapest first. Entries with `validated` false are changes it considered that do **not** reach the goal, such as patching `api`, so filter on that field. `0.0` stands for a value that fails the condition; any score below 7.0 does.

Vertex 3 is `db`. The ids can differ in your store.

---

## The Whole Script

??? example "All steps in one file"

    It uses a temporary database, so it can run any number of times, also while the session above is open.

    <!-- doc-run: fresh -->
    ```python
    import uni_db

    db = uni_db.Uni.temporary()

    db.schema() \
        .label("Internet") \
            .property("name", "string") \
            .done() \
        .label("Service") \
            .property("name", "string") \
            .property_nullable("cve_score", "float") \
            .done() \
        .label("Advisory") \
            .property("text", "string") \
            .index("text", "fulltext") \
            .done() \
        .edge_type("EXPOSES", ["Internet"], ["Service"]).done() \
        .edge_type("DEPENDS_ON", ["Service"], ["Service"]).done() \
        .edge_type("AFFECTS", ["Advisory"], ["Service"]).done() \
        .apply()

    session = db.session()

    with session.tx() as tx:
        tx.execute("""
            CREATE (public:Internet {name: 'public'}),
                   (api:Service {name: 'api', cve_score: 9.1}),
                   (worker:Service {name: 'worker', cve_score: 4.0}),
                   (store:Service {name: 'db', cve_score: 8.4}),
                   (public)-[:EXPOSES]->(api),
                   (api)-[:DEPENDS_ON]->(worker),
                   (worker)-[:DEPENDS_ON]->(store),
                   (:Advisory {text: 'Remote code execution in the request parser'})
                       -[:AFFECTS]->(api),
                   (:Advisory {text: 'SQL injection in the query builder'})
                       -[:AFFECTS]->(store)
        """)
        tx.commit()

    RULES = r'''
    CREATE RULE depends_on AS
    MATCH (a:Service)-[:DEPENDS_ON]->(b:Service)
    YIELD KEY a, KEY b

    CREATE RULE depends_on AS
    MATCH (a:Service)-[:DEPENDS_ON]->(mid:Service)
    WHERE mid IS depends_on TO b
    YIELD KEY a, KEY b

    CREATE RULE exposed AS
    MATCH (i:Internet)-[:EXPOSES]->(s:Service)
    YIELD KEY s

    CREATE RULE exposed AS
    MATCH (i:Internet)-[:EXPOSES]->(entry:Service)
    WHERE entry IS depends_on TO s
    YIELD KEY s

    CREATE RULE vulnerable AS
    MATCH (s:Service)
    WHERE s.cve_score >= 7.0
    YIELD KEY s

    CREATE RULE non_compliant AS
    MATCH (s:Service)
    WHERE s IS vulnerable, s IS exposed
    YIELD KEY s
    '''

    # What is non-compliant?
    out = session.locy(RULES + "QUERY non_compliant RETURN s.name AS service")
    print("non-compliant:", [row["service"] for row in out.command_results[0].rows])

    # What if api were patched?
    out = session.locy(RULES + r'''
    ASSUME {
      MATCH (s:Service {name: 'api'})
      SET s.cve_score = 3.0
    } THEN {
      QUERY non_compliant RETURN s.name AS service
    }
    ''')
    print("with api patched:", [row["service"] for row in out.command_results[0].rows])

    # Why is db flagged?
    out = session.locy(RULES + "EXPLAIN RULE non_compliant WHERE s.name = 'db'")

    def show(node, depth=0):
        facts = ", ".join(v.properties["name"] for _, v in sorted(node["bindings"].items()))
        print("  " * depth + f"{node['rule']}({facts})")
        for child in node["children"]:
            show(child, depth + 1)

    for proof in out.command_results[0].tree["children"]:
        show(proof)

    # What would fix db?
    out = session.locy(RULES + "ABDUCE NOT non_compliant WHERE s.name = 'db'")
    abduce = out.command_results[0]

    done = set()
    for candidate in abduce.modifications:
        change = candidate["modification"]
        if not candidate["validated"]:
            continue  # tried, but it does not reach the goal
        if change["type"] == "change_property":
            text = f"set {change['property']} of vertex {change['vid']} to {change['new_value']}"
        else:
            text = f"remove {change['edge_type']} from vertex {change['source_vid']} to {change['target_vid']}"
        if text not in done:  # one change can be found through several rules
            done.add(text)
            print(candidate["cost"], text)
    ```

---

## What's Next

You've touched all five cognitive pillars:

| Step | Pillar | What you did |
|------|--------|--------------|
| 1 | Structured Memory | Built a typed property graph as your agent's world model |
| 2 | Structured Memory | Pattern-matched over the graph to find related entities |
| 3 | Associative Recall | Searched text by relevance and followed the hits into the graph |
| 4 | Domain Physics | Encoded transitive exposure and compliance rules in Locy |
| 5 | Mental Simulation | Tested a hypothetical patch without modifying real data |
| 6–7 | Explainable Decisions | Traced why `db` was flagged, then listed the changes that would fix it |

### Dive Deeper

| Topic | Link |
|-------|------|
| Rust and Python APIs | [Programming Guide](programming-guide.md) |
| Locy rule syntax | [Locy Language Guide](../locy/language-guide.md) |
| ASSUME, EXPLAIN, ABDUCE | [Advanced Reasoning](../locy/advanced/derive-assume-abduce.md) |
| CLI commands | [CLI Reference](cli-reference.md) |
| Full compliance example | [Compliance Remediation Notebook](../examples/python/locy_compliance_remediation.ipynb) |
| Full exposure twin example | [Cyber Exposure Twin Notebook](../examples/python/locy_cyber_exposure_twin.ipynb) |
| Industry use cases | [Use Cases](../locy/use-cases.md) |

---

## Troubleshooting

**A query returns `null` or no rows** — Names are case-sensitive, and an unknown name is not an error: `s.CVE_Score` reads as `null`, and `MATCH (n:service)` matches nothing. Check the spelling against the schema with `db.schema().current()`.

**`UniStoreLockedError` / `StoreLocked`** — Another process, or another `db` object in this one, has the store open. Close it with `db.shutdown()`.

**A write fails with `NOT NULL`** — The property was declared with `.property()` or `.vector()`, which require a value. Supply it, or declare the property with `.property_nullable()`.

**`No module named 'uni_db'`** — Install the Python package: `pip install uni-db`. The package is `uni-db`; the module is `uni_db`.

**The CLI finds no rows** — Pass `--path ./security-quickstart` to every CLI command. Without it, the CLI opens `./storage`, creating an empty database there if none exists.
