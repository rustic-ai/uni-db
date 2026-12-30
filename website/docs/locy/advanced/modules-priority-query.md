# Advanced: Modules, PRIORITY, QUERY

## Modules

`MODULE` gives a program's rules a namespace. Each rule is stored under its
qualified name (`acme.compliance.control` in `.derived`), and inside the
program it can be referenced by its short or its fully qualified name:

```locy
MODULE acme.compliance
CREATE RULE control AS MATCH (a)-[:OWNS]->(b) YIELD KEY a, KEY b
QUERY acme.compliance.control RETURN b
```

`USE` imports rules from a module registered with `rules().register`:
`USE acme.compliance` imports all of its rules under their short names, and
`USE acme.compliance { control }` only the listed ones.

```python
import uni_db

db = uni_db.Uni.temporary()

db.rules().register("""
MODULE acme.compliance
CREATE RULE control AS MATCH (a:Company)-[:OWNS]->(b:Company) YIELD KEY a, KEY b
""")

result = db.session().locy("""
USE acme.compliance { control }
CREATE RULE controller AS
  MATCH (a:Company)-[:OWNS]->(b:Company) WHERE (a, b) IS control YIELD KEY a
QUERY controller RETURN a.name AS name
""")
```

A module may build on another. Register the lower one first:

```python
db.rules().register("""
MODULE acme.audit
USE acme.compliance { control }

CREATE RULE chain AS
MATCH (a:Company)-[:OWNS]->(b:Company)
WHERE a IS control TO b
YIELD KEY a, KEY b

CREATE RULE chain AS
MATCH (a:Company)-[:OWNS]->(mid:Company)
WHERE mid IS chain TO b
YIELD KEY a, KEY b
""")

result = db.session().locy("""
USE acme.audit { chain }
QUERY chain RETURN a.name AS owner, b.name AS owned
""")
```

An unregistered module fails to compile with `ModuleNotFound`, and a listed rule
the module does not define with `ImportNotFound`. A program sees the modules of
the registry it runs against: those registered on the database, plus, for a
session, those registered on it. A registered program may itself `USE` a module
registered before it, and the module map is rebuilt from the registered sources
when the database reopens.

## Registered Rules

A registered rule is known to every program without being repeated in it. There are three
registries, and a rule registered in one is seen by what comes after it:

| Registry | Lives | Seen by |
|---|---|---|
| `db.rules()` | in the database, also after it is reopened | sessions created later |
| `session.rules()` | with the session | its programs and the transactions begun later |
| `tx.rules()` | with the transaction | the programs of the transaction |

```python
session = db.session()
session.rules().register("""
CREATE RULE owns AS MATCH (a:Company)-[:OWNS]->(b:Company) YIELD KEY a, KEY b
""")

print(session.rules().list())               # sorted names
print(session.rules().get("owns"))          # name, number of clauses, recursive or not
session.locy("QUERY owns RETURN a.name AS owner")
session.rules().remove("owns")              # True if it was there
```

- `register` takes a program of rules. Registering the same rule again changes nothing.
- `remove` is refused while another registered rule refers to the rule, or when the rule was
  registered in one program together with others: a program is kept or dropped as a whole.
- `clear()` removes all rules, `count()` counts them. In Rust, and with `AsyncUni`, the calls that
  change `db.rules()` are awaited.

## PRIORITY

Priority resolves competing clauses for the same rule relation. For each KEY
group, only the rows from the clauses with the **highest** priority number that
produced a row for that key are kept; clauses of equal priority both contribute.
A rule that refers to itself cannot have one (`PriorityInRecursion`): give the priority to
a rule that reads it.
If one clause of a rule has a `PRIORITY`, every clause must (`MixedPriority`
otherwise). The number is an integer and may be negative.

```locy
CREATE RULE classify PRIORITY 2 AS MATCH (n) WHERE n.risk > 0.8 YIELD KEY n, 'high' AS level
CREATE RULE classify PRIORITY 1 AS MATCH (n) YIELD KEY n, 'normal' AS level
```

A node with `risk > 0.8` is matched by both clauses and keeps `'high'`; every
other node keeps `'normal'`.

## QUERY

`QUERY` reads a rule's facts as the fixpoint derived them, then filters and
projects them. Ahead of the program's first write command it returns exactly
what `.derived` holds for that rule; after a `DERIVE` or a Cypher write it reads
the facts derived again in the state that write left (see
[Commands run in sequence](../rule-semantics.md#commands-run-in-sequence)).

```locy
QUERY classify WHERE n.name = 'service-a' RETURN level
```

## Evaluation

Locy evaluates bottom-up: every rule is derived to its fixpoint before the
first command runs (and again, incrementally, after a command writes). A
`QUERY ... WHERE` that pins a node KEY column of its rule is the exception:
by default it derives only what that goal can reach. Any other `WHERE`
filters the derived facts and does not narrow what is derived; to derive less
there, constrain the rule itself (a `WHERE` in its body, or a `REQUIRE`).

### Goal-directed QUERY

A `QUERY` whose `WHERE` pins a node KEY column derives only what that goal
can reach (the magic-sets rewrite). This is the default,
`LocyConfig.goal_directed = GoalDirected::Auto` (from Python, `"auto"`):

```locy
CREATE RULE reach AS MATCH (a:E)-[:T]->(b:E) YIELD KEY a, KEY b
CREATE RULE reach AS MATCH (a:E)-[:T]->(m:E) WHERE m IS reach TO b YIELD KEY a, KEY b
QUERY reach WHERE a.uid = $start RETURN b.uid
```

On 100 chains of 20 nodes this derives the 19 + 190 facts of the start's
chain instead of all 19,000.

- A conjunct binds when it is `key.prop = value` or `key.prop IN [...]`, with
  `key` a node KEY column and the value a string, integer, boolean or a
  parameter holding one. Everything else stays a filter, and the whole `WHERE`
  still applies, so answers never change.
- Recursive FOLD / BEST BY / REQUIRE, ALONG, PROB, PRIORITY, generators and
  models fall back to full evaluation. `EXPLAIN RULE`, `DERIVE`, `ABDUCE` and
  commands inside `ASSUME` are always fully evaluated.
- `.derived` is unchanged. A rule only rewritten goals needed is not
  evaluated; it is derived the first time `.derived` is read (Rust:
  `result.derived_rules().await` or `result.derived_rule(name).await`), against
  the snapshot the evaluation read — a commit in between does not reach it —
  under the same limits, and cached. The first read can therefore fail (a
  timeout, say); nothing is cached then and the next read tries again.
  `result.lazily_derived_rules()` names the rules left out.
- Where that could not give exactly what full evaluation gives, `Auto`
  evaluates in full: a program with a write command (`DERIVE`, a Cypher
  write), one with `EXPLAIN RULE`, and every evaluation inside a transaction
  (`tx.locy`), whose state cannot outlive the call. A rule left out of an
  evaluation cut short (`allow_partial`) is listed in `incomplete.skipped_rules`
  and not derived later.
- `On` leaves such rules out of `.derived` instead (never partial), and
  `GoalDirected::Shadow` evaluates every rule while answering from the
  rewrite; it costs more than `Off` and is meant for verification. `Off`
  evaluates every rule in full.
