# Programmability

You can extend a database from Cypher alone: declare functions, procedures, aggregates and triggers, process large data in batches, run jobs on a schedule, and return nodes that are not stored. Session templates and credentials set up what a session starts with and what it may do.

What you declare is stored in the database and is there again when you reopen it. For extensions in Rust, WASM, Rhai or Python, see [Plugins](../plugins/index.md).

<!-- doc-run: cypher -->

## What It Provides

| | Use it to |
|---|---|
| [Functions](#functions) | Give a formula a name |
| [Procedures](#procedures) | Give a query a name and parameters |
| [Aggregates](#aggregates) | Fold the rows of a group your own way |
| [Triggers](#triggers) | Run a statement after a matching commit |
| [Batches](#large-changes-in-batches) | Change many rows without one huge transaction |
| [Scheduled jobs](#scheduled-jobs) | Run maintenance at a time or an interval |
| [Virtual nodes and edges](#virtual-nodes-and-edges) | Return graph-shaped results that are not stored |
| [Session templates](#session-templates) | Open many sessions with the same settings |
| [Sessions with credentials](#sessions-with-credentials) | Tie a session to a user and their rights (Rust) |

The [procedure reference](../reference/procedures.md#declared-plugins) lists every argument and column.

## Setup

The examples on this page use this data. The Cypher ones run in a transaction, as every declaration is a write:

```python
import uni_db

db = uni_db.Uni.in_memory()
session = db.session()

with session.tx() as tx:
    tx.execute("CREATE LABEL Person (name STRING, age INT, city STRING)")
    tx.execute("""
        CREATE (:Person {name: 'Ada', age: 36, city: 'London'}),
               (:Person {name: 'Bob', age: 17, city: 'London'}),
               (:Person {name: 'Cleo', age: 52, city: 'Paris'})
    """)
    tx.commit()
```

## Functions

`uni.plugin.declareFunction(name, body, return_type, arg_names_json)` declares a function. Its body is an expression that reads the arguments as `$name`:

```cypher
CALL uni.plugin.declareFunction('mycorp.vat', '$price * (1 + $rate)', 'float', '["price", "rate"]')

RETURN mycorp.vat(100, 0.2) AS gross
```

From Python, a declaration is a call in a transaction. `session.query()` is read-only and refuses it:

```python
with session.tx() as tx:
    tx.execute(
        "CALL uni.plugin.declareFunction('mycorp.greet', $body, 'string', $names)",
        params={"body": "'Hello, ' + $name", "names": '["name"]'},
    )
    tx.commit()

rows = session.query("MATCH (p:Person) RETURN mycorp.greet(p.name) AS text ORDER BY text")
print([row["text"] for row in rows])  # ['Hello, Ada', 'Hello, Bob', 'Hello, Cleo']
```

- The return type is `string`, `int`, `float` or `bool`.
- The result of a null follows from the body, so `mycorp.vat(null, 0.2)` is null.
- A wrong number of arguments is an error before the statement runs.
- A body can call the [built-in functions](../reference/functions.md), but no other declared function. It cannot read the graph; use a procedure for that.

## Procedures

`uni.plugin.declareProcedure(name, body, mode, yield_json, deps_json, arg_names_json)` declares a query with parameters. Every declared procedure yields one column, `row_json`: a row of the body as JSON text. (`yield_json` is kept for the record only.)

```cypher
CALL uni.plugin.declareProcedure(
  'mycorp.adults',
  'MATCH (p:Person) WHERE p.age >= $min RETURN p.name AS name, p.age AS age ORDER BY age',
  'READ',
  '[["name", "string"], ["age", "int"]]',
  '[]',
  '["min"]'
)

CALL mycorp.adults(18) YIELD row_json RETURN row_json
```

```python
import json

rows = session.query("CALL mycorp.adults(18) YIELD row_json RETURN row_json")
print([json.loads(row["row_json"]) for row in rows])
```

The mode says what the body may do. A body that writes in mode `READ` is refused. A procedure of mode `WRITE` can be called only by a session whose principal has the capability `ProcedureWrites`, which is given in Rust with `Session::with_principal` or by an [authentication provider](#sessions-with-credentials); a Python session has none. The body runs with the rights of the caller, see [Declared procedures, functions and triggers](../plugins/trust-and-capabilities.md#declared-procedures-functions-and-triggers).

## Aggregates

`uni.plugin.declareAggregate(name, init, update, finalize, return_type, arg_names_json)` declares an aggregate by three expressions. `$state` starts as the value of `init`; `update` gives the next state for each row; `finalize` turns the last state into the result:

```cypher
CALL uni.plugin.declareAggregate(
  'mycorp.product', '1.0', '$state * $x', '$state', 'float', '["x"]'
)

UNWIND [2, 3, 4] AS n
RETURN mycorp.product(n) AS product
```

It groups like `sum` does. Two things differ from the built-in aggregates: a null reaches `update`, so here one null makes the product null (write `coalesce($x, 1.0)` to leave nulls out), and over no rows the result is that of `init`.

## Triggers

`uni.plugin.declareTrigger(name, event_filter, body)` runs a statement after each commit that matches the filter:

```cypher
CALL uni.plugin.declareTrigger(
  'mycorp.audit',
  'CREATE ON :Person WHEN n.age >= 18',
  'CREATE (:AuditLog {person: $vid})'
)
```

[Triggers & CDC](triggers-cdc.md#cypher-uniplugindeclaretrigger) has the filter grammar, the parameters a body receives, and the triggers written in Rust, which can also refuse a commit.

## Listing, Replacing and Dropping

```cypher
CALL uni.plugin.listDeclared() YIELD qname, kind, declared_by, active
RETURN qname, kind, declared_by, active

CALL uni.plugin.dropDeclared('mycorp.audit') YIELD removed RETURN removed
```

- Declaring a name again replaces it. A name that differs only in case is refused.
- `dropDeclared` yields `false` if there is no such name. It is refused while another declaration names this one in its `deps_json`.
- A declaration belongs to its transaction: a rollback undoes it.
- Names under `uni.`, those of built-in functions and those of loaded plugins cannot be declared.

## Large Changes in Batches

One transaction that changes millions of rows holds all of them in memory. `uni.periodic.iterate(query, mutating_query, options_json)` reads the rows of the first query and runs the second for them, in batches with a transaction each:

```cypher
CALL uni.periodic.iterate(
  'MATCH (p:Person) RETURN p',
  'SET p.senior = p.age >= $limit',
  '{"batchSize": 2, "params": {"limit": 50}}'
)
YIELD batches, total
RETURN batches, total
```

The columns of the first query are variables of the second. The options are `batchSize` (default 1000) and `params`; give `'{}'` for the defaults. The first query must not write.

Each batch is committed on its own, so a rollback of the statement that called `iterate` does not undo them. If a batch fails, it is rolled back, the ones before it stay, the ones after it do not run, and the error says how far it came: `batch 2 of 2 failed ... after 1 batch(es) committed (2 of 4 driver rows)`. Write the second query so that a second run does no harm, for example with `MERGE`.

`uni.periodic.submit(statement)` runs one writing statement in a transaction of its own and returns when it is done:

```cypher
CALL uni.periodic.submit('CREATE (:Note {text: "kept, whatever the caller does"})')
YIELD submitted
RETURN submitted
```

Both run with the rights of the caller.

## Scheduled Jobs

`uni.periodic.schedule(job, kind, argument)` runs a job at an interval or a time. A job is code that Uni or a plugin provides, not a Cypher statement. None is scheduled until you do it.

```cypher
CALL uni.periodic.schedule('uni.system.compaction', 'cron', '0 0 3 * * *') YIELD registered
RETURN registered

CALL uni.periodic.schedule('uni.system.statistics_refresh', 'periodic', '3600') YIELD registered
RETURN registered

CALL uni.periodic.list() YIELD qname, status, consecutive_failures, last_error
RETURN qname, status, consecutive_failures, last_error

CALL uni.periodic.cancel('uni.system.compaction') YIELD cancelled
RETURN cancelled
```

| `kind` | `argument` |
|---|---|
| `'periodic'` | Seconds between runs, above 0, as text |
| `'cron'` | A cron expression of six fields, **seconds first**: `'0 0 3 * * *'` is 03:00 every day. The usual five fields are refused. |
| `'manual'` | Not used, give `''`. The job runs once, within about a second. Schedule it again to run it again. |

| Job | What it does |
|---|---|
| `uni.system.compaction` | Merges the storage files, as `VACUUM` does |
| `uni.system.statistics_refresh` | Counts labels and relationship types again |
| `uni.system.ttl_sweep` | Deletes the nodes whose `__ttl` has passed, with their relationships |

A schedule is stored with the database and goes on after a reopen; a run that was missed meanwhile happens soon after the open. `consecutive_failures` tells you of a job that does not succeed, and `last_error` why its last run failed. The reason is not stored: it is `null` after a reopen, until the job fails again. In Rust, `Uni::periodic_schedule`, `periodic_cancel` and `periodic_list` do the same, and a plugin adds jobs of its own as a `BackgroundJobProvider` ([Authoring (Rust)](../plugins/authoring-rust.md)).

### Nodes that expire

Give a node a property `__ttl`, the time it expires as an integer of **milliseconds since 1970**, and schedule `uni.system.ttl_sweep`. Any label can have it. Do not declare it: the schema refuses names that start with `_`.

```cypher
CREATE (:Visit {page: '/home', __ttl: datetime().epochMillis + 3600000})
```

```cypher
CALL uni.periodic.schedule('uni.system.ttl_sweep', 'periodic', '60') YIELD registered
RETURN registered
```

Queries see the node until a sweep deletes it. A node without `__ttl`, or with one that is not a number (a datetime, for example), is never deleted.

## Virtual Nodes and Edges

`uni.create.vNode(labels, props)` and `uni.create.vEdge(source_id, type, props, target_id)` make a node or a relationship that exists only in the answer. Use them to hand a summary to a program that draws graphs:

```cypher
MATCH (p:Person)
WITH p.city AS city, count(*) AS people
CALL uni.create.vNode(['City'], {name: city, people: people}) YIELD node
RETURN node, node.name AS city, node.people AS people

MATCH (a:Person {name: 'Ada'}), (c:Person {name: 'Cleo'})
CALL uni.create.vEdge(id(a), 'OLDER_BY', {years: c.age - a.age}, id(c)) YIELD edge
RETURN type(edge) AS type, edge.years AS years
```

`labels()`, `type()` and property access work on them. `id()` of one is negative, no `MATCH` finds them, and a write to one is an error (`UniEphemeralWriteError`). The ends of a virtual edge can be stored or virtual nodes.

## Session Templates

A template keeps what new sessions have in common: parameters, Locy rules, timeouts and, in Rust, hooks. The rules are compiled once, when the template is built.

=== "Python"
    ```python
    template = (
        db.session_template()
        .param("min_age", 18)
        .rules("CREATE RULE adult AS MATCH (p:Person) WHERE p.age >= 18 YIELD KEY p")
        .query_timeout(30.0)         # seconds
        .transaction_timeout(60.0)
        .build()
    )

    worker = template.create()
    rows = worker.query("MATCH (p:Person) WHERE p.age >= $session.min_age RETURN p.name AS name")
    print([row["name"] for row in rows])

    result = worker.locy("QUERY adult RETURN p.name AS name")
    print(result.command_results[0].rows)
    ```

=== "Rust"
    ```rust
    use std::time::Duration;

    let template = db
        .session_template()
        .param("min_age", 18)
        .rules("CREATE RULE adult AS MATCH (p:Person) WHERE p.age >= 18 YIELD KEY p")?
        .query_timeout(Duration::from_secs(30))
        .transaction_timeout(Duration::from_secs(60))
        .build()?;

    let worker = template.create();
    let rows = worker
        .query("MATCH (p:Person) WHERE p.age >= $session.min_age RETURN p.name AS name")
        .await?;
    ```

Parameters of a session are read as `$session.name`, see [Session Variables](../guides/cypher-querying.md#session-variables).

## Sessions with Credentials

In Rust, a session can be opened for a user. `Uni::session_with_credentials` asks the registered authentication providers, in the order of registration, and the session carries the `Principal` that one of them returns: an id, groups and capabilities. Policies then decide what that principal may do, see [Authorizing statements](../plugins/trust-and-capabilities.md#authorizing-statements).

No provider is registered by default. You write one for your own source of users; the traits are in the crate `uni-plugin`, which you add at the version of `uni-db`:

```rust
use std::sync::Arc;

use uni_db::{Credentials, Uni};
use uni_plugin::traits::connector::{AuthError, AuthProvider, Principal};
use uni_plugin::{Capability, CapabilitySet, PluginId, PluginRegistrar};

struct TokenAuth;

impl AuthProvider for TokenAuth {
    fn scheme(&self) -> &str {
        "bearer"
    }

    fn authenticate(&self, credentials: &Credentials) -> Result<Principal, AuthError> {
        match credentials {
            // `user_of` is yours: verify the token and look the user up.
            Credentials::Bearer(token) => match user_of(token) {
                Some(id) => Ok(Principal {
                    id,
                    groups: vec!["analysts".to_owned()],
                    capabilities: CapabilitySet::default(),
                }),
                None => Err(AuthError("unknown token".to_owned())),
            },
            _ => Err(AuthError("only bearer tokens".to_owned())),
        }
    }
}

let db = Uni::open("./my_db").build().await?;

let grants = CapabilitySet::from_iter_of([Capability::Auth]);
let mut registrar =
    PluginRegistrar::new(PluginId::new("token-auth"), &grants, db.plugin_registry());
registrar.auth_provider(Arc::new(TokenAuth))?;
registrar.commit_to_registry()?;

let session = db.session_with_credentials(Credentials::Bearer(token))?;
println!("{:?}", session.principal());
```

`Credentials` is `Basic { username, password }`, `Bearer(String)` or `MtlsCert(Vec<u8>)`. If no provider takes the credentials, the call fails with `UniError::AuthenticationFailed`. A plain `db.session()` has no principal and is not refused by itself: a server should open every session of a user with credentials. The `BasicAuthProvider` of the crate `uni-plugin-builtin` is a sample with an unsalted hash; do not use it in production.

## When To Use

Declare in Cypher what is short and belongs to the data: a formula, a report, an audit trail. Write a [plugin](../plugins/index.md) when you need speed, a library, or a language other than Cypher, and [Locy](../locy/index.md) when the logic is a set of rules.
