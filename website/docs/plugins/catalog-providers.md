# Catalog providers

A catalog provider serves **labels** and **relationship types** from a table of your own: a
file, a service, another database. Queries match them like stored ones. Nothing is copied,
and nothing can be written through them.

Providers are native Rust plugins; no other loader can author them. They are part of the
process, so register them each time the database is opened. If you have not written a native
plugin yet, start with [Authoring native (Rust) plugins](authoring-rust.md).

## The traits

Both are in `uni_plugin::traits::catalog`.

| `CatalogProvider` | |
| --- | --- |
| `name()` | The provider's name, for messages. |
| `resolve_label(label)` | The table of a label, or `None` if the provider does not serve it. |
| `resolve_edge_type(name)` | The same for a relationship type. |
| `list_labels()`, `list_edge_types()` | What the provider serves, with a description. The engine does not call them. |

| `CatalogTable` | |
| --- | --- |
| `schema()` | The Arrow schema. A column is a property of its name and type. |
| `scan(projection, filters, limit)` | All rows, as a stream of record batches. |
| `statistics()` | Optional; the default is `None`. |

`resolve_*` is called with whatever name a statement uses and has not been declared, also
one that is being written. Answer from memory, and compare the name exactly: case matters.

## A provider

This plugin serves weather stations, and says which station is near which city. The cities
are stored in the database.

```toml
[dependencies]
uni-db = "<uni-db version>"
uni-plugin = "<uni-db version>"
arrow-array = "58"
arrow-schema = "58"
datafusion = "54"
```

```rust
use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};

use arrow_array::RecordBatch;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::logical_expr::Expr;
use uni_plugin::adapter_common::batch_builder::batch_into_stream;
use uni_plugin::traits::catalog::{
    CatalogEdgeType, CatalogLabel, CatalogProvider, CatalogTable,
};
use uni_plugin::{
    AbiRange, Capability, CapabilitySet, Determinism, FnError, Plugin, PluginError, PluginId,
    PluginManifest, PluginRegistrar, ProvidedSurfaces, Scope, SideEffects,
};

/// A table in memory whose rows can be replaced.
pub struct Table {
    rows: RwLock<RecordBatch>,
}

impl Table {
    fn new(fields: Vec<Field>) -> Arc<Self> {
        let schema = Arc::new(Schema::new(fields));
        Arc::new(Self {
            rows: RwLock::new(RecordBatch::new_empty(schema)),
        })
    }

    pub fn replace(&self, rows: RecordBatch) {
        *self.rows.write().expect("no writer panics") = rows;
    }
}

impl CatalogTable for Table {
    fn schema(&self) -> SchemaRef {
        self.rows.read().expect("no writer panics").schema()
    }

    fn scan(
        &self,
        _projection: Option<&[usize]>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> Result<SendableRecordBatchStream, FnError> {
        // Every row, in the same order each time: the position is the id.
        let rows = self.rows.read().expect("no writer panics").clone();
        Ok(batch_into_stream(rows))
    }
}

/// Serves the label `Station` and the relationship type `NEAR`.
pub struct Weather {
    pub stations: Arc<Table>,
    pub near: Arc<Table>,
}

impl Weather {
    pub fn new() -> Self {
        Self {
            stations: Table::new(vec![
                Field::new("code", DataType::Utf8, false),
                Field::new("celsius", DataType::Float64, true),
            ]),
            near: Table::new(vec![
                Field::new("src_id", DataType::UInt64, false),
                Field::new("dst_id", DataType::UInt64, false),
                Field::new("km", DataType::Float64, true),
            ]),
        }
    }
}

impl CatalogProvider for Weather {
    fn name(&self) -> &str {
        "weather"
    }

    fn list_labels(&self) -> Result<Vec<CatalogLabel>, FnError> {
        Ok(vec![CatalogLabel {
            name: "Station".into(),
            doc: "A weather station.".to_owned(),
        }])
    }

    fn list_edge_types(&self) -> Result<Vec<CatalogEdgeType>, FnError> {
        Ok(vec![CatalogEdgeType {
            name: "NEAR".into(),
            doc: "From a city to a station.".to_owned(),
        }])
    }

    fn resolve_label(&self, label: &str) -> Option<Arc<dyn CatalogTable>> {
        (label == "Station").then(|| Arc::clone(&self.stations) as Arc<dyn CatalogTable>)
    }

    fn resolve_edge_type(&self, name: &str) -> Option<Arc<dyn CatalogTable>> {
        (name == "NEAR").then(|| Arc::clone(&self.near) as Arc<dyn CatalogTable>)
    }
}

/// The plugin that registers the provider.
pub struct WeatherPlugin {
    manifest: PluginManifest,
    weather: Arc<Weather>,
}

impl WeatherPlugin {
    pub fn new(weather: Arc<Weather>) -> Result<Self, PluginError> {
        Ok(Self {
            manifest: PluginManifest {
                id: PluginId::new("ai.example.weather"),
                version: "0.1.0".parse().expect("a version"),
                abi: AbiRange::parse("^1")?,
                depends_on: vec![],
                capabilities: CapabilitySet::from_iter_of([Capability::Catalog]),
                determinism: Determinism::Pure,
                side_effects: SideEffects::ReadOnly,
                scope: Scope::Instance,
                hash: None,
                signature: None,
                provides: ProvidedSurfaces::default(),
                docs: "Weather stations.".to_owned(),
                metadata: BTreeMap::new(),
            },
            weather,
        })
    }
}

impl Plugin for WeatherPlugin {
    fn manifest(&self) -> &PluginManifest {
        &self.manifest
    }

    fn register(&self, r: &mut PluginRegistrar<'_>) -> Result<(), PluginError> {
        r.catalog(Arc::clone(&self.weather) as Arc<dyn CatalogProvider>)?;
        Ok(())
    }
}
```

The application registers it, fills the stations, and then the relationships, whose ends are
node ids that it reads from the database:

```rust
use arrow_array::{Float64Array, StringArray, UInt64Array};

let db = Uni::temporary().build().await?;
let session = db.session();
let tx = session.tx().await?;
tx.execute("CREATE (:City {name: 'Bergen'})").await?;
tx.commit().await?;

let weather = Arc::new(Weather::new());
db.add_plugin(WeatherPlugin::new(Arc::clone(&weather))?)?;

weather.stations.replace(RecordBatch::try_new(
    weather.stations.schema(),
    vec![
        Arc::new(StringArray::from(vec!["FLO", "OSL"])),
        Arc::new(Float64Array::from(vec![Some(7.5), None])),
    ],
)?);

// An id of a served node is negative as an `i64`: read it back as a `u64`.
let bergen = session
    .query("MATCH (c:City {name: 'Bergen'}) RETURN id(c) AS id")
    .await?
    .rows()[0]
    .get::<i64>("id")? as u64;
let station = session
    .query("MATCH (s:Station {code: 'FLO'}) RETURN id(s) AS id")
    .await?
    .rows()[0]
    .get::<i64>("id")? as u64;

weather.near.replace(RecordBatch::try_new(
    weather.near.schema(),
    vec![
        Arc::new(UInt64Array::from(vec![bergen])),
        Arc::new(UInt64Array::from(vec![station])),
        Arc::new(Float64Array::from(vec![1.2])),
    ],
)?);

let rows = session
    .query(
        "MATCH (c:City)-[r:NEAR]->(s:Station) \
         RETURN c.name AS city, s.code AS station, r.km AS km",
    )
    .await?;
// Bergen, FLO, 1.2
```

## Rules for the rows

### The position of a row is its id

| | Id |
| --- | --- |
| A node | the label's number, shifted left by 48 bits, plus the position of its row in the scan |
| A relationship | the type's number, shifted left by 32 bits, plus the position of its row |

- **Return the same rows in the same order in every scan of a statement.** One statement may
  scan a table several times: for the nodes, for the ends of relationships, for a path. If
  the order changes in between, relationships join the wrong nodes. Sort by a key when the
  source has no order of its own, and give one statement one state of the source.
- **Do not store these ids.** The number of a label is handed out when a statement first uses
  it, so it can differ in the next process, and a row that is inserted moves all that follow.
  Keep a key of your own as a property.
- As an integer, the id of a served node is **negative**, because the numbers of served labels
  use the highest bits. Convert it to `u64`, and use `UInt64` for a column that holds one.
- A database serves at most 255 labels and 255 relationship types.

### Filters are the engine's work

The engine evaluates every `WHERE` and every property map over the rows it got. For a node or
a relationship it calls `scan` with no filters and no limit, and needs every row: a table that
left rows out would move the others to other ids. Ignore both arguments.

`projection` names the columns a query reads, by position in `schema()`; `None` is all of them.
You may ignore it too. A narrower batch has to keep the names of the columns.

### Columns

- A property that the table has no column for is null.
- A column whose name starts with `_` or contains `._` is refused.
- The schema of a table does not change while it is served.
- `resolve_*` is asked when a statement is planned. For data that changes, return the same
  table and change what is behind it, as `Table::replace` does.

### The ends of a relationship

A relationship type needs the columns `src_id` and `dst_id`, of type `UInt64`, `Int64` or
`UInt32`. Each holds the id of a node, stored or served. They are not properties of the
relationship; every other column is.

- A null is an error: a relationship has two ends.
- A negative number in an `Int64` column is an error. That is how the id of a served node looks
  there, so use `UInt64`.
- An id that names no node gives no relationship.

## What queries can do

A served relationship type works in **one step**, like a stored one: in either direction or
without one, beside stored types (`[:KNOWS|NEAR]`), with a property map, with both ends already
bound, in `OPTIONAL MATCH`, in pattern comprehensions, in conditions on a pattern
(`WHERE (c)-[:NEAR]->()`, `COUNT { }`), and in a named path. No relationship is used twice in a pattern.

Name what you want from a provider. A pattern that names nothing reads stored data only:

| Pattern | Reads |
| --- | --- |
| `(s:Station)` | the provider's rows |
| `(n:City\|Station)` | the stored `City` nodes and the provider's rows |
| `(n)` | stored nodes only |
| `(a)-->(b)` | stored relationship types only |
| `(a)-[:NEAR]->(b)` | the provider's type, starting from **stored** nodes; write `(a:Station)` to start from its nodes |

`(n:City|Station)` works in `OPTIONAL MATCH` too, and so does the same choice written as the
condition of the clause, `MATCH (n) WHERE n:City OR n:Station`. A node has one label if a provider
serves it, so `(n:City:Station)` finds nothing.

`(n)` without a label reads stored nodes only. A test for a served label inside a larger condition
does not change that: in `MATCH (n) WHERE NOT n:Station`, or
`WHERE n:Station AND n.name = 'x' OR n:City`, `n:Station` holds for no row. The result then has a
warning that names the label. Write the label in the pattern to read the provider's nodes:
`MATCH (n:City|Station) WHERE n:City OR n.name = 'x'`.

### What is refused

**More than one step.** A variable-length relationship (`[:NEAR*1..3]`), a quantified path
pattern and `shortestPath` / `allShortestPaths` over a served type fail, and the message names
the type. Write each step as a relationship of its own:

<!-- doc-run: cypher -->
<!-- doc-run: setup
from uni_db import Uni

db = Uni.temporary()
-->

```cypher
MATCH (c:City)-[:NEAR]->(:Station)<-[:NEAR]-(other:City) RETURN other.name
```

A repeated step over stored types may end at a served label.

**Writing.** Every write to a served name fails with `UniError::InvalidArgument`: `CREATE`,
`MERGE`, `SET`, `REMOVE`, `DELETE`, a stored relationship to a served node, bulk loads,
`COPY … FROM`, `DERIVE` and promoting from a fork. So does declaring the name as a label, a
relationship type, an index or a constraint.

**Two owners of a name.** A provider that serves a name the schema already declares, or that an
open fork declares, is not registered: `add_plugin` fails with `NameDeclared`.

## What it costs

Each step reads the whole table of its relationship type, and the labels and properties of the
ends come from a scan of the whole table of their label. There is no index. For a large
table or a slow source, load the data into the database with
[bulk ingestion](../guides/data-ingestion.md) instead.

## Replacement scans

A `ReplacementScanProvider`, registered with `replacement_scan`, is asked about a label, a
procedure or a function that nothing else knows, and names what to use instead: a `CatalogTable`,
a read procedure or a function. It is never asked for a relationship type.

It answers only in a session that turned it on, with `Session::set_replacement_scans(true)`
(Python `session.set_replacement_scans(True)`). In such a session an unknown label that no
provider replaces is an error instead of no rows. A label it returns a table for is read-only in
**every** session.

## See also

- [Authoring native (Rust) plugins](authoring-rust.md) — the `Plugin` trait and its lifecycle.
- [Trust & Capabilities](trust-and-capabilities.md) — signing the manifest of a native plugin.
- `crates/uni/tests/common/plugin/plugin_mid_pattern_virtual.rs` — a provider with most kinds of
  step, as tests.
