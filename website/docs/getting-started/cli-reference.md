# CLI Reference

Complete reference for the `uni` command-line interface. The CLI provides tools for data import, query execution, snapshot management, fork checks, and plugin checks.

## Synopsis

```bash
uni [OPTIONS] [COMMAND]
```

With no command, `uni` starts the REPL on `./storage`.

## Global Options

| Option | Description |
|--------|-------------|
| `-h, --help` | Print help information |
| `-V, --version` | Print the version |
| `--storage-option KEY=VALUE` | Object-store option for a store opened at an `s3://`, `gs://` or `az://` path (for example `aws_endpoint=http://localhost:9000`). Repeatable; overrides the environment. Accepted before or after the command. Prefer the environment for secrets, which would otherwise land in shell history |

### Environment Variables

| Variable | Description |
|----------|-------------|
| `RUST_LOG` | Log level filter (e.g., `info`, `debug`, `uni=debug`) |
| `AWS_REGION` / `AWS_DEFAULT_REGION` | AWS region for S3 access |
| `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` | AWS credentials |
| `AWS_SESSION_TOKEN` | AWS session token (optional) |
| `AWS_ENDPOINT_URL` | Custom S3 endpoint (MinIO/LocalStack) |
| `GOOGLE_APPLICATION_CREDENTIALS` | GCP service account JSON path |
| `AZURE_STORAGE_ACCOUNT` | Azure storage account |
| `AZURE_STORAGE_ACCESS_KEY` | Azure access key |
| `AZURE_STORAGE_SAS_TOKEN` | Azure SAS token |

---

## Commands

### `import` — Import Data

Run a built-in importer that loads JSONL files into a new or existing database.
`<NAME>` selects the importer. The only one is `semantic-scholar`, which loads
papers and citations with the fixed demo schema (see
[Data Ingestion](../guides/data-ingestion.md)). Any other name fails with an
error that lists the available importers, and nothing is written. To load your
own data, use the bulk writer or Cypher instead.

#### Synopsis

```bash
uni import <NAME> --papers <PATH> --citations <PATH> [--output <PATH>]
```

#### Arguments

| Argument | Description |
|----------|-------------|
| `<NAME>` | Importer to run: `semantic-scholar` |

#### Options

| Option | Description | Default |
|--------|-------------|---------|
| `--papers <PATH>` | Path to the papers (vertices) JSONL file | — |
| `--citations <PATH>` | Path to the citations (edges) JSONL file | — |
| `--output <PATH>` | Output directory for storage | `./storage` |

#### Examples

```bash
uni import semantic-scholar \
  --papers demos/demo01/data/papers.jsonl \
  --citations demos/demo01/data/citations.jsonl \
  --output ./storage
```

---

### `query` — Run a Query

Run an OpenCypher query against a database.

#### Synopsis

```bash
uni query <STATEMENT> [--path <PATH>]
```

#### Options

| Option | Description | Default |
|--------|-------------|---------|
| `--path <PATH>` | Local directory or object-store URI (`s3://`, `gs://`, `az://`, `file://`) | `./storage` |

#### Example

```bash
uni query "MATCH (n:Person) RETURN n.name LIMIT 10" --path ./social-graph
```

---

### `repl` — Interactive Shell

Start the interactive UniDB shell for running Cypher queries.

#### Synopsis

```bash
uni repl [--path <PATH>]
# or simply
uni
```

#### Options

| Option | Description | Default |
|--------|-------------|---------|
| `--path <PATH>` | Local directory or object-store URI (`s3://`, `gs://`, `az://`, `file://`) | `./storage` |

#### Shell Commands

| Command | Description |
|---------|-------------|
| `help` | Show available commands |
| `clear` | Clear the screen |
| `exit`, `quit` | Exit the REPL |
| `<cypher>` | Execute a Cypher query |

The prompt keeps its history between runs in `uni/history.txt` under your state directory: `$XDG_STATE_HOME` if it is set, `%LOCALAPPDATA%` on Windows, and `~/.local/state` otherwise.

---

### `snapshot` — Manage Snapshots

Create, list, and restore database snapshots.

#### Synopsis

```bash
uni snapshot [--path <PATH>] <SUBCOMMAND>
```

`--path` belongs to `snapshot`, so it goes before the subcommand.

#### Subcommands

**`list`** — List all available snapshots.
```bash
uni snapshot --path ./storage list
```

**`create`** — Create a new named snapshot. The `<NAME>` argument is required.
```bash
uni snapshot --path ./storage create <NAME>
# e.g.
uni snapshot --path ./storage create "nightly"
```

**`restore`** — Restore the database to a specific snapshot ID.
```bash
uni snapshot --path ./storage restore <ID>
```

---

### `fork` — Inspect Forks

**`check`** — Check that forks find the files they inherited. Checks the fork `<NAME>`, or every fork if it is left out.

```bash
uni fork check [NAME] [--path <PATH>]
```

Prints the state of each fork, and below it every table that is not sound. The store is opened read-only and nothing is changed. The exit code is 0 only if every checked fork is `sound`. See [Moving and copying a store](../features/forks.md#moving-and-copying-a-store) for the states and what to do about each.

---

### `plugin` — Manage Runtime-Loaded Plugins

Check that a plugin file loads with the grants you intend to give it.

#### Synopsis

```bash
uni plugin [--path <PATH>] <SUBCOMMAND>
```

`--path` belongs to `plugin`, so it goes before the subcommand.

#### Subcommands

**`install`** — Load a plugin from a local file with the given grants, and report what it registers and which capabilities it asked for without being granted them.

The plugin is loaded for this command only. Nothing is written to the database: every process that opens the database and needs the plugin loads it again, for example with `Uni::load_rhai_plugin`. Use the command to find out whether a plugin's manifest, its grants and its host function calls are accepted before you ship it.

```bash
uni plugin --path ./storage install <SOURCE> [--grants <NAMES>]
```

| Argument / Option | Description | Default |
|-------------------|-------------|---------|
| `<SOURCE>` | Local path of the plugin. Only `*.rhai` scripts can be checked. `*.wasm` files and `http://`, `https://`, `oci://…` and `extism://…` sources are refused; load a WebAssembly plugin from an application. | — |
| `--grants <NAMES>` | Comma-separated capability grant names (e.g. `ScalarFn,Filesystem,Network`). | `ScalarFn,AggregateFn,Procedure` |
| `--call-timeout-ms <MS>` | Longest a call of the plugin may run. | `30000` |
| `--fuel-per-call <N>` | Operations one script function call may use. | `10000000` |
| `--max-memory-bytes <N>` | Bytes one value of a script may grow to. | 64 MiB of text |
| `--max-output-bytes <N>` | Bytes a call may return. | `1073741824` |
| `--max-call-depth <N>` | Script functions active at once, at most 64. | `64` |
| `--max-concurrent-calls <N>` | Calls of the plugin at once. | not limited |

Available grant names include `ScalarFn`, `AggregateFn`, `Procedure`, `Filesystem`, `Network`, `HostQuery`, `Kms`, and `Secret`.

```bash
# Check a Rhai plugin with the default scalar/aggregate/procedure grants
uni plugin --path ./storage install ./my_plugin.rhai

# Grant filesystem and network access as well
uni plugin --path ./storage install ./my_plugin.rhai --grants "ScalarFn,Filesystem,Network"

# Allow more work per call
uni plugin --path ./storage install ./my_plugin.rhai --fuel-per-call 50000000
```

---

### Schema and Index Management

Schema inspection and index management are available through Cypher queries in the REPL or via the `query` command:

```bash
# View labels
uni query "CALL uni.schema.labels() YIELD label RETURN label" --path ./graph

# View relationship types
uni query "CALL uni.schema.relationshipTypes() YIELD relationshipType RETURN relationshipType" --path ./graph

# View indexes
uni query "SHOW INDEXES" --path ./graph
```

**Create indexes:**
```bash
# Vector index (HNSW). The property must be a declared VECTOR(N) first:
# declare it on a new label with CREATE LABEL, or on an existing label with
# ALTER LABEL Paper ADD PROPERTY embedding VECTOR(768). A store built by
# `uni import semantic-scholar` already declares Paper.embedding VECTOR(768).
uni query "CREATE LABEL Paper (embedding VECTOR(768))" --path ./graph
uni query "CREATE VECTOR INDEX paper_embeddings FOR (p:Paper) ON p.embedding OPTIONS { type: 'hnsw' }" --path ./graph

# Scalar index. The label must be declared here too
uni query "CREATE LABEL Author (name STRING)" --path ./graph
uni query "CREATE INDEX author_name FOR (a:Author) ON (a.name)" --path ./graph
```

---

## See Also

- [Quick Start](quickstart.md) — Tutorial introduction
- [Cypher Querying](../guides/cypher-querying.md) — Query language reference
- [Configuration](../reference/configuration.md) — Configuration options
