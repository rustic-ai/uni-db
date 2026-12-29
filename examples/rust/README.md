# Uni Rust Jupyter Notebooks

Interactive Rust examples for Uni graph database using Jupyter notebooks with the `evcxr_jupyter` kernel.

## Prerequisites

1. **Rust toolchain** (1.97+, the workspace's `rust-version`)
2. **Jupyter** (notebook or lab)
3. **evcxr_jupyter** - Rust kernel for Jupyter

## Installation

### 1. Install Jupyter (if not already installed)

```bash
# Using pip
pip install jupyter

# Or using conda
conda install jupyter
```

### 2. Install evcxr_jupyter

```bash
# Install the Rust Jupyter kernel
cargo install evcxr_jupyter

# Register the kernel with Jupyter
evcxr_jupyter --install
```

### 3. Verify installation

```bash
jupyter kernelspec list
# Should show 'rust' in the list
```

## Running the Notebooks

```bash
# From this directory
jupyter notebook

# Or with JupyterLab
jupyter lab
```

Then open any `.ipynb` file and ensure the kernel is set to "Rust".

## Available Notebooks

| Notebook | Description |
|----------|-------------|
| `supply_chain.ipynb` | BOM explosion and cost rollup for supply chain management |
| `recommendation.ipynb` | Collaborative filtering and vector similarity recommendations |
| `rag.ipynb` | Retrieval-Augmented Generation with knowledge graph + vectors |
| `fraud_detection.ipynb` | Cycle detection and shared device analysis for fraud |
| `sales_analytics.ipynb` | Graph traversal with columnar aggregations |
| `forks.ipynb` | Fork write-audit-publish: stage on a fork, diff, promote, drop |

The five use-case notebooks are also published on the documentation site
(`website/docs/examples/rust/`); both copies come from the same generator.
`forks.ipynb` lives here only.

## Notebook Structure

Each notebook demonstrates the core Uni Rust API:

```rust
// Load dependencies (evcxr special syntax). The path is relative to the
// notebook's directory: from examples/rust/ it is ../../crates/uni.
:dep uni-db = { path = "../../crates/uni" }
:dep tokio = { version = "1", features = ["full"] }
:dep uni_notebook = { path = "../../examples/rust/uni_notebook" }

// Loads uni-db once for all cells; without it a later cell panics.
extern crate uni_notebook;

// Imports
use uni_db::{DataType, Uni, Value};
use std::collections::HashMap;

// evcxr runs top-level `.await` and `?` in a cell on its own tokio runtime.
let db = Uni::open("./my_db").build().await?;

// Define schema
db.schema()
    .label("Person")
        .property("name", DataType::String)
    .apply()
    .await?;

// Write through a transaction on a session
let session = db.session();
let tx = session.tx().await?;
tx.bulk_insert_vertices("Person", vec![
    HashMap::from([("name".to_string(), Value::from("Alice"))]),
]).await?;
tx.commit().await?;

// Query through the session
let results = session.query("MATCH (n:Person) RETURN n.name AS name").await?;
for row in results.rows() {
    println!("{:?}", row);
}
```

## Regenerating Notebooks

Edit `generate_notebooks.py`, never the `.ipynb` files. It writes the
notebooks here and the five published copies under
`website/docs/examples/rust/`, with the `:dep` path adjusted for each
directory:

```bash
python3 generate_notebooks.py          # write every copy
python3 generate_notebooks.py --check  # exit 1 if a copy is out of date
```

## Troubleshooting

### "Rust kernel not found"
Ensure evcxr_jupyter is installed and registered:
```bash
evcxr_jupyter --install
```

### Compilation errors in cells
- Check that the `uni` crate path is correct (relative to notebook location)
- Ensure all dependencies are specified with `:dep`

### "there is no reactor running"
The setup cell lacks `:dep uni_notebook` or `extern crate uni_notebook;`. The kernel links every
dependency into each cell, so each cell gets a `tokio` of its own, and a database opened in one
cell panics in the next. `uni_notebook/` is `uni-db` as one shared library, which all cells use.

### "dlopen failed" when the kernel starts
The kernel did not find Rust's standard library. Start Jupyter with its folder named:
```bash
LD_LIBRARY_PATH="$(rustc --print target-libdir)" jupyter notebook
```

### Slow first cell execution
The first cell in each notebook compiles the dependencies, which takes time. Subsequent cells are faster.

## Differences from Python Notebooks

| Feature | Python | Rust |
|---------|--------|------|
| Async handling | Sync `Uni` or async `AsyncUni` | Top-level `.await` (evcxr) |
| Dependencies | `import uni_db` | `:dep uni-db = { path = "..." }` |
| Schema API | `db.schema().label(...).property(...).apply()` | `db.schema().label(...).property(...).apply().await?` |
| Error handling | Exceptions | `Result<T, UniError>` with `?` |

## See Also

- [Python examples](../../bindings/uni-db/examples/) - Same use cases with Python bindings
- [Uni documentation](../../website/docs/) - User documentation sources
- [Rust API reference](../../website/docs/reference/rust-api.md)
