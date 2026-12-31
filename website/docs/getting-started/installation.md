# Installation

This guide covers all methods for installing Uni. If you already have a store written by an earlier release, read [Upgrading](#upgrading) first.

## System Requirements

| Component | Requirement |
|-----------|-------------|
| **OS** | Linux (x86_64, aarch64), macOS (Apple Silicon), Windows (x86_64). Prebuilt wheels: CPU wheels for all four; CUDA wheels for Linux x86_64 only; Metal wheels for Apple Silicon only |
| **Rust** (library and CLI) | 1.97 or newer (the workspace `rust-version`) |
| **Python** (bindings) | 3.12 or newer |
| **Memory** | 4 GB RAM minimum, 16 GB recommended for large graphs |
| **Disk** | SSD recommended for optimal performance |

!!! note "Long paths on Windows"
    Windows limits a path to 260 characters unless long paths are turned on. A
    store keeps its files up to about 100 characters below its own directory, plus
    the name of the label or relationship type, so a long name in a deep directory
    can pass the limit; a flush then fails with `os error 3`. Keep the store's path
    short, or set `LongPathsEnabled` to 1 under
    `HKLM\SYSTEM\CurrentControlSet\Control\FileSystem` and restart the program.
    Python and the `uni` command take long paths then; a Rust program of your own
    also needs a manifest with `longPathAware`.

---

## Rust Library

Add `uni-db` to your project from [crates.io](https://crates.io/crates/uni-db):

```bash
cargo add uni-db
```

Or add it to your `Cargo.toml` directly:

```toml
[dependencies]
uni-db = "7"
```

!!! tip "Enable mimalloc for mutation-heavy workloads"
    Allocation-heavy workloads (many small Cypher `CREATE`/`MERGE` statements, concurrent writers) bottleneck on the default glibc allocator. Opt in to mimalloc:

    ```toml
    [dependencies]
    uni-db = { version = "7", features = ["mimalloc"] }
    ```

    ```rust
    // in your binary's main.rs:
    #[global_allocator]
    static GLOBAL: uni_db::MiMalloc = uni_db::MiMalloc;
    ```

    In the `concurrent_mutations` benchmark this was 2.5 to 3.1 times faster, for 24 sessions down to one. See the [Performance Tuning Guide](../guides/performance-tuning.md#use-mimalloc-as-global-allocator) for the measurements.

---

## Python Package

Install from [PyPI](https://pypi.org/project/uni-db/). The default wheel bundles 11 providers (candle, ONNX, 8 hosted APIs, and the llama.cpp server adapter) and runs on CPU:

```bash
pip install uni-db
```

!!! info "mimalloc included by default"
    Every wheel ships with mimalloc as the Rust-side global allocator — no configuration needed. Python's own `PyMem_*` allocator is untouched; only Rust allocations (the entire Cypher pipeline) route through mimalloc.

For the Pydantic OGM layer:

```bash
pip install uni-pydantic
```

### Wheel variants

Uni ships **6 wheel variants** using uni-xervo's three-axis capability matrix (provider × linking × acceleration). Pick by hardware first, then by whether you need the Candle backend:

| Wheel | Local providers | Accelerator |
|---|---|---|
| `uni-db` *(default)* | candle + ONNX | CPU |
| `uni-db-onnx` *(slim)* | ONNX only | CPU |
| `uni-db-cuda` | candle + ONNX | NVIDIA CUDA |
| `uni-db-metal` | candle + ONNX | Apple GPU/ANE (Apple Silicon) |
| `uni-db-onnx-cuda` | ONNX only | NVIDIA CUDA |
| `uni-db-onnx-metal` | ONNX only | Apple GPU/ANE |

```bash
pip install uni-db-cuda          # Linux x86_64 + NVIDIA GPU
pip install uni-db-metal         # Apple Silicon Mac
pip install uni-db-onnx          # smaller wheel — drops candle
```

The Python API is identical across all six. Programmatic recommendation:

```python
from uni_db import recommend
print(recommend())   # e.g. "uni-db-cuda" on a Linux NVIDIA host
```

CUDA wheels require an NVIDIA driver supporting the bundled CUDA toolkit version, plus cuDNN ≥ 9 on the host loader path (not bundled — typically `/usr/local/cuda-X.X/...`). Metal wheels need a supported macOS arm64 host; CoreML/Metal frameworks ship with the OS.

---

## CLI (Build from Source)

The CLI is not published as a standalone binary. Build it from source:

### Step 1: Install Rust and System Dependencies

```bash
# Install Rust
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
source $HOME/.cargo/env
```

**System dependencies** (needed for Lance native code):

=== "Ubuntu / Debian"

    ```bash
    sudo apt update
    sudo apt install -y build-essential pkg-config libssl-dev protobuf-compiler clang llvm
    ```

=== "Fedora / RHEL"

    ```bash
    sudo dnf install -y gcc gcc-c++ pkg-config openssl-devel protobuf-compiler clang llvm
    ```

=== "macOS"

    ```bash
    brew install protobuf llvm pkg-config openssl@3
    # Apple Silicon: add LLVM to PATH
    echo 'export PATH="/opt/homebrew/opt/llvm/bin:$PATH"' >> ~/.zshrc
    source ~/.zshrc
    ```

=== "Arch Linux"

    ```bash
    sudo pacman -S base-devel pkg-config openssl protobuf clang llvm
    ```

### Step 2: Clone and Build

```bash
git clone https://github.com/rustic-ai/uni-db.git
cd uni-db
cargo build --release
```

### Step 3: Install to PATH (Optional)

```bash
# Option A: Copy to /usr/local/bin
sudo cp target/release/uni /usr/local/bin/

# Option B: Use cargo install
cargo install --path crates/uni-cli
```

---

## Upgrading

Before you open an existing store with a new major version:

1. **Take a backup.** After one writable open by any 7.0.x release, 6.0.0 and older can no longer open the store.
2. **If the store has forks, run `uni fork check --path P`** with the new version before the first writable open. It changes nothing.
3. **Upgrade Python to 3.12 or newer first.** On 3.10 and 3.11, `pip install --upgrade uni-db` silently stays at 6.0.0.
4. **Update version requirements.** `uni-db = "6"` in a `Cargo.toml` never selects 7.x.

[Upgrading](../guides/upgrading.md) lists the changes that can break existing code and data, and the [release notes](../release-notes.md) describe every release in full.

---

## Verification

After installation, verify Uni is working correctly. For the Python package:

```python
import uni_db

print(uni_db.Uni.temporary().session().query("RETURN 1 + 1 AS result")[0]["result"])  # 2
```

The commands below need the [CLI](#cli-build-from-source).

### Display Help

```bash
uni --help
```

Expected output:
```
Uni Graph Database

Usage: uni [OPTIONS] [COMMAND]

Commands:
  import    Import a dataset from JSONL with a built-in importer
  query     Run a query
  repl      Start the interactive REPL
  snapshot  Manage snapshots
  fork      Inspect forks
  plugin    Manage runtime-loaded plugins
  help      Print this message or the help of the given subcommand(s)

Options:
      --storage-option <KEY=VALUE>  Object-store option for a store opened at an `s3://`, `gs://` or `az://` path, as KEY=VALUE (for example `aws_endpoint=http://localhost:9000`). Repeatable. Overrides the environment (`AWS_*`, `GOOGLE_*`, `AZURE_*`)
  -h, --help                        Print help
  -V, --version                     Print version
```

### Run a Simple Query

```bash
# Create a test directory
mkdir -p /tmp/uni-test

# Run a query (will create empty storage)
uni query "RETURN 1 + 1 AS result" --path /tmp/uni-test
```

Expected output (the elapsed time varies):

```
+--------+
| result |
+--------+
| 2      |
+--------+
1 row in 2.06ms
```

---

## Troubleshooting Installation

### Common Issues

#### "protoc not found"

```bash
# Ubuntu/Debian
sudo apt install protobuf-compiler

# macOS
brew install protobuf

# Verify
protoc --version
```

#### "failed to run custom build command for `ring`"

This usually indicates missing C compiler or LLVM:

```bash
# Ubuntu/Debian
sudo apt install build-essential clang

# macOS
xcode-select --install
```

#### "openssl not found"

```bash
# Ubuntu/Debian
sudo apt install libssl-dev pkg-config

# macOS
brew install openssl@3
export OPENSSL_DIR=$(brew --prefix openssl@3)
```

#### Slow Compilation

Enable parallel compilation and use the `mold` linker:

```bash
# Install mold (Linux)
sudo apt install mold

# Configure Cargo to use mold
cat >> ~/.cargo/config.toml << EOF
[target.x86_64-unknown-linux-gnu]
linker = "clang"
rustflags = ["-C", "link-arg=-fuse-ld=mold"]
EOF

# Rebuild
cargo build --release
```

---

## Feature Flags

`uni-db` follows uni-xervo's three-axis capability model: **provider** × **ONNX linking** × **acceleration**.

### Provider features

The Rust crate enables the providers below by default, except the alternative
`provider-onnx-dynamic` linking mode. Disable defaults and select providers
explicitly for a smaller build. Standard Python wheels inherit these defaults;
slim ONNX variants select ONNX, the eight hosted APIs and llama.cpp.

| Feature | Backend | Tasks |
|---|---|---|
| `provider-candle` | HuggingFace Candle | Local embeddings |
| `provider-onnx` | ONNX Runtime (bundled, statically linked) | Local embed, rerank, raw tensor |
| `provider-onnx-dynamic` | ONNX Runtime (BYO, `dlopen` at runtime via `ORT_DYLIB_PATH`) | Same as `provider-onnx`, mutually exclusive |
| `provider-openai` | OpenAI | Remote embed + generation |
| `provider-gemini` | Google Gemini | Remote embed + generation |
| `provider-vertexai` | Google Vertex AI | Remote embed + generation |
| `provider-mistral` | Mistral API | Remote embed + generation |
| `provider-anthropic` | Anthropic | Remote generation |
| `provider-voyageai` | Voyage AI | Remote embed + rerank |
| `provider-cohere` | Cohere | Remote embed + rerank + generation |
| `provider-azure-openai` | Azure OpenAI | Remote embed + generation |
| `provider-llamacpp` | llama.cpp server (`remote/llamacpp`) | Self-hosted embed (tokenizer-aware truncation), rerank, text + vision generation, document extraction |

### Acceleration features

| Feature | Hardware |
|---|---|
| `gpu-cuda` | NVIDIA CUDA (Linux + Windows). Activates the ORT CUDA EP and the `candle?/cuda` kernels if `provider-candle` is also enabled. |
| `gpu-metal` | Apple GPU/ANE (macOS). Activates the ORT CoreML EP and the `candle?/metal` kernels. ONNX models are probed at load and fall back to CPU when CoreML cannot run them (Qwen3 decoder rerankers and embedders among them). |

The previous nine `gpu-*` features (`gpu-tensorrt`, `gpu-rocm`, `gpu-coreml`, `gpu-directml`, `gpu-openvino`, `gpu-qnn`, `gpu-wgpu`, plus the two above) collapsed to two in `uni-db 2.0.0`. The retired EPs remain reachable via `provider-onnx-dynamic` plus a vendor-supplied ORT shared library at runtime (`ORT_DYLIB_PATH`).

### Backend features

| Feature | Description | Default |
|---|---|---|
| `lance-backend` | Lance columnar storage backend. **Effectively mandatory** — Lance is currently the only `StorageBackend` implementation, and building without this feature does not compile. Keep it enabled; it is listed here for completeness, not as a supported toggle. | Enabled |
| `apoc-core` | APOC-equivalent built-in procedures and scalar functions (`uni.bitwise.*`, …) | Enabled |
| `rhai-plugins` | `Uni::load_rhai_plugin`: load Rhai-script plugins at runtime | Enabled |
| `extism-plugins` | `Uni::load_wasm_extism`: load Extism WASM plugins (pulls in wasmtime) | Disabled |
| `wasm-plugins` | `Uni::load_wasm_component`: load WASM Component Model plugins (pulls in wasmtime) | Disabled |
| `pyo3-plugins` | `Uni::load_python_plugin`: load Python plugins (links libpython) | Disabled |
| `failpoints` | Commit-path fault injection for crash-recovery tests. Test-only | Disabled |
| `mimalloc` | Re-export `mimalloc::MiMalloc` as `uni_db::MiMalloc` so consumers can install it as the global allocator. Setting `#[global_allocator]` is still the binary's job. | Disabled |
| `snapshot-internals` | Expose snapshot internals (advanced) | Disabled |
| `storage-internals` | Expose storage internals (advanced) | Disabled |

### Custom build examples

Pass `-p uni-db` with any feature flags. A workspace-root build also compiles the CLI and the Python bindings, which depend on `uni-db` with its default features; Cargo unifies features across the build, so `--no-default-features` would not take effect.

```bash
# Default — Lance, built-in plugins, and all default model providers
cargo build --release

# Slim — no providers at all
cargo build --release -p uni-db --no-default-features --features lance-backend

# Everything-CPU (the default features; the `uni-db` wheel builds with these)
cargo build --release -p uni-db

# Everything + NVIDIA CUDA (the default features plus `gpu-cuda`, as the
# `uni-db-cuda` wheel builds)
cargo build --release -p uni-db --features gpu-cuda

# BYO ORT (e.g. AMD ROCm, Intel OpenVINO, DirectML)
cargo build --release -p uni-db \
  --no-default-features \
  --features "lance-backend,provider-onnx-dynamic,provider-openai"
# Then at runtime:
export ORT_DYLIB_PATH=/path/to/your/libonnxruntime.so
```

---

## Development Setup

For contributing to Uni, set up the full development environment:

```bash
# Clone with submodules
git clone --recursive https://github.com/rustic-ai/uni-db.git
cd uni-db

# Install development tools
cargo install cargo-watch cargo-nextest

# Run tests
cargo nextest run

# Run with hot-reload during development
cargo watch -x "run -- query 'RETURN 1'"

# Check code quality
cargo fmt --check
cargo clippy -- -D warnings
```

---

## Next Steps

Now that Uni is installed:

1. **[Quick Start](quickstart.md)** — Build a graph and run your first queries and rules
2. **[CLI Reference](cli-reference.md)** — Learn all available commands
3. **[Data Model](../concepts/data-model.md)** — Understand vertices, edges, and properties
