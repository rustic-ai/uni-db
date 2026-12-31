# Local CI Runbook — replicating the full GitHub CI locally

This document lists every CI job from `.github/workflows/pr.yml` and `.github/workflows/ci.yml`
with the **exact command** to run it locally, plus prerequisites, ordering, and the local-only
gotchas that bite.

> **Source of truth = the workflow YAML.** This runbook mirrors the workflows as of 2026-12-30.
> If a command here disagrees with `.github/workflows/{pr,ci}.yml`, the YAML wins — update this doc.
> **Bump the date above whenever you add a job or change a command.** The stamp is how drift gets
> noticed: it sat at 2026-07-26 through four later edits while three PR-blocking jobs went
> undocumented, which is what #231 reported.
> Run commands from the repo root unless a "working dir" is noted. **Do not substitute workarounds**
> for the documented commands; if a command fails, that is a real signal — report it.

## 0. Prerequisites (one-time)

```bash
# Rust toolchain targets used by the wasm plugin fixtures
rustup target add wasm32-unknown-unknown wasm32-wasip2

# Test runner + wasm tooling
cargo install cargo-nextest --locked
cargo install wasm-tools --locked   # only for wasm32-unknown-unknown fixtures;
                                   # the wasip2 ones are components already

# Supply Chain. PINNED in CI: cargo-deny ships new advisory *checks*, so an unpinned
# install lets the same commit pass today and fail tomorrow. Bump deliberately,
# alongside re-testing deny.toml's ignores.
cargo install cargo-deny --version 0.19.8 --locked

# Fuzz Smoke. Needs a nightly toolchain (libFuzzer) in addition to cargo-fuzz.
rustup toolchain install nightly
cargo install cargo-fuzz --locked

# Perf Gate. The runner version must equal crates/uni/Cargo.toml's `iai-callgrind`
# EXACTLY (0.16.1) or it refuses to parse the harness output.
cargo install iai-callgrind-runner --version 0.16.1 --locked

# Python tooling (bindings)
#   install uv:  https://docs.astral.sh/uv/   (CI uses python 3.12)

# System deps CI installs (Debian/Ubuntu names; install equivalents on Fedora)
#   mold, protobuf-compiler, valgrind
#   valgrind is what makes the perf gate's metric deterministic and is in no
#   other job. python3 is needed for scripts/perf/*.py and scripts/ci/*.py.

# Docker — only needed for the Cloud/LocalStack job
```

The pinned `nightly-2026-07-11` toolchain for miri is installed in its own section
below (§2), because it is the one pinned toolchain in the repo and the reason is
specific to that lane.

Network access is required for: HuggingFace model pulls (reranker real-ONNX tests), the ONNX Runtime
tarball (reranker load-dynamic), and the LocalStack image (cloud).

### Environment normalization

```bash
# CI runs with NO rustc wrapper. If you have a global sccache/RUSTC_WRAPPER configured locally,
# unset it for every cargo/maturin command or the build can fail. Prefix commands with:
export RUSTC_WRAPPER=""
# Both workflows also set this at workflow level:
export RUST_BACKTRACE=1
```

### ONNX Runtime preparation for the three CPU wheel lanes

The flagship notebooks, Python WASM/Extism loader tests, and release guards
run `.github/actions/prepare-ort` before any build. That action caches the
pinned `ort-sys` CPU distribution separately from Cargo artifacts. It resumes
interrupted downloads, verifies the upstream SHA256 before extraction, and
publishes only a complete cache entry. Reproduce its preparation locally with:

```bash
export ORT_CACHE_DIR="${ORT_CACHE_DIR:-/tmp/uni-ort-cpu}"
python3 scripts/ci/prepare_ort.py --cache-dir "$ORT_CACHE_DIR"
```

Keep that environment variable exported for the lane's subsequent Cargo and
maturin commands. This keeps the same statically linked ONNX Runtime 1.24.2;
preparation does not switch to the Python ONNX Runtime wheel or dynamic linking.
A changed `ort-sys` version fails preparation until the URL/checksum pin is
updated from that version's distribution table. The recovery tests use a
localhost server and do not need internet access.

### Ordering / contention

- **Run `cargo`/`maturin` commands one at a time.** They share the build-dir lock.
  `nextest` releases that lock before executing tests, so a queued build can start while its
  timing assertions are running. Wait for the entire test command to finish before starting
  the next build; the build lock alone does not provide that isolation.
- Docker (LocalStack) and pure-Python (`uv`) steps do **not** contend with a cargo build, so they can
  warm up in parallel (e.g. start LocalStack while a build runs).
- Run builds and tests in the foreground at normal OS scheduling priority. Do not lower
  priority with `nice` or `ionice`; keep competing builds out of timing-sensitive test runs.

---

## 1. Quick path — a Rust-only change

The jobs a Rust change can actually move. Run these first:

```bash
export RUSTC_WRAPPER=""
python3 scripts/ci/static_guards.py --with-fuzz-lock   # seconds; see "Static Guards" below
cargo fmt --all -- --check
cargo deny check                      # no build, seconds; the advisory DB floats,
                                      # so this can go red with no change to the repo
cargo clippy --workspace \
  --exclude uni-tck --exclude uni-python-cuda --exclude uni-python-metal \
  --exclude uni-python-onnx-cuda --exclude uni-python-onnx-metal \
  --all-targets -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --workspace \
  --exclude uni-python --exclude uni-tck --exclude uni-python-onnx \
  --exclude uni-python-cuda --exclude uni-python-metal \
  --exclude uni-python-onnx-cuda --exclude uni-python-onnx-metal
./scripts/build-wasm-fixtures.sh
cargo nextest run --workspace --no-fail-fast \
  --exclude uni-tck --exclude uni-python --exclude uni-python-onnx \
  --exclude uni-python-cuda --exclude uni-python-metal \
  --exclude uni-python-onnx-cuda --exclude uni-python-onnx-metal
```

The static guards are in the quick path although they are pure Python: a Rust
change moves them too. A new Rust builder method or `UniConfig` field trips the
parity guard; a dependency added to `uni-common`, `uni-store`, `uni-cypher` or
`uni-btic` makes `fuzz/Cargo.lock` stale; a binding change makes the generated
Python API reference stale. PR #318's first CI run failed on the last two after
every lane above was green.

The full job list follows.

---

## 2. `pr.yml` — PR checks, all three required

### Lint
```bash
cargo fmt --all -- --check
cargo clippy --workspace \
  --exclude uni-tck --exclude uni-python-cuda --exclude uni-python-metal \
  --exclude uni-python-onnx-cuda --exclude uni-python-onnx-metal \
  --all-targets -- -D warnings
# The standalone plugin examples are their own workspaces with their own
# tracked Cargo.lock; a dependency change in a crate they reach (uni-plugin)
# makes `--locked` fail here. Refresh with
# `cargo update --workspace --manifest-path examples/<name>/Cargo.toml`.
CARGO_TARGET_DIR=$PWD/target PYO3_PYTHON=python3 \
  cargo check --locked --manifest-path examples/example-rhai-geo/Cargo.toml
CARGO_TARGET_DIR=$PWD/target PYO3_PYTHON=python3 \
  cargo check --locked --manifest-path examples/example-pyo3-geo/Cargo.toml
```

### Rust Tests (workspace suite)
```bash
./scripts/build-wasm-fixtures.sh      # builds the geo/net example wasm plugin fixtures first
cargo nextest run --workspace --no-fail-fast \
  --exclude uni-tck --exclude uni-python --exclude uni-python-onnx \
  --exclude uni-python-cuda --exclude uni-python-metal \
  --exclude uni-python-onnx-cuda --exclude uni-python-onnx-metal
```

### Python Tests
```bash
# uni-db  (working dir: bindings/uni-db)
( cd bindings/uni-db
  uv sync --group dev
  uv run maturin develop
  uv run ruff format --check .
  uv run ruff check .
  # The stub must match the extension module (stubtest imports the built .so).
  uv run python -m mypy.stubtest uni_db --mypy-config-file stubtest-mypy.ini \
    --allowlist stubtest-allowlist.txt --ignore-unused-allowlist \
    --ignore-positional-only --ignore-disjoint-bases
  uv run pytest tests/ -v -n auto )

# pyo3 loader Rust tests — these exist ONLY under `--features pyo3`, and every file in
# the crate is `#![cfg(feature = "pyo3")]`, so the workspace run above lists zero tests
# for it. They live in this job because it is the one with a `pyarrow` environment: the
# vectorized scalar path hands guests an Arrow array and guest bodies compute on it.
# pyo3 `auto-initialize` links the SYSTEM interpreter, whose sys.path excludes the venv —
# so without PYTHONPATH the package is installed and still invisible, and the tests skip.
( cd bindings/uni-db
  SITE=$(uv run python -c "import site; print(site.getsitepackages()[0])")
  # The editable install of uni-db is a `.pth` file, ignored there: name its directory.
  PYTHONPATH="$SITE:$PWD" cargo nextest run --manifest-path ../../Cargo.toml \
    -p uni-plugin-pyo3 --features pyo3 )

# uni-pydantic  (working dir: bindings/uni-pydantic) — imports the uni-db .so via editable path dep
( cd bindings/uni-pydantic
  uv sync --group dev
  uv run ruff format --check .
  uv run ruff check .
  uv run pytest tests/ -v -n auto )
```

---

## 3. `ci.yml` — everything else, on push to main

`ci.yml` does **not** re-run §2: the repository's ruleset requires those three
checks on an up-to-date branch, so they ran against the tree that was merged. To
reproduce everything you need §2 **and** §3. Nothing here runs on a pull request,
so a failure shows up only after the merge, and it blocks the release: the
`Test` check that `release.yml` asks for needs every one of these jobs.

### Static Guards — run these before every push

The whole set is pure Python and finishes in ~0.5s. Nothing in the Rust test
suite or clippy can catch this class, so this is the cheapest high-value check
in the runbook — there is no reason to skip it.

```bash
python3 scripts/ci/static_guards.py                  # exactly the ci.yml job
python3 scripts/ci/static_guards.py --with-fuzz-lock # + fuzz/Cargo.lock is current
```

`scripts/ci/static_guards.py` is the job's only list of guards: `ci.yml` runs
it, so this section cannot drift from it. It runs every guard even after a
failure and prints each failing one's output and fix. The guards: wheel-variant
plugin features; Python version consistency (pyproject == workspace, no
hardcoded `__version__`); documented counts (plugin surfaces, graph algorithms,
both TCK suites' feature files and scenario totals, the skill reference pages);
the generated Python API reference is current; documented Python methods exist
in `__init__.pyi`; Rust ↔ Python parity (config fields, error variants, and the
query, Locy, bulk-writer and appender builders); the ignored-test registry
(`scripts/ci/ignored_tests.py`: the nightly sweep's dedicated-lane filters still
match their workflows, and every on-demand entry names a real `#[ignore]`d test).

If `gen_python_api_reference.py --check` fails, regenerate rather than hand-editing:
`python3 scripts/gen_python_api_reference.py`. The page is generated from
`bindings/uni-db/uni_db/__init__.pyi` and must never be edited directly.

### Supply Chain (cargo-deny)
```bash
# All four checks in one invocation so the summary line reports each:
# `advisories ok, bans ok, licenses ok, sources ok`.
cargo deny check
```
Needs the pinned `cargo-deny 0.19.8` from §0. This lane can go red with **no
change to this repo** — see §5.

### Fuzz Smoke (parsers & codecs)
```bash
# working dir: fuzz (subshell, so a failure does not leave you outside the repo root)
( cd fuzz
# The fuzz crate's own lockfile must be current; the job checks it first.
# (`static_guards.py --with-fuzz-lock` runs the same check, on stable.)
cargo +nightly metadata --locked --format-version 1 > /dev/null
for target in cypher_parse locy_parse wal_decode btic_decode crdt_decode_merge \
    schema_catalog_load snapshot_manifest_decode fork_registry_decode; do
  # Corpus-dir order is load-bearing. libFuzzer writes newly-discovered inputs
  # into the FIRST directory listed and treats the rest as read-only, so
  # `corpus/$target` must come first: naming `seeds/$target` first makes the
  # curated, git-tracked seed corpus the output dir, and a single 30 s run
  # buries its handful of regression inputs under a few hundred generated files.
  mkdir -p "corpus/$target"
  seeds=""
  # Only some targets have a seed dir, and a missing
  # path makes libFuzzer error rather than skip it.
  [ -d "seeds/$target" ] && seeds="seeds/$target"
  cargo +nightly fuzz run --target x86_64-unknown-linux-gnu \
    "$target" "corpus/$target" $seeds -- -max_total_time=30 -timeout=10
done )
```
`fuzz/` is a separate workspace with its own tracked `Cargo.lock`, which no
ordinary build updates. When the lock check fails (a crate the fuzz targets reach
gained a dependency), refresh it with
`cargo update --workspace --manifest-path fuzz/Cargo.toml` and commit
`fuzz/Cargo.lock`. Never run a bare `cargo update` there: it re-resolves every
dependency, which is the 2026-09-14 aws-smithy break the tracked lock prevents.

`--target x86_64-unknown-linux-gnu` is load-bearing: without it a musl-built
cargo-fuzz statically links libc, which AddressSanitizer rejects outright.

On macOS leave out `--target`, and leave `wal_decode` to CI: it does not link there.
Apple's linker refuses what AddressSanitizer adds to the `ctor` crate
(`initializer pointer has no target`, Xcode 27). The other seven targets run.

The nightly job is the one that finds *new* bugs; this 30 s/target lane exists so
a parser or codec regression fails the PR that introduces it. Replaying the seed
corpus is the real regression check — 30 s of blind mutation mostly is not.

### Concurrency Model Check (loom smoke)
```bash
# MUST set the preemption bound, or the exhaustive search blows past the nextest timeout.
LOOM_MAX_PREEMPTIONS=2 cargo nextest run -p uni-store --features loom --test occ_model
```

### Metamorphic Query Oracles (smoke)
```bash
METAMORPHIC_CASES=64 cargo nextest run -p uni-db --test integration \
  -E 'test(/metamorphic::/) and not test(soak)'
```

### GraphCompute handle trace (`UNI_GC_TRACE`)
```bash
# The trace is off by default and its assertions follow the env var, so this job
# is the only place the real `UNI_GC_TRACE` read is exercised. It must pass in
# BOTH states — the ordinary workspace run above covers the off case.
UNI_GC_TRACE=1 cargo nextest run -p uni-plugin-builtin -p uni-plugin-rhai -E 'test(graph_compute)'
```

### Failpoint Crash Suite
```bash
# The fail-rs crash/reopen tests are compiled out unless this feature is on.
# `--run-ignored all` is load-bearing: the env-var fault-injection tests are
# #[ignore]d because fail-rs's registry and the counters in lance_branch.rs are
# process-global.
cargo nextest run -p uni-db -p uni-store --features failpoints --run-ignored all \
  -E 'test(/resilience|recovery|durability|crash_harness|fault_model::tests::pr_|api_paths::tests::pr_/)'

# And the other half of the contract -- the seams must stay inert without the
# feature, since that is what every other job builds:
cargo nextest run -p uni-store -E 'test(/resilience|recovery/)'
```
290 tests (2026-12-20), ~25 s warm. The cold cost is 3 min 41 s and is almost entirely the
second feature configuration compiling, so expect a slow first run after any
dependency change.

Two things worth knowing:

* **This suite existed for a long time before any CI job ran it.** If you add a
  `fail_point!` seam, add its test to a file matching the filter above, or it
  will be dormant on arrival.
* **A "crash" test that panics and drops the `Uni` is not testing a crash.**
  `Drop for Uni` broadcasts shutdown and runs destructors; background tasks
  finish what they started, and with the WAL off the auto-flush task answers
  with a full `flush_to_l1` that nothing awaits — so the test gets
  graceful-close semantics, racing its own reopen. (With the WAL on, the
  default, that final flush no longer runs.) For real crash semantics use the abort
  harness in `crates/uni/tests/common/crash_harness.rs`: it re-invokes this
  test binary as a child and kills it with `SIGABRT` at the seam. Grep for
  `abort_child` for the pattern. Keep the panic-path test too where the
  graceful path is itself worth pinning.

### Miri (UB interpreter)
```bash
# Needs the PINNED nightly plus the miri component. This is the one pinned
# toolchain in the repo: `miri` is a rustup component that is not built for
# every nightly, so an unpinned lane goes red on a random day on the
# release-blocking side of the fence.
rustup toolchain install nightly-2026-07-11 --component miri rust-src
cargo +nightly-2026-07-11 miri setup

# `cargo miri test`, NOT nextest -- the documented exception to the nextest
# rule. Nextest runs a process per test and each pays a fresh interpreter + std
# startup; these suites are only affordable because their tests share one
# interpreted process.
# No `PROPTEST_CASES` here, deliberately -- and this is the same trap the lane
# already documents below. Miri's isolation HIDES the environment, so setting it
# did nothing: the var was silently ignored and the proptests ran at their
# library default. The case count now lives in `miri_safe_config` in
# `crates/uni-sparse-vector/tests/proptest.rs`, in code, where miri can see it.
cargo +nightly-2026-07-11 miri test -p uni-btic --lib --tests
cargo +nightly-2026-07-11 miri test -p uni-sparse-vector --lib --tests

# uni-common needs -Zmiri-disable-isolation (it calls Utc::now() and does real
# filesystem I/O through object_store); the two codec crates above deliberately
# do not, so a new syscall dependency there surfaces instead of passing quietly.
#
# The trailing `::` in the skip is load-bearing: libtest's --skip is a plain
# substring match, and the bare `muvera` form also swallows
# `vector_index_opts::tests::muvera_defaults_and_inner`. Measured: bare removes
# 14 tests, anchored removes exactly the 13 in the module.
MIRIFLAGS="-Zmiri-disable-isolation" \
  cargo +nightly-2026-07-11 miri test -p uni-common --lib --tests \
  -- --test-threads=1 --skip 'muvera::'
```
Budget ~10 min warm for all three (2026-12-25: `uni-common` 6 min); `uni-sparse-vector`'s proptest target alone was
3 min 17 s on a 22-core box on 2026-09-05 (single sample, so treat it as an order
of magnitude, not a threshold). Two older numbers are still quoted elsewhere and
both understate it: `ci.yml`'s 1 min 41 s predates the sparse proptests actually
running (under isolation they aborted at startup on a blocked `getcwd`, so that
timing covered a target that verified nothing), and this document's own earlier
2 min 08 s predates the case count moving into `miri_safe_config`. The proptest
target dominates; if the lane ever needs trimming, drop `--tests` from
`uni-common` before touching a timeout.

Two miri-isolation traps, both silent, both hit by this lane: `current_dir` is
blocked, which is what aborted the proptest target, and **the environment is
hidden**, so any test tuned through an env var quietly reverts to its library
default. Set such knobs in code under `cfg!(miri)`, not through the job's
`env:`. `muvera` is excluded outright rather
than budgeted -- its tests were killed at 132 minutes. `uni-crdt` runs in
`nightly.yml` only.

A miri failure is real signal even though these crates contain zero `unsafe`:
the UB is reached *through* a dependency, or it is a leak. It has already found
one here -- a `std::mem::forget(TempDir)` leaking a directory on disk every run
(`crates/uni-common/tests/repro_rename_property_bypass.rs:19-27`). If the fault
is upstream, file it and `#[cfg_attr(miri, ignore)]` the single test with a
comment linking the issue. Do not add `-Zmiri-ignore-leaks`, and do not drop the
crate from the lane.

### Perf Gate (instruction counts)

```bash
# valgrind is what makes this metric deterministic, and is in no other job.
# RUNS=5 is measured, not chosen: against a 25-sample cross-runner set the worst
# drift of a median with NO code change is 0.997% at 3 runs and 0.599% at 5;
# 7 runs only reaches 0.581% for another 4.6 minutes.
RUSTC_WRAPPER="" cargo bench -p uni-db --bench hot_paths_iai --no-run   # the job's build step
bash scripts/perf/iai_pilot.sh 5

# The gate and the collector verify themselves in the same run that trusts them.
# No lane runs tests under scripts/, so a test file alone would never execute --
# which is the shape the gate was found to have. The collector needs it more: it
# decides what every number downstream means, and has reported a confident zero
# twice (dropping `baseline_noop` from the original pilot; reading a degenerate
# `summary: 0` as the whole suite's instruction count).
python3 scripts/perf/test_iai_gate.py
python3 scripts/perf/test_iai_collect.py

# Thresholds are explicit arguments -- iai_gate.py has no defaults -- so the
# number a build fails on is visible and traceable to the measurement that
# produced it. `--fail-improve-pct` is the other side: an implausible *drop* is a
# collection failure, and used to pass green.
python3 scripts/perf/iai_gate.py \
  --baseline docs/perf/iai-baseline.json \
  --current target/iai-pilot \
  --fail-pct 2 --warn-pct 1 --fail-improve-pct 50 --markdown
```
Expect ~15 min of cold compile (no other lane builds `--benches`) plus ~12 min of
measurement. The job's 75-minute `timeout-minutes` (40 for the build step, 30 for
measurement) is the ceiling that budget sits under, not the expected runtime.

**This lane does not reproduce off a CI runner — see §5 before believing its
result.**

### openCypher TCK (schemaless)
```bash
cargo nextest run -p uni-tck --test tck
```

For compliance artifacts, use `scripts/run_tck_with_report.sh --both` and
`scripts/run_locy_tck_with_report.sh --both`. These wrappers finish reporting
both modes and then return a nonzero status if either nextest run failed.
Report generation alone does not establish that the suite passed.

### TCK sidecar + Locy TCK (both lanes)
```bash
UNI_TCK_SCHEMA_MODE=sidecar cargo nextest run -p uni-tck --test tck
cargo nextest run -p uni-locy-tck --test locy_tck
UNI_LOCY_TCK_SCHEMA_MODE=sidecar cargo nextest run -p uni-locy-tck --test locy_tck
```

### Reranker Integration (ONNX)
```bash
# Bundled CPU ONNX (statically links libonnxruntime.a; pulls real models from HF).
# One test is filtered out — its model is only served via an unsupported xet-bridge redirect.
cargo nextest run -p uni-db --features provider-onnx --test reranker_integration --run-ignored all \
  -E 'not test(=test_real_onnx_cross_encoder_reranks_by_relevance)'

# Load-dynamic ONNX — needs the ORT shared lib at runtime; --no-default-features is required
# (default `provider-onnx` and `provider-onnx-dynamic` are mutually exclusive at the `ort` level).
# DISABLED in CI since 2026-11-20: Microsoft took `microsoft/onnxruntime` offline, so the download
# below returns 404. See the comment on the step in `.github/workflows/ci.yml`. Skip this block
# until that step is re-enabled.
curl -sSL -o /tmp/ort.tgz \
  https://github.com/microsoft/onnxruntime/releases/download/v1.20.1/onnxruntime-linux-x64-1.20.1.tgz
tar xzf /tmp/ort.tgz -C /tmp
export ORT_DYLIB_PATH=/tmp/onnxruntime-linux-x64-1.20.1/lib/libonnxruntime.so
cargo nextest run -p uni-db --no-default-features --features provider-onnx-dynamic \
  --test reranker_integration
unset ORT_DYLIB_PATH
```

### Cloud Integration (LocalStack)
```bash
docker run -d --name uni-localstack -p 4566:4566 \
  -e SERVICES=s3 \
  -e AWS_ACCESS_KEY_ID=test -e AWS_SECRET_ACCESS_KEY=test -e AWS_DEFAULT_REGION=us-east-1 \
  localstack/localstack:4.13.1
timeout 120 bash -c 'until curl -sf http://localhost:4566/_localstack/health >/dev/null 2>&1; do sleep 2; done'

AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test AWS_REGION=us-east-1 \
AWS_ENDPOINT_URL=http://localhost:4566 AWS_ALLOW_HTTP=true \
  cargo nextest run -p uni-store --test integration --run-ignored all \
    -E 'test(/^cloud_integration_test::/)'
AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test AWS_REGION=us-east-1 \
AWS_ENDPOINT_URL=http://localhost:4566 AWS_ALLOW_HTTP=true \
  cargo nextest run -p uni-db --test integration --run-ignored all \
    -E 'test(/^hybrid_localstack_e2e::/)'
# Again with the endpoint and credentials left to the cloud configuration alone.
AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test AWS_REGION=us-east-1 \
AWS_ENDPOINT_URL=http://localhost:4566 AWS_ALLOW_HTTP=true UNI_LOCALSTACK_CONFIG_ONLY=1 \
  cargo nextest run -p uni-db --test integration --run-ignored all \
    -E 'test(/^hybrid_localstack_e2e::/)'

# Azurite + the `uni-test` bucket, then the object-store emulator smoke tests.
scripts/ci/start_emulators.sh
AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test AWS_REGION=us-east-1 \
AWS_ENDPOINT_URL=http://localhost:4566 AWS_ALLOW_HTTP=true \
  cargo nextest run -p uni-db --test integration --run-ignored all \
    -E 'test(/^emulator_smoke::/) and not test(fake_gcs_store_round_trips)'

scripts/ci/start_emulators.sh stop   # teardown
docker rm -f uni-localstack
```

### Documentation
```bash
# Generated-notebook freshness (no compile)
python3 website/scripts/generate_locy_notebooks.py --check
python3 website/scripts/generate_semiconductor_flagship_notebook.py --check
python3 website/scripts/generate_pharma_flagship_notebook.py --check
python3 website/scripts/generate_cyber_flagship_notebook.py --check

# Site build, strict (fails on any warning, broken links included). The
# notebook pages are gitignored outputs of convert_notebooks.py; without the
# conversion every link to them is reported as a missing page.
( cd website
  uv run --no-project --with nbconvert python scripts/convert_notebooks.py --no-execute
  uv run --no-project --with zensical --with pymdown-extensions zensical build --strict )

# rustdoc gate
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --workspace \
  --exclude uni-python --exclude uni-tck --exclude uni-python-onnx \
  --exclude uni-python-cuda --exclude uni-python-metal \
  --exclude uni-python-onnx-cuda --exclude uni-python-onnx-metal
```

### Flagship Notebooks (heaviest; built wheel + neural execution)

Called "the wheel" and not "the release wheel" throughout: the lane builds with
maturin's **dev** profile, so what it exercises is an unoptimized wheel. It is
still the built *wheel* rather than the editable `maturin develop` install, and
that distinction is the one the lane exists to protect.
```bash
( cd bindings/uni-db
  uv sync --group dev --extra notebook-runtime
  rm -f dist/*.whl                         # else the glob below matches two versions
  uv run maturin build --out dist          # NOTE: `dev` profile — maturin only builds
                                           # optimized with an explicit profile flag.
                                           # ci.yml's notebooks job passes none, so the
                                           # notebooks execute an UNOPTIMIZED build.
                                           # The published wheels are unaffected:
                                           # release-wheels.yml passes `--profile dist`
                                           # in every build job (NOT `--release` — see §5).
  uv pip install --force-reinstall dist/*.whl
  # Assert the notebooks will actually run against what was just built. CI makes
  # this an ASSERTION that exits non-zero on a mismatch, not a print -- a stale
  # editable install silently exercises a `maturin develop` debug build instead
  # of the wheel, and the job then passes having tested the wrong artifact.
  uv run --no-sync python -c "
import tomllib, sys
from importlib.metadata import version
want = tomllib.load(open('../../Cargo.toml','rb'))['workspace']['package']['version']
got = version('uni-db')
sys.exit(f'version mismatch: wheel {got!r} != workspace {want!r}') if got != want else print('ok', got)
" )

# Run the 6 notebooks SERIALLY (they fail spuriously under concurrent CPU/GIL load).
# `--no-sync` is REQUIRED: a plain `uv run` re-syncs the project, uninstalls the wheel
# installed above and restores the editable install, so the notebooks would silently
# exercise a `maturin develop` build instead of the built wheel.
for nb in semiconductor pharma cyber predictive_maintenance adverse_drug_reaction drug_drug_interaction; do
  uv run --no-sync --project bindings/uni-db python website/scripts/verify_${nb}_flagship_notebook.py
done
```

### Python Tests (uni-pydantic, 3.14)
Needs the wheel that the notebooks job builds, and installs it instead of compiling. `--frozen` and
`--no-install-package uni-db` keep uv from building the editable uni-db path source;
`--no-sync` keeps it from swapping that build back in. A separate environment keeps
the 3.14 lane off the default `.venv` (under the ignored `target/`).
```bash
( cd bindings/uni-pydantic
  export UV_PYTHON=3.14 UV_PROJECT_ENVIRONMENT=../../target/venv-py314
  uv sync --frozen --group dev --no-install-package uni-db
  uv pip install --python ../../target/venv-py314/bin/python ../uni-db/dist/*.whl
  uv run --no-sync pytest tests/ -v -n auto
  uv run --no-sync mypy --python-version 3.14 src )
```

### Python WASM/Extism Loader Tests
```bash
# The loaders are `#[cfg]`-gated on `wasm-plugins` / `extism-plugins`, which
# `bindings/uni-db` drops from its default set for wheel size, so every loader
# test SKIPS in pr.yml's default-feature pytest run. This lane is the only place
# they actually execute. Build the fixtures BEFORE the wheel — the tests skip on
# a missing fixture exactly as they do on a missing loader, so without them the
# run is vacuously green.
( ./scripts/build-wasm-fixtures.sh
  cd bindings/uni-db
  uv sync --group dev
  uv run maturin develop --features wasm-plugins,extism-plugins
  # Guard: assert the feature build took effect, else the tests below just skip
  # and the lane passes green.
  uv run python -c "
import sys, uni_db._uni_db as ext
missing = [m for m in ('load_wasm_component', 'load_wasm_extism')
           if not hasattr(ext.Uni, m)]
sys.exit('feature build did not take effect; missing: %r' % missing) if missing else None
"
  # stubtest again, against the feature build.
  uv run python -m mypy.stubtest uni_db --mypy-config-file stubtest-mypy.ini \
    --allowlist stubtest-allowlist.txt --ignore-unused-allowlist \
    --ignore-positional-only --ignore-disjoint-bases
  uv run pytest tests/test_wasm_plugin.py tests/test_plugin_conformance.py \
    tests/test_stub_drift.py -v
  # Restore the default-feature wheel for any later local step.
  uv run maturin develop )
```

### Release Guards (ci.yml) — the two that need a toolchain
```bash
python3 scripts/ci/check_publish_list.py   # needs `cargo metadata`
cargo check -p uni-python-onnx             # slim default-features=false wheel compile guard
```

Note that these steps run under `bash -e`, so the **first** failure aborts every
step behind it in the job. A red Release Guards log tells you one step failed,
never how many would have; re-run to green rather than reading the log as a
complete list.

### macOS type check (local only) — before every release
```bash
rustup target add aarch64-apple-darwin   # one-time
scripts/ci/check_macos_types.sh
```

No CI job compiles for macOS before the wheel builds of a release, and by then the
crates are published: 7.1.0 did not compile there. The script finds errors in Rust
code; C code and linking are left to the wheel builds.

### CUDA wheel-graph smoke
```bash
cargo metadata --format-version=1 --manifest-path bindings/uni-db-cuda/Cargo.toml > /dev/null
```

---

### Ignored-test sweep (nightly.yml) — every `#[ignore]`d test no other lane runs

```bash
cargo nextest run --profile soak --workspace --no-fail-fast \
  --exclude uni-tck --exclude uni-python --exclude uni-python-onnx \
  --exclude uni-python-cuda --exclude uni-python-metal \
  --exclude uni-python-onnx-cuda --exclude uni-python-onnx-metal \
  --run-ignored ignored-only -E "$(python3 scripts/ci/ignored_tests.py sweep-filter)"
```

Not a PR or main-push job, but the one place most ignored tests run: probes,
repros, recall benches and the model-backed tests. A new `#[ignore]`d test runs
here by default; one that cannot run unattended goes into `ON_DEMAND` in
`scripts/ci/ignored_tests.py` with the reason. The model-backed tests download
into `.uni_cache/` (override with `UNI_CACHE_DIR`). `--profile soak` is
required: the 1M-row trigger probes take 8–13 minutes in a debug build, past
the default profile's 180 s ceiling.

### The other `nightly.yml` lanes

All use the nextest `soak` profile except loom/shuttle, miri and the benches.
`--profile soak` is what lifts the 180 s ceiling for the long seeds.
```bash
# Soak & Stress
UNI_FORK_SOAK_FORKS=40 UNI_FORK_SOAK_MUTATIONS=300 UNI_FORK_SOAK_RESTARTS=4 ORACLE_SOAK_CASES=10000 \
  cargo nextest run --profile soak -p uni-db -p uni-store -p uni-locy-oracle --run-ignored ignored-only \
  -E '(test(/soak/) | test(/stress/)) and not test(/dqp::/)'
# Fault-model state machine
FAULT_MODEL_RUNS=20 FAULT_MODEL_STEPS=200 cargo nextest run --profile soak -p uni-db \
  --features failpoints --run-ignored ignored-only -E 'test(/fault_model::/)'
# Concurrency model check (loom at 3 preemptions, then shuttle)
LOOM_MAX_PREEMPTIONS=3 cargo nextest run -p uni-store --features loom --test occ_model
cargo nextest run -p uni-store --features shuttle --test occ_model
# Metamorphic, binding (5 shards in CI, each its own seed) and DQP soaks
METAMORPHIC_CASES=50000 cargo nextest run --profile soak -p uni-db --test integration --run-ignored ignored-only \
  -E 'test(/metamorphic::/) and test(soak) and not test(/dqp::/) and not test(/binding::/)'
METAMORPHIC_CASES=10000 PROPTEST_RNG_SEED=<seed> cargo nextest run --profile soak -p uni-db --test integration \
  --run-ignored ignored-only -E 'test(metamorphic::binding::binding_guard_soak)'
DQP_CASES=10000 cargo nextest run --profile soak -p uni-db --test integration --run-ignored ignored-only \
  -E 'test(/metamorphic::dqp::/) and test(soak)'
# ThreadSanitizer on the SSI suite (nightly toolchain, build-std)
RUSTFLAGS=-Zsanitizer=thread PROPTEST_CASES=16 \
TSAN_OPTIONS="suppressions=$PWD/.config/tsan-suppressions.txt:halt_on_error=0:exitcode=66:second_deadlock_stack=1:history_size=4" \
  cargo +nightly nextest run -Z build-std --target x86_64-unknown-linux-gnu -p uni-db --test integration \
  --test-threads 1 -E 'test(/ssi_invariants::/) | test(/ssi_occ_e2e::/) | test(/ssi_stress::/)'
# Miri on uni-crdt
cargo +nightly-2026-07-11 miri test -p uni-crdt --lib -- --test-threads=1
# Benches: stanza check (see the job), type-check, then the three commit benches
cargo check -p uni-db --benches
cargo bench -p uni-db --bench ssi_commit_overhead
cargo bench -p uni-db --bench concurrent_mutations
cargo bench -p uni-db --bench commit_throughput
# Fuzz: the Fuzz Smoke loop above with -max_total_time=300; Cloud: as in ci.yml.
```

---

## 4. Not run locally

- **`gate`** (`ci.yml`) — an aggregator that just depends on the jobs above; nothing to execute.
- **`release.yml`, `release-wheels.yml`, `publish-pydantic.yml`** — publish the crates, the wheels and
  the OGM for a release tag; no local validation value.
- **`deploy-docs.yml`** — publishes the website when a GitHub release is published, or by hand. A push
  does not publish it.
- **`perf-qualify.yml`** — started by hand; measures the perf baseline on the CI machines.

---

## 5. Local-only gotchas

- **`RUSTC_WRAPPER=""`** — see §0. Unset any global wrapper for cargo/maturin.
- **A pipe into `tee` hides a failure unless the shell has `pipefail`.** The
  workflows set `defaults: run: shell: bash` (`bash -eo pipefail`) since
  2026-12-20. Before that the perf gate (`iai_gate.py ... | tee`) and the miri
  steps (`cargo miri test ... | tee`) ran under plain `bash -e` and exited 0 on
  failure: main's perf gate printed FAIL on three consecutive runs while the job
  stayed green. Locally, judge a piped command by `${PIPESTATUS[0]}` or run it
  under `set -o pipefail`.
- **Wheel size: use `--profile dist`, not `--release`.** `maturin build --release` produces a
  wheel ~1.4x the published size (measured: 115.8 MiB vs 83.6 MiB; `lib_uni_db.so` 317.3 vs
  223.5 MiB). `release` uses `codegen-units = 16` for build speed; `dist` uses `1`, which lets
  LLVM dead-strip across crate boundaries — and ~94% of `.text` here is dependencies.
  `release-wheels.yml` passes `--profile dist` in every build job, so a `--release` wheel is not
  comparable to a published one. Profiles live in `.cargo/config.toml`, not `Cargo.toml`.
- **The workspace build needs a job cap on a big box.** `cargo nextest run --workspace`
  at the default `-j$(nproc)` was OOM-killed twice on a 62 GB / 22-core machine, during
  the *compile*, before a single test ran. Several workspace crates link
  datafusion + lance + candle, and enough concurrent rustc processes doing that will
  exhaust the box. `CARGO_BUILD_JOBS=6..8` fixes it and costs little wall-clock, since
  the tail of that build is a handful of long single-crate links that never used the
  extra parallelism anyway. Two related traps:
  - **Judge memory by `available`, not `free`.** At the moment of the kill, `free -g`
    reported 9 GB free and **46 GB available** — the difference is reclaimable page
    cache. A supervisor (or a person) watching `free` will kill a build that has ample
    headroom.
  - **Long builds want a foreground, chunked invocation.** `cargo` caches per-crate
    progress, so re-running the same `cargo build ... --tests` after a timeout resumes
    rather than restarting. Building the target first (`--no-run` / `cargo build
    --tests`) and running the tests second keeps each step short and keeps the
    memory-heavy phase separate from the phase you actually want the output of.
- **`--allow-foreign-machine` does not check your change.** Its own note says
  regressions still fail, and on a foreign machine that is close to vacuous: every
  target already measures ~90% *below* the baseline, and the regression check is
  computed against that same baseline, so a real regression would have to be ~10x
  before it read as positive drift. `worst +0.00%` there is arithmetic on an offset.
  The only local measurement that means anything is **same machine, one variable**:
  measure the tree, change the one thing, re-measure, compare. Measured 2026-09-08
  that way, the #249 write-path reconcile costs **+0.42%** on
  `write_paths::l0_to_l1_flush` (8,331 Ir of 1.97 M) and **+0.05%** on the read paths
  it does not touch — the read-path number being the control that says the write-path
  number is signal rather than drift.
- **Several tests timing out at 30 s at once: check the disk before the code.** On
  2026-10-11 nine tests in two bursts failed with `Operation timed out after 30000ms`
  (one with a commit timeout on the writer lock); each passed alone and in four later
  full runs. The kernel log had two `nvme nvme1: I/O tag ... timeout, completion
  polled` lines in the same window: the drive completed the I/O, but the driver missed
  the interrupt and only found it when its own 30 s `io_timeout` fired, so every test
  waiting on that disk stalled for 30 s. The later runs had no such events. That is a
  correlation (two events, two bursts), not a reproduction. Check with
  `journalctl -k --since <run start> | grep "completion polled"`. Since each test runs
  in its own process, a burst across many tests points at the machine, while a single
  30 s failure points at the test: that same day, one turned out to be a real cursor
  deadline bug.
- **loom timeout** — always pass `LOOM_MAX_PREEMPTIONS=2`; without it the exhaustive model runs past
  the nextest `terminate-after` and reports a false TIMEOUT.
- **A version bump does not reach the editable install.** `bindings/uni-db` declares
  `dynamic = ["version"]`, so maturin derives the version from `Cargo.toml` — but uv caches the
  built editable metadata and does not invalidate it when only `Cargo.toml` moves. After a
  release bump the venv keeps reporting the *old* version indefinitely, so
  `importlib.metadata.version('uni-db')` is not a trustworthy freshness check on its own.
  `maturin develop` writes the right version; the next `uv run`/`uv sync` clobbers it again from
  cache. Fix with `uv sync --reinstall-package uni-db` (add `--extra notebook-runtime` if you
  need it, or the sync strips numpy/onnxruntime/protobuf). `uv cache clean uni-db` alone is not
  enough — sync still treats the existing install as satisfying.
- **`uv run` silently reverts a wheel install.** `uv run` syncs the project environment
  first, which uninstalls anything `uv pip install`-ed over the editable project and restores
  the editable install — discarding the built wheel before a single notebook runs, so the job
  passes having tested a `maturin develop` build. `ci.yml`'s notebooks job now passes
  `--no-sync` on every `uv run`, so it is no longer exposed; the hazard is live for any command
  you add. Pass `--no-sync` (or invoke `.venv/bin/python3` directly) whenever the installed
  artifact matters.
- **Stale wheels in `bindings/uni-db/dist/` after a version bump** — the notebooks job does
  `uv pip install --force-reinstall dist/*.whl`, and that glob matches *every* wheel ever built
  there. Two versions present makes `uv` refuse with "Requirements contain conflicting URLs for
  package `uni-db`". `ci.yml` guards against it explicitly (`rm -f dist/*.whl` in the step "Build Python wheel (uni-db)") —
  its own comment cites a cached runner or a local replication after a version bump, so this is
  not local-only. The failure is quiet in the worst way: the notebooks that run afterwards use
  whatever `maturin develop` left installed, so the job appears to pass while never exercising
  the wheel it exists to test. Keep the `rm` before the build, and assert
  `importlib.metadata.version('uni-db')` matches the workspace version before trusting a run.
- **`maturin develop` needs a `TMPDIR` that exists** — a missing one fails with
  `Failed to create temporary directory ... (os error 2)`. And never judge it through a pipe:
  `maturin develop | tail -N` returns *tail's* exit status, so a failed build looks like success
  and the tests then run against the previous `.so`.
- **Python static-TLS (glibc)** — on some boxes `uv run pytest` can fail with
  `ImportError: ... cannot allocate memory in static TLS block` (a large debug `.so` exhausting
  glibc's static-TLS surplus; CI runners have more surplus so they never hit it). If it triggers,
  preload the built lib via the venv interpreter directly — do **not** `export LD_PRELOAD` globally
  (it poisons `uv`/non-python subprocesses):
  ```bash
  SO=bindings/uni-db/uni_db/_uni_db.abi3.so
  PY=bindings/uni-db/.venv/bin/python3
  LD_PRELOAD="$SO" "$PY" -m pytest tests/ -v -n auto
  ```
  This is a last-resort local fix, not part of the workflow. Keep the preload **venv-scoped**
  as above: a global `export LD_PRELOAD` poisons `uv` and other non-Python subprocesses with
  `undefined symbol: _Py_IncRef`.
- **Notebooks** — run serially (see §3); concurrent runs fail spuriously, not from a code bug.
- **Cloud** — always `docker rm -f uni-localstack` when done so the port/container doesn't linger.
- **Cloud: published ports can be unreachable from the host.** On some machines a
  `-p 4566:4566` container is healthy and serving *inside* the container while every
  connection from the host times out (`curl` gives `http_code=000`, and the tests fail with
  `curl: (56) Recv failure: Connection reset by peer` / `failed to create localstack bucket`).
  This is Docker's port-publishing/NAT path, not LocalStack. Confirm with a minimal case —
  `docker run -d -p 8098:80 nginx:alpine`, then `curl 127.0.0.1:8098` from the host versus
  from inside the container. If it reproduces, start LocalStack with **`--network host`**
  (drop `-p`); the container binds 4566 in the host namespace and the NAT path is bypassed.
  Nothing else changes — endpoint, credentials and every S3 code path under test are
  identical, so the run is still valid evidence. Note this is *not* CI's topology (GitHub
  Actions publishes the port normally), so a pass here means "the cloud tests pass against
  LocalStack", not "the cloud job as CI runs it is reproduced".
- **Cloud: check the readiness wait's exit status.** `timeout 120 bash -c 'until curl ...'`
  returns **124** when it gives up, and the snippet above does not abort on it — the tests
  then run against a dead endpoint and fail ~134s later on connection timeouts, which reads
  like a code failure. Capture the status and stop if it is non-zero.
- **Reranker real-ONNX tests** need network (HF). A flaky download is an infra failure, not a code
  failure — re-run before concluding.
- **`docs/perf/iai-baseline.json` was last measured 2026-12-30 and gates only 3
  targets.** The bench now bounds its measured region with Callgrind
  *instrumentation* (process-global) rather than *collection* (per-thread), so
  work Lance hands to tokio's blocking pool through `spawn_cpu` is counted. Two
  targets failed the pilot's CV < 1.0% rule under the honest metric and are
  recorded ungated with their own reasons: `parse_and_plan_cold` (cross-runner
  CV 7.19%) and `property_read_across_l0_l1` (3.38%).

  To regenerate it after a metric change, dispatch **`perf-qualify.yml`** and
  rebuild from its artifacts. `--gate` takes the **fully-qualified** name
  including the bench id (`read_paths::vertex_lookup_by_id.by_id`); the short
  form is rejected. `--reason` is stamped on every non-gated target except the
  `baselines::` pair, and `--reason-for TARGET=REASON` overrides it per target —
  demotions have different causes and one shared string misattributes at least
  one of them.

  ```bash
  gh workflow run "Perf Qualify (cross-runner iai)" --repo rustic-ai/uni-db --ref main
  gh run view <run-id> --repo rustic-ai/uni-db   # 5 shards must RUN, not skip
  gh run download <run-id> --repo rustic-ai/uni-db --pattern 'iai-shard-*' --dir shards
  python3 scripts/perf/iai_cross_runner.py shards/iai-shard-*   # qualify BEFORE gating
  python3 scripts/perf/iai_baseline.py shards/iai-shard-* --out docs/perf/iai-baseline.json \
    --gate ... --reason "..." --reason-for "target=..."
  ```

  Never generate it from a local run: the committed baseline is CI-measured by
  definition, and a local one bakes this machine's offset into the gate for
  everyone.

  Three things worth knowing, so they are not re-derived:
  - **Qualify on the CROSS-runner column, not the within-runner one.**
    `iai_cross_runner.py` prints both and says so; the gate compares one
    runner's run against a baseline pooled across five.
  - **`off-thr %` is a health check.** Non-zero for anything touching Lance;
    all-zero means the instrumentation gate stopped opening and the numbers are
    main-thread-only again.
  - **The local/CI ~10x gap (#230) was mostly the attribution bug.** This box now
    lands within 1.0-2.3x of CI, not 88-97% below. Do not treat the residual as
    the same phenomenon without re-measuring. `--allow-foreign-machine` remains a
    diagnostic, never the documented command.
- **`cargo deny check` can go red with no change to this repo.** The advisory
  database floats, so a new RUSTSEC entry against a pinned transitive dep turns
  the lane red on a commit that passed yesterday. That is a real finding to
  triage (or add to `deny.toml`'s ignores, deliberately) — not a broken local
  setup, and not something to work around.
- **`fuzz/artifacts/` is gitignored and outlives the run that produced it.** A
  crash file there is not evidence *this* run crashed: check its mtime, and
  replay it (`cargo +nightly fuzz run <target> <artifact>`) before concluding
  anything. The tracked regression inputs live in `fuzz/seeds/<target>`, which is
  a different directory for a different purpose.

## 6. The tests on Windows

No CI job runs the tests on Windows; the release builds its wheel there and nothing more. Run them on a
Windows machine before a release that changes how files, paths, addresses or processes are handled.
A new virtual machine will do. It needs the C++ Build Tools with a Windows SDK, CMake, `protoc`, Git,
rustup, `cargo-nextest` and `uv`.

- **Line endings.** Clone with `git config --global core.autocrlf false`: some tests compare files of the
  repository byte for byte.
- **Long paths.** Two tests store names of any length, and Windows stops at 260 characters unless both the
  system and the program allow more. Set `LongPathsEnabled` to 1 under
  `HKLM\SYSTEM\CurrentControlSet\Control\FileSystem`, and give the test programs the manifest of `uni.exe`:

  ```powershell
  $m = "$PWD\crates\uni-cli\uni.manifest"
  $env:CARGO_TARGET_X86_64_PC_WINDOWS_MSVC_RUSTFLAGS = "-Clink-arg=/MANIFEST:EMBED -Clink-arg=/MANIFESTINPUT:$m"
  ```

- **Virus scanner.** Exclude the checkout, the target directory and the temporary directory. The tests
  write many small files and sync each one; scanned, they run into their time limits.
- **Fewer tests at a time.** Windows syncs the files of a disk one after another, so tests that flush wait for
  each other: with 32 at a time the processor was 9% busy and some thirty tests ran into their limits. Add
  `--test-threads 8` to `cargo nextest run`: the whole took 25 minutes instead of 37.
- **Memory.** A build with one job per core needs more than 4 GB for each. Set `CARGO_BUILD_JOBS`.
- **Python.** `uv sync --group dev` installs `tzdata`, since Windows has no time zone database of its own.

The commands are those of [the Rust and Python tests](#2-pryml--pr-checks-all-three-required).
