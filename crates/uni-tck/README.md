# uni-tck: openCypher TCK Test Harness for Uni

Runs the openCypher Technology Compatibility Kit (TCK, milestone M23) against Uni: 3,929 scenarios in 221 feature files.

The last full run without a declared schema failed none of them and skipped one; see `compliance_reports/schemaless/last_run_report.md`, and `compliance_reports/schema/` for the run with a schema.

## Running

Use the script. It runs every scenario as a test of its own, in parallel, and writes the reports:

```bash
scripts/run_tck_with_report.sh              # all scenarios, without a schema
scripts/run_tck_with_report.sh --both       # without and with a declared schema
UNI_TCK_SCHEMA_MODE=sidecar scripts/run_tck_with_report.sh   # with a declared schema only
scripts/run_tck_with_report.sh "~Match1"    # the scenarios whose name contains Match1
```

Results are written to `target/cucumber/`. A full run also updates `compliance_reports/`; a filtered run does not.

The test targets are:

| Target | What it runs |
|---|---|
| `tck` (`tests/tck.rs`) | the scenarios, each one a test (`harness = false`) |
| `integration` (`tests/integration.rs`) | tests of the harness itself |

```bash
cargo nextest run -p uni-tck --test integration
```

## Structure

```
crates/uni-tck/
├── src/
│   ├── world.rs           # UniWorld: the state of a scenario
│   ├── run_summary.rs     # Summary of a run
│   ├── steps/             # The steps: given, when, then, side effects, procedures
│   ├── parser/            # TCK values (nodes, edges, paths, scalars) and tables
│   ├── matcher/           # Comparison of results and errors
│   └── fixtures/          # Loads the named graphs
├── tests/
│   ├── tck.rs             # Finds and runs the scenarios
│   └── integration.rs     # Tests of the harness
└── tck/
    ├── features/          # The 221 feature files of the TCK
    └── graphs/            # The named graphs of the TCK
```

## A scenario

```gherkin
Scenario: Return a boolean true lower case
  Given any graph
  When executing query:
    """
    RETURN true AS literal
    """
  Then the result should be, in any order:
    | literal |
    | true    |
  And no side effects
```

The harness compares rows in order or as a multiset, as the scenario says, floats with a small tolerance, and errors by phase, type and detail code.

## License

Apache-2.0
