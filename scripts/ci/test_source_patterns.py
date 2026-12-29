#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
# Copyright 2024-2026 Dragonscale Team
"""Negative control for scripts/ci/check_source_patterns.py.

Points the guard at scripts/ci/fixtures/source_patterns/, a tree built to trip
every rule, and asserts each violation is reported and that the exemptions
(unit-test modules, `tests/` directories, comments) are not. A guard that
passed everything would pass the real tree too; this is what tells the two
apart.
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
FIXTURE = HERE / "fixtures" / "source_patterns"

MUST_REPORT = [
    "answer-bound: `MAX_ROWS` at crates/uni-query/src/bounds.rs:4 is not listed",
    "answer-bound: `MAX_GONE` is listed for crates/uni-query/src/bounds.rs but is not there",
    "answer-bound: line 5 of the listing is not a new",
    "user-wait: `Instant::now() +` at crates/demo/src/waits.rs:5, "
    "`tokio::time::interval(` at crates/demo/src/waits.rs:9; the allowlist has 0",
    "name-split: `QName::parse(` at crates/demo/src/plugin_names.rs:5, "
    "`.rsplit_once('.')` at crates/demo/src/plugin_names.rs:9; the allowlist has 0",
    "`demo::unregistered` (crates/demo/src/lib.rs:8) is not in",
    "`demo::wrong-kind` (crates/demo/src/lib.rs:17) is listed as 'error'",
    "`demo::stale` is listed but no longer in source",
    "`demo::eval-unregistered` (crates/demo/src/lib.rs:24) is not in",
    "`QueryPlanner::new(` at crates/demo/src/lib.rs:31 builds a planner/executor from scratch",
    "`Executor::root(` at crates/demo/src/lib.rs:35 builds a planner/executor from scratch",
    "`Executor::root_with_writer(` at crates/demo/src/lib.rs:39 builds a planner/executor",
    "`PlannerEnv::detached(` at crates/demo/src/lib.rs:43 builds a planner/executor",
    "`Executor::root(` appears 2 times in crates/uni/src/api/mod.rs",
    "`IndexManager::new(` at crates/uni-bulk/src/index_managers.rs:4 builds an index manager from",
    "exhaustive-match: `lost_lint` (crates/demo/src/walk.rs:15) lacks",
    "exhaustive-match: `renamed_away` is no longer defined in crates/demo/src/walk.rs",
    "exhaustive-match: crates/demo/src/gone.rs (listed for `anything`) does not exist",
    "crdt-decode: `serde_json::from_value::<Crdt>` at crates/demo/src/crdt.rs:6",
    "crdt-decode: `serde_json::from_str::<uni_crdt::Crdt>` at crates/demo/src/crdt.rs:10",
    "crdt-decode: `rmp_serde::from_slice::<Crdt>` at crates/demo/src/crdt.rs:14",
    "crdt-decode: `Crdt::from_msgpack(` at crates/demo/src/crdt.rs:18",
    "crdt-decode: `: Crdt = serde_json::from_` at crates/demo/src/crdt.rs:22",
    "function-dispatch: `second_table` at crates/uni-query-functions/src/dispatch.rs:2 has arms for 4",
    "silent-truth: crates/uni-query-functions/src/dispatch.rs:22",
    "silent-truth: crates/uni-query-functions/src/dispatch.rs:26",
    "constraint-key: `serialize_constraint_key(` at crates/uni-bulk/src/keys.rs:5",
    "constraint-key: `.unique_properties(` at crates/uni-bulk/src/keys.rs:9",
    # value-key.
    "value-key: `fn row_sort_key` at crates/uni-bulk/src/values.rs:4 compares or keys",
    "value-key: `.to_bits()` at crates/uni-bulk/src/values.rs:5 compares or keys",
    "value-key: `ScalarKey` appears 1 times in crates/uni-bulk/src/values.rs, and 2 are",
    "value-key: `fn gone_key` is no longer in crates/uni-bulk/src/values.rs",
    "value-key: line 4 of the listing is not a new",
    "metered-operator: `NoMetrics` (crates/demo/src/exec.rs:5) implements ExecutionPlan without",
    "metered-operator: `HandTimed` (crates/demo/src/unmetered.rs:6) is in a file that builds no",
    # consumed-inputs (a): exhaustive destructure.
    "`build_rest` (crates/demo/src/consumed.rs:9) destructures `DemoBuilder` but uses `..`",
    "`build_hidden` (crates/demo/src/consumed.rs:14) destructures `DemoBuilder` but binds `b` to `_`",
    "`build_missing` (crates/demo/src/consumed.rs:28) does not destructure `DemoBuilder`",
    "consumed-inputs: `vanished` is no longer defined in crates/demo/src/consumed.rs",
    "pending entry for `build_hidden` / `DemoBuilder` (line 11) must name the issue",
    "pending entry for `build_ok` / `DemoBuilder` (line 12) is already exhaustive (crates/demo/src/consumed.rs:19)",
    "pending entry for `build_ignored` / `DemoBuilder` (line 13) is already exhaustive (crates/demo/src/consumed.rs:24)",
    # consumed-inputs (b): option maps.
    "`parse_raw` (crates/demo/src/consumed.rs:61) builds no `OptionMap`",
    "`parse_no_finish` (crates/demo/src/consumed.rs:66) never calls `.finish()`",
    "`parse_early` (crates/demo/src/consumed.rs:72) returns Ok at crates/demo/src/consumed.rs:75",
    "`parse_get` (crates/demo/src/consumed.rs:82) reads key \"extra\" at crates/demo/src/consumed.rs:86",
    # consumed-inputs (c): field liveness.
    "`DemoConfig.dead` (crates/demo/src/consumed.rs) is never read",
    "`DemoConfig.echoed` (crates/demo/src/consumed.rs) is never read",
    "`DemoConfig.cloned` (crates/demo/src/consumed.rs) is never read",
    "`DemoConfig.revived` is listed as dead (line 21) but is read at crates/demo/src/consumed.rs:",
    "dead entry `DemoConfig.unowned` (line 23) must name the issue",
    "dead entry `DemoConfig.dead_no_owner` names no field of a `live` struct",
    # value-decode.
    "value-decode: `Value::Int` at crates/demo/src/cells.rs:5",
    "value-decode: `fn arrow_cell_to_json` at crates/demo/src/cells.rs:8",
    "value-decode: `append_value` at crates/demo/src/cells.rs:11",
    "value-decode: `Value::Float` appears 1 times in crates/demo/src/cells.rs, and 2 are listed",
    "value-decode: `fn gone_to_value` is no longer in crates/demo/src/cells.rs",
    # expression-text: a use beyond the listed one (not the prose or the test).
    "expression-text: `to_string_repr` at crates/demo/src/expressions.rs:3, "
    "crates/demo/src/expressions.rs:6 uses the text",
    "expression-text: `to_string_repr` is no longer in crates/demo/src/expressions_gone.rs",
    # free-variables: the names alone (not with `complete`).
    "free-variables: `.free_variables()` at crates/demo/src/reads.rs:4 is read without",
    "free-variables: `.free_variables()` at crates/demo/src/reads.rs:9 is read without",
    # write-target: a part of a target taken apart without an `else`.
    "write-target: `if let Expr::Property(..)` at crates/uni-query/src/query/executor/write.rs:4",
    "write-target: `if let Value::Map(..)` at crates/uni-query/src/query/executor/write.rs:12",
    # plugin-scope.
    "plugin-scope: `scoped_with_session_context(` at crates/demo/src/scope.rs:4",
    "plugin-scope: `current_session_plugin_registry(` at crates/demo/src/scope.rs:8",
    # statement-thread.
    "statement-thread: `thread::scope` at crates/uni-query/src/threads.rs:4, "
    "`tokio::task::spawn_blocking` at crates/uni-query/src/threads.rs:5, "
    "`.spawn` at crates/uni-query/src/threads.rs:6 starts a thread",
    # statement-runner.
    "statement-runner: `.statement_executor(` at crates/demo/src/runner.rs:4 runs a statement",
    # swallowed-lookup.
    "swallowed-lookup: `.await.unwrap_or(..)` at crates/demo/src/swallow.rs:4 in `probe`",
    "swallowed-lookup: `.await.unwrap_or_default(..)` at crates/demo/src/swallow.rs:10 in `wrapped`",
    "swallowed-lookup: `if let Ok = ...await` at crates/demo/src/swallow.rs:14 in `conditional`",
    "`&& let Ok = ...await` at crates/demo/src/swallow.rs:20 in `chained`",
    "swallowed-lookup: `let Ok = ...await` at crates/demo/src/swallow.rs:26 in `or_else`",
    "swallowed-lookup: `let _ = ...await;` at crates/demo/src/swallow.rs:33 in `dropped`",
    "swallowed-lookup: `Err(_) => absent` at crates/demo/src/swallow.rs:39 in `arm`",
    "`Err(e) => log and absent` at crates/demo/src/swallow.rs:46 in `logged_arm`",
    "`if let Err(e) = ..load..await => log` at crates/demo/src/swallow.rs:54 in `logged_load`",
    "swallowed-lookup: `let Ok = ..decode(..)` at crates/demo/src/swallow.rs:60 in `undecodable`",
    # silent-default.
    "silent-default: `StorageBackend::check_write_fence` (crates/uni-store/src/backend/traits.rs:6)",
    "silent-default: `StorageBackend::notify` (crates/uni-store/src/backend/traits.rs:11)",
    # text-classifier.
    "text-classifier: `constraint_from_message` at crates/demo/src/classifier.rs:5",
    # discarded-field.
    "discarded-field: `let _ = &entry.filter;` at crates/demo/src/discard.rs:5",
    # name-lookup.
    "name-lookup: `schema.labels.get(` at crates/demo/src/names.rs:4",
    "name-lookup: `schema().edge_types.contains_key(` at crates/demo/src/names.rs:6",
    "name-lookup: `label.eq_ignore_ascii_case(` at crates/demo/src/names.rs:9",
    # query-text.
    "query-text: `.replace('`'` at crates/demo/src/text.rs:3 escapes text by hand",
    "query-text: `.replace('\\''` at crates/demo/src/text.rs:6 escapes text by hand",
    "`FilterExpr::Raw(` appears 1 times in crates/demo/src/text.rs (lines 9)",
    "crates/demo/src/text.rs formats a statement from values 2 times (lines 12, 15)",
    "at bindings/uni-pydantic/src/names.py:4 accepts a trailing newline",
    # ogm-state.
    "ogm-state: `._vid` at bindings/uni-pydantic/src/state.py:5",
    "ogm-state: `._pending_new` at bindings/uni-pydantic/src/state.py:6",
    "ogm-state: `._identity_map` at bindings/uni-pydantic/src/state.py:7",
    "ogm-state: `._identity_map` at bindings/uni-pydantic/src/state.py:8",
    "ogm-state: `._dirty` at bindings/uni-pydantic/src/state.py:9",
    "ogm-state: `._mark_clean` at bindings/uni-pydantic/src/state.py:10",
    "ogm-state: `._changed` at bindings/uni-pydantic/src/state.py:11",
    # binding-lock.
    "binding-lock: `inner` at bindings/uni-db/src/builders.rs:4",
    "binding-lock: `shared` at bindings/uni-db/src/builders.rs:5",
    "binding-lock: `short` at bindings/uni-db/src/builders.rs:6",
    "binding-lock: `pl` at bindings/uni-db/src/builders.rs:7",
    "binding-lock: allowlisted `live` is no longer a mutex in bindings/uni-db/src/sync_api.rs",
    # binding-future.
    "binding-future: `tokio::future_into_py` at bindings/uni-db/src/builders.rs:23",
    # pyclass-borrow.
    "pyclass-borrow: `commit` at bindings/uni-db/src/sync_api.rs:4",
    "pyclass-borrow: `run` at bindings/uni-db/src/sync_api.rs:8",
    "pyclass-borrow: `.borrow(` at bindings/uni-db/src/sync_api.rs:13",
    "pyclass-borrow: `.borrow_mut(` at bindings/uni-db/src/sync_api.rs:14",
    "pyclass-borrow: allowlisted `refresh` no longer detaches exclusively in "
    "bindings/uni-db/src/builders.rs",
    # cancel-lock.
    "cancel-lock: `AsyncSession::cancel` at bindings/uni-db/src/async_api.rs:6",
    "cancel-lock: `AsyncSession::__aexit__` at bindings/uni-db/src/async_api.rs:17",
    "cancel-lock: `AsyncTransaction::cancellation_token` is no longer defined",
    # notify-order.
    "notify-order: `.notified()` at crates/demo/src/notify.rs:8",
    # temporal-arith.
    "temporal-arith: `parse_from_rfc3339(` at crates/demo/src/temporal.rs:5",
    "temporal-arith: `timestamp_nanos_opt().unwrap_or(` at crates/demo/src/temporal.rs:7",
    "temporal-arith: `parse_from_str(` at crates/demo/src/temporal.rs:11 ",
    "temporal-arith: `Duration::hours(` at crates/demo/src/temporal.rs:15",
    # file-name.
    "file-name: `Path::from` at crates/demo/src/paths.rs:4 in `marker`",
    "file-name: `.join` at crates/demo/src/paths.rs:8 in `below`",
    "file-name: `format!` at crates/demo/src/paths.rs:12 in `dataset`",
    "file-name: `format!` at crates/uni-bulk/src/tables.rs:2 makes a table's name",
    "file-name: `format!` at crates/uni-bulk/src/tables.rs:6 makes a table's name",
    # open-path-panic.
    "open-path-panic: `.expect` at crates/uni-store/src/snapshot/manager.rs:3 in `manifest`",
    "open-path-panic: `unreachable!` at crates/uni-store/src/snapshot/manager.rs:9 in `kind`",
    # raw-seconds.
    "raw-seconds: `from_secs_f64(` at bindings/uni-db/src/builders.rs:15",
    "raw-seconds: `try_from_secs_f64(` at bindings/uni-db/src/builders.rs:19",
    "raw-seconds: `from_secs_f64(` at bindings/uni-db/src/convert.rs:8",
    # gated-test.
    "gated-test: docs/local_ci_runbook.md does not run the failpoints filter",
    "gated-test: `gated_by_its_attribute` (crates/demo/tests/gated.rs:4, package demo)",
    "gated-test: `gated_by_its_module::inner` (crates/demo/tests/gated.rs:9",
    "gated-test: `gated_by_its_file::in_file` (crates/demo/tests/common/file_gate.rs:4",
    "gated-test: `gated_by_its_mod_line::below_a_gated_mod_line`",
    "gated-test: `nightly_model::not_ignored_so_nightly_skips_it`",
    "gated-test: `other_package_resilience` (crates/uni-bulk/tests/gated.rs:4, package uni-bulk)",
]
MUST_NOT_REPORT = [
    "crates/demo/src/waits.rs:13",
    "crates/demo/src/waits.rs:18",
    "crates/demo/src/waits.rs:21",
    "crates/demo/src/waits.rs:26",
    "crates/demo/src/plugin_names.rs:14",
    "crates/demo/src/plugin_names.rs:17",
    "crates/demo/src/plugin_names.rs:22",
    # A poisoned lock and a unit test.
    "crates/uni-store/src/snapshot/manager.rs:15",
    "crates/uni-store/src/snapshot/manager.rs:21",
    # A constant path, one in prose, a list of text and one in a unit test.
    "crates/demo/src/paths.rs:16",
    "crates/demo/src/paths.rs:17",
    "crates/demo/src/paths.rs:23",
    # A message about a table, prose and a unit test.
    "crates/uni-bulk/src/tables.rs:10",
    "crates/uni-bulk/src/tables.rs:11",
    "crates/uni-bulk/src/tables.rs:17",
    # statement-runner in prose and in a unit-test module.
    "crates/demo/src/runner.rs:7",
    "crates/demo/src/runner.rs:15",
    # A spawn in prose, another type's `spawn` and one in a unit-test module.
    "crates/uni-query/src/threads.rs:9",
    "crates/uni-query/src/threads.rs:11",
    "crates/uni-query/src/threads.rs:17",
    "demo::registered",
    "demo::in-comment",
    "demo::eval-in-comment",
    "demo::in-unit-test",
    "demo::in-tests-dir",
    # Construction in prose, in a unit-test module and in `tests/` is exempt.
    "crates/demo/src/lib.rs:46",
    "crates/demo/src/lib.rs:52",
    "crates/demo/src/lib.rs:53",
    "crates/demo/tests/it.rs",
    "`keeps_lint`",
    # CRDT decode in a comment, in a unit-test module, in `tests/`, and inside
    # uni_crdt::decode itself is exempt.
    "crates/demo/src/crdt.rs:25",
    "crates/demo/src/crdt.rs:30",
    "crates/uni-crdt/src/decode.rs",
    "crates/demo/tests/crdt_it.rs",
    # A constraint key in prose, in a unit-test module, or in a crate that
    # stores no rows.
    "crates/uni-bulk/src/keys.rs:12",
    "crates/uni-bulk/src/keys.rs:17",
    "crates/demo/src/keys.rs",
    # value-key: a listed site, prose, a call, a name that keys no value, and a
    # unit test pass.
    "`fn listed_values_equal`",
    "crates/uni-bulk/src/values.rs:14",
    "crates/uni-bulk/src/values.rs:16",
    "`fn canonical_label_name`",
    "`fn unit_value_key`",
    # A metered operator, one in prose and one in a unit-test module pass.
    "`Metered`",
    "`InComment`",
    "`InUnitTest`",
    "`NoMetrics` (crates/demo/src/exec.rs:5) is in a file that builds no",
    # consumed-inputs: a full destructure, an `ignore`d `_` binding, a pattern
    # inside a tuple variant, a pending entry naming its issue, a clean
    # option parser (raw reads in a comment, a string or a same-named function
    # outside its impl do not count), a field read once, a field read through
    # a called method, a deprecated field and an owned dead field all pass.
    "`build_ok` (",
    "`build_ignored` (",
    "`plan`",
    "pending entry for `build_rest`",
    "pending entry for `build_hidden` / `DemoBuilder` (line 11) is already exhaustive",
    "`Parser::parse_ok`",
    "`parse_ok`",
    "DemoConfig.used",
    "DemoConfig.retired",
    "DemoConfig.owned_dead",
    "`DemoConfig.revived` (crates/demo/src/consumed.rs) is never read",
    # value-decode: a listed copy, a value made of no cell, prose and a test.
    "value-decode: `fn value_to_array`",
    "value-decode: `Value::String`",
    "value-decode: `Value::Bool`",
    # plugin-scope in prose and in a unit-test module is exempt.
    "crates/demo/src/scope.rs:11",
    "crates/demo/src/scope.rs:16",
    # A propagated failure, a matched absence, a comment and a unit test pass.
    "in `propagates`",
    "in `in_unit_test`",
    # A required method, a default that refuses and an allowlisted one pass.
    "`StorageBackend::required`",
    "`StorageBackend::refuses`",
    "`StorageBackend::branching`",
    "`StorageBackend::commented`",
    # A classifier in prose or a unit-test module, and a tagged-message
    # parser of another name, pass.
    "crates/demo/src/classifier.rs:9",
    "crates/demo/src/classifier.rs:16",
    "from_tagged_message",
    # name-lookup: the catalog's lookup, another map, prose and a unit test pass.
    "crates/demo/src/names.rs:13",
    "crates/demo/src/names.rs:14",
    "crates/demo/src/names.rs:15",
    "crates/demo/src/names.rs:16",
    "crates/demo/src/names.rs:22",
    # query-text: a bound value, a message, prose and a unit test pass.
    "crates/demo/src/text.rs:2",
    "bindings/uni-pydantic/src/names.py:5",
    "bindings/uni-pydantic/src/names.py:6",
    # ogm-state: reading the state, prose, and the core itself pass.
    "bindings/uni-pydantic/src/state.py:16",
    "bindings/uni-pydantic/src/state.py:17",
    "bindings/uni-pydantic/src/state.py:18",
    "bindings/uni-pydantic/src/_core.py",
    # binding-lock: a tokio mutex, the wrapper, prose, a unit test, the
    # wrapper's own file and an allowlisted field pass.
    "binding-lock: `tasks`",
    "binding-lock: `good`",
    "binding-lock: `in_prose`",
    "binding-lock: `in_unit_test`",
    "bindings/uni-db/src/shared.rs",
    "binding-lock: `lazy` at bindings/uni-db/src/types.rs",
    # binding-future: the counted call passes.
    "bindings/uni-db/src/builders.rs:27",
    # pyclass-borrow: prose, a refused borrow, a setter that does not detach.
    "bindings/uni-db/src/sync_api.rs:18",
    "bindings/uni-db/src/sync_api.rs:20",
    "pyclass-borrow: `fetch`",
    "pyclass-borrow: `set`",
    # cancel-lock: a lock in prose, in another method, after the
    # cancellation, or in another type passes.
    "`AsyncSession::cancellation_token`",
    "`AsyncTransaction::cancel`",
    "`AsyncTransaction::__aexit__`",
    "AsyncBulkWriter",
    # notify-order: a registered waiter, prose, a unit test, and a file that
    # only calls `notify_one` pass.
    "crates/demo/src/notify.rs:16",
    "crates/demo/src/notify.rs:26",
    "crates/demo/src/notify.rs:31",
    "crates/demo/src/notify_one.rs",
    # temporal-arith: a literal, prose and a unit test pass.
    "crates/demo/src/temporal.rs:20",
    "crates/demo/src/temporal.rs:23",
    "crates/demo/src/temporal.rs:28",
    # function-dispatch: the table itself, and a match with few of its names.
    # silent-truth: a value that is only read, prose and a unit test pass.
    "function-dispatch: `find`",
    "function-dispatch: `a_few`",
    "crates/uni-query-functions/src/dispatch.rs:29",
    "crates/uni-query-functions/src/dispatch.rs:31",
    "crates/uni-query-functions/src/dispatch.rs:37",
    # raw-seconds: the validated conversion, prose and a unit test pass.
    "bindings/uni-db/src/convert.rs:4",
    "bindings/uni-db/src/builders.rs:12",
    "bindings/uni-db/src/builders.rs:28",
    # gated-test: selected by the filter or by the nightly command, not gated, no test.
    "nightly_model::ignored_and_run_nightly",
    "resilience::named_by_its_module",
    "named_itself_resilience",
    "only_without_the_feature",
    "in_every_test_build",
    "`ungated`",
    "gated_helper",
    "gated_in_prose",
]


def main() -> int:
    done = subprocess.run(
        [sys.executable, str(HERE / "check_source_patterns.py"), "--root", str(FIXTURE),
         "--registry", str(FIXTURE / "failpoints.txt"),
         "--exhaustive", str(FIXTURE / "exhaustive_fns.txt"),
         "--consumed", str(FIXTURE / "consumed_inputs.txt"),
         "--answer-bounds", str(FIXTURE / "answer_bounds.txt"),
         "--value-keys", str(FIXTURE / "value_key_sites.txt"),
         "--value-decode", str(FIXTURE / "value_decode_sites.txt"),
         "--expression-text", str(FIXTURE / "expression_text_sites.txt")],
        capture_output=True,
        text=True,
    )
    out = done.stdout + done.stderr
    problems = []
    if done.returncode != 1:
        problems.append(f"expected exit 1 on the fixture, got {done.returncode}")
    problems += [f"not reported: {m!r}" for m in MUST_REPORT if m not in out]
    problems += [f"wrongly reported: {m!r}" for m in MUST_NOT_REPORT if m in out]
    if problems:
        print("check_source_patterns.py negative control failed:")
        print("\n".join(f"  - {p}" for p in problems))
        print("--- guard output ---\n" + out)
        return 1
    print(f"OK: the fixture trips all {len(MUST_REPORT)} violations and none of the "
          f"{len(MUST_NOT_REPORT)} exemptions")
    return 0


if __name__ == "__main__":
    sys.exit(main())
