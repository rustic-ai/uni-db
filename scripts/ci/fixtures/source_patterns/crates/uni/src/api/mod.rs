// Negative-control fixture for scripts/ci/check_source_patterns.py. Not built.
//
// The allowlist permits one `Executor::root(` here (the executor template);
// a second one must trip the guard.

fn build_executor_template(storage: Storage) -> Executor {
    Executor::root(storage)
}

fn second_root(storage: Storage) -> Executor {
    Executor::root(storage)
}
