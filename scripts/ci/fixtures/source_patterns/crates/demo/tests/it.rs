// Integration-test code: never production, must not count.
fn it() {
    fail::fail_point!("demo::in-tests-dir");
}

// Integration tests may build planners and executors from scratch.
fn it_construction() {
    let _ = Executor::root(storage());
    let _ = PlannerEnv::detached(schema()).planner();
}
