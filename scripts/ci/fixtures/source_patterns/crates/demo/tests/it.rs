// Integration-test code: never production, must not count.
fn it() {
    fail::fail_point!("demo::in-tests-dir");
}
