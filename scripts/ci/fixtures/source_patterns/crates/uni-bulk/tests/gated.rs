// The job does not build this package.
#[cfg(feature = "failpoints")]
#[test]
fn other_package_resilience() {}
