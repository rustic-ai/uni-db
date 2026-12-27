// Rule `gated-test`: tests behind the feature, and the names that select them.
#[cfg(feature = "failpoints")]
#[tokio::test(flavor = "multi_thread")]
async fn gated_by_its_attribute() {}

#[cfg(all(unix, feature = "failpoints"))]
mod gated_by_its_module {
    #[test]
    fn inner() {}
}

#[path = "common/file_gate.rs"]
mod gated_by_its_file;

#[cfg(feature = "failpoints")]
#[path = "common/mod_line.rs"]
mod gated_by_its_mod_line;

#[cfg(feature = "failpoints")]
mod nightly_model {
    #[test]
    fn not_ignored_so_nightly_skips_it() {}

    /// The nightly command selects it.
    #[test]
    #[ignore = "nightly"]
    fn ignored_and_run_nightly() {}
}

#[cfg(feature = "failpoints")]
mod resilience {
    #[test]
    fn named_by_its_module() {}
}

#[test]
#[cfg(feature = "failpoints")]
fn named_itself_resilience() {}

// Not compiled out without the feature, so other jobs run them.
#[cfg(not(feature = "failpoints"))]
#[test]
fn only_without_the_feature() {}

#[cfg(any(test, feature = "failpoints"))]
#[test]
fn in_every_test_build() {}

#[test]
fn ungated() {}

// Gated, but no test.
#[cfg(feature = "failpoints")]
fn gated_helper() {}

// #[cfg(feature = "failpoints")] #[test] fn gated_in_prose() {}
