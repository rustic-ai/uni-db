//! What a negotiated grant admits: "nothing" is never read as "everything".
//!
//! Every grant is written in its serialized form, as a guest manifest or a
//! stored grant carries it, so the parser is part of what is tested.

// Rust guideline compliant

use serde_json::{Value, json};
use uni_plugin::{Capability, CapabilitySet};

/// A capability set from its serialized entries.
fn caps(entries: Value) -> CapabilitySet {
    serde_json::from_value(entries).expect("the grant parses")
}

/// The serialized form of what `guest` gets from `host`.
fn negotiated(guest: Value, host: Value) -> Value {
    serde_json::to_value(caps(guest).intersect(&caps(host))).expect("the grant serializes")
}

/// Disjoint scope lists used to meet in the empty list, which was also how an
/// unrestricted grant was written.
#[test]
fn disjoint_scopes_admit_nothing() {
    let guest = json!([{"kind": "host-query", "read_only": true, "scopes": ["Zzz"]}]);
    let host = json!([{"kind": "host-query", "read_only": true, "scopes": ["Public"]}]);
    let everything = json!([{"kind": "host-query", "read_only": true, "scopes": ["**"]}]);

    let disjoint = negotiated(guest, host);
    let unrestricted = negotiated(everything.clone(), everything);
    assert_eq!(disjoint[0]["scopes"], json!([]), "nothing is common");
    assert_eq!(
        unrestricted[0]["scopes"],
        json!(["**"]),
        "everything is written as itself"
    );
}

/// A narrower prefix is inside a wider one, whichever side names it.
#[test]
fn a_scope_inside_the_other_survives() {
    let wide = json!([{"kind": "host-query", "read_only": true, "scopes": ["Per"]}]);
    let narrow = json!([{"kind": "host-query", "read_only": true, "scopes": ["Person"]}]);
    assert_eq!(
        negotiated(wide.clone(), narrow.clone())[0]["scopes"],
        json!(["Person"])
    );
    assert_eq!(negotiated(narrow, wide)[0]["scopes"], json!(["Person"]));
}

/// An omitted `read_only` asked for writes and an omitted `scopes` for the
/// whole graph.
#[test]
fn an_omitted_host_query_field_is_the_narrow_reading() {
    let parsed = serde_json::to_value(caps(json!([{"kind": "host-query"}]))).expect("serializes");
    assert_eq!(parsed[0]["read_only"], json!(true));
    assert_eq!(parsed[0]["scopes"], json!([]));
}

/// A misspelled field was dropped, so the author's restriction vanished.
#[test]
fn an_unknown_capability_field_is_refused() {
    for entry in [
        json!([{"kind": "host-query", "scope": ["Person"]}]),
        json!([{"kind": "network", "hosts": ["https://a.example/**"]}]),
    ] {
        let parsed = serde_json::from_value::<CapabilitySet>(entry.clone());
        assert!(parsed.is_err(), "{entry} parsed as {parsed:?}");
    }
}

/// The value of the only quota in `set` that `pick` recognizes.
fn quota(set: &CapabilitySet, pick: impl Fn(&Capability) -> Option<u64>) -> Option<u64> {
    set.iter().find_map(pick)
}

/// The guest's own number replaced the host's ceiling.
#[test]
fn a_guest_quota_cannot_exceed_the_host_ceiling() {
    let work = |c: &Capability| match c {
        Capability::GraphComputeWork(w) => Some(*w),
        _ => None,
    };
    let guest = CapabilitySet::from_iter_of([Capability::GraphComputeWork(u64::MAX)]);
    let host = CapabilitySet::from_iter_of([Capability::GraphComputeWork(10)]);
    assert_eq!(quota(&guest.intersect(&host), work), Some(10));
    assert_eq!(quota(&host.intersect(&guest), work), Some(10));
}

/// A guest that does not mention a quota escaped the host's ceiling.
#[test]
fn a_host_quota_applies_to_a_guest_that_omits_it() {
    let host = CapabilitySet::from_iter_of([
        Capability::ScalarFn,
        Capability::WallClockMillisPerCall(250),
    ]);
    let guest = CapabilitySet::from_iter_of([Capability::ScalarFn]);
    let wall = |c: &Capability| match c {
        Capability::WallClockMillisPerCall(ms) => Some(*ms),
        _ => None,
    };
    assert_eq!(quota(&guest.intersect(&host), wall), Some(250));
}

/// A guest asking for global locks kept them under a node-lock grant.
#[test]
fn lock_granularity_is_attenuated() {
    let guest = json!([{"kind": "lock", "granularity": "global"}]);
    let host = json!([{"kind": "lock", "granularity": "nodes"}]);
    assert_eq!(
        negotiated(guest, host),
        json!([{"kind": "lock", "granularity": "nodes"}])
    );
}

/// Whether a grant of `pattern` admits `url`.
fn admits(pattern: &str, url: &str) -> bool {
    caps(json!([{"kind": "network", "allow": [pattern]}]))
        .iter()
        .any(|c| c.network_allows(url))
}

/// Text that merely contains the granted host is not the granted host.
#[test]
fn a_url_is_matched_by_component() {
    for (pattern, url) in [
        // `*` ate a host and the start of a path.
        (
            "https://*.example.com/*",
            "https://evil.test/x.example.com/y",
        ),
        ("https://*.example.com/**", "https://a.b.example.com/y"),
        // Userinfo spells the granted host; the request goes elsewhere.
        (
            "http://127.0.0.1:*/**",
            "http://127.0.0.1:80@169.254.169.254/latest/",
        ),
        (
            "https://api.example.com/**",
            "https://api.example.com@evil.test/",
        ),
        // Dot segments leave the granted path.
        (
            "https://api.example.com/v1/**",
            "https://api.example.com/v1/../admin",
        ),
        (
            "https://api.example.com/v1/**",
            "https://api.example.com/v1/%2e%2e/admin",
        ),
        (
            "https://api.example.com/v1/**",
            "https://api.example.com/v1/.%2E/admin",
        ),
        (
            "https://api.example.com/v1/**",
            "https://api.example.com/v1/..%2fadmin",
        ),
        (
            "https://api.example.com/v1/**",
            "https://api.example.com/v1/%252e%252e%252fadmin",
        ),
        (
            "https://api.example.com/v1/**",
            "https://api.example.com/v1/..\\admin",
        ),
        // Another scheme or port is another service.
        ("https://api.example.com/**", "http://api.example.com/"),
        (
            "https://api.example.com/**",
            "https://api.example.com:8443/",
        ),
    ] {
        assert!(!admits(pattern, url), "`{pattern}` admitted `{url}`");
    }
}

/// One resource, however its URL is spelled.
#[test]
fn equal_urls_match_alike() {
    for (pattern, url) in [
        (
            "https://api.example.com/v1/**",
            "https://api.example.com/v1/x",
        ),
        (
            "https://api.example.com/v1/**",
            "HTTPS://API.Example.COM./v1/x",
        ),
        (
            "https://api.example.com/v1/**",
            "https://api.example.com:443/v1/x",
        ),
        (
            "https://api.example.com/v1/**",
            "https://api.example.com/v2/../v1/x",
        ),
        (
            "https://api.example.com/v1/**",
            "https://api.example.com/%76%31/x",
        ),
        (
            "https://b\u{fc}cher.example/**",
            "https://xn--bcher-kva.example/x",
        ),
        ("http://127.0.0.1/**", "http://0x7f.1/x"),
        ("http://127.0.0.1/**", "http://017700000001/x"),
        ("http://127.0.0.1/**", "http://2130706433/x"),
        ("http://[::1]:8080/**", "http://[0:0:0:0:0:0:0:1]:8080/x"),
        ("https://*.example.com/*", "https://eu.example.com/x?q=1"),
    ] {
        assert!(admits(pattern, url), "`{pattern}` refused `{url}`");
    }
}

/// A pattern that does not parse refuses the manifest instead of matching less
/// or more than its author meant.
#[test]
fn an_invalid_pattern_is_refused_at_parse() {
    let network = |p: &str| json!([{"kind": "network", "allow": [p]}]);
    let read = |p: &str| json!([{"kind": "filesystem", "read": [p]}]);
    let scope = |p: &str| json!([{"kind": "host-query", "scopes": [p]}]);
    for entry in [
        network(""),
        network("api.example.com"),
        network("ftp://api.example.com/**"),
        network("*://api.example.com/**"),
        network("https://user@api.example.com/**"),
        network("https://api.example.*/**"),
        network("https://a.**.example.com/**"),
        network("https://10.0.0.*/**"),
        network("https://api.example.com:x/**"),
        network("https://api.example.com/**/x"),
        network("https://api.example.com/../x"),
        network("https://api.example.com/x?q=1"),
        read(""),
        read("data/**"),
        read("/data/../etc/**"),
        read("/data/**/x"),
        read("/data/x**"),
        scope(""),
        scope("*Person"),
        json!([{"kind": "secret", "ids": [""]}]),
        // Everything beside it does not excuse a bad pattern.
        json!([{"kind": "network", "allow": ["**", "nonsense"]}]),
    ] {
        let parsed = serde_json::from_value::<CapabilitySet>(entry.clone());
        assert!(parsed.is_err(), "{entry} parsed as {parsed:?}");
    }
}

/// A quota can be written in a manifest, and reads back as itself.
#[test]
fn a_quota_round_trips() {
    let entries = json!([
        {"kind": "memory-bytes", "value": 1_048_576},
        {"kind": "graph-compute-work", "value": 7},
    ]);
    let set = caps(entries);
    assert!(set.contains(&Capability::MemoryBytes(1_048_576)));
    assert!(set.contains(&Capability::GraphComputeWork(7)));
    let written = serde_json::to_value(&set).expect("quotas serialize");
    assert_eq!(caps(written), set);
}

/// Generated grants: an intersection never admits what either side refuses.
mod generated {
    use super::{Capability, CapabilitySet, Value, caps, json};
    use proptest::prelude::*;
    use std::collections::BTreeSet;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// One kind of list: how a grant holds it, asks it, and what to ask.
    struct Kind {
        patterns: fn() -> Vec<String>,
        resources: fn() -> Vec<String>,
        grant: fn(Vec<String>) -> Value,
        admits: fn(&Capability, &str) -> bool,
    }

    fn product(parts: &[&[&str]]) -> Vec<String> {
        parts.iter().fold(vec![String::new()], |heads, part| {
            heads
                .iter()
                .flat_map(|head| part.iter().map(move |p| format!("{head}{p}")))
                .collect()
        })
    }

    const NETWORK: Kind = Kind {
        patterns: || {
            product(&[
                &["http://", "https://"],
                &[
                    "a.test",
                    "*.a.test",
                    "**.a.test",
                    "*b.a.test",
                    "b*.a.test",
                    "**.b.a.test",
                    "*.*.a.test",
                    "**",
                    "127.0.0.1",
                    "[::1]",
                ],
                &["", ":*", ":443", ":8080"],
                &[
                    "", "/", "/**", "/*", "/v", "/v/*", "/v/**", "/v*", "/*w", "/*/w", "/a%2Fb",
                ],
            ])
        },
        resources: || {
            product(&[
                &["http://", "https://"],
                &[
                    "a.test",
                    "b.a.test",
                    "bb.a.test",
                    "c.b.a.test",
                    "d.c.b.a.test",
                    "xa.test",
                    "127.0.0.1",
                    "[::1]",
                    "10.0.0.1",
                ],
                &["", ":80", ":8080"],
                &["", "/v", "/v/", "/v/w", "/v/w/x", "/vw", "/a%2Fb", "/w"],
            ])
        },
        grant: |allow| json!([{"kind": "network", "allow": allow}]),
        admits: |cap, url| cap.network_allows(url),
    };

    const READ: Kind = Kind {
        patterns: || {
            product(&[
                &["/a", "/*", "/a*", "/*b"],
                &["", "/b", "/*", "/**", "/b*", "/*/c", "/*c/**"],
            ])
        },
        resources: || {
            product(&[
                &["/a", "/ab", "/b"],
                &["", "/b", "/bc", "/b/c", "/bc/c", "/b/c/d"],
            ])
        },
        grant: |read| json!([{"kind": "filesystem", "read": read}]),
        admits: |cap, path| cap.filesystem_read_allows(path),
    };

    const WRITE: Kind = Kind {
        grant: |write| json!([{"kind": "filesystem", "write": write}]),
        admits: |cap, path| cap.filesystem_write_allows(path),
        ..READ
    };

    const SECRET: Kind = Kind {
        patterns: || product(&[&["a", "*a", "a*", "b*", "*"], &["b", "*b", "/c", "b*c"]]),
        resources: || product(&[&["", "a", "b", "ab", "x"], &["b", "/c", "bc", "b/c", "ab"]]),
        grant: |ids| json!([{"kind": "secret", "ids": ids}]),
        admits: |cap, id| cap.secret_allows(id),
    };

    const KMS: Kind = Kind {
        grant: |ids| json!([{"kind": "kms", "key_ids": ids}]),
        admits: |cap, id| cap.kms_allows(id),
        ..SECRET
    };

    const SCOPE: Kind = Kind {
        patterns: || product(&[&["A", "Ab", "Abc", "B", "a"], &["", "*", "d"]]),
        resources: || product(&[&["A", "Ab", "Abc", "B", "a", "C"], &["", "d", "de"]]),
        grant: |scopes| json!([{"kind": "host-query", "scopes": scopes}]),
        admits: |cap, name| match cap {
            Capability::HostQuery { scopes, .. } => scopes.admits_name(name),
            _ => false,
        },
    };

    impl Kind {
        fn reached(&self, set: &CapabilitySet) -> BTreeSet<String> {
            let mut reached = (self.resources)();
            reached.retain(|r| set.iter().any(|c| (self.admits)(c, r)));
            reached.into_iter().collect()
        }

        fn check(&self) {
            let patterns = (self.patterns)();
            // Lists of none to three patterns; everything one time in eight.
            let list = prop_oneof![
                7 => prop::collection::vec(prop::sample::select(patterns), 0..4),
                1 => Just(vec!["**".to_owned()]),
            ];
            let shared = AtomicUsize::new(0);
            let mut runner = proptest::test_runner::TestRunner::new(ProptestConfig {
                cases: 1500,
                failure_persistence: None,
                ..ProptestConfig::default()
            });
            runner
                .run(&(list.clone(), list), |(a, b)| {
                    let (a, b) = (caps((self.grant)(a)), caps((self.grant)(b)));
                    let (in_a, in_b) = (self.reached(&a), self.reached(&b));
                    let both: BTreeSet<_> = in_a.intersection(&in_b).cloned().collect();
                    for common in [a.intersect(&b), b.intersect(&a)] {
                        let reached = self.reached(&common);
                        prop_assert!(
                            reached.is_subset(&both),
                            "{common:?} admits more than both sides: {:?}",
                            reached.difference(&both).collect::<Vec<_>>()
                        );
                        if !reached.is_empty() && in_a != in_b {
                            shared.fetch_add(1, Ordering::Relaxed);
                        }
                        // What is negotiated is stored and read back.
                        let stored = serde_json::to_value(&common).expect("serializes");
                        prop_assert_eq!(caps(stored), common);
                    }
                    prop_assert_eq!(self.reached(&a.intersect(&a)), in_a);
                    let all = caps((self.grant)(vec!["**".to_owned()]));
                    prop_assert_eq!(self.reached(&b.intersect(&all)), in_b);
                    Ok(())
                })
                .unwrap_or_else(|e| panic!("{e}"));
            let shared = shared.into_inner();
            assert!(shared > 100, "only {shared} pairs had something in common");
        }
    }

    #[test]
    fn urls() {
        NETWORK.check();
    }

    #[test]
    fn read_paths() {
        READ.check();
    }

    #[test]
    fn written_paths() {
        WRITE.check();
    }

    #[test]
    fn secret_ids() {
        SECRET.check();
    }

    #[test]
    fn key_ids() {
        KMS.check();
    }

    #[test]
    fn scopes() {
        SCOPE.check();
    }

    proptest! {
        #![proptest_config(ProptestConfig { failure_persistence: None, ..ProptestConfig::default() })]

        /// The lower quota holds, and the host's holds alone.
        #[test]
        fn quotas(guest in prop::option::of(any::<u64>()), host in prop::option::of(any::<u64>())) {
            let set = |q: Option<u64>| {
                CapabilitySet::from_iter_of(q.map(Capability::MemoryBytes))
            };
            let kept = set(guest).intersect(&set(host));
            let expected = host.map(|h| guest.map_or(h, |g| g.min(h)));
            prop_assert_eq!(kept, set(expected));
        }
    }
}
