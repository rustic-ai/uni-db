//! Per-plugin `rhai::Engine` factory.
//!
//! Builds a Rhai engine configured for the framework's sandbox model:
//!
//! - **Eval disabled** at the symbol level so scripts cannot smuggle in
//!   dynamic code generation.
//! - **Module resolver replaced with a deny-all stub** so `import` always
//!   fails. Modules can only be made available through host-registered
//!   Rhai packages (none are exposed in v1).
//! - **Resource limits** wired from the effective `CapabilitySet`:
//!   `Capability::FuelPerCall(N)` → `Engine::set_max_operations(N)`;
//!   `Capability::MaxCallDepth(N)` → `Engine::set_max_call_levels(N)`;
//!   `Capability::MemoryBytes(N)` → caps on the sizes of a string, an array
//!   and a map: Rhai counts no total. The time of a call and the statement's
//!   timeout or cancellation are looked at between operations
//!   ([`crate::runtime`]).
//! - **Capability-gated host fns** registered conditionally — fns whose
//!   `required_capability` is not in the effective set are simply not
//!   registered, and the script fails at parse-resolution with
//!   `ErrorFunctionNotFound`. This is the in-host analogue of CM's
//!   linker-absence guarantee (proposal §10.2).

#[cfg(feature = "rhai-runtime")]
use rhai::Engine;

use uni_plugin::limits::{DEFAULT_RHAI_OPERATIONS, MAX_RHAI_CALL_DEPTH};
use uni_plugin::{Capability, CapabilitySet};

use crate::host_fns::RhaiHostFnRegistry;

/// Deepest nesting of script functions; a `MaxCallDepth` grant lowers it.
pub const DEFAULT_MAX_CALL_LEVELS: usize = MAX_RHAI_CALL_DEPTH as usize;

/// Operations of one script function call without a `FuelPerCall` grant.
///
/// Rhai's own default of 0 means *unlimited*, so without a cap a script running
/// `while true {}` would hold the thread that evaluates the query. A grant
/// replaces this number, whether higher or lower; none lifts the limit.
pub const DEFAULT_MAX_OPERATIONS: u64 = DEFAULT_RHAI_OPERATIONS;

/// Longest string, in bytes, of a script without a `MemoryBytes` grant.
///
/// A string that doubles outgrows memory in a few dozen operations, so
/// [`DEFAULT_MAX_OPERATIONS`] does not bound it.
pub const DEFAULT_MAX_STRING_SIZE: usize = 64 << 20;

/// Most entries of an array of a script without a `MemoryBytes` grant.
pub const DEFAULT_MAX_ARRAY_SIZE: usize = 4 << 20;

/// Most entries of a map of a script without a `MemoryBytes` grant.
pub const DEFAULT_MAX_MAP_SIZE: usize = 1 << 20;

/// Build a Rhai engine pre-configured for a single plugin's effective
/// capability set.
///
/// The returned Engine has:
/// - Full Rhai stdlib (math, array, map, string, time).
/// - `eval` disabled.
/// - A deny-all module resolver (no `import` statements work).
/// - Resource limits applied from `effective_caps`.
/// - Each `host_fns` spec whose required capability is satisfied has its
///   `register` closure invoked against the engine.
#[cfg(feature = "rhai-runtime")]
#[must_use]
pub fn build_engine(effective_caps: &CapabilitySet, host_fns: &RhaiHostFnRegistry) -> Engine {
    let mut engine = Engine::new();

    // Disable eval — no dynamic code generation inside scripts.
    engine.disable_symbol("eval");

    // Deny-all module resolver. Rhai's `DummyModuleResolver` always
    // returns "ModuleNotFound" for any path, blocking `import` statements.
    engine.set_module_resolver(rhai::module_resolvers::DummyModuleResolver::new());

    // Always cap call depth (stack-overflow protection).
    engine.set_max_call_levels(DEFAULT_MAX_CALL_LEVELS);

    // Always cap the operations; a `FuelPerCall` grant replaces the number.
    engine.set_max_operations(DEFAULT_MAX_OPERATIONS);

    // The same for sizes, which Rhai leaves unlimited too. A `MemoryBytes`
    // grant replaces these.
    engine.set_max_string_size(DEFAULT_MAX_STRING_SIZE);
    engine.set_max_array_size(DEFAULT_MAX_ARRAY_SIZE);
    engine.set_max_map_size(DEFAULT_MAX_MAP_SIZE);

    // Apply resource limits from capabilities.
    apply_resource_limits(&mut engine, effective_caps);
    crate::runtime::watch_progress(&mut engine);

    // Always-available column userdata for vectorized mode.
    crate::columns::register_column_types(&mut engine);

    // Always-available GraphCompute kernel surface. A guest that is never
    // handed a `GcSession` cannot call any kernel; the capability gate is
    // enforced host-side at projection time (proposal §4.6).
    crate::graph_compute::register_graph_compute(&mut engine);

    // Register capability-gated host fns.
    for spec in host_fns.iter() {
        let granted = match &spec.required_capability {
            None => true,
            Some(required) => caps_grant(effective_caps, required),
        };
        if granted {
            // Pass the effective set so the registered fn can enforce
            // call-time attenuation (URL allow-list, key-id match, …).
            (spec.register)(&mut engine, effective_caps);
        }
    }

    engine
}

/// Stub variant used when the `rhai-runtime` feature is disabled — keeps
/// the crate compiling for embedders that only want the trait surface.
#[cfg(not(feature = "rhai-runtime"))]
pub fn build_engine(_effective_caps: &CapabilitySet, _host_fns: &RhaiHostFnRegistry) {}

/// Applies the quotas of `caps`; a loader refuses the ones it cannot apply.
///
/// Zero means *unlimited* to Rhai, so no limit is ever set to it.
#[cfg(feature = "rhai-runtime")]
pub(crate) fn apply_resource_limits(engine: &mut Engine, caps: &CapabilitySet) {
    // Intersected with nothing: only the quotas are left, the lowest of each.
    for cap in CapabilitySet::new().intersect(caps).iter() {
        match cap {
            Capability::FuelPerCall(n) => {
                engine.set_max_operations((*n).max(1));
            }
            Capability::MaxCallDepth(n) => {
                engine.set_max_call_levels((*n).clamp(1, MAX_RHAI_CALL_DEPTH) as usize);
            }
            Capability::MemoryBytes(n) => {
                let bytes = usize::try_from(*n).unwrap_or(usize::MAX);
                let entries = |size: usize| (bytes / size).max(1);
                engine.set_max_string_size(bytes.max(1));
                engine.set_max_array_size(entries(size_of::<rhai::Dynamic>()));
                engine.set_max_map_size(entries(MAP_ENTRY_BYTES));
            }
            _ => {}
        }
    }
}

/// Smallest memory of one map entry: a key and a value in a tree node.
#[cfg(feature = "rhai-runtime")]
const MAP_ENTRY_BYTES: usize = 64;

/// Does the effective set grant a capability variant that satisfies
/// `required`?
///
/// For now this is variant-equality. Pattern-narrowed grants
/// (`Filesystem { read: ["/data/**"] }`) are validated at host-fn-body
/// call time (Phase 5), not at engine-construction time.
fn caps_grant(effective: &CapabilitySet, required: &Capability) -> bool {
    effective.contains_variant(required)
}

#[cfg(all(test, feature = "rhai-runtime"))]
mod tests {
    use super::*;
    use crate::host_fns::RhaiHostFnSpec;
    use std::sync::Arc;

    fn empty_caps() -> CapabilitySet {
        CapabilitySet::new()
    }

    #[test]
    fn eval_is_disabled() {
        let engine = build_engine(&empty_caps(), &RhaiHostFnRegistry::new());
        // `eval` is a Rhai keyword; disable_symbol turns it into a parse
        // error.
        let result = engine.eval::<rhai::Dynamic>(r#"eval("1 + 1")"#);
        assert!(result.is_err(), "eval should be disabled");
    }

    #[test]
    fn import_is_denied() {
        let engine = build_engine(&empty_caps(), &RhaiHostFnRegistry::new());
        let script = r#"import "math" as m; m.pi"#;
        let result = engine.eval::<rhai::Dynamic>(script);
        assert!(
            result.is_err(),
            "import should be denied by module resolver"
        );
    }

    #[test]
    fn ungranted_host_fn_not_registered() {
        let mut host_fns = RhaiHostFnRegistry::new();
        host_fns.register(RhaiHostFnSpec {
            name: "uni.fs.read".to_owned(),
            required_capability: Some(Capability::Filesystem {
                read: uni_plugin::AllowList::only(["/data/**"]).unwrap(),
                write: uni_plugin::AllowList::nothing(),
            }),
            docs: String::new(),
            register: Arc::new(|engine: &mut Engine, _caps: &CapabilitySet| {
                engine.register_fn("uni_fs_read", |_path: &str| "ok".to_string());
            }),
        });
        let engine = build_engine(&empty_caps(), &host_fns);
        let result = engine.eval::<String>(r#"uni_fs_read("/data/x")"#);
        assert!(result.is_err(), "ungranted host fn must not resolve");
    }

    #[test]
    fn granted_host_fn_callable() {
        let mut host_fns = RhaiHostFnRegistry::new();
        let cap = Capability::Filesystem {
            read: uni_plugin::AllowList::only(["/data/**"]).unwrap(),
            write: uni_plugin::AllowList::nothing(),
        };
        host_fns.register(RhaiHostFnSpec {
            name: "uni.fs.read".to_owned(),
            required_capability: Some(cap.clone()),
            docs: String::new(),
            register: Arc::new(|engine: &mut Engine, _caps: &CapabilitySet| {
                engine.register_fn("uni_fs_read", |_path: &str| "ok".to_string());
            }),
        });
        let caps = CapabilitySet::from_iter_of([cap]);
        let engine = build_engine(&caps, &host_fns);
        let result: String = engine
            .eval(r#"uni_fs_read("/data/x")"#)
            .expect("should call");
        assert_eq!(result, "ok");
    }

    #[test]
    fn fuel_limit_trips() {
        // Above the default, so this exercises the granted limit.
        let grant = DEFAULT_MAX_OPERATIONS + 2_000_000;
        let caps = CapabilitySet::from_iter_of([Capability::FuelPerCall(grant)]);
        let engine = build_engine(&caps, &RhaiHostFnRegistry::new());
        // 100M loop iterations cost far more than `grant` operations.
        let script = r#"
            let i = 0;
            while i < 100000000 {
                i += 1;
            }
            i
        "#;
        let result = engine.eval::<i64>(script);
        assert!(
            result.is_err(),
            "a FuelPerCall grant should trip on a long-enough loop"
        );
    }

    #[test]
    fn default_op_limit_floor_applies_without_fuel_grant() {
        // No FuelPerCall grant: the DEFAULT_MAX_OPERATIONS floor must still
        // trip an unbounded loop instead of Rhai's unlimited default.
        let engine = build_engine(&empty_caps(), &RhaiHostFnRegistry::new());
        let script = r#"
            let i = 0;
            while true {
                i += 1;
            }
            i
        "#;
        let result = engine.eval::<i64>(script);
        assert!(
            result.is_err(),
            "the default op-limit floor must trip an unbounded loop without any fuel grant"
        );
    }

    /// A string or array that doubles each step outgrows memory within a few
    /// dozen operations, long before the operation limit.
    #[test]
    fn default_size_limits_apply_without_a_memory_grant() {
        let engine = build_engine(&CapabilitySet::new(), &RhaiHostFnRegistry::new());
        for (start, steps) in [("\"ab\"", 28), ("[1, 2]", 23)] {
            let script = format!("let x = {start}; for i in 0..{steps} {{ x += x; }} x.len()");
            let err = engine.eval::<i64>(&script).unwrap_err().to_string();
            assert!(err.contains("too large"), "{start}: {err}");
        }
        let n: i64 = engine
            .eval("let x = \"ab\"; for i in 0..20 { x += x; } x.len()")
            .unwrap();
        assert_eq!(n, 2 << 20);
    }

    /// The host's number holds below the default as well as above it.
    #[test]
    fn a_fuel_grant_below_the_default_lowers_the_limit() {
        let script = "let i = 0; while i < 50000 { i += 1; } i";
        let run = |caps: &CapabilitySet| {
            build_engine(caps, &RhaiHostFnRegistry::new()).eval::<i64>(script)
        };
        assert_eq!(run(&empty_caps()).unwrap(), 50_000);
        let low = CapabilitySet::from_iter_of([
            Capability::FuelPerCall(1_000),
            Capability::FuelPerCall(100_000_000),
        ]);
        let err = run(&low).unwrap_err().to_string();
        assert!(err.contains("operations"), "{err}");
    }

    #[test]
    fn a_memory_grant_bounds_strings_arrays_and_maps() {
        let caps = CapabilitySet::from_iter_of([Capability::MemoryBytes(1 << 10)]);
        let engine = build_engine(&caps, &RhaiHostFnRegistry::new());
        for script in [
            "let x = \"ab\"; for i in 0..10 { x += x; } x.len()",
            "let x = []; for i in 0..100 { x.push(i); } x.len()",
            "let x = #{}; for i in 0..100 { x.set(\"k\" + i, i); } x.len()",
        ] {
            let err = engine.eval::<i64>(script).unwrap_err().to_string();
            assert!(err.contains("too large"), "{script}: {err}");
        }
        assert_eq!(engine.eval::<i64>("[1, 2, 3].len()").unwrap(), 3);
    }

    #[test]
    fn always_available_fn_registered_with_empty_caps() {
        let mut host_fns = RhaiHostFnRegistry::new();
        host_fns.register(RhaiHostFnSpec {
            name: "uni.always".to_owned(),
            required_capability: None,
            docs: String::new(),
            register: Arc::new(|engine: &mut Engine, _caps: &CapabilitySet| {
                engine.register_fn("uni_always", || 42_i64);
            }),
        });
        let engine = build_engine(&empty_caps(), &host_fns);
        let result: i64 = engine.eval("uni_always()").expect("should call");
        assert_eq!(result, 42);
    }
}
