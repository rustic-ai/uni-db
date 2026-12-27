// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Guest plugins run under limits the host sets, in every loader.
//!
//! `UniConfig::plugin_limits` and the quotas of a load bound the time, fuel,
//! memory and output of each call of a plugin. A plugin's manifest may ask for
//! less; asking for more refuses the load, and so does a limit the plugin's
//! runtime cannot enforce. A call over a limit fails its statement with
//! `PluginLimitExceeded` naming the plugin and the limit; a cancelled or timed
//! out statement stops the guest it runs; the database stays usable.
//!
//! Before, a host could not raise a Rhai script's operation budget from Python
//! (#377), an Extism, Rhai or Python guest ignored a cancelled statement, a
//! Python function that never returned hung its query for good, and a limit
//! reached came back as an untyped query error.
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration \
//!     --features extism-plugins,wasm-plugins,pyo3-plugins -E 'test(guest_limits)'

// Rust guideline compliant

use std::time::{Duration, Instant};

use uni_db::{PluginLimit, PluginLimits, Uni, UniConfig, UniError};
use uni_plugin::{Capability, CapabilitySet};

/// Longer than any stop takes, shorter than the limits and default timeouts
/// that would end the guest without it.
const PROMPT: Duration = Duration::from_secs(20);

/// A limit no test reaches.
const FAR: u64 = 600_000;

fn caps(quotas: impl IntoIterator<Item = Capability>) -> CapabilitySet {
    let mut caps = CapabilitySet::from_iter_of([
        Capability::ScalarFn,
        Capability::AggregateFn,
        Capability::Procedure,
    ]);
    for quota in quotas {
        caps.insert(quota);
    }
    caps
}

async fn failure(db: &Uni, query: &str) -> UniError {
    match db.session().query(query).await {
        Ok(rows) => panic!("`{query}` succeeds with {} rows", rows.rows().len()),
        Err(e) => e,
    }
}

#[track_caller]
fn assert_limit(err: &UniError, id: &str, want: PluginLimit) {
    match err {
        UniError::PluginLimitExceeded { plugin, limit, .. } => {
            assert_eq!((plugin.as_str(), *limit), (id, want), "{err}");
        }
        other => panic!("expected {id} over its {want}, got {other:?}"),
    }
}

/// `query` never returns by itself: it ends when its token is cancelled and
/// when its timeout passes, each with the statement's own error.
async fn assert_statement_stops_guest(db: &Uni, query: &str) {
    let started = Instant::now();
    let token = tokio_util::sync::CancellationToken::new();
    let canceller = token.clone();
    let cancel = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(300));
        canceller.cancel();
    });
    let err = db
        .session()
        .query_with(query)
        .cancellation_token(token)
        .fetch_all()
        .await
        .expect_err("a cancelled statement fails");
    cancel.join().expect("the canceller does not panic");
    assert!(matches!(err, UniError::Cancelled), "{query}: {err:?}");

    let err = db
        .session()
        .query_with(query)
        .timeout(Duration::from_millis(300))
        .fetch_all()
        .await
        .expect_err("a statement past its timeout fails");
    assert!(matches!(err, UniError::Timeout { .. }), "{query}: {err:?}");
    assert!(started.elapsed() < PROMPT, "{:?}", started.elapsed());
}

/// A database whose policy allows nothing the runtimes would not by default.
async fn db_with(plugin_limits: PluginLimits) -> anyhow::Result<Uni> {
    Ok(Uni::in_memory()
        .config(UniConfig {
            plugin_limits,
            ..UniConfig::default()
        })
        .build()
        .await?)
}

#[cfg(feature = "rhai-plugins")]
mod rhai {
    use super::*;
    use uni_common::PluginRefusal;
    use uni_db::{LimitOverride, PluginRuntimeLimits, RuntimeLimits};

    /// `work(n)` takes about six operations for each step up to `n`.
    fn script(id: &str, extra: &str) -> String {
        format!(
            r#"
            fn uni_manifest() {{
                #{{
                    id: "{id}", version: "0.1.0", determinism: "volatile",
                    scalar_fns: [
                        #{{ name: "work", args: ["int"], returns: "int" }},
                        #{{ name: "spin", args: [], returns: "int" }},
                        #{{ name: "text", args: ["int"], returns: "string" }},
                        #{{ name: "deep", args: ["int"], returns: "int" }},
                    ],
                    aggregate_fns: [
                        #{{ name: "stuck", args: ["int"], returns: "int", state: "int" }},
                    ],
                    procedures: [
                        #{{ name: "rows", args: [], yields: ["n:int"], mode: "read" }},
                    ],
                    {extra}
                }}
            }}
            fn work(n) {{ let i = 0; while i < n {{ i += 1; }} i }}
            fn spin() {{ loop {{ }} }}
            fn text(n) {{ let s = "x"; while s.len() < n {{ s += s; }} s }}
            fn deep(n) {{ if n == 0 {{ 0 }} else {{ 1 + deep(n - 1) }} }}
            fn stuck_init() {{ 0 }}
            fn stuck_accumulate(state, x) {{ loop {{ }} }}
            fn stuck_merge(a, b) {{ a + b }}
            fn stuck_finalize(state) {{ state }}
            fn rows() {{ loop {{ }} }}
            "#
        )
    }

    fn load(db: &Uni, id: &str, extra: &str, quotas: &[Capability]) -> uni_db::Result<()> {
        db.load_rhai_plugin(
            &uni_plugin_rhai::RhaiLoader::new(),
            &script(id, extra),
            &caps(quotas.iter().cloned()),
        )
        .map(drop)
    }

    /// The acceptance of #377: work above the default budget runs once the host
    /// raises it, fails at a budget too low, and the plugins of one database
    /// keep to their own.
    #[tokio::test]
    async fn the_host_sets_the_operation_budget_of_each_plugin() -> anyhow::Result<()> {
        let db = Uni::in_memory().build().await?;
        load(&db, "t.usual", "", &[])?;
        load(&db, "t.raised", "", &[Capability::FuelPerCall(60_000_000)])?;
        load(&db, "t.low", "", &[Capability::FuelPerCall(1_000)])?;

        // About 24 million operations: over the default of 10 million.
        let q = |id: &str| format!("RETURN {id}.work(4000000) AS n");
        let rows = db.session().query(&q("t.raised")).await?;
        assert_eq!(rows.rows()[0].get::<i64>("n")?, 4_000_000);
        assert_limit(
            &failure(&db, &q("t.usual")).await,
            "t.usual",
            PluginLimit::Fuel,
        );
        assert_limit(&failure(&db, &q("t.low")).await, "t.low", PluginLimit::Fuel);

        for (id, n) in [("t.usual", 1000), ("t.low", 10), ("t.raised", 1000)] {
            let rows = db
                .session()
                .query(&format!("RETURN {id}.work({n}) AS n"))
                .await?;
            assert_eq!(rows.rows()[0].get::<i64>("n")?, n, "{id} after a failure");
        }
        Ok(())
    }

    #[tokio::test]
    async fn every_kind_of_function_is_limited() -> anyhow::Result<()> {
        let db = Uni::in_memory().build().await?;
        load(&db, "t.k", "", &[Capability::FuelPerCall(100_000)])?;
        for query in [
            "RETURN t.k.spin() AS n",
            "UNWIND [1, 2] AS x RETURN t.k.stuck(x) AS n",
            "CALL t.k.rows() YIELD n RETURN n",
            "UNWIND [1, 2] AS x WITH x WHERE t.k.spin() = x RETURN x",
        ] {
            assert_limit(&failure(&db, query).await, "t.k", PluginLimit::Fuel);
        }
        Ok(())
    }

    #[tokio::test]
    async fn time_output_depth_and_value_size_are_limited() -> anyhow::Result<()> {
        let db = Uni::in_memory().build().await?;
        let unmetered = Capability::FuelPerCall(u64::MAX);
        let time = [unmetered, Capability::WallClockMillisPerCall(200)];
        load(&db, "t.time", "", &time)?;
        load(&db, "t.out", "", &[Capability::MaxOutputBytes(1_000)])?;
        load(&db, "t.deep", "", &[Capability::MaxCallDepth(8)])?;
        load(&db, "t.mem", "", &[Capability::MemoryBytes(8_192)])?;

        let started = Instant::now();
        let err = failure(&db, "RETURN t.time.spin() AS n").await;
        assert_limit(&err, "t.time", PluginLimit::CallTimeout);
        assert!(started.elapsed() < PROMPT);

        let err = failure(&db, "RETURN t.out.text(4096) AS s").await;
        assert_limit(&err, "t.out", PluginLimit::OutputBytes);
        let err = failure(&db, "RETURN t.deep.deep(20) AS n").await;
        assert_limit(&err, "t.deep", PluginLimit::CallDepth);
        let err = failure(&db, "RETURN t.mem.text(20000) AS s").await;
        assert_limit(&err, "t.mem", PluginLimit::Memory);

        // Within the limits, the same functions answer.
        let rows = db
            .session()
            .query("RETURN t.out.text(64) AS s, t.deep.deep(5) AS n, t.mem.text(64) AS m")
            .await?;
        assert_eq!(rows.rows()[0].get::<String>("s")?.len(), 64);
        assert_eq!(rows.rows()[0].get::<i64>("n")?, 5);
        assert_eq!(rows.rows()[0].get::<String>("m")?.len(), 64);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_stopped_statement_stops_its_script() -> anyhow::Result<()> {
        let db = Uni::in_memory().build().await?;
        let quotas = [
            Capability::FuelPerCall(u64::MAX),
            Capability::WallClockMillisPerCall(FAR),
        ];
        load(&db, "t.s", "", &quotas)?;
        assert_statement_stops_guest(&db, "RETURN t.s.spin() AS n").await;
        assert_statement_stops_guest(&db, "CALL t.s.rows() YIELD n RETURN n").await;
        let rows = db.session().query("RETURN t.s.work(5) AS n").await?;
        assert_eq!(rows.rows()[0].get::<i64>("n")?, 5);
        Ok(())
    }

    /// Statements that run side by side share the places of a plugin: those
    /// that find none wait, however few threads the runtime has.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn queries_over_the_concurrency_limit_all_succeed() -> anyhow::Result<()> {
        let db = Uni::in_memory().build().await?;
        load(&db, "t.many", "", &[Capability::ConcurrentInstances(2)])?;
        let queries: Vec<_> = (0..64)
            .map(|n| {
                let session = db.session();
                let query = format!("RETURN t.many.work({}) AS n", 1000 + n);
                tokio::spawn(async move { session.query(&query).await })
            })
            .collect();
        for (n, query) in (1000..).zip(queries) {
            let rows = query.await??;
            assert_eq!(rows.rows()[0].get::<i64>("n")?, n);
        }
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_stopped_statement_stops_waiting_for_a_place() -> anyhow::Result<()> {
        let db = Uni::in_memory().build().await?;
        let quotas = [
            Capability::FuelPerCall(u64::MAX),
            Capability::WallClockMillisPerCall(FAR),
            Capability::ConcurrentInstances(1),
        ];
        load(&db, "t.busy", "", &quotas)?;
        let stop = tokio_util::sync::CancellationToken::new();
        let holder = tokio::spawn({
            let (session, stop) = (db.session(), stop.clone());
            async move {
                session
                    .query_with("RETURN t.busy.spin() AS n")
                    .timeout(Duration::from_millis(FAR))
                    .cancellation_token(stop)
                    .fetch_all()
                    .await
            }
        });
        // Until the holder has the one place, this call answers.
        let started = Instant::now();
        loop {
            let probe = db
                .session()
                .query_with("RETURN t.busy.work(1) AS n")
                .timeout(Duration::from_millis(300))
                .fetch_all()
                .await;
            if probe.is_err() {
                break;
            }
            assert!(started.elapsed() < PROMPT, "the holder does not start");
        }
        assert_statement_stops_guest(&db, "RETURN t.busy.work(1) AS n").await;
        stop.cancel();
        assert!(matches!(holder.await?, Err(UniError::Cancelled)));
        let rows = db.session().query("RETURN t.busy.work(1) AS n").await?;
        assert_eq!(rows.rows()[0].get::<i64>("n")?, 1);
        Ok(())
    }

    /// A script whose host function runs a statement that calls the script
    /// again: the inner call would wait for the outer one, which waits for it.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_nested_call_fails_at_the_limit_instead_of_waiting() -> anyhow::Result<()> {
        use std::sync::{Arc, Mutex, Weak};
        use uni_plugin_rhai::{RhaiHostFnSpec, RhaiLoader};

        const SCRIPT: &str = r#"
            fn uni_manifest() {
                #{ id: "t.nest", version: "0.1.0", determinism: "volatile",
                   scalar_fns: [
                       #{ name: "outer", args: [], returns: "int" },
                       #{ name: "inner", args: [], returns: "int" },
                   ] }
            }
            fn outer() { ask() }
            fn inner() { 7 }
        "#;

        for (places, answer) in [(1, None), (2, Some(7))] {
            let db = Arc::new(Uni::in_memory().build().await?);
            let failure = Arc::new(Mutex::new(None));
            let mut loader = RhaiLoader::new();
            let (host, seen): (Weak<Uni>, _) = (Arc::downgrade(&db), Arc::clone(&failure));
            let ask = move || -> i64 {
                let session = host.upgrade().expect("the query holds it").session();
                let inner = tokio::task::block_in_place(|| {
                    tokio::runtime::Handle::current()
                        .block_on(async { session.query("RETURN t.nest.inner() AS n").await })
                });
                match inner {
                    Ok(rows) => rows.rows()[0].get::<i64>("n").expect("an integer"),
                    Err(e) => {
                        *seen.lock().expect("not poisoned") = Some(e);
                        -1
                    }
                }
            };
            loader.host_fns_mut().register(RhaiHostFnSpec {
                name: "ask".to_owned(),
                required_capability: None,
                docs: String::new(),
                register: Arc::new(move |engine, _| {
                    engine.register_fn("ask", ask.clone());
                }),
            });
            let quotas = [
                Capability::ConcurrentInstances(places),
                Capability::WallClockMillisPerCall(FAR),
            ];
            db.load_rhai_plugin(&loader, SCRIPT, &caps(quotas))?;

            let started = Instant::now();
            let rows = db.session().query("RETURN t.nest.outer() AS n").await?;
            assert!(started.elapsed() < PROMPT, "{:?}", started.elapsed());
            assert_eq!(rows.rows()[0].get::<i64>("n")?, answer.unwrap_or(-1));
            let failure = failure.lock().expect("not poisoned").take();
            match answer {
                None => assert_limit(
                    &failure.expect("the inner call has no place"),
                    "t.nest",
                    PluginLimit::ConcurrentCalls,
                ),
                Some(_) => assert!(failure.is_none(), "{failure:?}"),
            }
        }
        Ok(())
    }

    /// A write statement stopped at a limit may have written half: its
    /// transaction cannot commit, and nothing of it is there.
    #[tokio::test]
    async fn a_write_stopped_at_a_limit_is_rolled_back() -> anyhow::Result<()> {
        let db = Uni::in_memory().build().await?;
        load(&db, "t.w", "", &[Capability::FuelPerCall(10_000)])?;
        let session = db.session();
        let tx = session.tx().await?;
        tx.execute("CREATE (:Kept {n: 1})").await?;
        let err = tx
            .execute("UNWIND [1, 100000] AS x CREATE (:Half {n: t.w.work(x)})")
            .await
            .expect_err("the second row is over the budget");
        assert_limit(&err, "t.w", PluginLimit::Fuel);
        let err = tx.commit().await.expect_err("the statement failed");
        assert!(
            matches!(err, UniError::TransactionRollbackOnly),
            "a failed write makes its transaction rollback-only: {err:?}"
        );
        let rows = session.query("MATCH (n) RETURN count(n) AS n").await?;
        assert_eq!(rows.rows()[0].get::<i64>("n")?, 0);

        let tx = session.tx().await?;
        tx.execute("CREATE (:Half {n: t.w.work(7)})").await?;
        tx.commit().await?;
        let rows = session.query("MATCH (h:Half) RETURN h.n AS n").await?;
        assert_eq!(rows.rows()[0].get::<i64>("n")?, 7);
        Ok(())
    }

    #[tokio::test]
    async fn a_manifest_lowers_its_limits_and_cannot_raise_them() -> anyhow::Result<()> {
        let db = Uni::in_memory().build().await?;
        load(&db, "t.modest", "limits: #{ fuel_per_call: 1000 },", &[])?;
        assert_limit(
            &failure(&db, "RETURN t.modest.work(100000) AS n").await,
            "t.modest",
            PluginLimit::Fuel,
        );

        // Above the default of the runtime, and above what the host set.
        let greedy = "limits: #{ fuel_per_call: 20000000 },";
        for quotas in [&[][..], &[Capability::FuelPerCall(5_000_000)]] {
            match load(&db, "t.greedy", greedy, quotas) {
                Err(UniError::PluginRefused { plugin, reason, .. }) => {
                    assert_eq!(plugin, "t.greedy");
                    assert_eq!(reason, PluginRefusal::LimitAboveHost);
                }
                other => panic!("a greedy manifest loads: {other:?}"),
            }
        }
        // The host may allow it.
        load(
            &db,
            "t.greedy",
            greedy,
            &[Capability::FuelPerCall(30_000_000)],
        )?;
        Ok(())
    }

    #[tokio::test]
    async fn the_database_policy_is_the_default_and_the_ceiling() -> anyhow::Result<()> {
        let db = db_with(PluginLimits {
            fuel_per_call: Some(50_000),
            ..PluginLimits::default()
        })
        .await?;
        load(&db, "t.p", "", &[])?;
        assert_limit(
            &failure(&db, "RETURN t.p.work(100000) AS n").await,
            "t.p",
            PluginLimit::Fuel,
        );
        load(&db, "t.less", "", &[Capability::FuelPerCall(1_000)])?;
        assert_limit(
            &failure(&db, "RETURN t.less.work(10000) AS n").await,
            "t.less",
            PluginLimit::Fuel,
        );
        let err = load(&db, "t.more", "", &[Capability::FuelPerCall(50_001)])
            .expect_err("above the database's ceiling");
        assert!(matches!(err, UniError::InvalidArgument { .. }), "{err:?}");
        Ok(())
    }

    /// The rule of the database, but for one runtime.
    #[tokio::test]
    async fn a_runtime_may_have_a_ceiling_of_its_own() -> anyhow::Result<()> {
        let db = Uni::in_memory()
            .config(UniConfig {
                plugin_limits: PluginLimits {
                    fuel_per_call: Some(1_000),
                    ..PluginLimits::default()
                },
                plugin_runtime_limits: PluginRuntimeLimits {
                    rhai: RuntimeLimits {
                        fuel_per_call: LimitOverride::Set(1_000_000),
                        ..RuntimeLimits::default()
                    },
                    ..PluginRuntimeLimits::default()
                },
                ..UniConfig::default()
            })
            .build()
            .await?;
        load(&db, "t.own", "", &[])?;
        let rows = db.session().query("RETURN t.own.work(10000) AS n").await?;
        assert_eq!(rows.rows()[0].get::<i64>("n")?, 10_000);
        let err = load(&db, "t.above", "", &[Capability::FuelPerCall(1_000_001)])
            .expect_err("above the ceiling of the runtime");
        assert!(matches!(err, UniError::InvalidArgument { .. }), "{err:?}");
        Ok(())
    }

    #[tokio::test]
    async fn a_limit_that_means_nothing_is_refused() -> anyhow::Result<()> {
        let db = Uni::in_memory().build().await?;
        for quota in [
            Capability::FuelPerCall(0),
            Capability::WallClockMillisPerCall(0),
            Capability::MaxCallDepth(1_000),
            Capability::TotalMemoryBytes(1 << 30),
        ] {
            let err = load(&db, "t.zero", "", std::slice::from_ref(&quota))
                .expect_err("no runtime can keep to it");
            assert!(
                matches!(err, UniError::InvalidArgument { .. }),
                "{quota:?}: {err:?}"
            );
        }
        let zero = Uni::in_memory()
            .config(UniConfig {
                plugin_limits: PluginLimits {
                    max_output_bytes: Some(0),
                    ..PluginLimits::default()
                },
                ..UniConfig::default()
            })
            .build()
            .await;
        assert!(zero.is_err(), "a database without output opens");
        Ok(())
    }
}

/// An Extism guest in text form; its scalars take a number and ignore it.
#[cfg(feature = "extism-plugins")]
mod extism {
    use super::*;
    use uni_common::PluginRefusal;

    fn guest(id: &str, manifest_extra: &str, start: &str) -> Vec<u8> {
        let manifest = format!(
            r#"{{"id":"{id}","version":"0.1.0","abi-extism":"^1","capabilities":[]{manifest_extra}}}"#
        );
        let sig = r#"{"args":[{"kind":"primitive","arrow":"float64"}],"returns":{"kind":"primitive","arrow":"float64"},"volatility":"volatile","null_handling":"propagate"}"#;
        let entry =
            |f: &str| format!(r#"{{"kind":"scalar","qname":"{id}.{f}","signature":{sig}}}"#);
        let register = format!(
            r#"{{"entries":[{},{},{}]}}"#,
            entry("spin"),
            entry("grow"),
            entry("flood")
        );
        let (manifest_len, register_len) = (manifest.len(), register.len());
        let (manifest, register) = (manifest.replace('"', "\\\""), register.replace('"', "\\\""));
        let stem = id.replace('.', "_");
        let wat = format!(
            r#"
(module
  (import "extism:host/env" "alloc" (func $alloc (param i64) (result i64)))
  (import "extism:host/env" "store_u8" (func $store_u8 (param i64 i32)))
  (import "extism:host/env" "output_set" (func $output_set (param i64 i64)))
  (memory 1)
  (data (i32.const 256) "{manifest}")
  (data (i32.const 2048) "{register}")
  (func $put (param $src i32) (param $len i32)
    (local $p i64) (local $i i32)
    (local.set $p (call $alloc (i64.extend_i32_u (local.get $len))))
    (block $done
      (loop $next
        (br_if $done (i32.ge_u (local.get $i) (local.get $len)))
        (call $store_u8
          (i64.add (local.get $p) (i64.extend_i32_u (local.get $i)))
          (i32.load8_u (i32.add (local.get $src) (local.get $i))))
        (local.set $i (i32.add (local.get $i) (i32.const 1)))
        (br $next)))
    (call $output_set (local.get $p) (i64.extend_i32_u (local.get $len))))
  (func (export "manifest") (result i32)
    (call $put (i32.const 256) (i32.const {manifest_len})) (i32.const 0))
  (func (export "register") (result i32)
    (call $put (i32.const 2048) (i32.const {register_len})) (i32.const 0))
  (func (export "invoke_{stem}_spin") (result i32)
    (loop $again (br $again)) (i32.const 0))
  (func (export "invoke_{stem}_grow") (result i32)
    (loop $again (drop (memory.grow (i32.const 16))) (br $again)) (i32.const 0))
  (func (export "invoke_{stem}_flood") (result i32)
    (call $output_set (call $alloc (i64.const 65536)) (i64.const 65536)) (i32.const 0))
  {start})
"#
        );
        wat::parse_str(wat).expect("the guest's text parses")
    }

    fn load(db: &Uni, bytes: &[u8], quotas: &[Capability]) -> uni_db::Result<()> {
        let caps = caps(quotas.iter().cloned());
        db.load_wasm_extism(&uni_plugin_extism::ExtismLoader::new(), bytes, &caps, &caps)
            .map(drop)
    }

    #[tokio::test]
    async fn time_fuel_memory_and_output_are_limited() -> anyhow::Result<()> {
        let db = Uni::in_memory().build().await?;
        let cases = [
            (
                "t.xtime",
                "spin",
                Capability::WallClockMillisPerCall(300),
                PluginLimit::CallTimeout,
            ),
            (
                "t.xfuel",
                "spin",
                Capability::FuelPerCall(1_000_000),
                PluginLimit::Fuel,
            ),
            (
                "t.xmem",
                "grow",
                Capability::MemoryBytes(1 << 21),
                PluginLimit::Memory,
            ),
            (
                "t.xout",
                "flood",
                Capability::MaxOutputBytes(4_096),
                PluginLimit::OutputBytes,
            ),
        ];
        for (id, f, quota, limit) in cases {
            load(&db, &guest(id, "", ""), &[quota])?;
            let started = Instant::now();
            let err = failure(&db, &format!("RETURN {id}.{f}(1.0) AS y")).await;
            assert_limit(&err, id, limit);
            assert!(started.elapsed() < PROMPT, "{id}");
        }
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_stopped_statement_stops_its_guest() -> anyhow::Result<()> {
        let db = Uni::in_memory().build().await?;
        let far = [Capability::WallClockMillisPerCall(FAR)];
        load(&db, &guest("t.xs", "", ""), &far)?;
        assert_statement_stops_guest(&db, "RETURN t.xs.spin(1.0) AS y").await;
        Ok(())
    }

    #[tokio::test]
    async fn a_manifest_cannot_raise_a_limit() -> anyhow::Result<()> {
        let db = Uni::in_memory().build().await?;
        let greedy = guest("t.xg", r#","timeout_ms":60000"#, "");
        let err = load(&db, &greedy, &[]).expect_err("above the default");
        assert!(
            matches!(
                err,
                UniError::PluginRefused {
                    reason: PluginRefusal::LimitAboveHost,
                    ..
                }
            ),
            "{err:?}"
        );
        load(&db, &greedy, &[Capability::WallClockMillisPerCall(120_000)])?;
        Ok(())
    }

    /// The runtime itself runs start code before it starts the clock.
    #[tokio::test]
    async fn start_code_that_never_ends_fails_the_load() -> anyhow::Result<()> {
        let db = Uni::in_memory().build().await?;
        let start = "(func $start (loop $again (br $again))) (start $start)";
        let initialize = r#"(func (export "_initialize") (loop $again (br $again)))"#;
        let cases = [
            (Capability::FuelPerCall(1_000_000), PluginLimit::Fuel),
            (
                Capability::WallClockMillisPerCall(300),
                PluginLimit::CallTimeout,
            ),
        ];
        for code in [start, initialize] {
            for (quota, limit) in cases.clone() {
                let started = Instant::now();
                let err = load(&db, &guest("t.xstart", "", code), &[quota])
                    .expect_err("the start code never ends");
                match err {
                    UniError::PluginLimitExceeded { limit: got, .. } => assert_eq!(got, limit),
                    other => panic!("expected {limit}, got {other:?}"),
                }
                assert!(started.elapsed() < PROMPT);
            }
        }
        Ok(())
    }

    /// Each instance runs its start function and then its initializer, once.
    #[tokio::test]
    async fn start_code_runs_before_the_first_export() -> anyhow::Result<()> {
        // Each writes one digit of the version in the manifest, which is at
        // 256; the second derives its own from the first.
        let digit = 256 + r#"{"id":"t.xinit","version":""#.len();
        let last = digit + "0.1.".len();
        let code = format!(
            r#"
  (func $start (i32.store8 (i32.const {digit})
    (i32.add (i32.load8_u (i32.const {digit})) (i32.const 2))))
  (func (export "_initialize") (i32.store8 (i32.const {last})
    (i32.add (i32.load8_u (i32.const {digit})) (i32.const 1))))
  (start $start)"#
        );
        for quotas in [&[][..], &[Capability::FuelPerCall(100_000_000)]] {
            let db = Uni::in_memory().build().await?;
            let caps = caps(quotas.iter().cloned());
            let outcome = db.load_wasm_extism(
                &uni_plugin_extism::ExtismLoader::new(),
                &guest("t.xinit", "", &code),
                &caps,
                &caps,
            )?;
            assert_eq!(outcome.version, "2.1.3");
        }
        Ok(())
    }
}

/// A WebAssembly component whose algorithms spin or grow their memory.
#[cfg(feature = "wasm-plugins")]
mod wasm {
    use super::*;
    use std::sync::Arc;
    use uni_plugin_builtin::algorithms::graph_compute::GraphComputeRegistry;

    const REGISTER: &str = r#"{"entries":[
 {"kind":"algorithm","qname":"t.wl.sp","args":[],"yields":["nodeId:int","score:float"]},
 {"kind":"algorithm","qname":"t.wl.gro","args":[],"yields":["nodeId:int","score:float"]}
]}"#;

    /// `t.wl.sp` (7 bytes) spins, `t.wl.gro` (8 bytes) grows its memory.
    fn guest(id_extra: &str) -> anyhow::Result<Vec<u8>> {
        let manifest = format!(
            r#"{{"id":"t.wl","version":"0.1.0"{id_extra},"capabilities":[{{"kind":"graph-compute"}},{{"kind":"host-query","read_only":true,"scopes":["**"]}}]}}"#
        );
        let register = REGISTER.replace('\n', "");
        let (manifest_len, register_len) = (manifest.len(), register.len());
        let (manifest, register) = (manifest.replace('"', "\\\""), register.replace('"', "\\\""));
        Ok(wat::parse_str(format!(
            r#"
(component
  (core module $m
    (memory (export "memory") 1)
    (global $bump (mut i32) (i32.const 8192))
    (func (export "realloc") (param i32 i32) (param $align i32) (param $size i32) (result i32)
      (local $p i32)
      (local.set $p (i32.and
        (i32.add (global.get $bump) (i32.sub (local.get $align) (i32.const 1)))
        (i32.xor (i32.sub (local.get $align) (i32.const 1)) (i32.const -1))))
      (global.set $bump (i32.add (local.get $p) (local.get $size)))
      (local.get $p))
    (data (i32.const 256) "{manifest}")
    (data (i32.const 1024) "{register}")
    (func (export "manifest") (result i32)
      (i32.store (i32.const 0) (i32.const 256))
      (i32.store (i32.const 4) (i32.const {manifest_len}))
      (i32.const 0))
    (func (export "register") (result i32)
      (i32.store (i32.const 8) (i32.const 1024))
      (i32.store (i32.const 12) (i32.const {register_len}))
      (i32.const 8))
    (func (export "invoke-algorithm") (param $qp i32) (param $ql i32) (param i32 i32) (result i32)
      (if (i32.eq (local.get $ql) (i32.const 8))
        (then (loop $grow
          (if (i32.eq (memory.grow (i32.const 16)) (i32.const -1)) (then unreachable))
          (br $grow))))
      (loop $again (br $again))
      (i32.const 0))
  )
  (core instance $i (instantiate $m))
  (type $fn-error' (record (field "code" u32) (field "message" string) (field "retryable" bool)))
  (export $fn-error "fn-error" (type $fn-error'))
  (type $res (result (list u8) (error $fn-error)))
  (func (export "manifest") (result string)
    (canon lift (core func $i "manifest") (memory (core memory $i "memory")) (realloc (core func $i "realloc"))))
  (func (export "register") (result string)
    (canon lift (core func $i "register") (memory (core memory $i "memory")) (realloc (core func $i "realloc"))))
  (func (export "invoke-algorithm") (param "qname" string) (param "args-ipc" (list u8)) (result $res)
    (canon lift (core func $i "invoke-algorithm") (memory (core memory $i "memory")) (realloc (core func $i "realloc"))))
)
"#
        ))?)
    }

    async fn db(extra: &str, quotas: &[Capability]) -> anyhow::Result<Uni> {
        let db = Uni::in_memory().build().await?;
        let tx = db.session().tx().await?;
        tx.execute("CREATE (:Node {n: 1})-[:LINKS]->(:Node {n: 2})")
            .await?;
        tx.commit().await?;
        let mut grants = caps(quotas.iter().cloned());
        grants.insert(Capability::Algorithm);
        grants.insert(Capability::GraphCompute);
        grants.insert(Capability::HostQuery {
            read_only: true,
            scopes: uni_plugin::AllowList::everything(),
        });
        let loader =
            uni_plugin_wasm::WasmLoader::new().with_graph(Arc::new(GraphComputeRegistry::new()));
        db.load_wasm_component(&loader, &guest(extra)?, &grants, &grants)?;
        Ok(db)
    }

    fn call(algorithm: &str) -> String {
        format!(
            "CALL {algorithm}({{nodeLabels: ['Node'], edgeTypes: ['LINKS']}}) \
             YIELD nodeId, score RETURN nodeId, score"
        )
    }

    #[tokio::test]
    async fn fuel_and_memory_are_limited() -> anyhow::Result<()> {
        let db = db("", &[Capability::FuelPerCall(1_000_000)]).await?;
        let err = failure(&db, &call("t.wl.sp")).await;
        assert_limit(&err, "t.wl", PluginLimit::Fuel);

        let db = self::db("", &[Capability::MemoryBytes(1 << 22)]).await?;
        let err = failure(&db, &call("t.wl.gro")).await;
        assert_limit(&err, "t.wl", PluginLimit::Memory);
        Ok(())
    }

    /// An algorithm over its time is an incomplete algorithm, as for one whose
    /// kernels run too long.
    #[tokio::test]
    async fn an_algorithm_over_its_time_is_incomplete() -> anyhow::Result<()> {
        let db = db("", &[Capability::WallClockMillisPerCall(300)]).await?;
        match failure(&db, &call("t.wl.sp")).await {
            UniError::GraphComputeIncomplete { detail } => assert_eq!(
                detail.reason,
                uni_common::GraphComputeIncompleteReason::Timeout
            ),
            other => panic!("expected a timeout of the algorithm, got {other:?}"),
        }
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_stopped_statement_stops_its_guest() -> anyhow::Result<()> {
        let db = db("", &[Capability::WallClockMillisPerCall(FAR)]).await?;
        assert_statement_stops_guest(&db, &call("t.wl.sp")).await;
        Ok(())
    }
}

#[cfg(feature = "pyo3-plugins")]
mod python {
    use super::*;
    use pyo3::Python;

    const MODULE: &str = r#"
db.set_version("0.1.0")

@db.scalar_fn("spin", args=["int"], returns="int", determinism="volatile")
def spin(x):
    while True:
        pass

@db.scalar_fn("stubborn", args=["int"], returns="int", determinism="volatile")
def stubborn(x):
    try:
        while True:
            pass
    except BaseException:
        return x

@db.scalar_fn("text", args=["int"], returns="string", determinism="volatile")
def text(n):
    return "x" * n

@db.scalar_fn("same", args=["int"], returns="int", determinism="volatile")
def same(x):
    return x

@db.aggregate_fn("stuck", args=["int"], returns="int")
class Stuck:
    @staticmethod
    def init():
        return 0

    @staticmethod
    def accumulate(state, x):
        while True:
            pass

    @staticmethod
    def merge(a, b):
        return a + b

    @staticmethod
    def finalize(state):
        return state

@db.procedure("forever", args=[], yields=["int"], mode="read")
def forever():
    n = 0
    while True:
        n += 1
        yield {"col0": n}
"#;

    fn load(db: &Uni, id: &str, module: &str, quotas: &[Capability]) -> uni_db::Result<()> {
        Python::initialize();
        let loader = uni_plugin_pyo3::PythonPluginLoader::with_default_plugin_id(id);
        let caps = caps(quotas.iter().cloned());
        Python::attach(|py| db.load_python_plugin(py, &loader, module, id, &caps)).map(drop)
    }

    #[tokio::test]
    async fn every_kind_of_function_is_limited_in_time() -> anyhow::Result<()> {
        let db = Uni::in_memory().build().await?;
        load(
            &db,
            "t.py",
            MODULE,
            &[Capability::WallClockMillisPerCall(300)],
        )?;
        let started = Instant::now();
        for query in [
            "RETURN t.py.spin(1) AS n",
            // Returns normally once interrupted, and is over its time all the same.
            "RETURN t.py.stubborn(1) AS n",
            "UNWIND [1, 2] AS x RETURN t.py.stuck(x) AS n",
            "CALL t.py.forever() YIELD col0 RETURN count(col0) AS n",
        ] {
            let err = failure(&db, query).await;
            assert_limit(&err, "t.py", PluginLimit::CallTimeout);
        }
        assert!(started.elapsed() < PROMPT);
        // The interruption does not reach the next call.
        for n in 0..50 {
            let rows = db
                .session()
                .query(&format!("RETURN t.py.same({n}) AS n"))
                .await?;
            assert_eq!(rows.rows()[0].get::<i64>("n")?, n);
        }
        Ok(())
    }

    #[tokio::test]
    async fn output_is_limited() -> anyhow::Result<()> {
        let db = Uni::in_memory().build().await?;
        load(&db, "t.pout", MODULE, &[Capability::MaxOutputBytes(2_000)])?;
        let err = failure(&db, "RETURN t.pout.text(4096) AS s").await;
        assert_limit(&err, "t.pout", PluginLimit::OutputBytes);
        // An endless generator ends at the limit, not when memory does.
        let err = failure(
            &db,
            "CALL t.pout.forever() YIELD col0 RETURN count(col0) AS n",
        )
        .await;
        assert_limit(&err, "t.pout", PluginLimit::OutputBytes);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_stopped_statement_stops_its_function() -> anyhow::Result<()> {
        let db = Uni::in_memory().build().await?;
        load(
            &db,
            "t.ps",
            MODULE,
            &[Capability::WallClockMillisPerCall(FAR)],
        )?;
        assert_statement_stops_guest(&db, "RETURN t.ps.spin(1) AS n").await;
        Ok(())
    }

    #[tokio::test]
    async fn a_limit_python_cannot_keep_to_is_refused() -> anyhow::Result<()> {
        let db = Uni::in_memory().build().await?;
        for quota in [
            Capability::FuelPerCall(1_000),
            Capability::MemoryBytes(1 << 20),
            Capability::MaxCallDepth(8),
        ] {
            let err = load(&db, "t.pr", MODULE, std::slice::from_ref(&quota))
                .expect_err("Python does not enforce it");
            assert!(
                matches!(err, UniError::InvalidArgument { .. }),
                "{quota:?}: {err:?}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn a_module_body_that_never_ends_fails_the_load() -> anyhow::Result<()> {
        let db = Uni::in_memory().build().await?;
        let err = load(
            &db,
            "t.pb",
            "while True:\n    pass\n",
            &[Capability::WallClockMillisPerCall(300)],
        )
        .expect_err("the module never finishes");
        assert_limit(&err, "t.pb", PluginLimit::CallTimeout);
        Ok(())
    }
}
