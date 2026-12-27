// Rust guideline compliant
//! Shadow-native test (forward direction).
//!
//! When a native scalar is already registered under qname `mycorp.foo`
//! and the user calls `uni.plugin.declareFunction('mycorp.foo', ...)`,
//! the declaration is refused and nothing is recorded: a record kept as
//! `active=false` would take the name at the first open without the native
//! plugin. A record an earlier release kept is replayed after the active
//! ones, so that it does not take their place.
//!
//! # Reverse direction not covered
//!
//! The opposite direction (declare first, then a native plugin loaded
//! later claims the same qname) is *not* tested because the registry
//! has no `mark_declared_inactive` hook today — it would reject the
//! second registration with `DuplicateRegistration`, leaving the
//! declared record `active=true`. Wiring that direction is net-new
//! infrastructure outside M9 scope (see the M9 status block).

use std::collections::BTreeMap;
use std::sync::{Arc, OnceLock};

use arrow_array::StringArray;
use arrow_schema::DataType;
use datafusion::logical_expr::{ColumnarValue, Volatility};
use datafusion::scalar::ScalarValue;
use semver::Version;
use uni_plugin::traits::procedure::{ProcedureContext, ProcedurePlugin};
use uni_plugin::traits::scalar::{ArgType, FnSignature, ScalarPluginFn};
use uni_plugin::{
    AbiRange, Capability, CapabilitySet, Determinism, FnError, Plugin, PluginError, PluginId,
    PluginManifest, PluginRegistrar, PluginRegistry, ProvidedSurfaces, QName, Scope, SideEffects,
};
use uni_plugin_custom::procedures::DeclareFunctionProcedure;
use uni_plugin_custom::{
    CustomPlugin, DeclaredPlugin, DeclaredPluginStore, NullPersistence, Persistence,
    PersistenceError,
};

/// A native scalar that returns the literal `"native"` regardless of
/// inputs — used to verify it keeps dispatching after a declaration
/// attempts to shadow it.
#[derive(Debug)]
struct NativeMarker;

impl ScalarPluginFn for NativeMarker {
    fn signature(&self) -> &FnSignature {
        static SIG: OnceLock<FnSignature> = OnceLock::new();
        SIG.get_or_init(|| {
            FnSignature::new(
                vec![ArgType::Primitive(DataType::Utf8)],
                ArgType::Primitive(DataType::Utf8),
                Volatility::Immutable,
            )
        })
    }

    fn invoke(&self, _args: &[ColumnarValue], _rows: usize) -> Result<ColumnarValue, FnError> {
        Ok(ColumnarValue::Array(Arc::new(StringArray::from(vec![
            "native",
        ]))))
    }
}

struct NativePlugin {
    manifest: OnceLock<PluginManifest>,
}

impl NativePlugin {
    fn new() -> Self {
        Self {
            manifest: OnceLock::new(),
        }
    }

    fn manifest_value() -> PluginManifest {
        PluginManifest {
            id: PluginId::new("mycorp"),
            version: Version::new(0, 1, 0),
            abi: AbiRange::parse("^1").unwrap(),
            depends_on: vec![],
            capabilities: CapabilitySet::from_iter_of([Capability::ScalarFn]),
            determinism: Determinism::Pure,
            side_effects: SideEffects::ReadOnly,
            scope: Scope::Instance,
            hash: None,
            signature: None,
            provides: ProvidedSurfaces::default(),
            docs: "Native shadow test plugin.".to_owned(),
            metadata: BTreeMap::new(),
        }
    }
}

impl std::fmt::Debug for NativePlugin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NativePlugin").finish()
    }
}

impl Plugin for NativePlugin {
    fn manifest(&self) -> &PluginManifest {
        self.manifest.get_or_init(Self::manifest_value)
    }

    fn register(&self, r: &mut PluginRegistrar<'_>) -> Result<(), PluginError> {
        r.scalar_fn(
            QName::new("mycorp", "foo"),
            FnSignature::new(
                vec![ArgType::Primitive(DataType::Utf8)],
                ArgType::Primitive(DataType::Utf8),
                Volatility::Immutable,
            ),
            Arc::new(NativeMarker),
        )?;
        Ok(())
    }
}

#[test]
fn declared_function_shadowed_by_native() {
    let registry = Arc::new(PluginRegistry::new());

    // 1. Register the native scalar `mycorp.foo` first.
    let native = NativePlugin::new();
    let manifest = native.manifest().clone();
    let mut r = PluginRegistrar::new(manifest.id.clone(), &manifest.capabilities, &registry);
    native.register(&mut r).expect("native register");
    r.commit_to_registry().expect("native commit");

    // 2. Try to declare a function under the same qname.
    let persistence: Arc<dyn Persistence> = Arc::new(NullPersistence);
    let custom =
        CustomPlugin::new(Arc::clone(&registry), Arc::clone(&persistence)).expect("custom plugin");
    let declare = DeclareFunctionProcedure::new(
        Arc::clone(custom.store()),
        Arc::clone(&persistence),
        Arc::clone(custom.registry()),
    );
    let args: Vec<ColumnarValue> = vec![
        ColumnarValue::Scalar(ScalarValue::Utf8(Some("mycorp.foo".to_owned()))),
        ColumnarValue::Scalar(ScalarValue::Utf8(Some("$x".to_owned()))),
        ColumnarValue::Scalar(ScalarValue::Utf8(Some("string".to_owned()))),
        ColumnarValue::Scalar(ScalarValue::Utf8(Some(r#"["x"]"#.to_owned()))),
    ];
    let ctx = ProcedureContext::new();
    let Err(refused) = declare.invoke(ctx, &args) else {
        panic!("a native name was declared");
    };
    assert!(
        refused.to_string().contains("natively registered"),
        "{refused}"
    );
    assert!(
        custom.store().get("mycorp.foo").is_none(),
        "nothing recorded"
    );

    // Native scalar must continue to be the live registration.
    let qn = QName::new("mycorp", "foo");
    let live = registry.scalar_fn(&qn).expect("native still live");
    let out = live
        .function
        .invoke(
            &[ColumnarValue::Scalar(ScalarValue::Utf8(Some(
                "ignored".to_owned(),
            )))],
            1,
        )
        .expect("invoke native");
    let arr = match out {
        ColumnarValue::Array(a) => a,
        ColumnarValue::Scalar(_) => panic!("expected array from native"),
    };
    let s = arr.as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(s.value(0), "native");
}

/// Hands out what an earlier release recorded.
#[derive(Debug)]
struct Recorded(Vec<DeclaredPlugin>);

impl Persistence for Recorded {
    fn save(&self, _: &DeclaredPlugin) -> Result<(), PersistenceError> {
        Ok(())
    }

    fn delete(&self, _: &str) -> Result<(), PersistenceError> {
        Ok(())
    }

    fn load_all(&self) -> Result<Vec<DeclaredPlugin>, PersistenceError> {
        Ok(self.0.clone())
    }
}

/// `lib.P` is `lib.p` to the registry. The later declaration of the two was
/// recorded as shadowed, and sorts first.
#[test]
fn a_shadowed_record_does_not_take_the_name_at_open() {
    let record = |qname: &str, body: &str, declared_by: &str, active| DeclaredPlugin {
        qname: qname.to_owned(),
        kind: "function".to_owned(),
        body: body.to_owned(),
        signature_json: r#"{"return_type": "int", "arg_names": []}"#.to_owned(),
        dependencies: Vec::new(),
        declared_by: declared_by.to_owned(),
        active,
    };
    let registry = Arc::new(PluginRegistry::new());
    let custom = CustomPlugin::new(
        Arc::clone(&registry),
        Arc::new(Recorded(vec![
            record("lib.P", "2", "mallory", false),
            record("lib.p", "1", "alice", true),
        ])),
    )
    .expect("custom plugin");
    custom.reactivate_into_registry().expect("reactivate");
    let active = |qname: &str| custom.store().get(qname).expect(qname).active;
    assert!(active("lib.p"));
    assert!(!active("lib.P"));
}

// Use a tiny private store import just to ensure `DeclaredPluginStore`
// re-export keeps working — pure compile-time hygiene check.
#[allow(dead_code)]
fn _doc_store_re_export() -> Arc<DeclaredPluginStore> {
    Arc::new(DeclaredPluginStore::new())
}
