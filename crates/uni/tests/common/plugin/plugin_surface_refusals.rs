// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Registrations the engine would never honour are refused when the plugin
//! is installed: surfaces nothing consults (index kinds, collations, logical
//! types), and manifests whose `side_effects`, `determinism` or `provides`
//! contradict what `register()` registers.

// Rust guideline compliant

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_schema::{DataType, Field};
use datafusion::logical_expr::{ColumnarValue, Volatility};
use datafusion::scalar::ScalarValue;
use smol_str::SmolStr;
use uni_db::{PluginRefusal, Uni, UniError};
use uni_plugin::traits::collation::CollationProvider;
use uni_plugin::traits::procedure::{
    ProcedureContext, ProcedureMode, ProcedurePlugin, ProcedureSignature,
};
use uni_plugin::traits::scalar::{ArgType, FnSignature, NullHandling, ScalarPluginFn};
use uni_plugin::{
    AbiRange, Capability, CapabilitySet, Determinism, FnError, Plugin, PluginError, PluginId,
    PluginManifest, PluginRegistrar, ProvidedSurfaces, QName, Scope, SideEffects,
};

type RegisterFn = Box<dyn Fn(&mut PluginRegistrar<'_>) -> Result<(), PluginError> + Send + Sync>;

struct P {
    manifest: PluginManifest,
    register: RegisterFn,
}

fn plugin(id: &str, caps: &[Capability], register: RegisterFn) -> P {
    P {
        manifest: PluginManifest {
            id: PluginId::new(id),
            version: "0.1.0".parse().expect("static version"),
            abi: AbiRange::parse("^1").expect("static abi"),
            depends_on: vec![],
            capabilities: CapabilitySet::from_iter_of(caps.iter().cloned()),
            determinism: Determinism::Pure,
            side_effects: SideEffects::ReadOnly,
            scope: Scope::Instance,
            hash: None,
            signature: None,
            provides: ProvidedSurfaces::default(),
            docs: String::new(),
            metadata: BTreeMap::new(),
        },
        register,
    }
}

impl Plugin for P {
    fn manifest(&self) -> &PluginManifest {
        &self.manifest
    }
    fn register(&self, r: &mut PluginRegistrar<'_>) -> Result<(), PluginError> {
        (self.register)(r)
    }
}

fn refusal(err: &UniError) -> Option<PluginRefusal> {
    match err {
        UniError::PluginRefused { reason, .. } => Some(*reason),
        _ => None,
    }
}

#[derive(Debug)]
struct Coll;

impl CollationProvider for Coll {
    fn name(&self) -> &str {
        "w4.coll"
    }
    fn compare(&self, a: &str, b: &str) -> std::cmp::Ordering {
        a.cmp(b)
    }
}

#[tokio::test]
async fn collation_registration_is_refused() -> anyhow::Result<()> {
    let db = Uni::in_memory().build().await?;
    let err = db
        .add_plugin(plugin(
            "srcoll",
            &[Capability::Collation],
            Box::new(|r| r.collation(Arc::new(Coll)).map(|_| ())),
        ))
        .expect_err("a collation can never be consulted");
    assert_eq!(
        refusal(&err),
        Some(PluginRefusal::SurfaceUnsupported),
        "{err:?}"
    );
    assert!(err.to_string().contains("w4.coll"), "{err}");
    assert!(db.plugin(&PluginId::new("srcoll")).is_none());
    Ok(())
}

#[tokio::test]
async fn index_kind_registration_is_refused() -> anyhow::Result<()> {
    use uni_plugin::traits::index::{IndexBuild, IndexHandle, IndexKind, IndexKindProvider};
    struct K;
    impl IndexKindProvider for K {
        fn kind(&self) -> IndexKind {
            IndexKind::new("w4kind")
        }
        fn build(
            &self,
            _s: &arrow_array::RecordBatch,
            _o: &str,
        ) -> Result<Box<dyn IndexBuild>, FnError> {
            Err(FnError::new(0x100, "unused"))
        }
        fn open(&self, _b: &[u8]) -> Result<Box<dyn IndexHandle>, FnError> {
            Err(FnError::new(0x100, "unused"))
        }
    }
    let db = Uni::in_memory().build().await?;
    let err = db
        .add_plugin(plugin(
            "srkind",
            &[Capability::Index],
            Box::new(|r| {
                r.index_kind(IndexKind::new("w4kind"), Arc::new(K))
                    .map(|_| ())
            }),
        ))
        .expect_err("an index kind can never be consulted");
    assert_eq!(
        refusal(&err),
        Some(PluginRefusal::SurfaceUnsupported),
        "{err:?}"
    );
    assert!(err.to_string().contains("register_index_handle"), "{err}");
    Ok(())
}

#[tokio::test]
async fn builtins_register_no_unconsulted_surfaces() -> anyhow::Result<()> {
    use uni_plugin::traits::index::IndexKind;
    let db = Uni::in_memory().build().await?;
    let reg = db.plugin_registry();
    assert!(reg.iter_index_kinds().is_empty());
    assert!(reg.index_kind(&IndexKind::new("vector")).is_none());
    assert!(reg.logical_type(&SmolStr::new("uri")).is_none());
    assert!(reg.optimizer_rules().is_empty());
    Ok(())
}

struct ConstFn(Volatility);

impl ScalarPluginFn for ConstFn {
    fn signature(&self) -> &FnSignature {
        unreachable!("not invoked by these tests")
    }
    fn invoke(&self, _a: &[ColumnarValue], _r: usize) -> Result<ColumnarValue, FnError> {
        Ok(ColumnarValue::Scalar(ScalarValue::Int64(Some(1))))
    }
}

fn scalar(id: &'static str, local: &'static str, v: Volatility) -> RegisterFn {
    Box::new(move |r| {
        let sig = FnSignature {
            args: vec![],
            returns: ArgType::Primitive(DataType::Int64),
            volatility: v,
            null_handling: NullHandling::PropagateNulls,
        };
        r.scalar_fn(QName::new(id, local), sig, Arc::new(ConstFn(v)))
            .map(|_| ())
    })
}

#[tokio::test]
async fn pure_manifest_cannot_register_volatile_scalar() -> anyhow::Result<()> {
    let db = Uni::in_memory().build().await?;
    let err = db
        .add_plugin(plugin(
            "srdet",
            &[Capability::ScalarFn],
            scalar("srdet", "roll", Volatility::Volatile),
        ))
        .expect_err("determinism = pure with a volatile scalar");
    assert_eq!(
        refusal(&err),
        Some(PluginRefusal::ManifestMismatch),
        "{err:?}"
    );
    assert!(err.to_string().contains("roll"), "{err}");
    let mut p = plugin(
        "srdet",
        &[Capability::ScalarFn],
        scalar("srdet", "roll", Volatility::Volatile),
    );
    p.manifest.determinism = Determinism::Nondeterministic;
    db.add_plugin(p)?;
    Ok(())
}

struct WriteProc(ProcedureSignature);

impl ProcedurePlugin for WriteProc {
    fn signature(&self) -> &ProcedureSignature {
        &self.0
    }
    fn invoke(
        &self,
        _ctx: ProcedureContext<'_>,
        _args: &[ColumnarValue],
    ) -> Result<datafusion::execution::SendableRecordBatchStream, FnError> {
        Err(FnError::new(0x100, "not invoked"))
    }
}

fn write_proc() -> RegisterFn {
    Box::new(|r| {
        let sig = ProcedureSignature {
            args: vec![],
            yields: vec![Field::new("ok", DataType::Boolean, false)],
            reads: uni_plugin::traits::procedure::GraphReads::Nothing,
            mode: ProcedureMode::Write,
            side_effects: SideEffects::ReadOnly,
            null_handling: uni_plugin::traits::scalar::NullHandling::UserHandled,
            docs: String::new(),
        };
        r.procedure(
            QName::new("srfx", "touch"),
            sig.clone(),
            Arc::new(WriteProc(sig)),
        )
        .map(|_| ())
    })
}

#[tokio::test]
async fn read_only_manifest_cannot_register_write_procedure() -> anyhow::Result<()> {
    let db = Uni::in_memory().build().await?;
    let caps = [Capability::Procedure, Capability::ProcedureWrites];
    let err = db
        .add_plugin(plugin("srfx", &caps, write_proc()))
        .expect_err("side_effects = read-only with a write procedure");
    assert_eq!(
        refusal(&err),
        Some(PluginRefusal::ManifestMismatch),
        "{err:?}"
    );
    assert!(err.to_string().contains("touch"), "{err}");
    let mut p = plugin("srfx", &caps, write_proc());
    p.manifest.side_effects = SideEffects::Writes;
    db.add_plugin(p)?;
    Ok(())
}

#[tokio::test]
async fn provides_mismatch_is_refused() -> anyhow::Result<()> {
    let db = Uni::in_memory().build().await?;
    let mut p = plugin(
        "srprov",
        &[Capability::ScalarFn],
        scalar("srprov", "f", Volatility::Immutable),
    );
    p.manifest.provides.scalar_fns = vec![SmolStr::new("f"), SmolStr::new("g")];
    let err = db
        .add_plugin(p)
        .expect_err("provides lists an unregistered g");
    assert_eq!(
        refusal(&err),
        Some(PluginRefusal::ManifestMismatch),
        "{err:?}"
    );
    assert!(err.to_string().contains("`g`"), "{err}");

    let mut p = plugin(
        "srprov",
        &[Capability::ScalarFn],
        scalar("srprov", "f", Volatility::Immutable),
    );
    p.manifest.provides.scalar_fns = vec![SmolStr::new("f")];
    db.add_plugin(p)?;
    Ok(())
}
