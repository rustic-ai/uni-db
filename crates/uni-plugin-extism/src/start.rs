// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Start code of a guest, moved into the timed part of a call.
//!
//! The runtime runs a module's start function and its `_initialize` or
//! `__wasm_call_ctors` export before it starts the clock of a call, where
//! nothing can interrupt them. Counting fuel would end a loop there, but the
//! counter is compiled into the whole module and slows every call.
//!
//! [`Module::new`] makes them ordinary exports under other names, so that the
//! runtime runs no guest code by itself, and [`run`] calls them on each new
//! instance under the limits of the call.

// Rust guideline compliant

use std::borrow::Cow;

use uni_plugin::errors::FnError;
use uni_plugin::limits::GuestCall;
use wasm_encoder::{ExportKind, ExportSection, RawSection};
use wasmparser::{Export, ExternalKind, Parser, Payload, Validator};

use crate::adapter_common::call_export;

/// Export under which [`Module::new`] puts the start function.
const START: &str = "uni:start";

/// Export under which [`Module::new`] puts the initializer.
const INITIALIZE: &str = "uni:initialize";

/// The exports the runtime calls itself, the first of which hides the other.
const INITIALIZERS: [&str; 2] = ["__wasm_call_ctors", "_initialize"];

/// The Haskell runtime's initializer. It takes arguments, which a call of an
/// export cannot pass, so it stays with the runtime.
const HASKELL_INITIALIZER: &str = "hs_init";

/// A guest module as the host instantiates it.
#[derive(Clone, Debug)]
pub(crate) struct Module<'a> {
    pub(crate) bytes: Cow<'a, [u8]>,
    /// Whether guest code runs only where a call is timed. If not, only fuel
    /// can end the start of an instance.
    pub(crate) timed: bool,
}

impl<'a> Module<'a> {
    /// `bytes` with its start code made exports for [`run`] to call.
    pub(crate) fn new(bytes: &'a [u8]) -> Self {
        match defer(bytes) {
            Some(bytes) => Self { bytes, timed: true },
            None => Self::unchanged(bytes),
        }
    }

    /// `bytes` as they are, for a caller that does not know of [`run`].
    pub(crate) fn unchanged(bytes: &'a [u8]) -> Self {
        Self {
            bytes: Cow::Borrowed(bytes),
            timed: false,
        }
    }

    pub(crate) fn into_owned(self) -> Module<'static> {
        Module {
            bytes: Cow::Owned(self.bytes.into_owned()),
            timed: self.timed,
        }
    }
}

/// Runs the start code of a new instance as part of `guest`.
///
/// Does nothing for an instance of a module without any, or of one that
/// [`Module::new`] left as it was.
///
/// # Errors
///
/// As [`call_export`].
pub(crate) fn run(plugin: &mut extism::Plugin, guest: &GuestCall) -> Result<(), FnError> {
    for export in [START, INITIALIZE] {
        if plugin.function_exists(export) {
            call_export(plugin, guest, export, &[])?;
        }
    }
    Ok(())
}

/// The module without code that runs by itself; `None` when it has some that
/// cannot be moved, or when `bytes` are not a module this can read.
fn defer(bytes: &[u8]) -> Option<Cow<'_, [u8]>> {
    if !Parser::is_core_wasm(bytes) {
        return None;
    }
    let mut start = None;
    let mut exports: Vec<Export<'_>> = Vec::new();
    for payload in Parser::new(0).parse_all(bytes) {
        match payload.ok()? {
            Payload::StartSection { func, .. } => start = Some(func),
            Payload::ExportSection(section) => {
                for export in section {
                    exports.push(export.ok()?);
                }
            }
            _ => {}
        }
    }
    let function = |name: &str| {
        exports
            .iter()
            .find(|e| e.name == name && export_kind(e.kind) == Some(ExportKind::Func))
    };
    if function(HASKELL_INITIALIZER).is_some() {
        return None;
    }
    let initializer = INITIALIZERS.iter().find_map(|name| function(name));
    if start.is_none() && initializer.is_none() {
        return Some(Cow::Borrowed(bytes));
    }
    // Also makes sure that the indices used below exist.
    let types = Validator::new().validate_all(bytes).ok()?;
    // The runtime calls an initializer only if it takes and returns nothing.
    let initializer = initializer.map(|e| e.index).filter(|index| {
        let ty = types[types.as_ref().core_function_at(*index)].unwrap_func();
        ty.params().is_empty() && ty.results().is_empty()
    });
    // No export, and so nothing to call: such a module is no plugin.
    if exports.is_empty() || [START, INITIALIZE].iter().any(|n| function(n).is_some()) {
        return None;
    }

    let mut out = wasm_encoder::Module::new();
    for payload in Parser::new(0).parse_all(bytes) {
        match payload.ok()? {
            Payload::StartSection { .. } => {}
            Payload::ExportSection(_) => {
                let mut section = ExportSection::new();
                for export in &exports {
                    let hidden = initializer.is_some() && INITIALIZERS.contains(&export.name);
                    if !hidden {
                        section.export(export.name, export_kind(export.kind)?, export.index);
                    }
                }
                for (name, index) in [(START, start), (INITIALIZE, initializer)] {
                    if let Some(index) = index {
                        section.export(name, ExportKind::Func, index);
                    }
                }
                out.section(&section);
            }
            payload => {
                if let Some((id, range)) = payload.as_section() {
                    let start = usize::try_from(range.start).ok()?;
                    let end = usize::try_from(range.end).ok()?;
                    let data = bytes.get(start..end)?;
                    out.section(&RawSection { id, data });
                }
            }
        }
    }
    Some(Cow::Owned(out.finish()))
}

/// `kind` for the encoder; `None` for one it cannot write.
fn export_kind(kind: ExternalKind) -> Option<ExportKind> {
    match kind {
        ExternalKind::Func => Some(ExportKind::Func),
        ExternalKind::Table => Some(ExportKind::Table),
        ExternalKind::Memory => Some(ExportKind::Memory),
        ExternalKind::Global => Some(ExportKind::Global),
        ExternalKind::Tag => Some(ExportKind::Tag),
        ExternalKind::FuncExact => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The exports of `wasm` as `name index`, and whether it has a start
    /// function.
    fn shape(wasm: &[u8]) -> (Vec<String>, bool) {
        Validator::new().validate_all(wasm).expect("a valid module");
        let (mut names, mut starts) = (Vec::new(), false);
        for payload in Parser::new(0).parse_all(wasm) {
            match payload.unwrap() {
                Payload::StartSection { .. } => starts = true,
                Payload::ExportSection(section) => {
                    names.extend(section.into_iter().map(|e| {
                        let e = e.unwrap();
                        format!("{} {}", e.name, e.index)
                    }));
                }
                _ => {}
            }
        }
        (names, starts)
    }

    fn module(body: &str) -> Vec<u8> {
        wat::parse_str(format!("(module {body})")).expect("the module's text parses")
    }

    #[test]
    fn a_module_without_start_code_is_not_changed() {
        let bytes = module(r#"(func (export "call") (result i32) i32.const 0)"#);
        let module = Module::new(&bytes);
        assert!(module.timed);
        assert!(matches!(module.bytes, Cow::Borrowed(b) if b == bytes));
    }

    #[test]
    fn start_code_becomes_exports_and_the_rest_stays() {
        let bytes = module(
            r#"(memory (export "memory") 1)
               (global $g (mut i32) (i32.const 0))
               (func $start (global.set $g (i32.const 1)))
               (func $init (export "_initialize") (global.set $g (i32.const 2)))
               (func (export "call") (result i32) (global.get $g))
               (start $start)
               (data (i32.const 8) "kept")
               (@custom "note" "kept too")"#,
        );
        let module = Module::new(&bytes);
        assert!(module.timed);
        let (names, starts) = shape(&module.bytes);
        assert_eq!(
            names,
            ["memory 0", "call 2", "uni:start 0", "uni:initialize 1"]
        );
        assert!(!starts);
        for kept in [&b"kept"[..], b"kept too"] {
            assert!(module.bytes.windows(kept.len()).any(|w| w == kept));
        }
    }

    /// The runtime calls the constructors and then does not look further.
    #[test]
    fn constructors_hide_the_other_initializer() {
        let bytes = module(
            r#"(func (export "_initialize"))
               (func (export "__wasm_call_ctors"))
               (func (export "call"))"#,
        );
        let (names, _) = shape(&Module::new(&bytes).bytes);
        assert_eq!(names, ["call 2", "uni:initialize 1"]);
    }

    /// One the runtime would not call.
    #[test]
    fn an_initializer_with_arguments_is_left_alone() {
        let bytes = module(r#"(func (export "_initialize") (param i32)) (func (export "call"))"#);
        let module = Module::new(&bytes);
        assert!(module.timed);
        assert_eq!(shape(&module.bytes).0, ["_initialize 0", "call 1"]);
    }

    #[test]
    fn what_cannot_be_moved_is_left_to_fuel() {
        let haskell = module(r#"(func (export "hs_init") (param i32 i32)) (func $s) (start $s)"#);
        let taken = module(r#"(func (export "uni:start")) (func $s) (start $s)"#);
        for bytes in [&haskell[..], &taken, b"(module)", b""] {
            let module = Module::new(bytes);
            assert!(!module.timed);
            assert_eq!(&*module.bytes, bytes);
        }
    }
}
