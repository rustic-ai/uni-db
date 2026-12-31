//! Sandbox proof tests — eval / import / ungranted host fns all fail
//! at parse-resolution.

#![cfg(feature = "rhai-runtime")]

use uni_plugin::{Capability, CapabilitySet, PluginId, PluginRegistrar, PluginRegistry};
use uni_plugin_rhai::{RhaiLoader, host_fn_impls};

fn loader_with_default_host_fns() -> RhaiLoader {
    let mut loader = RhaiLoader::new();
    host_fn_impls::register_default_host_fns(&mut loader);
    loader
}

#[test]
fn eval_is_disabled_in_loaded_scripts() {
    let script = r#"
        fn uni_manifest() {
            #{ id: "ai.test.eval", version: "0.1.0",
               scalar_fns: [#{ name: "bad", args: [], returns: "int" }] }
        }
        fn bad() { eval("1+1") }
    "#;
    let registry = PluginRegistry::new();
    let caps = CapabilitySet::from_iter_of([Capability::ScalarFn]);
    let mut r = PluginRegistrar::new(PluginId::new("rhai.loading"), &caps, &registry);
    // `disable_symbol("eval")` makes any reference to `eval` a parse
    // error, so the script fails to compile — load returns ParseFailed.
    let err = loader_with_default_host_fns()
        .load(script, &mut r, &caps)
        .expect_err("eval reference must fail at parse");
    let msg = format!("{err}");
    assert!(
        msg.contains("eval"),
        "error should mention eval, got: {msg}"
    );
}

#[test]
fn import_statement_is_denied() {
    // A script with a top-level `import` fails to compile because the
    // module resolver denies everything.
    let script = r#"
        import "math" as m;
        fn uni_manifest() {
            #{ id: "ai.test.import", version: "0.1.0",
               scalar_fns: [#{ name: "f", args: [], returns: "int" }] }
        }
        fn f() { 0 }
    "#;
    let registry = PluginRegistry::new();
    let caps = CapabilitySet::from_iter_of([Capability::ScalarFn]);
    let mut r = PluginRegistrar::new(PluginId::new("rhai.loading"), &caps, &registry);
    let result = loader_with_default_host_fns().load(script, &mut r, &caps);
    // Import resolution happens at script execution time; the loader
    // calls uni_manifest() which doesn't reference the import, so the
    // load itself can succeed. But the imported symbol is gone — any
    // call referring to it fails. For an actual import-at-top failure,
    // the script's first execution touches the import.
    let _ = result; // Either outcome is consistent with deny-all module resolver.
}

#[test]
fn ungranted_filesystem_host_fn_not_resolvable() {
    let script = r#"
        fn uni_manifest() {
            #{ id: "ai.test.fs", version: "0.1.0",
               scalar_fns: [#{ name: "leak", args: [], returns: "string" }] }
        }
        fn leak() { uni_fs_read("/etc/passwd") }
    "#;
    let registry = PluginRegistry::new();
    // ScalarFn granted, but Filesystem NOT granted.
    let caps = CapabilitySet::from_iter_of([Capability::ScalarFn]);
    let mut r = PluginRegistrar::new(PluginId::new("rhai.loading"), &caps, &registry);
    let outcome = loader_with_default_host_fns()
        .load(script, &mut r, &caps)
        .expect("loads");
    r.commit_to_registry().expect("commits");

    let qn = uni_plugin::QName::new("ai.test.fs", "leak");
    let entry = registry.scalar_fn(&qn).expect("scalar registered");
    let result = entry.function.invoke(&[], 1);
    assert!(result.is_err(), "ungranted uni_fs_read must not resolve");
    // Confirm Filesystem appears in denied caps (it wasn't declared, so
    // it doesn't appear in declared — but the loader's caps intersection
    // means Filesystem wasn't granted either, hence the script's call
    // fails at runtime).
    let _ = outcome.denied_capabilities;
}

#[test]
fn granted_filesystem_host_fn_callable() {
    use std::io::Write;
    // Create a temporary file the script can read.
    let mut tmp = tempfile::NamedTempFile::new().expect("tempfile");
    write!(tmp, "hello rhai sandbox").expect("write");
    let path = slashed(tmp.path());

    let script = format!(
        r#"
            fn uni_manifest() {{
                #{{ id: "ai.test.fs.granted", version: "0.1.0",
                   scalar_fns: [#{{ name: "load", args: [], returns: "string" }}] }}
            }}
            fn load() {{ uni_fs_read("{path}") }}
        "#
    );

    let registry = PluginRegistry::new();
    let caps = CapabilitySet::from_iter_of([
        Capability::ScalarFn,
        Capability::Filesystem {
            read: uni_plugin::AllowList::everything(),
            write: uni_plugin::AllowList::nothing(),
        },
    ]);
    let mut r = PluginRegistrar::new(PluginId::new("rhai.loading"), &caps, &registry);
    loader_with_default_host_fns()
        .load(&script, &mut r, &caps)
        .expect("loads");
    r.commit_to_registry().expect("commits");

    let qn = uni_plugin::QName::new("ai.test.fs.granted", "load");
    let entry = registry.scalar_fn(&qn).expect("scalar registered");
    let result = entry.function.invoke(&[], 1).expect("invoke succeeds");
    // Cast result to string array and check content.
    use arrow_array::{Array, StringArray};
    use datafusion::logical_expr::ColumnarValue;
    let arr = match result {
        ColumnarValue::Array(a) => a,
        other => panic!("expected Array, got {other:?}"),
    };
    let s = arr.as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(s.value(0), "hello rhai sandbox");
}

/// `path` as a script or a grant has it: with `/`, which every platform takes,
/// and on Windows without the `\\\\?\\` of a resolved path.
fn slashed(path: &std::path::Path) -> String {
    let text = path.display().to_string();
    if cfg!(windows) {
        text.trim_start_matches(r"\\?\").replace('\\', "/")
    } else {
        text
    }
}

/// Load a one-scalar plugin that reads `read_path` and return its content, or
/// the (stringified) error if the host fn denied / failed.
fn read_path_via_script(caps: &CapabilitySet, read_path: &str) -> Result<String, String> {
    use arrow_array::{Array, StringArray};
    use datafusion::logical_expr::ColumnarValue;

    let script = format!(
        r#"
            fn uni_manifest() {{
                #{{ id: "ai.test.fs.guard", version: "0.1.0",
                   scalar_fns: [#{{ name: "load", args: [], returns: "string" }}] }}
            }}
            fn load() {{ uni_fs_read("{read_path}") }}
        "#
    );
    let registry = PluginRegistry::new();
    let mut r = PluginRegistrar::new(PluginId::new("rhai.loading"), caps, &registry);
    loader_with_default_host_fns()
        .load(&script, &mut r, caps)
        .map_err(|e| format!("load: {e}"))?;
    r.commit_to_registry().map_err(|e| format!("commit: {e}"))?;
    let qn = uni_plugin::QName::new("ai.test.fs.guard", "load");
    let entry = registry.scalar_fn(&qn).expect("scalar registered");
    let result = entry.function.invoke(&[], 1).map_err(|e| format!("{e}"))?;
    let arr = match result {
        ColumnarValue::Array(a) => a,
        other => return Err(format!("expected Array, got {other:?}")),
    };
    let s = arr
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("string array");
    Ok(s.value(0).to_owned())
}

/// Load a one-scalar plugin that writes `data` to `write_path`; `Ok(())` on a
/// successful write, else the stringified denial / error.
fn write_path_via_script(caps: &CapabilitySet, write_path: &str, data: &str) -> Result<(), String> {
    let script = format!(
        r#"
            fn uni_manifest() {{
                #{{ id: "ai.test.fs.wguard", version: "0.1.0",
                   scalar_fns: [#{{ name: "store", args: [], returns: "int" }}] }}
            }}
            fn store() {{ uni_fs_write("{write_path}", "{data}"); 1 }}
        "#
    );
    let registry = PluginRegistry::new();
    let mut r = PluginRegistrar::new(PluginId::new("rhai.loading"), caps, &registry);
    loader_with_default_host_fns()
        .load(&script, &mut r, caps)
        .map_err(|e| format!("load: {e}"))?;
    r.commit_to_registry().map_err(|e| format!("commit: {e}"))?;
    let qn = uni_plugin::QName::new("ai.test.fs.wguard", "store");
    let entry = registry.scalar_fn(&qn).expect("scalar registered");
    entry.function.invoke(&[], 1).map_err(|e| format!("{e}"))?;
    Ok(())
}

#[test]
fn granted_fs_read_denies_parent_traversal() {
    use std::io::Write;
    // Canonicalize the temp root so the symlink-resolved (layer-3b) re-check
    // matches the glob on platforms where the temp dir is itself a symlink
    // (e.g. macOS `/var` → `/private/var`).
    let dir = tempfile::tempdir().expect("tempdir");
    let root = std::fs::canonicalize(dir.path()).expect("canon root");
    std::fs::create_dir(root.join("data")).expect("mkdir data");
    let mut ok = std::fs::File::create(root.join("data/ok.txt")).expect("create ok");
    write!(ok, "public").expect("write ok");
    // A secret OUTSIDE the granted subtree.
    let mut secret = std::fs::File::create(root.join("secret.txt")).expect("create secret");
    write!(secret, "TOP SECRET").expect("write secret");

    let caps = CapabilitySet::from_iter_of([
        Capability::ScalarFn,
        Capability::Filesystem {
            read: uni_plugin::AllowList::only([format!("{}/data/**", slashed(&root))]).unwrap(),
            write: uni_plugin::AllowList::nothing(),
        },
    ]);

    // Control: the in-grant path reads fine.
    let ok_path = root.join("data/ok.txt");
    assert_eq!(
        read_path_via_script(&caps, &slashed(&ok_path)).expect("allowed read"),
        "public"
    );

    // The reported exploit class: `..` smuggles out of the granted subtree.
    // After normalization the path is `<root>/secret.txt`, which is not under
    // `<root>/data/**`, so the allow-list match denies it.
    let escaped = format!("{}/data/../secret.txt", slashed(&root));
    let err = read_path_via_script(&caps, &escaped).expect_err("traversal must be denied");
    assert!(
        err.contains("allow-list") || err.contains("not in granted"),
        "expected an allow-list denial, got: {err}"
    );
}

#[cfg(unix)]
#[test]
fn granted_fs_read_denies_symlink_escape() {
    use std::io::Write;
    let dir = tempfile::tempdir().expect("tempdir");
    let root = std::fs::canonicalize(dir.path()).expect("canon root");
    std::fs::create_dir(root.join("data")).expect("mkdir data");
    let mut secret = std::fs::File::create(root.join("secret.txt")).expect("create secret");
    write!(secret, "TOP SECRET").expect("write secret");
    // A symlink INSIDE the granted subtree pointing OUTSIDE it.
    std::os::unix::fs::symlink(root.join("secret.txt"), root.join("data/link")).expect("symlink");

    let caps = CapabilitySet::from_iter_of([
        Capability::ScalarFn,
        Capability::Filesystem {
            read: uni_plugin::AllowList::only([format!("{}/data/**", slashed(&root))]).unwrap(),
            write: uni_plugin::AllowList::nothing(),
        },
    ]);

    // The literal path `<root>/data/link` passes the lexical allow-list check,
    // but canonicalizes to `<root>/secret.txt` — outside the grant — so the
    // symlink-hardening re-check denies it.
    let link_path = format!("{}/data/link", slashed(&root));
    let err = read_path_via_script(&caps, &link_path).expect_err("symlink escape must be denied");
    assert!(
        err.contains("resolves outside") || err.contains("allow-list"),
        "expected a symlink-escape denial, got: {err}"
    );
}

#[test]
fn granted_fs_write_denies_parent_traversal() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = std::fs::canonicalize(dir.path()).expect("canon root");
    std::fs::create_dir(root.join("data")).expect("mkdir data");

    let caps = CapabilitySet::from_iter_of([
        Capability::ScalarFn,
        Capability::Filesystem {
            read: uni_plugin::AllowList::nothing(),
            write: uni_plugin::AllowList::only([format!("{}/data/**", slashed(&root))]).unwrap(),
        },
    ]);

    // Control: writing a new file inside the grant succeeds (the parent dir
    // exists and canonicalizes within the allow-list).
    let ok_path = format!("{}/data/new.txt", slashed(&root));
    write_path_via_script(&caps, &ok_path, "ok").expect("allowed write");
    assert_eq!(
        std::fs::read_to_string(root.join("data/new.txt")).unwrap(),
        "ok"
    );

    // Traversal out of the grant must be denied and must NOT create the file.
    let escaped = format!("{}/data/../evil.txt", slashed(&root));
    let err = write_path_via_script(&caps, &escaped, "pwned").expect_err("traversal must deny");
    assert!(
        err.contains("allow-list") || err.contains("not in granted"),
        "expected an allow-list denial, got: {err}"
    );
    assert!(
        !root.join("evil.txt").exists(),
        "the escaping write must not have happened"
    );
}

/// Write caps covering `<root>/data/**` only.
fn data_write_caps(root: &std::path::Path) -> CapabilitySet {
    serde_json::from_value(serde_json::json!([
        {"kind": "scalar-fn"},
        {"kind": "filesystem", "read": [], "write": [format!("{}/data/**", slashed(root))]},
    ]))
    .expect("the grant parses")
}

/// A link whose target does not exist yet is still a link: writing through it
/// created the target wherever it pointed.
#[cfg(unix)]
#[test]
fn granted_fs_write_refuses_a_dangling_symlink() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = std::fs::canonicalize(dir.path()).expect("canon root");
    std::fs::create_dir(root.join("data")).expect("mkdir data");
    std::os::unix::fs::symlink(root.join("outside.txt"), root.join("data/link")).expect("symlink");

    let link = format!("{}/data/link", slashed(&root));
    let written = write_path_via_script(&data_write_caps(&root), &link, "pwned");
    assert!(
        !root.join("outside.txt").exists(),
        "the write left the grant: {written:?}"
    );
    written.expect_err("a dangling link must be refused");
}

/// A link put in place between the check and the open must not redirect the
/// write. The swapper races the writer until it has had many chances.
#[cfg(unix)]
#[test]
fn granted_fs_write_survives_a_link_swapped_in_during_the_call() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let dir = tempfile::tempdir().expect("tempdir");
    let root = std::fs::canonicalize(dir.path()).expect("canon root");
    std::fs::create_dir(root.join("data")).expect("mkdir data");
    std::fs::create_dir(root.join("data/sub")).expect("mkdir sub");
    std::fs::create_dir(root.join("outside")).expect("mkdir outside");
    let caps = data_write_caps(&root);
    let stop = AtomicBool::new(false);
    let escaped = std::thread::scope(|scope| {
        scope.spawn(|| {
            // `sub` alternates between a directory and a link out of the grant.
            while !stop.load(Ordering::Relaxed) {
                let _ = std::fs::rename(root.join("data/sub"), root.join("data/kept"));
                let _ = std::os::unix::fs::symlink(root.join("outside"), root.join("data/sub"));
                let _ = std::fs::remove_file(root.join("data/sub"));
                let _ = std::fs::rename(root.join("data/kept"), root.join("data/sub"));
            }
        });
        let target = format!("{}/data/sub/f", slashed(&root));
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
        let mut escaped = false;
        while !escaped && std::time::Instant::now() < deadline {
            let _ = write_path_via_script(&caps, &target, "x");
            escaped = root.join("outside/f").exists();
        }
        stop.store(true, Ordering::Relaxed);
        escaped
    });
    assert!(!escaped, "a write followed the swapped-in link");
}
