# Security

Uni is a library. It runs in your process with that process's rights, opens no network port and has no users of its own. This page says what it protects, what your application must protect, and where to report a problem.

| Who or what | What limits it |
|---|---|
| Someone who can read the store's files | The permissions of the directory or the bucket. Nothing else. |
| Statements from people or programs you do not trust | [Parameters, `session.query`, the file sandbox](#statements-from-outside), and from Rust [authorization policies](#authorization) |
| Plugins | [Where they run, and the grants of the load](#plugins) |
| Your object store | [Credentials](#credentials) |

## The stored data

Uni does not encrypt what it writes. Use an encrypted disk, or the encryption of your object store, and give only the application's account access to the store. The same holds for [backups](operations.md#back-up), copies and the local directory of a hybrid store.

`DELETE` and `REMOVE` hide a value at once, but its old file stays until compaction removes it, by default after 7 days, and longer where a snapshot, a fork or a backup holds it. To remove data for good, delete it, drop the snapshots and forks that have it, and compact as in [Disk space](operations.md#disk-space).

## Statements from outside

**Pass values as parameters.** Never build a statement from text you were given:

```python
import uni_db

db = uni_db.Uni.temporary()
db.schema().label("Doc").property("title", "string").done().apply()
session = db.session()
with session.tx() as tx:
    tx.execute("CREATE (:Doc {title: 'Plan'})")
    tx.commit()

title_from_user = "Plan"
rows = session.query("MATCH (d:Doc {title: $title}) RETURN d.title", {"title": title_from_user})
print(rows[0].to_dict())
```

Labels, relationship types and property names cannot be parameters. Take them from a list of your own.

**Give read access through `session.query`.** It refuses every statement that writes, changes the schema, or runs `COPY` or `BACKUP`. `session.run` and transactions accept them. A read-only handle (`UniBuilder.open(path).read_only()`) refuses them on every route.

<!-- doc-run: skip reason="shows a refusal" -->
```python
session.query("MATCH (d:Doc) DELETE d")  # UniQueryError: Session.query() is read-only
```

**Bound the files a statement can reach.** `COPY` and `BACKUP` can read and write every file the process can, unless the file sandbox is on. It is off by default:

```python
import os

db.shutdown()
db = (
    uni_db.UniBuilder.temporary()
    .config({"file_sandbox": {"enabled": True, "allowed_paths": [os.path.abspath("exports")]}})
    .build()
)
```

The sandbox covers local paths and `file://` URIs. It does not cover object-store URLs, so do not let untrusted statements run `COPY` or `BACKUP`: use `session.query`, or a policy that denies `dbms`.

**Bound time and memory.** The defaults are 30 seconds and 1 GiB for a statement. See [Limits](operations.md#limits).

`ServerConfig` configures no server, and its settings protect nothing. It is deprecated.

## Authorization

From Rust you can register an `AuthzPolicy`. It is asked before every statement of a session, with the session's principal, a verb (`read`, `write`, `schema`, `dbms`) and the labels and relationship types the statement touches. **Without a policy nothing is checked.** Python has no such setting: there, do the checks before you call Uni.

```rust
use std::sync::Arc;
use uni_db::Uni;
use uni_plugin::traits::connector::{
    Action, AuthzError, AuthzPolicy, Decision, Principal, Resource,
};
use uni_plugin::{Capability, CapabilitySet, PluginId, PluginRegistrar};

/// Members of `editors` may do everything; others may read `Doc` only.
struct ReadersSeeDocs;

impl AuthzPolicy for ReadersSeeDocs {
    fn check(
        &self,
        principal: &Principal,
        action: &Action,
        resource: &Resource,
    ) -> Result<Decision, AuthzError> {
        if principal.groups.iter().any(|g| g == "editors") {
            return Ok(Decision::Allow);
        }
        if action.verb == "read"
            && resource.labels.iter().all(|label| label == "Doc")
            && resource.rel_types.is_empty()
        {
            return Ok(Decision::Allow);
        }
        Ok(Decision::Deny {
            reason: format!("{} may only read Doc", principal.id),
        })
    }
}

fn install(db: &Uni) -> Result<(), uni_plugin::PluginError> {
    let capabilities = CapabilitySet::from_iter_of([Capability::Authz]);
    let mut registrar =
        PluginRegistrar::new(PluginId::new("app-policy"), &capabilities, db.plugin_registry());
    registrar.authz_policy(Arc::new(ReadersSeeDocs))?;
    registrar.commit_to_registry()
}
```

Open the session of a user with that user's principal:

```rust
let reader = db.session().with_principal(Arc::new(Principal {
    id: "alice".to_owned(),
    groups: vec!["readers".to_owned()],
    capabilities: CapabilitySet::default(),
}));
```

Your application establishes who the user is. It can do so itself, as here, or register an `AuthProvider` and call `Uni::session_with_credentials`; no provider is registered by default.

Rules for a policy that holds:

- **Allow what you know and deny the rest**, unknown verbs included.
- **Give users sessions, never the `Uni` handle.** Its methods (`schema()`, snapshots, `promote_from_fork` and others) are not judged.
- **A pattern without a label asks for `"*"` and every label.** The policy above refuses `MATCH (n)` to a reader.
- **Names are exact.** A rule for `Secret` says nothing about `secret`.
- **A node with several labels is reached through any of them.** A policy that denies `Secret` does not hide a node that is a `Doc` too. Keep such data in nodes with one label.

The full table of verbs, and what is judged where, is under [Authorizing statements](../plugins/trust-and-capabilities.md#authorizing-statements).

## Plugins

| Plugin | Runs | Trust it as much as |
|---|---|---|
| Python function, native Rust | in your process, with all its rights | your own code |
| Rhai script | in your process, in the script engine | a script limited to what you grant |
| WebAssembly (component or Extism) | in a sandbox | a program limited to what you grant |

- **Run code from others as WebAssembly only.** Grants do not limit what Python or native code does.
- **Grant what the plugin needs and no more.** A capability named without a pattern, such as `Network`, is unlimited. Patterns can be given from Rust.
- **Pin the hash of what you load.** WebAssembly, Rhai and Python plugins carry no signature. Signatures are checked for native plugins only, and only if you set a `SignaturePolicy`; the default checks nothing. Both settings exist in Rust only.
- **Plugins are not stored in the database.** Every process loads them again and chooses the grants again. A successful `uni plugin install` says only that the plugin loads with these grants.
- **Procedures, functions and triggers declared in Cypher are stored** and run for later users. Restrict who may declare them.

See [Trust & Capabilities](../plugins/trust-and-capabilities.md).

## Credentials

Uni takes the credentials of an object store from these places, later ones winning: the environment, the URI, the typed configuration, the raw storage options. See [Where configuration comes from](../features/storage-cloud.md#where-configuration-comes-from).

- **Prefer a role of the machine or the workload**, or the environment.
- **Avoid `--storage-option` for secrets.** Other users of the machine can read a command line, and the shell keeps it in its history.
- **Limit the account** to the store's prefix. The writer needs to read, write, list and delete; a read-only handle needs to read and list.
- **Keys of model providers** are read from the environment variable named in the model's options.

Secrets are left out when a storage configuration is printed for debugging. They are not stored in the database.

## Known advisories in dependencies

- **zstd** (RUSTSEC-2026-0391, RUSTSEC-2026-0398 and RUSTSEC-2026-0403). The Python packages and the command-line tool are built with a corrected version. An application that uses the `uni-db` crate chooses its own versions: run `cargo update` and check that `Cargo.lock` has no `zstd` older than 0.13.4 on that line and no `zstd-safe` older than 7.4.0.

Run `cargo deny check advisories` or `cargo audit` in your application to learn of new ones.

## Reporting a problem

Do not open a public issue. Use **Report a vulnerability** on the [Security page of the repository](https://github.com/rustic-ai/uni-db/security), which only the maintainers can read. Corrections are made in the newest release; see [Versions](../release-notes.md#versions).

```python
db.shutdown()
```
