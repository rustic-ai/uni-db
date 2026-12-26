// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Fork persistence and lifecycle.
//!
//! - [`registry`] — `ForkRegistryHandle`: persists `catalog/fork_registry.json`
//!   and `catalog/fork_schemas/{fork_id}.json`; runs the create/drop 2PC.
//! - [`check`] — whether a fork finds the files it inherited.
//! - [`recovery`] — driver invoked from `Uni::open` that resumes any
//!   `Pending` create or `Tombstoned` drop left behind by a crash.

pub mod check;
pub mod id_alloc;
pub mod index_builder;
pub mod recovery;
pub mod registry;
pub mod scope;
pub mod wal;
pub mod writer_factory;

pub use registry::{ForkHolderGuard, ForkRegistryHandle};
pub use scope::{ForkLocalIndexKind, ForkScope};

use std::sync::Arc;

use object_store::ObjectStore;
use object_store::path::Path as ObjectStorePath;
use uni_common::core::fork::ForkId;

use crate::store_utils::{DEFAULT_TIMEOUT, delete_with_timeout, list_with_timeout};

/// The name of `fork_id`'s branch of the table `table`.
#[must_use]
pub fn branch_name(fork_id: &ForkId, table: &str) -> String {
    format!("fork_{fork_id}_{}", ref_part(table))
}

/// The name of the pin of `branch`: the tag on main that keeps the version the
/// branch starts from.
///
/// It is the name of the branch. One that no tag can have, for its length or
/// its letters, is cut behind a hash of the whole; `fork_{id}_` stays in front,
/// so [`fork_of_ref`] finds the fork of a pin as it does of a branch.
///
/// # Examples
///
/// ```
/// use uni_store::fork::{MAX_REF, pin_name};
///
/// let branch = "fork_01ARZ3NDEKTSV4RRFFQ69G5FAV_vertices_Paper";
/// assert_eq!(pin_name(branch), branch);
/// assert!(pin_name(&branch.repeat(10)).len() <= MAX_REF);
/// ```
#[must_use]
pub fn pin_name(branch: &str) -> std::borrow::Cow<'_, str> {
    if branch.len() <= MAX_REF && !branch.starts_with('.') && is_plain_ref(branch) {
        return branch.into();
    }
    let prefix = fork_of_ref(branch).map_or(0, |_| FORK_REF_PREFIX);
    let readable = uni_common::core::names::escaped(&branch[prefix..]);
    let cut = crate::backend::table_names::cut(branch, &readable);
    format!("{}{cut}", &branch[..prefix]).into()
}

/// The length of `fork_{id}_`, which the branches and pins of a fork begin with.
const FORK_REF_PREFIX: usize = "fork__".len() + 26;

/// The fork that a branch or pin called `name` belongs to, by its beginning.
///
/// `None` for a ref that no fork made.
#[must_use]
pub fn fork_of_ref(name: &str) -> Option<ForkId> {
    let id = name.get(..FORK_REF_PREFIX)?;
    ForkId::parse(id.strip_prefix("fork_")?.strip_suffix('_')?).ok()
}

/// The longest name of a tag or branch, in bytes.
///
/// A ref is a file, whose name has 255 at most. While it is written it is called
/// `{ref}.json.tmp.{32 digits}#{number}`; the number has room for three digits.
pub const MAX_REF: usize = 255 - ".json.tmp.".len() - 32 - "#000".len();

/// The longest [`ref_part`]. A tag of a fork is `fork_{id}_{tag}_{part}`: this
/// leaves 64 bytes of [`MAX_REF`] for the text of the user.
const MAX_REF_PART: usize = MAX_REF - "fork___".len() - 26 - 64;

/// `table` as part of the name of a branch or tag.
///
/// It is [`whole_ref_part`], cut behind a hash if that is too long for the name
/// of a file with what else is in it.
#[must_use]
pub fn ref_part(table: &str) -> std::borrow::Cow<'_, str> {
    let whole = whole_ref_part(table);
    if whole.len() <= MAX_REF_PART {
        return whole;
    }
    // Escaped: a beginning of it could end with a `.`.
    let escaped = uni_common::core::names::escaped(table);
    let mut part = crate::backend::table_names::cut(table, &escaped);
    // All of it is ASCII.
    part.truncate(MAX_REF_PART);
    part.into()
}

/// All of `table` as part of the name of a branch or tag, however long; what
/// releases before 7.0.0 used.
///
/// Such a name takes letters, digits, `.`, `-` and `_` only, while a label may
/// hold more: with a label `a:b`, no fork could be created. A tag with a letter
/// beyond ASCII is written and then not found again. Another character is
/// written as `-{code}-`, behind an `x-` that no table name starts with.
#[must_use]
pub fn whole_ref_part(table: &str) -> std::borrow::Cow<'_, str> {
    if is_plain_ref(table) {
        return table.into();
    }
    uni_common::core::names::escaped(table).into()
}

/// Whether `name` can be written as it is behind `fork_` in a branch or tag.
fn is_plain_ref(name: &str) -> bool {
    let plain = |c: char| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_');
    name.chars().all(plain)
        && !name.contains("..")
        && !name.ends_with('.')
        && !name.ends_with(".lock")
}

/// Best-effort, idempotent removal of every storage-side artifact a fork wrote.
///
/// Covers the fork's catalog namespace `catalog/forks/{id}/` (id allocator +
/// fork-scoped snapshot manifests + `latest`) and its WAL directory
/// `wal_forks/{id}/` (review H3). These live on the **storage** object store —
/// not the registry's metadata store — so both the drop path and crash recovery
/// call this with the storage store in hand. Errors are logged, not propagated:
/// the drop has already committed and missing objects are success.
pub async fn delete_fork_artifacts(store: &Arc<dyn ObjectStore>, fork_id: &ForkId) {
    let prefixes = [
        ObjectStorePath::from(format!("catalog/forks/{fork_id}")),
        wal::wal_prefix(fork_id),
    ];
    for prefix in prefixes {
        match list_with_timeout(store, Some(&prefix), DEFAULT_TIMEOUT).await {
            Ok(metas) => {
                for meta in metas {
                    if let Err(e) =
                        delete_with_timeout(store, &meta.location, DEFAULT_TIMEOUT).await
                    {
                        tracing::warn!(fork_id = %fork_id, path = %meta.location, "delete fork artifact returned {e}");
                    }
                }
            }
            Err(e) => {
                tracing::warn!(fork_id = %fork_id, prefix = %prefix, "list fork artifacts returned {e}")
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_table_name_is_one_part_of_a_ref() {
        for plain in ["vertices", "vertices_A.B", "deltas_a-b_fwd"] {
            assert_eq!(ref_part(plain), plain);
        }
        let odd = [
            "vertices_a:b",
            "vertices_Caf\u{e9}",
            "vertices_a|b",
            "vertices_a..b",
            "vertices_a-3a-b:",
            "vertices_a.",
            "vertices_a.lock",
            "vertices_a,b",
            "vertices_a`b",
        ];
        let written: std::collections::HashSet<_> = odd.iter().map(|t| ref_part(t)).collect();
        assert_eq!(written.len(), odd.len());
        for name in &written {
            assert!(name.starts_with("x-"));
            assert!(
                name.chars()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_')),
                "{name}"
            );
        }
        assert_eq!(ref_part("vertices_a:b"), "x-vertices_a-3a-b");
    }

    #[test]
    fn a_ref_is_short_enough_for_a_file_whatever_the_length_of_the_name() {
        let id = ForkId::new();
        let mut seen = std::collections::HashSet::new();
        for unit in ["x", "X", ".", "\u{65e5}", " "] {
            for units in (1..=300).chain([70_000]) {
                let table = format!("deltas_{}_fwd", unit.repeat(units));
                let part = ref_part(&table);
                assert!(part.len() <= MAX_REF_PART, "{part}");
                assert!(
                    part.chars()
                        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_')),
                    "{part}"
                );
                if whole_ref_part(&table).len() <= MAX_REF_PART {
                    assert_eq!(part, whole_ref_part(&table));
                }
                // With what is added while the file of a tag is written.
                let tag = format!("fork_{id}_{}_{part}", "t".repeat(64));
                let file = format!("{tag}.json.tmp.{}#999", "0".repeat(32));
                assert!(file.len() <= 255, "{file}");
                assert!(branch_name(&id, &table).len() <= MAX_REF);
                assert!(seen.insert(part.into_owned()), "{table}");
            }
        }
    }

    #[test]
    fn a_pin_is_named_like_its_branch_where_a_tag_can_be() {
        let id = ForkId::new();
        for table in ["vertices", "vertices_A.B", "deltas_a-b_fwd", "vertices_a:b"] {
            let branch = branch_name(&id, table);
            assert_eq!(pin_name(&branch), branch);
            assert_eq!(fork_of_ref(&branch), Some(id));
        }
        // As earlier releases named their branches, some of which no tag can be.
        let odd = [
            format!("fork_{id}_vertices_Caf\u{e9}"),
            format!("fork_{id}_vertices_Caf\u{e8}"),
            format!("fork_{id}_vertices_a."),
            format!("fork_{id}_vertices_{}", "x".repeat(MAX_REF)),
            format!("fork_{id}_vertices_{}", "x".repeat(MAX_REF + 1)),
            format!("fork_{id}_vertices_{}", "\u{65e5}".repeat(300)),
        ];
        let pins: std::collections::HashSet<_> = odd.iter().map(|b| pin_name(b)).collect();
        assert_eq!(pins.len(), odd.len(), "each branch has a pin of its own");
        for pin in &pins {
            assert!(pin.len() <= MAX_REF, "{pin}");
            assert!(is_plain_ref(pin), "{pin}");
            assert_eq!(fork_of_ref(pin), Some(id), "{pin}");
        }
    }

    #[test]
    fn only_a_ref_of_a_fork_leads_to_one() {
        let id = ForkId::new();
        for other in [
            "",
            "fork_",
            "fork_audit_vertices",
            "snapshot_1",
            "fork_\u{65e5}\u{65e5}\u{65e5}\u{65e5}\u{65e5}\u{65e5}\u{65e5}\u{65e5}\u{65e5}_x",
        ] {
            assert_eq!(fork_of_ref(other), None, "{other}");
        }
        assert_eq!(fork_of_ref(&format!("fork_{id}")), None);
        assert_eq!(pin_name("work"), "work");
        assert!(is_plain_ref(&pin_name(".work")));
        assert!(!pin_name(".work").starts_with('.'));
    }
}
