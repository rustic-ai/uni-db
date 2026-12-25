// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Fork persistence and lifecycle.
//!
//! - [`registry`] — `ForkRegistryHandle`: persists `catalog/fork_registry.json`
//!   and `catalog/fork_schemas/{fork_id}.json`; runs the create/drop 2PC.
//! - [`recovery`] — driver invoked from `Uni::open` that resumes any
//!   `Pending` create or `Tombstoned` drop left behind by a crash.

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
    let plain = |c: char| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_');
    if table.chars().all(plain)
        && !table.contains("..")
        && !table.ends_with('.')
        && !table.ends_with(".lock")
    {
        return table.into();
    }
    uni_common::core::names::escaped(table).into()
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
}
