// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Backend-independent table naming conventions.
//!
//! All backends must use these naming conventions for graph tables.
//! Extracted from `LanceDbStore` for backend-agnostic use.

use std::borrow::Cow;

use uni_common::core::names::{escaped, is_file_safe, unescaped};

/// Main vertices table name.
pub fn main_vertex_table_name() -> &'static str {
    "vertices"
}

/// Main edges table name.
pub fn main_edge_table_name() -> &'static str {
    "edges"
}

/// Per-label vertex table name.
pub fn vertex_table_name(label: &str) -> String {
    format!("vertices_{}", label)
}

/// Delta table name for edge mutations.
pub fn delta_table_name(edge_type: &str, direction: &str) -> String {
    format!("deltas_{}_{}", edge_type, direction)
}

/// Adjacency table name.
pub fn adjacency_table_name(edge_type: &str, direction: &str) -> String {
    format!("adjacency_{}_{}", edge_type, direction)
}

/// Whether [`file_name`] would leave `table` as it is but for a `?`.
///
/// Such a table may exist under its plain name.
#[must_use]
pub fn may_have_a_plain_file(table: &str) -> bool {
    table.contains('?') && is_file_safe(&table.replace('?', ""))
}

/// The name of `table`'s dataset, without its extension.
///
/// A name may hold what no file name can: whitespace, control characters, `/`
/// and `\`. Such a table is called by its [`escaped`] name, and so is one with
/// a `?`, at which the table format cuts the path of a branch. Every other
/// table is called as it always was.
///
/// # Examples
///
/// ```
/// use uni_store::backend::table_names::{file_name, table_of_file};
///
/// assert_eq!(file_name("vertices_Paper"), "vertices_Paper");
/// assert_eq!(file_name("vertices_a b-c"), "x-vertices_a-20-b-2d-c");
/// assert_eq!(table_of_file("x-vertices_a-20-b-2d-c"), "vertices_a b-c");
/// ```
#[must_use]
pub fn file_name(table: &str) -> Cow<'_, str> {
    if is_file_safe(table) {
        table.into()
    } else {
        escaped(table).into()
    }
}

/// The table whose dataset [`file_name`] calls `file`.
#[must_use]
pub fn table_of_file(file: &str) -> Cow<'_, str> {
    unescaped(file)
        .filter(|table| !is_file_safe(table))
        .map_or(file.into(), Cow::Owned)
}

/// The directories under the table root that hold the datasets of indexes.
///
/// The second has those of labels no file can be called by. A label can have
/// any other name, that of an escaped one too, so they are kept apart.
pub const INDEX_ROOTS: [&str; 2] = ["indexes", "indexes_x"];

/// The root, of [`INDEX_ROOTS`], and the name in it of what belongs to `label`.
#[must_use]
pub fn index_dir(label: &str) -> (&'static str, Cow<'_, str>) {
    if is_file_safe(&label.replace('?', "")) {
        (INDEX_ROOTS[0], label.into())
    } else {
        (INDEX_ROOTS[1], escaped(label).into())
    }
}

/// The label that [`index_dir`] calls `name` in `root`.
#[must_use]
pub fn label_of_index_dir<'a>(root: &str, name: &'a str) -> Cow<'a, str> {
    if root == INDEX_ROOTS[1] {
        table_of_file(name)
    } else {
        name.into()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Pins the canonical adjacency name (`adjacency_{edge_type}_{direction}`)
    /// that both the fork branch registration (`fork.rs`) and the branch
    /// lookup key (`StorageManager::adjacency_dataset`) depend on. (L8)
    #[test]
    fn adjacency_table_name_is_canonical() {
        assert_eq!(adjacency_table_name("KNOWS", "fwd"), "adjacency_KNOWS_fwd");
        assert_eq!(adjacency_table_name("KNOWS", "bwd"), "adjacency_KNOWS_bwd");
    }

    #[test]
    fn every_file_name_leads_back_to_its_table() {
        let mut files = std::collections::HashSet::new();
        for table in [
            "vertices",
            "vertices_Person",
            "vertices_a-20-b",
            "vertices_x-a",
            "vertices_a b",
            "vertices_a-b c",
            "vertices_a-20-b c",
            "vertices_a  b",
            "vertices_a/b",
            "vertices_a\\b",
            "vertices_\u{0}",
            "vertices_a?b",
            "vertices_Caf\u{e9} \u{1f600}",
            "vertices_ ",
            "deltas_a b_fwd",
        ] {
            let file = file_name(table);
            assert!(is_file_safe(&file), "{file}");
            assert_eq!(table_of_file(&file), table);
            assert!(files.insert(file.into_owned()), "{table}");
        }
        // Not written by `file_name`, so called as they are.
        for file in ["x-a", "x-vertices_a-zz-b", "x-vertices_a-61-b", "x-a-20"] {
            assert_eq!(table_of_file(file), file);
        }
    }

    #[test]
    fn a_label_has_an_index_directory_of_its_own() {
        for label in ["a b", "x-a-20-b", "Paper", "a?b"] {
            let (root, name) = index_dir(label);
            assert_eq!(label_of_index_dir(root, &name), label);
        }
        assert_ne!(index_dir("a b"), index_dir("x-a-20-b"));
    }
}
