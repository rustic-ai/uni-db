// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Backend-independent table naming conventions.
//!
//! All backends must use these naming conventions for graph tables.
//! Extracted from `LanceDbStore` for backend-agnostic use.

use std::borrow::Cow;
use std::collections::HashSet;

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

/// The directory of [`INDEX_ROOTS`] with the UID indexes of the labels.
pub(crate) const UID_INDEXES: &str = "uni_id_to_vid";

/// The directories under the table root that hold the datasets of indexes.
///
/// The second has those of labels that go by a marked name. A label can have
/// any other name, that of a marked one too, so they are kept apart.
pub const INDEX_ROOTS: [&str; 2] = ["indexes", "indexes_x"];

/// The names of the files a store had when it was opened, and by them the
/// names of all it has and will have.
///
/// A file system may ignore case, so of the names that differ only in case one
/// at most is the name of a file: `Paper` for labels, `KNOWS` for relationship
/// types and `title` for properties, in ASCII. Any other name, and one that no
/// file can have, is marked with a hash of its exact spelling. So where a name
/// belongs follows from the name alone, for every handle and fork, whichever
/// spelling came first.
///
/// Earlier releases gave files the names of their tables. Those files keep
/// their names, and a name that differs from one only in case is marked.
///
/// # Examples
///
/// ```
/// use uni_store::backend::table_names::{StoredNames, table_of_file};
///
/// let names = StoredNames::default();
/// assert_eq!(names.table("vertices_Paper"), "vertices_Paper");
/// let other = names.table("vertices_paper");
/// assert!(other.starts_with('c') && other.ends_with("-vertices_paper"));
/// assert_eq!(table_of_file(&other), "vertices_paper");
///
/// let names = StoredNames::new(["vertices_paper".to_owned()]);
/// assert_eq!(names.table("vertices_paper"), "vertices_paper");
/// assert_ne!(names.table("vertices_Paper"), "vertices_Paper");
/// ```
#[derive(Debug, Default)]
pub struct StoredNames {
    names: HashSet<String>,
    /// The same in one case.
    folded: HashSet<String>,
}

impl StoredNames {
    /// The names of a store with these: of datasets of tables, without their
    /// extension, and paths under the table root in [`INDEX_ROOTS`].
    pub fn new(names: impl IntoIterator<Item = String>) -> Self {
        let names: HashSet<String> = names.into_iter().collect();
        let folded = names.iter().map(|name| folded(name)).collect();
        Self { names, folded }
    }

    /// The name of `table`'s dataset, without its extension.
    ///
    /// [`table_of_file`] leads back.
    #[must_use]
    pub fn table(&self, table: &str) -> String {
        self.choose(table.to_owned(), is_usual_table(table), || marked(table))
    }

    /// The path under the table root of the UID index of `label`.
    #[must_use]
    pub fn uid_index(&self, label: &str) -> String {
        let dir = self.of_label(&format!("{UID_INDEXES}/"), label);
        format!("{dir}/index.lance")
    }

    /// The path under the table root of the postings of the index of `kind`
    /// (`inverted`, `sparse`) on `label`'s `property`.
    #[must_use]
    pub fn postings(&self, label: &str, property: &str, kind: &str) -> String {
        let dir = self.of_label("", label);
        self.choose(
            format!("{dir}/{property}_{kind}"),
            is_usual_property(property),
            || format!("{dir}/{}_{kind}", marked(property)),
        )
    }

    /// The path under the table root of the JSON index on `path`, in letters,
    /// digits and `_`, of `label`.
    #[must_use]
    pub fn json_index(&self, label: &str, path: &str) -> String {
        let name = format!("idx_{label}_{path}");
        let usual = is_usual_label(label) && is_usual_property(path);
        self.choose(format!("{}/{name}", INDEX_ROOTS[0]), usual, || {
            format!("{}/{}", INDEX_ROOTS[1], marked(&name))
        })
    }

    /// The directory `within` a root that belongs to `label`.
    fn of_label(&self, within: &str, label: &str) -> String {
        let marked = || format!("{}/{within}{}", INDEX_ROOTS[1], marked(label));
        // Such a path would be one of another label.
        if label.contains('/') {
            return marked();
        }
        let plain = format!("{}/{within}{label}", INDEX_ROOTS[0]);
        self.choose(plain, is_usual_label(label), marked)
    }

    /// `plain` if it is there or is `usual` and free, else what `marked` is.
    fn choose(&self, plain: String, usual: bool, marked: impl Fn() -> String) -> String {
        if self.names.contains(&plain) {
            return plain;
        }
        let marked = marked();
        // The marked one is there if `plain` was not free earlier.
        if usual && !self.names.contains(&marked) && !self.folded.contains(&folded(&plain)) {
            plain
        } else {
            marked
        }
    }
}

/// `name` as a file system that ignores case compares it.
fn folded(name: &str) -> String {
    name.to_uppercase().to_lowercase()
}

/// Whether `table` is spelled the one way that needs no mark.
fn is_usual_table(table: &str) -> bool {
    if let Some(label) = table.strip_prefix("vertices_") {
        return is_usual_label(label);
    }
    let Some(rest) = ["deltas_", "adjacency_"]
        .iter()
        .find_map(|prefix| table.strip_prefix(*prefix))
    else {
        return is_usual_property(table);
    };
    ["_fwd", "_bwd"]
        .iter()
        .find_map(|direction| rest.strip_suffix(*direction))
        .is_some_and(|name| is_plain(name) && !name.contains(|c: char| c.is_ascii_lowercase()))
}

fn is_usual_label(label: &str) -> bool {
    let mut chars = label.chars();
    is_plain(label)
        && !chars.next().is_some_and(|c| c.is_ascii_lowercase())
        && !chars.any(|c| c.is_ascii_uppercase())
}

fn is_usual_property(property: &str) -> bool {
    is_plain(property) && !property.contains(|c: char| c.is_ascii_uppercase())
}

/// Whether every file system tells `name` from others, but for its case.
///
/// The table format cuts the path of a branch at a `?`, so a name with one is
/// not [`is_file_safe`].
fn is_plain(name: &str) -> bool {
    name.is_ascii() && is_file_safe(name)
}

/// The name of a file for `name` that no other name has, in any case.
///
/// `c<hash>-` before the name, or `x<hash>-` before what [`escaped`] makes of
/// it if no file can have it.
fn marked(name: &str) -> String {
    let hash = blake3::hash(name.as_bytes()).to_hex();
    let hash = &hash[..16];
    if is_file_safe(name) {
        format!("c{hash}-{name}")
    } else {
        // Escaped names start with `x-`.
        format!("x{hash}{}", &escaped(name)[1..])
    }
}

/// The name that [`marked`] writes as `text`, if there is one.
fn unmarked(text: &str) -> Option<String> {
    let (mark, rest) = text.split_once('-')?;
    let name = if mark.starts_with('x') {
        unescaped(&format!("x-{rest}"))?
    } else {
        rest.to_owned()
    };
    (marked(&name) == text).then_some(name)
}

/// The table whose dataset is called `file`; see [`StoredNames::table`].
#[must_use]
pub fn table_of_file(file: &str) -> Cow<'_, str> {
    unmarked(file).map_or(file.into(), Cow::Owned)
}

/// The label whose directory in `root`, of [`INDEX_ROOTS`], is called `name`.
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

    /// Spellings that some file system could take for one another.
    const ALIKE: [&str; 14] = [
        "Paper",
        "paper",
        "PAPER",
        "pApEr",
        "a b",
        "A b",
        "A B",
        "Caf\u{e9}",
        "caf\u{c9}",
        "\u{212a}ey",
        "key",
        "Key",
        "a?b",
        "A?b",
    ];

    /// What `ALIKE` is called by `names`, which must differ in more than case.
    fn all_files(names: &StoredNames) -> Vec<String> {
        let mut files = Vec::new();
        for name in ALIKE {
            files.push(names.table(&vertex_table_name(name)));
            files.push(names.table(&delta_table_name(name, "fwd")));
            files.push(names.table(&adjacency_table_name(name, "bwd")));
            files.push(names.uid_index(name));
            files.push(names.json_index(name, "title"));
            for property in ["title", "Title", "TITLE"] {
                files.push(names.postings(name, property, "inverted"));
                files.push(names.postings(name, property, "sparse"));
            }
        }
        let mut seen = HashSet::new();
        for file in &files {
            assert!(seen.insert(folded(file)), "{file} is not the only one");
        }
        files
    }

    #[test]
    fn no_two_files_differ_only_in_case() {
        let files = all_files(&StoredNames::default());
        for usual in [
            "vertices_Paper",
            "deltas_PAPER_fwd",
            "adjacency_PAPER_bwd",
            "indexes/uni_id_to_vid/Paper/index.lance",
            "indexes/Paper/title_inverted",
            "indexes/Paper/title_sparse",
            "indexes/idx_Paper_title",
        ] {
            assert!(files.iter().any(|file| file == usual), "{usual}");
        }
    }

    #[test]
    fn a_name_is_the_same_whatever_was_stored_since() {
        let first = all_files(&StoredNames::default());
        for some in 0..4 {
            // Paths of indexes are known by their directories too.
            let stored = first
                .iter()
                .enumerate()
                .filter(|(i, _)| some == 0 || i % 4 == some)
                .flat_map(|(_, file)| {
                    let file = file.trim_end_matches("/index.lance");
                    let dir = file.rsplit_once('/').map(|(dir, _)| dir.to_owned());
                    dir.into_iter().chain([file.to_owned()])
                });
            assert_eq!(all_files(&StoredNames::new(stored)), first);
        }
    }

    #[test]
    fn stored_files_keep_their_names() {
        let old = [
            "vertices_paper",
            "vertices_PAPER",
            "deltas_Paper_fwd",
            "vertices_a?b",
            "vertices_caf\u{c9}",
            "indexes/paper",
            "indexes/paper/Title_inverted",
            "indexes/uni_id_to_vid/paper",
            "indexes/idx_paper_title",
        ];
        let names = StoredNames::new(old.map(str::to_owned));
        assert_eq!(names.table("vertices_paper"), "vertices_paper");
        assert_eq!(names.table("vertices_PAPER"), "vertices_PAPER");
        assert_eq!(names.table("deltas_Paper_fwd"), "deltas_Paper_fwd");
        assert_eq!(names.table("vertices_a?b"), "vertices_a?b");
        assert_eq!(names.table("vertices_caf\u{c9}"), "vertices_caf\u{c9}");
        assert_eq!(
            names.postings("paper", "Title", "inverted"),
            "indexes/paper/Title_inverted"
        );
        assert_eq!(
            names.uid_index("paper"),
            "indexes/uni_id_to_vid/paper/index.lance"
        );
        assert_eq!(
            names.json_index("paper", "title"),
            "indexes/idx_paper_title"
        );

        // What needs no mark elsewhere is not free here.
        let paper = names.table("vertices_Paper");
        assert_ne!(folded(&paper), "vertices_paper");
        assert!(names.uid_index("Paper").starts_with("indexes_x/"));
        assert!(
            names
                .postings("Paper", "title", "inverted")
                .starts_with("indexes_x/")
        );
        assert_ne!(
            names.postings("paper", "title", "inverted"),
            "indexes/paper/title_inverted"
        );
        // It keeps the marked one when the file that was in its way is gone.
        let later = StoredNames::new([paper.clone()]);
        assert_eq!(later.table("vertices_Paper"), paper);
    }

    #[test]
    fn every_file_name_leads_back_to_its_table() {
        let mut files = HashSet::new();
        for table in [
            "vertices",
            "vertices_Person",
            "vertices_person",
            "vertices_ResearchPaper",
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
            "vertices_Caf\u{e9}",
            "vertices_Caf\u{e9} \u{1f600}",
            "vertices_ ",
            "deltas_a b_fwd",
        ] {
            let file = StoredNames::default().table(table);
            assert!(is_file_safe(&file), "{file}");
            assert_eq!(table_of_file(&file), table);
            assert!(files.insert(folded(&file)), "{table}");
        }
        // Not marked by us, so called as they are.
        for file in ["x-a", "c-a", "c0123456789abcdef-vertices_a", "\u{e9}-a"] {
            assert_eq!(table_of_file(file), file);
        }
    }

    #[test]
    fn a_label_has_an_index_directory_of_its_own() {
        let mut seen = HashSet::new();
        for label in ["a b", "x-a-20-b", "Paper", "paper", "a?b", "a/b"] {
            let path = StoredNames::default().postings(label, "tags", "inverted");
            let mut parts = path.split('/');
            let (root, dir) = (parts.next().unwrap(), parts.next().unwrap());
            assert_eq!(label_of_index_dir(root, dir), label);
            assert!(seen.insert(folded(&path)), "{label}");
        }
        // One of these reads like a path in the directory of the other.
        let names = StoredNames::new(["indexes/a/b_inverted".to_owned()]);
        let path = names.postings("a/b_inverted", "c", "sparse");
        assert!(path.starts_with("indexes_x/"), "{path}");
    }
}
