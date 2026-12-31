// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Backend-independent table naming conventions.
//!
//! All backends must use these naming conventions for graph tables.
//! Extracted from `LanceDbStore` for backend-agnostic use.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};

use parking_lot::RwLock;
use uni_common::core::names::{escaped, is_file_safe, unescaped, was_file_safe};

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

/// The longest name, in bytes, that a file gets from the engine.
///
/// A file system takes 255. What comes after the name fits in the rest: the
/// kind of an index (`_inverted`) and `.lance`. Lance adds nothing to the name of
/// the directory of a table and puts nothing beside it, given
/// [`super::lance_refs`]; what lies in it is called by a number or an id, but for
/// tags and branches, which have a limit of their own (`fork::MAX_REF`).
const MAX_FILE_NAME: usize = 200;

/// How much of a name, in bytes, stays readable in a file name or ref that has
/// no room for the whole.
const READABLE: usize = 100;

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
/// A name that is too long for a file with its mark is cut, behind a longer
/// hash. Only one who knows the whole name can tell what such a file is of:
/// [`Self::table_of`] can for each name asked for before, so whoever lists the
/// files first asks for the names of the catalog and the manifest.
///
/// Earlier releases gave files the names of their tables, and up to 7.1.0 names
/// that Windows does not take. Those files keep their names, and a name that
/// differs from one only in case is marked.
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
    /// The whole names of those cut for a file.
    whole: RwLock<HashMap<String, String>>,
}

impl StoredNames {
    /// The names of a store with these: of datasets of tables, without their
    /// extension, and paths under the table root in [`INDEX_ROOTS`].
    pub fn new(names: impl IntoIterator<Item = String>) -> Self {
        let names: HashSet<String> = names.into_iter().collect();
        let folded = names.iter().map(|name| folded(name)).collect();
        Self {
            names,
            folded,
            whole: RwLock::default(),
        }
    }

    /// The name of `table`'s dataset, without its extension.
    ///
    /// [`Self::table_of`] leads back. The name of a file that was cut stands
    /// for its table, so one whose whole name nobody knows can be used too.
    #[must_use]
    pub fn table(&self, table: &str) -> String {
        if is_cut(table) {
            return table.to_owned();
        }
        self.choose(table.to_owned(), is_usual_table(table), || {
            self.mark(table, str::to_owned)
        })
    }

    /// The table whose dataset is called `file`: `file` itself if it is a cut
    /// name that was not asked for yet.
    #[must_use]
    pub fn table_of(&self, file: &str) -> String {
        self.whole_name(file)
            .unwrap_or_else(|| table_of_file(file).into_owned())
    }

    /// The label whose directory in `root`, of [`INDEX_ROOTS`], is called
    /// `name`; see [`Self::table_of`].
    #[must_use]
    pub fn label_of(&self, root: &str, name: &str) -> String {
        self.whole_name(name)
            .filter(|_| root == INDEX_ROOTS[1])
            .unwrap_or_else(|| label_of_index_dir(root, name).into_owned())
    }

    fn whole_name(&self, file: &str) -> Option<String> {
        self.whole.read().get(file).cloned()
    }

    /// The path that `at` makes of [`marked`], or of [`marked_before`] if only
    /// that is there; the name is remembered if it is cut.
    fn mark(&self, name: &str, at: impl Fn(&str) -> String) -> String {
        let file = marked_before(name)
            .filter(|old| self.names.contains(&at(old)))
            .unwrap_or_else(|| marked(name));
        let path = at(&file);
        if is_cut(&file) && !self.whole.read().contains_key(&file) {
            self.whole.write().insert(file, name.to_owned());
        }
        path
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
            || self.mark(property, |file| format!("{dir}/{file}_{kind}")),
        )
    }

    /// The path under the table root of the JSON index on `path`, in letters,
    /// digits and `_`, of `label`.
    #[must_use]
    pub fn json_index(&self, label: &str, path: &str) -> String {
        let name = format!("idx_{label}_{path}");
        let usual = is_usual_label(label) && is_usual_property(path);
        self.choose(format!("{}/{name}", INDEX_ROOTS[0]), usual, || {
            self.mark(&name, |file| format!("{}/{file}", INDEX_ROOTS[1]))
        })
    }

    /// The directory `within` a root that belongs to `label`.
    fn of_label(&self, within: &str, label: &str) -> String {
        let marked = || self.mark(label, |file| format!("{}/{within}{file}", INDEX_ROOTS[1]));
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
        let fits = plain.rsplit('/').next().unwrap_or(&plain).len() <= MAX_FILE_NAME;
        if usual && fits && !self.names.contains(&marked) && !self.folded.contains(&folded(&plain))
        {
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
/// it if no file can have it. If that is too long, [`cut`].
fn marked(name: &str) -> String {
    marked_as(name, is_file_safe(name))
}

/// What [`marked`] made of `name` up to 7.1.0, if that was another.
fn marked_before(name: &str) -> Option<String> {
    (was_file_safe(name) && !is_file_safe(name)).then(|| marked_as(name, true))
}

/// [`marked`], with the name as it is if it is `safe`.
fn marked_as(name: &str, safe: bool) -> String {
    let hash = blake3::hash(name.as_bytes()).to_hex();
    let hash = &hash[..16];
    let file = if safe {
        format!("c{hash}-{name}")
    } else {
        // Escaped names start with `x-`.
        format!("x{hash}{}", &escaped(name)[1..])
    };
    if file.len() <= MAX_FILE_NAME {
        return file;
    }
    let (_, readable) = file.split_once('-').unwrap_or_default();
    cut(name, readable)
}

/// `h<hash>-` and the beginning of `readable`, which stands for `name`.
///
/// The hash alone tells names apart here, so it has 32 digits.
pub(crate) fn cut(name: &str, readable: &str) -> String {
    let hash = blake3::hash(name.as_bytes()).to_hex();
    let mut end = readable.len().min(READABLE);
    while !readable.is_char_boundary(end) {
        end -= 1;
    }
    format!("h{}-{}", &hash[..CUT_HASH], &readable[..end])
}

/// The name of a file that is kept for `name` and says inside whose it is.
///
/// For what is no table and no index: a marker, a record. It is a `cut` name
/// at any length, in letters, digits, `_` and `-` of ASCII, so every store
/// takes it as it is, and no other name has it, in any case. It does not lead
/// back to `name`: write `name` into the file.
///
/// # Examples
///
/// ```
/// use uni_store::backend::table_names::record_file;
///
/// assert!(record_file("Paper").ends_with("-x-Paper"));
/// assert_ne!(record_file("Paper"), record_file("paper"));
/// assert!(record_file(&"a/b#1".repeat(1_000)).len() < 200);
/// ```
#[must_use]
pub fn record_file(name: &str) -> String {
    cut(name, &escaped(name))
}

/// Digits of the hash in a [`cut`] name.
const CUT_HASH: usize = 32;

/// Whether `file` is what [`cut`] makes; the name of no table is.
pub(crate) fn is_cut(file: &str) -> bool {
    file.strip_prefix('h')
        .and_then(|rest| rest.split_once('-'))
        .is_some_and(|(hash, _)| {
            hash.len() == CUT_HASH && hash.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        })
}

/// The name that [`marked`] writes as `text`, or wrote, if there is one.
fn unmarked(text: &str) -> Option<String> {
    let (mark, rest) = text.split_once('-')?;
    let name = if mark.starts_with('x') {
        unescaped(&format!("x-{rest}"))?
    } else {
        rest.to_owned()
    };
    (marked(&name) == text || marked_before(&name).is_some_and(|old| old == text)).then_some(name)
}

/// The table whose dataset is called `file`, or `file` if its name was cut;
/// see [`StoredNames::table_of`].
#[must_use]
pub fn table_of_file(file: &str) -> Cow<'_, str> {
    unmarked(file).map_or(file.into(), Cow::Owned)
}

/// The label whose directory in `root`, of [`INDEX_ROOTS`], is called `name`,
/// or `name` if it was cut; see [`StoredNames::label_of`].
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

    /// Up to 7.1.0 a name that Windows does not take was the name of its file, or
    /// stood in it as it was behind a mark.
    #[test]
    fn a_name_windows_does_not_take_keeps_the_file_it_has() {
        let long = format!("is:{}", "x".repeat(300));
        for name in ["is:a", "IS:A", "a|b", "a*b", "a<b>", "a\"b", "etc.", &long] {
            let all = |names: &StoredNames| {
                [
                    names.table(&delta_table_name(name, "fwd")),
                    names.table(&vertex_table_name(name)),
                    names.uid_index(name),
                    names.postings("Doc", name, "inverted"),
                    names.json_index(name, "title"),
                ]
            };
            let new = all(&StoredNames::default());
            for file in &new {
                let parts = file.trim_end_matches(".lance").split('/');
                assert!(parts.clone().all(is_file_safe), "{file}");
            }
            let old = [
                marked_as(&delta_table_name(name, "fwd"), true),
                marked_as(&vertex_table_name(name), true),
                format!("indexes_x/uni_id_to_vid/{}", marked_as(name, true)),
                format!("indexes/Doc/{}_inverted", marked_as(name, true)),
                format!(
                    "indexes_x/{}",
                    marked_as(&format!("idx_{name}_title"), true)
                ),
            ];
            let store = StoredNames::new(old.clone());
            let mut found = all(&store);
            found[2] = found[2].trim_end_matches("/index.lance").to_owned();
            assert_eq!(found, old, "{name}");
            for (file, table) in [
                (&old[0], delta_table_name(name, "fwd")),
                (&old[1], vertex_table_name(name)),
            ] {
                assert_eq!(store.table_of(file), table);
            }
        }
        // The oldest had no mark.
        let store = StoredNames::new(["deltas_IS:A_fwd".to_owned()]);
        assert_eq!(store.table("deltas_IS:A_fwd"), "deltas_IS:A_fwd");
    }

    #[test]
    fn a_label_called_like_a_device_has_a_directory() {
        let names = StoredNames::default();
        for label in ["Con", "Nul", "Com1", "Lpt9"] {
            assert!(names.uid_index(label).starts_with("indexes_x/"), "{label}");
            assert!(is_file_safe(
                names.uid_index(label).split('/').nth(2).unwrap()
            ));
        }
        assert!(names.uid_index("Company").starts_with("indexes/"));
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

    /// Names of `len` bytes or a little less: usual ones, others, some with
    /// characters of several bytes, and some that no file can have.
    fn names_of(len: usize) -> Vec<String> {
        ["X", "x", "\u{e9}", "\u{65e5}", "\u{1f600}", " ", "a "]
            .iter()
            .map(|unit| unit.repeat((len / unit.len()).max(1)))
            .collect()
    }

    /// The length of the longest name of a file or directory in `path`.
    fn longest_part(path: &str) -> usize {
        path.split('/').map(str::len).max().unwrap_or_default()
    }

    #[test]
    fn no_file_name_is_too_long_whatever_the_length_of_the_name() {
        let names = StoredNames::default();
        let mut done = HashSet::new();
        let mut seen = HashSet::new();
        // Every length up to the limit of a file name and past it.
        for len in (1..=300).chain([1_000, 70_000]) {
            for name in names_of(len) {
                if !done.insert(name.clone()) {
                    continue;
                }
                let tables = [
                    vertex_table_name(&name),
                    format!("{}_staging", vertex_table_name(&name)),
                    delta_table_name(&name, "fwd"),
                    adjacency_table_name(&name, "bwd"),
                ];
                let mut files = Vec::new();
                for table in &tables {
                    let file = names.table(table);
                    assert_eq!(names.table_of(&file), *table);
                    files.push(file);
                }
                files.push(names.uid_index(&name));
                files.push(names.postings(&name, "tags", "inverted"));
                files.push(names.postings("Doc", &name, "inverted"));
                files.push(names.json_index(&name, "title"));
                files.push(names.json_index("Doc", &name));
                for file in files {
                    let longest = longest_part(&file);
                    assert!(longest <= MAX_FILE_NAME + "_inverted".len(), "{file}");
                    assert!(longest + ".lance".len() < 255);
                    assert!(seen.insert(folded(&file)), "{file}");
                }
            }
        }
    }

    #[test]
    fn a_name_is_whole_in_its_file_up_to_the_limit() {
        let names = StoredNames::default();
        let usual = |len: usize| vertex_table_name(&"X".repeat(len - "vertices_".len()));
        // One upper case letter after another is not the usual spelling of a
        // label, so these take the 18 bytes of a mark.
        let fits = usual(MAX_FILE_NAME - 18);
        assert_eq!(table_of_file(&names.table(&fits)), fits);
        assert!(is_cut(&names.table(&usual(MAX_FILE_NAME - 17))));

        let of_type = |len: usize| delta_table_name(&"X".repeat(len - "deltas__fwd".len()), "fwd");
        let fits = of_type(MAX_FILE_NAME);
        assert_eq!(names.table(&fits), fits);
        assert!(is_cut(&names.table(&of_type(MAX_FILE_NAME + 1))));
    }

    #[test]
    fn long_names_with_one_beginning_have_files_of_their_own() {
        let names = StoredNames::default();
        let start = "\u{65e5}".repeat(100);
        let mut files = HashSet::new();
        for end in ["a", "A", "b", " ", "\u{e9}"] {
            let table = vertex_table_name(&format!("{start}{end}"));
            let file = names.table(&table);
            assert!(is_cut(&file) && is_file_safe(&file), "{file}");
            assert!(files.insert(folded(&file)), "{file}");
            // Until someone asks for the table, a listing has the file name.
            let other = StoredNames::new([file.clone()]);
            assert_eq!(other.table_of(&file), file);
            assert_eq!(other.table(&file), file);
            assert_eq!(other.table(&table), file);
            assert_eq!(other.table_of(&file), table);
        }
    }

    #[test]
    fn a_long_name_keeps_the_file_an_earlier_release_gave_it() {
        // `adjacency_{type}_fwd.lance` had 255 bytes at most.
        let table = adjacency_table_name(&"x".repeat(235), "fwd");
        let names = StoredNames::new([table.clone()]);
        assert_eq!(names.table(&table), table);
        assert!(is_cut(&StoredNames::default().table(&table)));
    }

    #[test]
    fn the_index_directory_of_a_long_label_leads_back_to_it() {
        let names = StoredNames::default();
        let label = "a ".repeat(200);
        let path = names.postings(&label, "tags", "inverted");
        let mut parts = path.split('/');
        let (root, dir) = (parts.next().unwrap(), parts.next().unwrap());
        assert_eq!(names.label_of(root, dir), label);
        // In the other root, a label is called like that itself.
        assert_eq!(names.label_of(INDEX_ROOTS[0], dir), dir);
        assert_eq!(StoredNames::default().label_of(root, dir), dir);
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
