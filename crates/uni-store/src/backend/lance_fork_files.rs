// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! The files a fork's branch of a table inherits, and where they are.
//!
//! A branch names the files it did not write itself by the address of the
//! dataset they lie in: a base path of its manifest, recorded as text when the
//! branch was cut. Two things can go wrong with it, and both are looked at
//! here:
//!
//! - the files are not there any more, or the address now leads elsewhere
//!   ([`inspect_branch`]);
//! - the address of an index is that of another base path than the one its
//!   files are under ([`repair_inherited_indexes`]).

// Rust guideline compliant

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result};
use lance::Dataset;
use lance::index::DatasetIndexExt;
use lance::table::format::IndexMetadata;
use uni_common::core::fork::{ForkState, ForkTableCheck};

use super::branching::IndexBaseRepair;
use super::lance_branch::{is_pinned, open_branch, open_dataset};

/// Where Lance keeps the data files of a dataset.
const DATA: &str = "data";
/// Where Lance keeps the deletion files of a dataset.
const DELETIONS: &str = "_deletions";
/// Where Lance keeps the indexes of a dataset, one folder each.
const INDICES: &str = "_indices";
/// Where Lance keeps the manifests of a dataset.
const VERSIONS: &str = "_versions";

/// The names in the folders of a branch's own dataset and of its base paths.
///
/// Each folder is listed once.
struct Folders<'a> {
    dataset: &'a Dataset,
    listed: HashMap<(Option<u32>, String), Arc<HashSet<String>>>,
}

impl<'a> Folders<'a> {
    fn new(dataset: &'a Dataset) -> Self {
        Self {
            dataset,
            listed: HashMap::new(),
        }
    }

    /// The names in `folder` of base path `base`, or of the branch's own
    /// dataset; empty if there is no such folder.
    ///
    /// # Errors
    ///
    /// The manifest does not name `base`, or the listing failed for another
    /// reason than the folder's absence.
    async fn names(&mut self, base: Option<u32>, folder: &str) -> Result<Arc<HashSet<String>>> {
        let key = (base, folder.to_string());
        if let Some(names) = self.listed.get(&key) {
            return Ok(Arc::clone(names));
        }
        let path = match base {
            None => folder
                .split('/')
                .fold(self.dataset.branch_location().path, |path, part| {
                    path.join(part)
                }),
            Some(id) => {
                let base = self.base(id)?;
                let root = base.extract_path(self.dataset.session().store_registry())?;
                // A base path that is no dataset is the folder itself.
                let below = if base.is_dataset_root {
                    Some(folder)
                } else {
                    folder.split_once('/').map(|(_, rest)| rest)
                };
                below
                    .into_iter()
                    .flat_map(|below| below.split('/'))
                    .fold(root, |path, part| path.join(part))
            }
        };
        let store = self
            .dataset
            .object_store(base)
            .await
            .with_context(|| format!("open the store of {}", self.address(base, folder)))?;
        let names: HashSet<String> = match store.read_dir(path).await {
            Ok(names) => names.into_iter().collect(),
            // No such folder: nothing in it. Any other failure is one.
            Err(lance::Error::NotFound { .. }) => HashSet::new(),
            Err(e) => {
                return Err(anyhow::Error::new(e)
                    .context(format!("list the files in {}", self.address(base, folder))));
            }
        };
        let names = Arc::new(names);
        self.listed.insert(key, Arc::clone(&names));
        Ok(names)
    }

    /// Whether `index` has files under base path `base`.
    async fn holds_index(&mut self, base: Option<u32>, index: &IndexMetadata) -> Result<bool> {
        let folder = format!("{INDICES}/{}", index.uuid);
        Ok(!self.names(base, &folder).await?.is_empty())
    }

    /// The base path `id` of the manifest.
    fn base(&self, id: u32) -> Result<&'a lance::table::format::BasePath> {
        self.dataset
            .manifest()
            .base_paths
            .get(&id)
            .with_context(|| format!("{} names no base path {id}", self.dataset.uri()))
    }

    /// `folder` of `base` as text, for a message.
    fn address(&self, base: Option<u32>, folder: &str) -> String {
        let root = base
            .and_then(|id| self.dataset.manifest().base_paths.get(&id))
            .map_or(self.dataset.uri(), |base| base.path.as_str());
        format!("{}/{folder}", root.trim_end_matches('/'))
    }
}

/// Whether `index` covers a fragment the dataset still has.
///
/// A branch that was emptied keeps the entries of the indexes it inherited,
/// and never reads their files. What an index without a record of its
/// fragments covers is unknown, so it counts while there is any fragment.
fn covers_live_fragments(dataset: &Dataset, index: &IndexMetadata) -> bool {
    dataset.fragments().iter().any(|fragment| {
        index.fragment_bitmap.as_ref().is_none_or(|covered| {
            u32::try_from(fragment.id).is_ok_and(|fragment| covered.contains(fragment))
        })
    })
}

/// Corrects the base path of every index `branch` inherited wrongly.
///
/// The library of releases before 5.0.0 recorded the immediate parent as the
/// place of an inherited index, while its files stay where it was built. A
/// fork of a fork then finds none of the indexes built above its parent, and
/// text and vector search fail. An entry whose folder is empty is looked for
/// under the other base paths and the branch itself, and all corrections are
/// one commit. Without any there is no commit.
///
/// # Errors
///
/// - The dataset or branch cannot be opened.
/// - A folder cannot be listed: that is not taken for an empty one.
/// - The commit fails, in which case nothing changed.
pub async fn repair_inherited_indexes(uri: &str, branch: &str) -> Result<IndexBaseRepair> {
    use lance::dataset::transaction::{Operation, TransactionBuilder};

    let on_branch = open_branch(uri, branch).await?;
    let indices = on_branch
        .load_indices()
        .await
        .with_context(|| format!("read the indexes of branch {branch} on {uri}"))?;
    let mut bases: Vec<u32> = on_branch.manifest().base_paths.keys().copied().collect();
    bases.sort_unstable();
    let places: Vec<Option<u32>> = std::iter::once(None)
        .chain(bases.into_iter().map(Some))
        .collect();

    let mut folders = Folders::new(&on_branch);
    let mut report = IndexBaseRepair::default();
    let (mut corrected, mut wrong) = (Vec::new(), Vec::new());
    for index in indices.iter() {
        if index.base_id.is_none()
            || lance_index::is_system_index(index)
            || folders.holds_index(index.base_id, index).await?
        {
            continue;
        }
        let mut found = None;
        for place in places.iter().filter(|place| **place != index.base_id) {
            if folders.holds_index(*place, index).await? {
                found = Some(*place);
                break;
            }
        }
        match found {
            Some(base_id) => {
                corrected.push(IndexMetadata {
                    base_id,
                    ..index.clone()
                });
                wrong.push(index.clone());
                report.repaired.push(index.name.clone());
            }
            None if covers_live_fragments(&on_branch, index) => {
                report.missing.push(index.name.clone());
            }
            None => {}
        }
    }
    if corrected.is_empty() {
        return Ok(report);
    }
    let transaction = TransactionBuilder::new(
        on_branch.version().version,
        Operation::CreateIndex {
            new_indices: corrected,
            removed_indices: wrong,
        },
    )
    .build();
    lance::dataset::CommitBuilder::new(Arc::new(on_branch))
        .execute(transaction)
        .await
        .with_context(|| format!("correct the inherited indexes of branch {branch} on {uri}"))?;
    Ok(report)
}

/// What a base path is to the table it was recorded for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Place {
    /// The table's own directory, under the same text.
    Same,
    /// The table's own directory, under another text.
    Respelled,
    /// Another directory.
    Elsewhere,
    /// Nothing.
    Gone,
}

/// The table a base path lies in: `base` without the branch it names.
fn table_of(base: &str) -> &str {
    const BRANCHES: &str = ".lance/tree/";
    let base = base.trim_end_matches('/');
    base.rfind(BRANCHES)
        .map_or(base, |at| &base[..at + ".lance".len()])
}

/// The directory `address` names, unless it is one of an object store.
fn local_dir(address: &str) -> Option<PathBuf> {
    if !address.contains("://") {
        return Some(PathBuf::from(address));
    }
    let url = url::Url::parse(address).ok()?;
    (url.scheme() == "file")
        .then(|| url.to_file_path().ok())
        .flatten()
}

/// What tells the directory at `dir` from every other, however it is spelled;
/// `None` if there is none.
///
/// # Errors
///
/// The directory cannot be looked at, which says nothing about whether it is
/// there.
fn identity_of(dir: &Path) -> std::io::Result<Option<impl PartialEq + use<>>> {
    #[cfg(unix)]
    let identity = {
        use std::os::unix::fs::MetadataExt;
        std::fs::metadata(dir).map(|found| (found.dev(), found.ino()))
    };
    #[cfg(not(unix))]
    let identity = std::fs::canonicalize(dir);
    match identity {
        Ok(identity) => Ok(Some(identity)),
        Err(e)
            if matches!(
                e.kind(),
                std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
            ) =>
        {
            Ok(None)
        }
        Err(e) => Err(e),
    }
}

/// Where base path `id` leads, for a branch of the table at `table`.
///
/// A local directory is told by what it is. An object store has only
/// addresses, so another one is another table.
async fn place_of(folders: &mut Folders<'_>, table: &str, id: u32) -> Result<Place> {
    let address = folders.base(id)?.path.clone();
    let base = table_of(&address);
    if base == table {
        return Ok(Place::Same);
    }
    if let (Some(here), Some(there)) = (local_dir(table), local_dir(base)) {
        let look = |dir: &Path| {
            identity_of(dir).with_context(|| format!("look at the directory {}", dir.display()))
        };
        return Ok(match look(&there)? {
            None => Place::Gone,
            found if found == look(&here)? => Place::Respelled,
            Some(_) => Place::Elsewhere,
        });
    }
    Ok(if folders.names(Some(id), VERSIONS).await?.is_empty() {
        Place::Gone
    } else {
        Place::Elsewhere
    })
}

/// Whether a table or a branch did not open because it is not there.
fn is_gone(error: &anyhow::Error) -> bool {
    crate::store_utils::is_dataset_not_found(error)
        || error
            .chain()
            .filter_map(|cause| cause.downcast_ref::<lance::Error>())
            .any(|cause| matches!(cause.find_root(), lance::Error::RefNotFound { .. }))
}

/// Checks that every file `branch` of the table at `uri` reads is there.
///
/// Looks at the newest version of the branch, by listing each folder it reads
/// from once; no file is opened. `table` is the name to report. A branch that is
/// gone, alone or with its table, counts as one missing file.
///
/// # Errors
///
/// - The dataset or branch is there and cannot be opened.
/// - A folder, the branches or the tags cannot be listed.
pub async fn inspect_branch(uri: &str, table: &str, branch: &str) -> Result<ForkTableCheck> {
    let opened = async {
        let main = open_dataset(uri).await?;
        let on_branch = main
            .checkout_branch(branch)
            .await
            .with_context(|| format!("checkout branch {branch} on {uri}"))?;
        anyhow::Ok((main, on_branch))
    };
    let (main, on_branch) = match opened.await {
        Ok(opened) => opened,
        Err(error) if is_gone(&error) => {
            return Ok(ForkTableCheck {
                table: table.to_string(),
                state: ForkState::Damaged,
                base: uri.trim_end_matches('/').to_string(),
                pinned: false,
                missing_data: 1,
                missing_deletions: 0,
                missing_indexes: Vec::new(),
                example: Some(format!("{}/tree/{branch}", uri.trim_end_matches('/'))),
            });
        }
        Err(error) => return Err(error),
    };
    let indices = on_branch
        .load_indices()
        .await
        .with_context(|| format!("read the indexes of branch {branch} on {uri}"))?;
    let mut folders = Folders::new(&on_branch);
    let mut inherited: Vec<u32> = Vec::new();
    let mut example = None;
    let (mut missing_data, mut missing_deletions) = (0, 0);
    let mut missing_indexes = Vec::new();

    for fragment in on_branch.fragments().iter() {
        for file in &fragment.files {
            inherited.extend(file.base_id);
            if !folders
                .names(file.base_id, DATA)
                .await?
                .contains(&file.path)
            {
                missing_data += 1;
                example.get_or_insert_with(|| {
                    folders.address(file.base_id, &format!("{DATA}/{}", file.path))
                });
            }
        }
        if let Some(file) = &fragment.deletion_file {
            inherited.extend(file.base_id);
            let name = format!(
                "{}-{}-{}.{}",
                fragment.id,
                file.read_version,
                file.id,
                file.file_type.suffix()
            );
            if !folders
                .names(file.base_id, DELETIONS)
                .await?
                .contains(&name)
            {
                missing_deletions += 1;
                example.get_or_insert_with(|| {
                    folders.address(file.base_id, &format!("{DELETIONS}/{name}"))
                });
            }
        }
    }
    for index in indices.iter() {
        if lance_index::is_system_index(index) || !covers_live_fragments(&on_branch, index) {
            continue;
        }
        inherited.extend(index.base_id);
        if !folders.holds_index(index.base_id, index).await? {
            missing_indexes.push(index.name.clone());
            example.get_or_insert_with(|| {
                folders.address(index.base_id, &format!("{INDICES}/{}", index.uuid))
            });
        }
    }
    inherited.sort_unstable();
    inherited.dedup();
    missing_indexes.sort_unstable();
    missing_indexes.dedup();

    let table_uri = main.uri().trim_end_matches('/');
    let branches = main
        .list_branches()
        .await
        .with_context(|| format!("list branches on {uri}"))?;
    let tags = main
        .tags()
        .list()
        .await
        .with_context(|| format!("list tags on {uri}"))?;
    let pinned = is_pinned(branch, &branches, &tags);
    // The base path that explains the state, or the first one.
    let mut state = ForkState::Sound;
    let mut base = None;
    for id in inherited {
        let of_base = match place_of(&mut folders, table_uri, id).await? {
            Place::Gone => ForkState::Moved,
            Place::Elsewhere => ForkState::Copied,
            Place::Respelled if !pinned => ForkState::AtRisk,
            Place::Same | Place::Respelled => ForkState::Sound,
        };
        if base.is_none() || of_base.severity() > state.severity() {
            state = of_base;
            base = Some(folders.base(id)?.path.clone());
        }
    }
    let missing = missing_data + missing_deletions + missing_indexes.len();
    // Where the files are looked for in another directory, that is the cause.
    if missing > 0 && !matches!(state, ForkState::Moved | ForkState::Copied) {
        state = ForkState::Damaged;
    }
    Ok(ForkTableCheck {
        table: table.to_string(),
        state,
        base: base.unwrap_or_else(|| table_uri.to_string()),
        pinned,
        missing_data,
        missing_deletions,
        missing_indexes,
        example,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_branch_lies_in_its_table() {
        assert_eq!(table_of("/db/vertices.lance"), "/db/vertices.lance");
        assert_eq!(table_of("/db/vertices.lance/"), "/db/vertices.lance");
        assert_eq!(
            table_of("s3://b/g/vertices.lance/tree/fork_1_vertices"),
            "s3://b/g/vertices.lance"
        );
        // A store kept below a directory of that name is not a branch.
        assert_eq!(
            table_of("/a.lance/tree/db/vertices.lance/tree/f"),
            "/a.lance/tree/db/vertices.lance"
        );
    }

    #[test]
    fn a_directory_is_the_same_under_every_spelling() {
        let dir = tempfile::tempdir().unwrap();
        let real = dir.path().join("real");
        std::fs::create_dir(&real).unwrap();
        let other = dir.path().join("other");
        std::fs::create_dir(&other).unwrap();
        let identity = identity_of(&real).unwrap();
        assert!(identity.is_some());
        assert!(identity == identity_of(&other.join("../real")).unwrap());
        assert!(identity != identity_of(&other).unwrap());
        assert!(identity_of(&dir.path().join("gone")).unwrap().is_none());
    }

    #[test]
    fn only_a_local_address_is_a_directory() {
        assert_eq!(local_dir("/a b/c"), Some(PathBuf::from("/a b/c")));
        assert_eq!(local_dir("s3://bucket/c"), None);
        #[cfg(unix)]
        assert_eq!(local_dir("file:///a%20b/c"), Some(PathBuf::from("/a b/c")));
    }
}
