// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A directory of Lance datasets — the `lancedb::Connection` replacement.
//!
//! `lancedb`'s only structural contribution over core Lance is modest: it maps
//! a base URI plus a logical table name onto a dataset directory, and it can
//! enumerate the tables it finds there. Everything else `uni-store` used it for
//! (scan, write, merge-insert, index build, vector/FTS search) has a direct
//! core-Lance equivalent, and the fork path in
//! [`crate::backend::lance_branch`] has been calling those equivalents all
//! along.
//!
//! This module supplies that missing piece so the rest of the backend can drop
//! to raw [`lance::Dataset`], collapsing the two parallel implementations —
//! `backend::lance` on lancedb and `backend::lance_branch` on core Lance —
//! into one.
//!
//! # The layout contract
//!
//! A table named `vertices_Person` lives at `{base_uri}/vertices_Person.lance`;
//! [`StoredNames`] says which names are marked instead of taken as they are.
//! This is not an API we are given; it is a convention we must match exactly,
//! because it is what makes primary reads and fork branch reads resolve to the
//! same dataset. Verified against `lancedb-0.30.0`:
//!
//! - `database/listing.rs:724` — `format!("{}.{}", name, LANCE_EXTENSION)`
//! - `database/listing.rs:941` — `table_names` = `read_dir(base)`, keep entries
//!   whose extension is `lance`, return the file stem, sorted
//!
//! [`LanceDirectory::table_names`] reproduces that listing, and
//! [`LanceDirectory::dataset_uri`] that path shape. Changing either silently
//! detaches primary from the fork branches.

// Rust guideline compliant

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{Context, Result};
use lance::Dataset;
use lance::cache::{CacheBackend, QuickCacheBackend};
use lance::dataset::builder::DatasetBuilder;
use lance::dataset::{DEFAULT_INDEX_CACHE_SIZE, DEFAULT_METADATA_CACHE_SIZE};
use lance::dataset::{WriteMode, WriteParams};
use lance::io::{ObjectStore, ObjectStoreParams, ObjectStoreRegistry, StorageOptionsAccessor};
use lance::session::{CacheSpec, Session};
use lance_object_store::path::Path as ObjectPath;

use super::table_names::{self, StoredNames};
use super::types::BackendCacheUsage;

/// Keep newly created or rebuilt Uni datasets on the Lance 11 stable format.
/// Appends inherit the existing dataset's format, including older databases.
/// A cloud directory's base URI, its storage options, and the registration
/// that owns the entry.
type DirectoryOptions = (String, HashMap<String, String>, u64);

/// The storage options of every cloud directory this process connected to,
/// by base URI.
///
/// A dataset under a directory is not always opened through it. The fork
/// branch helpers, the UID, JSON, inverted and sparse index datasets under
/// `indexes/`, and the snapshot code address a dataset by URI alone, and a
/// bare `Dataset::open(uri)` carries no storage options: the endpoint and
/// credentials given in the cloud configuration never reached it, so it
/// worked only where the same values were also in the environment
/// (`AWS_ENDPOINT_URL`, `AWS_ACCESS_KEY_ID`, …) and otherwise reached for the
/// provider's default endpoint ("Bucket not found"). Those call sites take a
/// URI because their callers hold nothing else, so the options are looked up
/// by the URI's directory instead of being threaded through each of them.
///
/// Local directories are not recorded: they have no options, and a bare open
/// is exactly right for them. An entry lives as long as the directory that
/// registered it ([`OptionsRegistration`]), so credentials do not outlive
/// their database. While two connections to one base URI with different
/// options are open at once, opens by URI use the later one's.
static CLOUD_STORAGE_OPTIONS: std::sync::LazyLock<std::sync::RwLock<Vec<DirectoryOptions>>> =
    std::sync::LazyLock::new(Default::default);

/// Keeps a directory's entry in [`CLOUD_STORAGE_OPTIONS`]; dropping the last
/// handle removes it.
#[derive(Debug)]
pub(crate) struct OptionsRegistration(u64);

impl Drop for OptionsRegistration {
    fn drop(&mut self) {
        CLOUD_STORAGE_OPTIONS
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .retain(|(_, _, owner)| *owner != self.0);
    }
}

/// Records `options` as those of the cloud directory at `base_uri`, for as
/// long as the returned registration is held.
fn remember_storage_options(
    base_uri: &str,
    options: &HashMap<String, String>,
) -> Arc<OptionsRegistration> {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    let owner = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let base = base_uri.trim_end_matches('/').to_string();
    CLOUD_STORAGE_OPTIONS
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .push((base, options.clone(), owner));
    Arc::new(OptionsRegistration(owner))
}

/// The storage options of the cloud directory `uri` lies in: the longest
/// recorded base URI that is `uri` or a path prefix of it. `None` for a
/// local path or a store this process did not connect to.
pub(crate) fn storage_options_for(uri: &str) -> Option<HashMap<String, String>> {
    let stores = CLOUD_STORAGE_OPTIONS
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    stores
        .iter()
        .filter(|(base, _, _)| {
            uri.strip_prefix(base.as_str())
                .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
        })
        // The deepest directory; among connections to it, the latest.
        .max_by_key(|(base, _, owner)| (base.len(), *owner))
        .map(|(_, options, _)| options.clone())
}

/// A [`DatasetBuilder`] for the dataset at `uri`, carrying the storage
/// options of the cloud directory it lies in (see
/// [`CLOUD_STORAGE_OPTIONS`]). Use this wherever a dataset is opened by URI.
pub(crate) fn dataset_builder(uri: &str) -> DatasetBuilder {
    let builder = DatasetBuilder::from_uri(uri);
    match storage_options_for(uri) {
        Some(options) => builder.with_storage_options(options),
        None => builder,
    }
}

/// Opens the dataset at `uri` with the storage options of its directory.
///
/// # Errors
///
/// Whatever Lance reports: the dataset does not exist or cannot be read.
pub(crate) async fn open_dataset_uri(uri: &str) -> lance::Result<Dataset> {
    dataset_builder(uri).load().await
}

/// Opens the dataset at `uri` to create a tag or branch through it.
///
/// See [`super::lance_refs`] for what is different.
///
/// # Errors
///
/// Whatever Lance reports: the dataset does not exist or cannot be read.
pub(crate) async fn open_for_refs(uri: &str) -> lance::Result<Dataset> {
    let builder = super::lance_refs::staging_in_place(DatasetBuilder::from_uri(uri));
    match storage_options_for(uri) {
        Some(options) => builder.with_storage_options(options),
        None => builder,
    }
    .load()
    .await
}

/// `params` with the storage options of the directory `uri` lies in, for a
/// write addressed by URI. Parameters that already carry a store are kept.
pub(crate) fn with_store_params(uri: &str, mut params: WriteParams) -> WriteParams {
    if params.store_params.is_none() {
        params.store_params = storage_options_for(uri).map(|options| ObjectStoreParams {
            storage_options_accessor: Some(Arc::new(StorageOptionsAccessor::with_static_options(
                options,
            ))),
            ..Default::default()
        });
    }
    params
}

pub(crate) fn write_params(mode: WriteMode) -> WriteParams {
    WriteParams {
        mode,
        data_storage_version: match mode {
            WriteMode::Append => None,
            _ => Some("2.1".parse().expect("Lance supports file format 2.1")),
        },
        ..Default::default()
    }
}

/// Directory suffix marking a Lance dataset. Matches lancedb's
/// `LANCE_EXTENSION`.
const LANCE_EXTENSION: &str = "lance";

/// A base URI containing Lance datasets addressed by logical table name.
///
/// Cheap to clone (all fields are shared or small).
#[derive(Clone)]
pub struct LanceDirectory {
    /// The URI as configured, e.g. `/var/lib/uni` or `s3://bucket/prefix`.
    base_uri: String,
    /// Object store over `base_uri`, built once at connect. Used only for
    /// [`Self::table_names`]; dataset opens go through [`DatasetBuilder`],
    /// which builds its own store from the dataset URI.
    store: Arc<ObjectStore>,
    /// `base_uri`'s path within `store`, as returned by `ObjectStore::from_uri`.
    base_path: ObjectPath,
    /// What was here when the directory was opened, which decides what the
    /// dataset of a table is called.
    stored: Arc<StoredNames>,
    /// Cloud credentials / tuning knobs, re-applied on every dataset open.
    storage_options: Option<HashMap<String, String>>,
    /// Keeps `storage_options` findable by URI while this directory (or a
    /// clone) is alive.
    _options_registration: Option<Arc<OptionsRegistration>>,
    /// Shared Lance session, reused by every dataset open.
    ///
    /// The session owns Lance's index and metadata caches. Without it each
    /// `DatasetBuilder` gets `session: None`, i.e. a *fresh* cache, so an ANN
    /// index is re-read and re-decoded on every single query. Measured on
    /// SIFT-1M: HNSW query cost was linear in corpus size and unaffected by
    /// `ef_search`, `m`, partition count or payload encoding, with the graph
    /// search itself only ~6% of samples and the rest in page decode, memmove
    /// and allocation.
    ///
    /// Sharing the session does **not** reintroduce the staleness the
    /// `open` docs warn about: that concern is caching the `Dataset` *handle*,
    /// which pins a manifest version. Every open still loads the current
    /// manifest; only content-addressed index and metadata blocks are reused.
    session: Arc<Session>,
    /// The backend behind `session`'s index cache, kept so its occupancy can
    /// be read synchronously (Lance only exposes an async stats call).
    index_cache: Arc<QuickCacheBackend>,
    /// The backend behind `session`'s metadata cache; see `index_cache`.
    metadata_cache: Arc<QuickCacheBackend>,
    /// The capacities the two caches were built with, after defaulting.
    cache_sizes: ResolvedCacheSizes,
}

/// Capacities for the shared Lance session's two caches.
///
/// `None` keeps Lance's default for that cache (6 GiB index, 1 GiB metadata).
/// Mirrors `UniConfig::lance_index_cache_bytes` and
/// `UniConfig::lance_metadata_cache_bytes`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LanceCacheSizes {
    /// Index cache capacity in bytes.
    pub index_bytes: Option<usize>,
    /// Metadata cache capacity in bytes.
    pub metadata_bytes: Option<usize>,
}

/// [`LanceCacheSizes`] with Lance's defaults filled in.
#[derive(Debug, Clone, Copy)]
struct ResolvedCacheSizes {
    index_bytes: usize,
    metadata_bytes: usize,
}

impl std::fmt::Debug for LanceDirectory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Deliberately omits `storage_options` — it carries credentials.
        f.debug_struct("LanceDirectory")
            .field("base_uri", &self.base_uri)
            .field("base_path", &self.base_path)
            .finish_non_exhaustive()
    }
}

impl LanceDirectory {
    /// Open the directory at `base_uri`.
    ///
    /// `storage_options` are the same cloud options `lancedb::connect` took,
    /// and are threaded into both the listing store and every dataset open.
    ///
    /// # Errors
    ///
    /// Returns an error if `base_uri` cannot be parsed or its object store
    /// cannot be constructed (bad scheme, missing credentials).
    pub async fn connect(
        base_uri: &str,
        storage_options: Option<HashMap<String, String>>,
    ) -> Result<Self> {
        Self::connect_with_cache_sizes(base_uri, storage_options, LanceCacheSizes::default()).await
    }

    /// Open the directory at `base_uri`, sizing the shared session's caches.
    ///
    /// Every dataset opened through this directory reads through one Lance
    /// session; `cache_sizes` bounds the memory its index and metadata caches
    /// may hold. See [`Self::connect`] for `storage_options`.
    ///
    /// # Errors
    ///
    /// Returns an error if `base_uri` cannot be parsed or its object store
    /// cannot be constructed (bad scheme, missing credentials).
    pub async fn connect_with_cache_sizes(
        base_uri: &str,
        storage_options: Option<HashMap<String, String>>,
        cache_sizes: LanceCacheSizes,
    ) -> Result<Self> {
        // Storage options reach `ObjectStoreParams` through an accessor rather
        // than a plain field, because Lance supports refreshing credentials
        // mid-session. Ours are fixed for the process, hence the static form.
        let params = ObjectStoreParams {
            storage_options_accessor: storage_options
                .clone()
                .map(|opts| Arc::new(StorageOptionsAccessor::with_static_options(opts))),
            ..Default::default()
        };
        let registry = Arc::new(ObjectStoreRegistry::default());
        let (store, base_path) = ObjectStore::from_uri_and_params(registry, base_uri, &params)
            .await
            .with_context(|| format!("open object store for '{base_uri}'"))?;
        let mut stored = dataset_files(&store, &base_path)
            .await
            .with_context(|| format!("list tables under '{base_uri}'"))?;
        stored.extend(
            index_paths(&store, &base_path)
                .await
                .with_context(|| format!("list indexes under '{base_uri}'"))?,
        );
        let cache_sizes = ResolvedCacheSizes {
            index_bytes: cache_sizes.index_bytes.unwrap_or(DEFAULT_INDEX_CACHE_SIZE),
            metadata_bytes: cache_sizes
                .metadata_bytes
                .unwrap_or(DEFAULT_METADATA_CACHE_SIZE),
        };
        // The same backends `Session::new` builds, constructed here so their
        // occupancy stays readable. Lance's default session uses its own
        // fresh store registry, kept as is.
        let index_cache = Arc::new(QuickCacheBackend::with_capacity(cache_sizes.index_bytes));
        let metadata_cache = Arc::new(QuickCacheBackend::with_capacity(cache_sizes.metadata_bytes));
        let session = Session::with_cache_backends(
            CacheSpec::Backend(index_cache.clone()),
            CacheSpec::Backend(metadata_cache.clone()),
            Arc::new(ObjectStoreRegistry::default()),
        );
        let options_registration = storage_options
            .as_ref()
            .map(|options| remember_storage_options(base_uri, options));
        Ok(Self {
            base_uri: base_uri.to_string(),
            store,
            base_path,
            stored: Arc::new(StoredNames::new(stored)),
            storage_options,
            _options_registration: options_registration,
            session: Arc::new(session),
            index_cache,
            metadata_cache,
            cache_sizes,
        })
    }

    /// Current occupancy and capacity of the shared session's caches.
    ///
    /// Sizes are the caches' weighted byte totals, the same figure their
    /// eviction is bounded by.
    #[must_use]
    pub fn cache_usage(&self) -> BackendCacheUsage {
        BackendCacheUsage {
            index_bytes: self.index_cache.approx_size_bytes() as u64,
            index_capacity_bytes: self.cache_sizes.index_bytes as u64,
            metadata_bytes: self.metadata_cache.approx_size_bytes() as u64,
            metadata_capacity_bytes: self.cache_sizes.metadata_bytes as u64,
        }
    }

    /// The configured base URI.
    #[must_use]
    pub fn base_uri(&self) -> &str {
        &self.base_uri
    }

    /// Resolve a logical table name to its dataset URI.
    ///
    /// See the module docs: this shape is a compatibility contract with
    /// lancedb-written data and with `lance_branch`, not a free choice.
    #[must_use]
    pub fn dataset_uri(&self, table: &str) -> String {
        let table = self.stored.table(table);
        let table = crate::location::uri_path(&self.base_uri, &table);
        if self.base_uri.ends_with('/') {
            format!("{}{table}.{LANCE_EXTENSION}", self.base_uri)
        } else {
            format!("{}/{table}.{LANCE_EXTENSION}", self.base_uri)
        }
    }

    /// The names of the files here.
    pub(crate) fn stored_names(&self) -> &Arc<StoredNames> {
        &self.stored
    }

    /// Every table in the directory, sorted.
    ///
    /// Lists the base path and keeps entries ending in `.lance`, returning the
    /// stem. Entries that are not Lance datasets are ignored rather than
    /// erroring, matching lancedb.
    ///
    /// This is O(number of tables) and hits the object store, which is why
    /// callers cache existence rather than probing per query (issue #55).
    ///
    /// # Errors
    ///
    /// Returns an error if the base path cannot be listed. A *missing* base
    /// path is not an error — it yields an empty list, which is the correct
    /// answer for a database that has never been written.
    pub async fn table_names(&self) -> Result<Vec<String>> {
        let files = dataset_files(&self.store, &self.base_path)
            .await
            .with_context(|| format!("list tables under '{}'", self.base_uri))?;
        let mut names = Vec::new();
        for file in files {
            let name = self.stored.table_of(&file);
            if self.is_committed(&name).await? {
                names.push(name);
            }
        }
        names.sort();
        Ok(names)
    }

    /// The path of `table`'s dataset within the store.
    ///
    /// The name of the file is taken as it is. `Path::join` percent-encodes what it takes
    /// for unsafe, every letter beyond ASCII included, while Lance writes the
    /// dataset under the name as given: a label `Café` was looked for as
    /// `Caf%C3%A9` and read as empty after the store was opened again.
    ///
    /// # Errors
    ///
    /// Returns an error if the name is no single path segment.
    fn table_path(&self, table: &str) -> Result<ObjectPath> {
        let file = self.stored.table(table);
        let segment = object_store::path::PathPart::parse(&file)
            .with_context(|| format!("table name '{table}' is no path segment"))?;
        ObjectPath::parse(format!(
            "{}/{}.{LANCE_EXTENSION}",
            self.base_path,
            segment.as_ref()
        ))
        .with_context(|| format!("path of table '{table}'"))
    }

    /// Whether `table` has a committed version.
    ///
    /// A Lance dataset exists once its first manifest is committed under
    /// `_versions/`, and creating one writes the data files first. A create cut
    /// off midway (a crash, or a runtime shut down during a label's first
    /// flush) therefore leaves `<table>.lance/` holding data and no manifest.
    /// Counting that directory as a table made every open of it fail, for reads
    /// and for the flush that would recreate it, and with the WAL on it made
    /// the store refuse to open at all: the issue #72 guard saw WAL segments, a
    /// table and no snapshot manifest.
    pub(crate) async fn is_committed(&self, table: &str) -> Result<bool> {
        let versions = self.table_path(table)?.join("_versions");
        match self.store.read_dir(versions).await {
            Ok(entries) => Ok(entries.iter().any(|e| e.ends_with(".manifest"))),
            Err(e) if is_not_found(&e) => Ok(false),
            Err(e) => {
                Err(anyhow::anyhow!(e)).with_context(|| format!("list versions of table '{table}'"))
            }
        }
    }

    /// Open `table` at its latest version.
    ///
    /// Every read and write path opens fresh rather than caching the handle: a
    /// [`Dataset`] is pinned to the version it was opened at and does not
    /// refresh, so a cached handle would silently miss rows committed by a
    /// later flush. This mirrors why `LanceDbBackend::get_or_open_table`
    /// never populated its cache.
    ///
    /// # Errors
    ///
    /// Returns an error if the dataset does not exist or cannot be opened.
    pub async fn open(&self, table: &str) -> Result<Dataset> {
        let uri = self.dataset_uri(table);
        self.builder(&uri)
            .load()
            .await
            .with_context(|| format!("open table '{table}' at '{uri}'"))
    }

    /// Open `table` at its latest version to create a tag or branch through it.
    ///
    /// See [`super::lance_refs`] for what is different.
    ///
    /// # Errors
    ///
    /// Returns an error if the dataset does not exist or cannot be opened.
    pub(crate) async fn open_for_refs(&self, table: &str) -> Result<Dataset> {
        let uri = self.dataset_uri(table);
        self.with_options(super::lance_refs::staging_in_place(
            DatasetBuilder::from_uri(&uri),
        ))
        .load()
        .await
        .with_context(|| format!("open table '{table}' at '{uri}'"))
    }

    /// Open `table` pinned at `version`.
    ///
    /// # Errors
    ///
    /// Returns an error if the dataset or that version does not exist.
    pub async fn open_at_version(&self, table: &str, version: u64) -> Result<Dataset> {
        let uri = self.dataset_uri(table);
        self.builder(&uri)
            .with_version(version)
            .load()
            .await
            .with_context(|| format!("open table '{table}' at version {version} ('{uri}')"))
    }

    /// A [`DatasetBuilder`] for `uri` carrying this directory's storage
    /// options.
    fn builder(&self, uri: &str) -> DatasetBuilder {
        self.with_options(DatasetBuilder::from_uri(uri))
    }

    /// `builder` with this directory's session and storage options.
    fn with_options(&self, builder: DatasetBuilder) -> DatasetBuilder {
        let builder = builder.with_session(self.session.clone());
        match &self.storage_options {
            Some(opts) => builder.with_storage_options(opts.clone()),
            None => builder,
        }
    }

    /// The storage options, for callers that must build their own writer.
    #[must_use]
    pub fn storage_options(&self) -> Option<&HashMap<String, String>> {
        self.storage_options.as_ref()
    }

    /// [`WriteParams`] for `mode`, carrying this directory's storage options.
    ///
    /// Writes need the object-store credentials threaded through
    /// `store_params`; without it a cloud-backed write would fall back to
    /// unauthenticated access and fail only in deployment, never in tests.
    #[must_use]
    pub fn write_params(&self, mode: WriteMode) -> WriteParams {
        WriteParams {
            store_params: self.storage_options.clone().map(|opts| ObjectStoreParams {
                storage_options_accessor: Some(Arc::new(
                    StorageOptionsAccessor::with_static_options(opts),
                )),
                ..Default::default()
            }),
            ..write_params(mode)
        }
    }

    /// Delete `table` and everything under it.
    ///
    /// Mirrors lancedb's `drop_tables` (`database/listing.rs:707`), minus its
    /// `commit_handler.delete()` step. That step only matters for an *external*
    /// manifest store (e.g. DynamoDB), where commit state lives outside the
    /// dataset directory; uni configures no such handler, so commit state is
    /// inside the directory and `remove_dir_all` reclaims it. Revisit if an
    /// external commit handler is ever configured.
    ///
    /// Removing a table that does not exist is an error, matching lancedb's
    /// `TableNotFound`.
    ///
    /// # Errors
    ///
    /// Returns an error if the table is absent or the delete fails.
    pub async fn remove_table(&self, table: &str) -> Result<()> {
        let path = self.table_path(table)?;
        self.store
            .remove_dir_all(path)
            .await
            .map_err(|e| anyhow::anyhow!(e))
            .with_context(|| format!("drop table '{table}'"))
    }
}

/// The names of the datasets in the directory `base`, without the extension.
async fn dataset_files(store: &ObjectStore, base: &ObjectPath) -> lance::Result<Vec<String>> {
    let entries = entries(store, base.clone()).await?;
    Ok(entries
        .iter()
        .filter_map(|entry| entry.strip_suffix(&format!(".{LANCE_EXTENSION}")))
        .map(str::to_owned)
        .collect())
}

/// What is in the directory `dir`.
///
/// A directory that does not exist yet has nothing. Treating this as an error
/// would make `table_exists` fail on a fresh database instead of answering
/// "no".
async fn entries(store: &ObjectStore, dir: ObjectPath) -> lance::Result<Vec<String>> {
    match store.read_dir(dir).await {
        Err(e) if is_not_found(&e) => Ok(Vec::new()),
        read => read,
    }
}

/// The paths under `base` of the directories of indexes, down to the datasets.
///
/// Those with postings are at `{root}/{label}/{property}_{kind}`, and a
/// property may hold a `/`.
async fn index_paths(store: &ObjectStore, base: &ObjectPath) -> Result<Vec<String>> {
    let mut paths = Vec::new();
    let mut dirs: Vec<String> = table_names::INDEX_ROOTS.map(str::to_owned).into();
    while !dirs.is_empty() {
        let read = std::mem::take(&mut dirs).into_iter().map(|dir| async move {
            // As it is: `join` would percent-encode it.
            let path = ObjectPath::parse(format!("{base}/{dir}"))
                .with_context(|| format!("path of '{dir}'"))?;
            anyhow::Ok((dir, entries(store, path).await?))
        });
        let mut below = Vec::new();
        for (dir, entries) in futures::future::try_join_all(read).await? {
            // Itself a dataset.
            if entries.iter().any(|entry| entry == "_versions") {
                continue;
            }
            let of_uids = dir.ends_with(&format!("/{}", table_names::UID_INDEXES));
            for entry in entries {
                let path = format!("{dir}/{entry}");
                if !of_uids && !entry.ends_with("_inverted") && !entry.ends_with("_sparse") {
                    below.push(path.clone());
                }
                paths.push(path);
            }
        }
        dirs = below;
    }
    Ok(paths)
}

/// Whether a Lance error is a "not found", so a missing base directory can be
/// distinguished from a real listing failure.
fn is_not_found(e: &lance::Error) -> bool {
    // Lance wraps the object_store error; match on both its own NotFound and
    // the rendered message, since the wrapping layer varies by scheme.
    // `find_root` looks beneath `Error::Shared`, which Lance 14 wraps around
    // an error several readers share.
    matches!(
        e.find_root(),
        lance::Error::NotFound { .. } | lance::Error::DatasetNotFound { .. }
    ) || e.to_string().contains("No such file or directory")
        || e.to_string().contains("NotFound")
}

#[cfg(test)]
mod storage_options_tests {
    use super::*;

    /// A dataset opened by URI gets the options of the cloud directory it
    /// lies in: the directory itself, a table, an index dataset beneath it.
    /// Not a sibling whose name merely starts the same way, not a local
    /// path, and the deeper of two nested directories wins.
    #[test]
    fn options_are_found_by_the_directory_a_uri_lies_in() {
        let options =
            |endpoint: &str| HashMap::from([("endpoint".to_string(), endpoint.to_string())]);
        let _outer = remember_storage_options("s3://opts-test/db/", &options("outer"));
        let _inner = remember_storage_options("s3://opts-test/db/nested", &options("inner"));

        let endpoint = |uri: &str| storage_options_for(uri).map(|o| o["endpoint"].clone());
        assert_eq!(endpoint("s3://opts-test/db"), Some("outer".to_string()));
        assert_eq!(
            endpoint("s3://opts-test/db/vertices_Person.lance"),
            Some("outer".to_string())
        );
        assert_eq!(
            endpoint("s3://opts-test/db/indexes/uni_id_to_vid/Person/index.lance"),
            Some("outer".to_string())
        );
        assert_eq!(
            endpoint("s3://opts-test/db/nested/t.lance"),
            Some("inner".to_string())
        );
        assert_eq!(endpoint("s3://opts-test/db2/t.lance"), None);
        assert_eq!(endpoint("s3://other-bucket/db/t.lance"), None);
        assert_eq!(endpoint("/var/lib/uni/t.lance"), None);

        // Connecting again shadows the directory's options while it is open.
        let _again = remember_storage_options("s3://opts-test/db", &options("replaced"));
        assert_eq!(
            endpoint("s3://opts-test/db/t.lance"),
            Some("replaced".to_string())
        );

        // A write by URI carries them; one that already names a store keeps it.
        let params =
            with_store_params("s3://opts-test/db/t.lance", write_params(WriteMode::Create));
        assert!(params.store_params.is_some());
        let local = with_store_params("/var/lib/uni/t.lance", write_params(WriteMode::Create));
        assert!(local.store_params.is_none());
    }

    /// A directory's options live as long as the directory: credentials do
    /// not outlive the database that supplied them, and an earlier
    /// connection to the same URI gets its own options back when a later one
    /// closes.
    #[test]
    fn options_are_forgotten_when_their_directory_closes() {
        let options =
            |endpoint: &str| HashMap::from([("endpoint".to_string(), endpoint.to_string())]);
        let endpoint = |uri: &str| storage_options_for(uri).map(|o| o["endpoint"].clone());
        let first = remember_storage_options("s3://opts-life/db", &options("first"));
        let second = remember_storage_options("s3://opts-life/db", &options("second"));
        assert_eq!(endpoint("s3://opts-life/db/t.lance"), Some("second".into()));
        drop(second);
        assert_eq!(endpoint("s3://opts-life/db/t.lance"), Some("first".into()));
        let clone = std::sync::Arc::clone(&first);
        drop(first);
        assert_eq!(
            endpoint("s3://opts-life/db/t.lance"),
            Some("first".into()),
            "a clone keeps the registration alive"
        );
        drop(clone);
        assert_eq!(endpoint("s3://opts-life/db/t.lance"), None);
    }
}
