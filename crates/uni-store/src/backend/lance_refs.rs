// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Where Lance writes a tag or branch before it is there.
//!
//! On a local store Lance writes the file of a ref under another name first,
//! `{path}.tmp.{32 digits}`, and moves it into place. It makes the path of that
//! file with `Path::from`, which percent-encodes every directory in the path
//! once more. So for a table `Café`, or for a store in a directory `Café`, the
//! file went into a directory beside it, `Caf%C3%A9`: one that stayed behind,
//! that could be impossible to create, and whose name had up to six bytes for
//! one character, which is more than a file name holds.
//!
//! [`staging_in_place`] gives a dataset a store that takes the encoding back,
//! so the file is written where the ref goes. Every dataset that a tag or
//! branch is created through is opened with it, by
//! [`super::lance_directory::open_for_refs`] or
//! [`super::lance_directory::LanceDirectory::open_for_refs`].

// Rust guideline compliant

use std::fmt;
use std::ops::Range;
use std::sync::{Arc, LazyLock};

use async_trait::async_trait;
use bytes::Bytes;
use futures::StreamExt;
use futures::stream::BoxStream;
use lance::dataset::builder::DatasetBuilder;
use lance::io::{ObjectStoreParams, WrappingObjectStore};
use lance_object_store::list::PaginatedListStore;
use lance_object_store::path::Path;
use lance_object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions, Result,
};

/// What Lance puts between the name of a ref's file and the digits.
const STAGED: &str = ".json.tmp.";

/// The one wrapper: Lance keeps a store per wrapper, by its address.
static WRAPPER: LazyLock<Arc<dyn WrappingObjectStore>> = LazyLock::new(|| Arc::new(InPlace));

/// `builder` with a store that writes the files of refs in place.
///
/// This replaces the store parameters, so set storage options after it.
pub(crate) fn staging_in_place(builder: DatasetBuilder) -> DatasetBuilder {
    builder.with_store_params(ObjectStoreParams {
        object_store_wrapper: Some(Arc::clone(&WRAPPER)),
        ..Default::default()
    })
}

/// The path that `location` was before Lance encoded it, if it is that of a ref
/// being written, and `location` if not.
fn in_place(location: &Path) -> Result<Path> {
    let is_staged = location
        .filename()
        .and_then(|file| file.rsplit_once(STAGED))
        .is_some_and(|(_, id)| id.len() == 32 && id.bytes().all(|b| b.is_ascii_hexdigit()));
    if is_staged {
        Ok(Path::from_url_path(location.as_ref())?)
    } else {
        Ok(location.clone())
    }
}

#[derive(Debug)]
struct InPlace;

impl WrappingObjectStore for InPlace {
    fn wrap(&self, _store_prefix: &str, original: Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore> {
        Arc::new(InPlaceStore(original))
    }

    // Lists nothing else than the store does.
    fn wrap_paginated(
        &self,
        _store_prefix: &str,
        original: Arc<dyn PaginatedListStore>,
    ) -> Option<Arc<dyn PaginatedListStore>> {
        Some(original)
    }
}

/// A store in which a ref being written lies beside the refs of its table.
#[derive(Debug)]
struct InPlaceStore(Arc<dyn ObjectStore>);

impl fmt::Display for InPlaceStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "InPlaceStore({})", self.0)
    }
}

#[async_trait]
impl ObjectStore for InPlaceStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        self.0.put_opts(&in_place(location)?, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.0.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        self.0.get_opts(location, options).await
    }

    async fn get_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        self.0.get_ranges(location, ranges).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        let locations = locations.map(|location| in_place(&location?));
        self.0.delete_stream(locations.boxed())
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.0.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        self.0.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.0.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.0.copy_opts(&in_place(from)?, to, options).await
    }

    async fn rename_opts(&self, from: &Path, to: &Path, options: RenameOptions) -> Result<()> {
        self.0.rename_opts(&in_place(from)?, to, options).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::TryStreamExt;
    use lance_object_store::ObjectStoreExt;
    use lance_object_store::memory::InMemory;

    /// The path Lance writes the ref at `path` under first.
    fn staged(path: &Path) -> Path {
        Path::from(format!("{path}.tmp.{}", "0a".repeat(16)))
    }

    #[tokio::test]
    async fn a_ref_is_written_in_the_directory_it_is_for() {
        let store = InPlace.wrap("", Arc::new(InMemory::new()));
        let paths = || async {
            let mut paths: Vec<String> = store
                .list(None)
                .map_ok(|object| object.location.to_string())
                .try_collect()
                .await
                .unwrap();
            paths.sort();
            paths
        };
        for dir in ["Person", "Caf\u{e9}", "a|b~c", "a%41b", "a%b", "a b"] {
            let path = Path::parse(format!("db {dir}/{dir}.lance/_refs/tags/t.json")).unwrap();
            let first = staged(&path);
            store.put(&first, "ref".into()).await.unwrap();
            assert_eq!(paths().await, [format!("{path}.tmp.{}", "0a".repeat(16))]);
            store.rename_if_not_exists(&first, &path).await.unwrap();
            assert_eq!(paths().await, [path.to_string()]);

            // The ref is there already: Lance removes what it wrote.
            store.put(&first, "ref".into()).await.unwrap();
            store.rename_if_not_exists(&first, &path).await.unwrap_err();
            store.delete(&first).await.unwrap();
            assert_eq!(paths().await, [path.to_string()]);
            store.delete(&path).await.unwrap();
        }
    }

    #[test]
    fn another_path_stays_as_it_is() {
        for path in [
            "a%41b.lance/_refs/tags/t.json",
            "a%41b.lance/_versions/1.manifest",
            "a%41b.lance/_refs/tags/t.json.tmp.0a",
            "a%41b.lance/data/0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a.lance",
        ] {
            let path = Path::parse(path).unwrap();
            assert_eq!(in_place(&path).unwrap(), path);
        }
    }
}
