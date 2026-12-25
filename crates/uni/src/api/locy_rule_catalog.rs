// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Durable persistence for the database-level Locy rule registry.
//!
//! Registered Locy rules live in memory in [`LocyRuleRegistry`], but the
//! *source* of each registration is persisted to `catalog/locy_rules.json`
//! through the same [`ObjectStore`] catalog mechanism that backs
//! `catalog/schema.json`. Only the source text is stored — never compiled
//! artifacts, which carry no binary-stability guarantee — so rules are
//! recompiled on open. A missing catalog file yields an empty registry,
//! keeping databases written by older builds openable.
//!
//! Persistence is scoped to the database-level registry only. Session,
//! transaction, and fork registries are deep-cloned in memory and stay
//! ephemeral, so their handles carry no [`LocyRulePersister`] and never
//! write the catalog.

use std::sync::Arc;

use object_store::path::Path as ObjectStorePath;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, UpdateVersion};
use uni_common::{Result, UniError};
use uni_store::lease::WriteFence;
use uni_store::store_utils::{DEFAULT_TIMEOUT, put_opts_with_timeout, put_with_timeout};

use super::impl_locy::LocyRuleRegistry;

/// Current on-disk schema version for `catalog/locy_rules.json`.
pub(crate) const CATALOG_VERSION: u32 = 1;

/// One registered Locy program plus the rule names it defines.
///
/// `rule_names` is derived from compilation and recomputed on every rebuild,
/// so a stale or empty value loaded from disk is self-correcting.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct RegisteredSource {
    /// Verbatim source text of one `db.rules().register()` call.
    pub source: String,
    /// Names of the rules this source defines, sorted for stable output.
    pub rule_names: Vec<String>,
}

/// Serialized form of the persisted Locy rule catalog.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub(crate) struct LocyRuleCatalogFile {
    /// On-disk format version; see [`CATALOG_VERSION`].
    pub version: u32,
    /// Registered sources, in registration order.
    pub rules: Vec<RegisteredSource>,
}

/// What the stored catalog was when this handle last read or wrote it.
#[derive(Debug, Clone)]
enum Stored {
    /// The store cannot swap; its OS lock keeps a second writer out instead.
    Unknown,
    /// There is no catalog file.
    Absent,
    /// The catalog file at this version.
    Version(UpdateVersion),
}

impl Stored {
    fn at(e_tag: Option<String>, version: Option<String>) -> Self {
        Self::Version(UpdateVersion { e_tag, version })
    }
}

/// The state one save hands to the next.
#[derive(Debug)]
struct Saves {
    stored: Stored,
    /// What this handle tried to store since its last confirmed save, any of
    /// which may have landed.
    unconfirmed: Vec<Vec<u8>>,
}

/// Writes the database-level Locy rule registry to the metadata catalog.
///
/// Holds the object store handle and the canonical catalog path. A single
/// async mutex serializes the changes, each of which is stored before it
/// becomes the registry.
#[derive(Debug)]
pub struct LocyRulePersister {
    store: Arc<dyn ObjectStore>,
    path: ObjectStorePath,
    saves: tokio::sync::Mutex<Saves>,
    /// Whether the handle may still write.
    fence: Arc<WriteFence>,
}

impl LocyRulePersister {
    /// Reads the catalog at `path`, and returns its sources with a persister
    /// that writes over exactly what was read.
    ///
    /// A missing file yields no sources, so databases without the catalog open
    /// cleanly. Saves are gated on `fence`: a read-only or closed handle
    /// persists no rule.
    ///
    /// # Errors
    ///
    /// Returns [`UniError::Internal`] if the file exists but cannot be read,
    /// is not valid JSON, or carries an unsupported `version`.
    pub(crate) async fn load(
        store: Arc<dyn ObjectStore>,
        path: ObjectStorePath,
        fence: Arc<WriteFence>,
    ) -> Result<(Self, Vec<RegisteredSource>)> {
        let (stored, rules) = match store.get(&path).await {
            Ok(result) => {
                let stored = Stored::at(result.meta.e_tag.clone(), result.meta.version.clone());
                let bytes = result
                    .bytes()
                    .await
                    .map_err(|e| UniError::Internal(e.into()))?;
                let file: LocyRuleCatalogFile = serde_json::from_slice(&bytes).map_err(|e| {
                    UniError::Internal(anyhow::anyhow!("parse catalog/locy_rules.json: {e}"))
                })?;
                if file.version != CATALOG_VERSION {
                    return Err(UniError::Internal(anyhow::anyhow!(
                        "catalog/locy_rules.json has unsupported version {} (expected {CATALOG_VERSION})",
                        file.version
                    )));
                }
                (stored, file.rules)
            }
            Err(object_store::Error::NotFound { .. }) => (Stored::Absent, Vec::new()),
            Err(e) => return Err(UniError::Internal(e.into())),
        };
        let persister = Self {
            store,
            path,
            saves: tokio::sync::Mutex::new(Saves {
                stored,
                unconfirmed: Vec::new(),
            }),
            fence,
        };
        Ok((persister, rules))
    }

    /// Changes `registry` once the change is stored.
    ///
    /// `change` builds the next registry from the current one, or answers
    /// `None` for no change. If building or storing it fails, `registry` stays
    /// as it was: calling again tries the whole change again, instead of
    /// finding it already made and storing nothing.
    ///
    /// # Errors
    ///
    /// Returns what `change` reports, [`UniError::Internal`] if the write
    /// fails, or the fence's error if this handle may no longer write.
    pub(crate) async fn transact<R>(
        &self,
        registry: &std::sync::RwLock<LocyRuleRegistry>,
        change: impl FnOnce(&LocyRuleRegistry) -> Result<(R, Option<LocyRuleRegistry>)>,
    ) -> Result<R> {
        // Held from the read to the swap, so changes do not lose one another.
        let mut saves = self.saves.lock().await;
        let (answer, next) = {
            let current = registry.read().map_err(|_| poisoned())?;
            change(&current)?
        };
        let Some(next) = next else {
            return Ok(answer);
        };
        self.save(&mut saves, &next.sources).await?;
        *registry.write().map_err(|_| poisoned())? = next;
        Ok(answer)
    }

    fn check_fence(&self) -> Result<()> {
        self.fence
            .check()
            .map_err(|e| match e.downcast::<UniError>() {
                Ok(typed) => typed,
                Err(other) => UniError::Internal(other),
            })
    }

    /// Stores `sources` over the version this handle last read or wrote.
    async fn save(&self, saves: &mut Saves, sources: &[RegisteredSource]) -> Result<()> {
        self.check_fence()?;
        let file = LocyRuleCatalogFile {
            version: CATALOG_VERSION,
            rules: sources.to_vec(),
        };
        let bytes = serde_json::to_vec_pretty(&file)
            .map_err(|e| UniError::Internal(anyhow::anyhow!("serialize locy rule catalog: {e}")))?;
        // Noted before the write, so that one abandoned halfway is known too.
        saves.unconfirmed.push(bytes.clone());
        // At most twice: a second attempt follows finding an earlier write of
        // this handle stored.
        for _ in 0..2 {
            if self.swap(saves, &bytes).await? {
                saves.unconfirmed.clear();
                return Ok(());
            }
        }
        Err(UniError::Internal(anyhow::anyhow!(
            "{}: the compare-and-swap did not settle",
            self.path
        )))
    }

    /// One swap attempt: whether `bytes` are stored now. If not, `saves` names
    /// the version of an earlier write of this handle to swap from.
    async fn swap(&self, saves: &mut Saves, bytes: &[u8]) -> Result<bool> {
        let mode = match &saves.stored {
            Stored::Unknown => PutMode::Overwrite,
            Stored::Absent => PutMode::Create,
            Stored::Version(version) => PutMode::Update(version.clone()),
        };
        let put = put_opts_with_timeout(
            &self.store,
            &self.path,
            bytes.to_vec().into(),
            mode.into(),
            DEFAULT_TIMEOUT,
        )
        .await;
        let error = match put {
            Ok(put) => {
                saves.stored = Stored::at(put.e_tag, put.version);
                return Ok(true);
            }
            Err(e) => e,
        };
        match error.downcast_ref::<object_store::Error>() {
            Some(
                object_store::Error::NotImplemented { .. }
                | object_store::Error::NotSupported { .. },
            ) => {
                put_with_timeout(
                    &self.store,
                    &self.path,
                    bytes.to_vec().into(),
                    DEFAULT_TIMEOUT,
                )
                .await
                .map_err(UniError::Internal)?;
                saves.stored = Stored::Unknown;
                Ok(true)
            }
            Some(
                object_store::Error::Precondition { .. }
                | object_store::Error::AlreadyExists { .. },
            ) => self.adopt_own_write(saves, bytes).await,
            _ => Err(UniError::Internal(error)),
        }
    }

    /// Looks at who won a lost swap: whether it was `bytes` themselves.
    ///
    /// # Errors
    ///
    /// Trips the fence and fails if it was another writer.
    async fn adopt_own_write(&self, saves: &mut Saves, bytes: &[u8]) -> Result<bool> {
        // A failed read decides nothing, so it must not trip the fence.
        let current = self
            .store
            .get(&self.path)
            .await
            .map_err(|e| UniError::Internal(e.into()))?;
        let stored = Stored::at(current.meta.e_tag.clone(), current.meta.version.clone());
        let held = current
            .bytes()
            .await
            .map_err(|e| UniError::Internal(e.into()))?;
        if saves.unconfirmed.iter().any(|ours| ours[..] == held[..]) {
            saves.stored = stored;
            return Ok(held[..] == *bytes);
        }
        let reason = format!(
            "{} was changed by another writer since this handle read it",
            self.path
        );
        self.fence.trip(reason.clone());
        self.check_fence()?;
        Err(UniError::Internal(anyhow::anyhow!(reason)))
    }
}

fn poisoned() -> UniError {
    UniError::Internal(anyhow::anyhow!("locy rule registry poisoned"))
}
