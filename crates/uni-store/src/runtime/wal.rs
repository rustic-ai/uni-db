// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

use crate::store_utils::{
    DEFAULT_TIMEOUT, delete_with_timeout, get_with_timeout, list_with_timeout, put_with_timeout,
};
use anyhow::Result;
use metrics;
use object_store::ObjectStore;
use object_store::path::Path;
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tracing::{debug, info, instrument, warn};
use uni_common::Properties;
use uni_common::core::id::{Eid, Vid};
use uni_common::sync::acquire_mutex;
use uuid::Uuid;

/// Parse LSN from WAL segment filename format `{:020}_{uuid}.wal`.
/// Returns None if the filename doesn't match the expected format.
fn parse_lsn_from_filename(path: &Path) -> Option<u64> {
    let filename = path.filename()?;
    if filename.len() < 20 {
        return None;
    }
    // `str::get(..20)` yields `None` (instead of panicking) when byte index 20
    // falls mid-UTF-8-character, so a foreign multibyte filename is skipped.
    filename.get(..20).and_then(|s| s.parse::<u64>().ok())
}

/// Reject a batch whose flush failed: one policy for every failure branch.
///
/// A failed commit has no effect. Every commit span's mutations are dropped,
/// never requeued: the commit reports failure and is not merged into L0, so
/// carrying its mutations into a later segment would resurrect a write the
/// caller was told failed (#366). Plain appends are different: a declared
/// trigger's action or a non-transactional write is already applied to main
/// L0 when it is appended, so they are put back, in their order, ahead of
/// whatever arrived since, and reach the next segment. Each dropped commit's
/// ticket is recorded as rejected for [`WriteAheadLog::flush_commit`].
fn reject_unflushed(
    state: &mut WalState,
    batch: Vec<Mutation>,
    spans: &[CommitSpan],
    tickets: &[u64],
) {
    let mut in_commit = vec![false; batch.len()];
    for span in spans {
        for owned in in_commit.iter_mut().skip(span.start).take(span.len) {
            *owned = true;
        }
    }
    let requeue: Vec<Mutation> = batch
        .into_iter()
        .zip(in_commit)
        .filter_map(|(mutation, owned)| (!owned).then_some(mutation))
        .collect();
    let offset = requeue.len();
    let newer = std::mem::take(&mut state.buffer);
    state.buffer = requeue;
    state.buffer.extend(newer);
    for span in &mut state.spans {
        span.start += offset;
    }
    for ticket in tickets {
        state.outcomes.insert(*ticket, CommitOutcome::Rejected);
    }
}

/// Magic prefix of checksummed (v2) WAL segments.
///
/// v2 layout: `UNIWAL2\n<64-hex-char blake3 of payload>\n<payload JSON>`.
/// Segments without the magic are legacy (pre-2.0.7) raw JSON and are still
/// readable; they just have no integrity protection.
const WAL_V2_MAGIC: &[u8] = b"UNIWAL2\n";

/// Length of the hex-encoded blake3 checksum in the v2 header.
const WAL_V2_HASH_HEX_LEN: usize = 64;

/// Wrap a serialized segment payload in the checksummed v2 envelope.
fn encode_segment_envelope(payload_json: &[u8]) -> Vec<u8> {
    let hash = blake3::hash(payload_json);
    let mut out =
        Vec::with_capacity(WAL_V2_MAGIC.len() + WAL_V2_HASH_HEX_LEN + 1 + payload_json.len());
    out.extend_from_slice(WAL_V2_MAGIC);
    out.extend_from_slice(hash.to_hex().as_bytes());
    out.push(b'\n');
    out.extend_from_slice(payload_json);
    out
}

/// Decode a WAL segment from its on-disk bytes, verifying the checksum for
/// v2 envelopes and falling back to legacy raw-JSON parsing otherwise.
///
/// Returns a human-readable corruption description on failure — the caller
/// decides whether that is fatal (corrupt middle segment) or a tolerated
/// torn tail (see [`WriteAheadLog::replay_since`]).
///
/// `pub` + `doc(hidden)` solely so `fuzz/fuzz_targets/wal_decode.rs` can
/// drive it with arbitrary bytes; it is not part of the public API.
#[doc(hidden)]
pub fn decode_segment(bytes: &[u8]) -> std::result::Result<WalSegment, String> {
    if let Some(rest) = bytes.strip_prefix(WAL_V2_MAGIC) {
        if rest.len() < WAL_V2_HASH_HEX_LEN + 1 || rest[WAL_V2_HASH_HEX_LEN] != b'\n' {
            return Err("truncated v2 segment header".to_string());
        }
        let (hex, payload_nl) = rest.split_at(WAL_V2_HASH_HEX_LEN);
        let payload = &payload_nl[1..];
        let expected =
            std::str::from_utf8(hex).map_err(|_| "non-utf8 checksum header".to_string())?;
        let actual = blake3::hash(payload);
        if actual.to_hex().as_str() != expected {
            return Err(format!(
                "checksum mismatch (expected {expected}, computed {})",
                actual.to_hex()
            ));
        }
        serde_json::from_slice(payload).map_err(|e| format!("v2 payload parse: {e}"))
    } else {
        // Legacy (pre-2.0.7) segment: raw JSON, no checksum.
        serde_json::from_slice(bytes).map_err(|e| format!("legacy segment parse: {e}"))
    }
}

/// Test-only fault injection: when set, the next local-store segment fsync is
/// treated as having failed, exercising the clean-abort delete path (review H3)
/// without needing a real disk fault. Process-isolated under nextest.
#[cfg(test)]
pub(crate) static FAIL_NEXT_FSYNC: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// Test-only fault injection for the serialize and put branches of a flush:
/// [`FAULT_NONE`], [`FAULT_SERIALIZE`] (serialization fails),
/// [`FAULT_PUT`] (the put fails and writes nothing) or
/// [`FAULT_PUT_LANDED`] (the put writes the segment, then reports failure).
/// Consumed by the next flush. Process-isolated under nextest.
#[cfg(test)]
pub(crate) static FAIL_NEXT_FLUSH: std::sync::atomic::AtomicU8 =
    std::sync::atomic::AtomicU8::new(FAULT_NONE);
#[cfg(test)]
pub(crate) const FAULT_NONE: u8 = 0;
#[cfg(test)]
pub(crate) const FAULT_SERIALIZE: u8 = 1;
#[cfg(test)]
pub(crate) const FAULT_PUT: u8 = 2;
#[cfg(test)]
pub(crate) const FAULT_PUT_LANDED: u8 = 3;

/// Fsync a freshly written file and its parent directory.
///
/// The directory fsync makes the new directory entry itself durable across
/// a crash (pattern borrowed from uni-sidecar's atomic `store_value`).
///
/// `pub(crate)` so the snapshot durability barrier (review C4) can reuse the
/// exact same file+parent fsync the WAL uses for its own segments.
///
/// The file is opened for writing because Windows needs it: `sync_all` there
/// is `FlushFileBuffers`, which fails with `ERROR_ACCESS_DENIED` on a
/// read-only handle such as `File::open` returns. POSIX `fsync` accepts
/// either, so this changes nothing on Unix.
pub(crate) fn sync_file_and_parent(path: &std::path::Path) -> std::io::Result<()> {
    std::fs::OpenOptions::new()
        .write(true)
        .open(path)?
        .sync_all()?;
    #[cfg(unix)]
    if let Some(dir) = path.parent() {
        std::fs::File::open(dir)?.sync_all()?;
    }
    Ok(())
}

/// [`sync_file_and_parent`] for a file whose last two directories may be new,
/// each an entry in the one above it.
fn sync_file_and_new_parents(path: &std::path::Path) -> std::io::Result<()> {
    sync_file_and_parent(path)?;
    #[cfg(unix)]
    for dir in path.ancestors().skip(2).take(2) {
        std::fs::File::open(dir)?.sync_all()?;
    }
    Ok(())
}

/// Lossless WAL serialization for a property map.
///
/// `uni_common::Value` is `#[serde(untagged)]`, so serializing a `Properties`
/// map straight to serde_json is **lossy**: a `Value::SparseVector` collapses to
/// a `Map`, a `Value::Vector` to a `List`, nested temporals to strings, etc. —
/// the variant cannot be recovered on replay. The WAL is a persistence path, so
/// it must not rely on untagged serde (the exact hazard called out on the
/// `Value` type).
///
/// This module encodes each property value through the explicit, tagged
/// CypherValue codec (`cypher_value_codec`), stored as a base64 string with a
/// sentinel prefix. On read, a value carrying the prefix is CV-decoded (lossless,
/// new format); any other value is a pre-existing legacy segment and is decoded
/// through the old untagged path unchanged (backward compatible — no WAL version
/// bump, and old segments behave exactly as before).
mod cv_props {
    use base64::Engine;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};
    use std::collections::HashMap;
    use uni_common::{Properties, Value};

    /// Sentinel marking a CV-encoded value. The leading control byte cannot
    /// begin a legacy untagged-JSON string a user could realistically store.
    const CV_PREFIX: &str = "\u{1}uni_cv:";

    pub fn serialize<S: Serializer>(props: &Properties, s: S) -> Result<S::Ok, S::Error> {
        let engine = base64::engine::general_purpose::STANDARD;
        let encoded: HashMap<&String, String> = props
            .iter()
            .map(|(k, v)| {
                // The last gate before disk, for a mutation no writer checked.
                uni_common::cypher_value_codec::refuse_handle(v)
                    .map_err(serde::ser::Error::custom)?;
                let bytes = uni_common::cypher_value_codec::encode(v);
                Ok((k, format!("{CV_PREFIX}{}", engine.encode(bytes))))
            })
            .collect::<Result<_, S::Error>>()?;
        encoded.serialize(s)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Properties, D::Error> {
        let raw: HashMap<String, serde_json::Value> = HashMap::deserialize(d)?;
        let engine = base64::engine::general_purpose::STANDARD;
        let mut out = Properties::with_capacity(raw.len());
        for (k, jv) in raw {
            let value = match &jv {
                serde_json::Value::String(s) if s.starts_with(CV_PREFIX) => {
                    let bytes = engine
                        .decode(&s[CV_PREFIX.len()..])
                        .map_err(serde::de::Error::custom)?;
                    uni_common::cypher_value_codec::decode(&bytes)
                        .map_err(serde::de::Error::custom)?
                }
                // Legacy (pre-CV) segment: an untagged `Value` written directly.
                // Decode through the old path (lossy for SparseVector/Vector, but
                // that is exactly the pre-existing behavior for old segments).
                _ => serde_json::from_value::<Value>(jv).map_err(serde::de::Error::custom)?,
            };
            out.insert(k, value);
        }
        Ok(out)
    }
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub enum Mutation {
    InsertEdge {
        src_vid: Vid,
        dst_vid: Vid,
        edge_type: u32,
        eid: Eid,
        version: u64,
        #[serde(with = "cv_props")]
        properties: Properties,
        /// Edge type name for metadata recovery. Optional for backward compatibility.
        #[serde(default)]
        edge_type_name: Option<String>,
        /// Wall-clock creation time (nanos) as the live write path stamped it.
        /// `None` in segments written before this field existed, which replay
        /// treats exactly as it always did — the timestamp stays unset. See
        /// the note on `InsertVertex::created_at`.
        #[serde(default)]
        created_at: Option<i64>,
        /// Wall-clock update time (nanos). Same compatibility rules as
        /// `created_at`.
        #[serde(default)]
        updated_at: Option<i64>,
    },
    DeleteEdge {
        eid: Eid,
        src_vid: Vid,
        dst_vid: Vid,
        edge_type: u32,
        version: u64,
        /// Edge type name, so replay can resolve the type by name: a
        /// schemaless `edge_type` id is only meaningful in the registry of
        /// the process that wrote the record. `None` in segments written
        /// before this field existed (externally-tagged serde, `default`).
        #[serde(default)]
        edge_type_name: Option<String>,
    },
    InsertVertex {
        vid: Vid,
        #[serde(with = "cv_props")]
        properties: Properties,
        #[serde(default)]
        labels: Vec<String>,
        /// Wall-clock creation time (nanos) as the live write path stamped it.
        ///
        /// `created_at`/`updated_at` are user-visible (`RETURN n.created_at`),
        /// but nothing else in the record can reconstruct them: a WAL replay
        /// happens at an arbitrary later time, so `now()` at recovery would
        /// invent a value rather than restore one. Carrying the original is the
        /// only honest option, and the alternative — leaving them unset — bakes
        /// a permanent null into L1 at the next flush.
        ///
        /// Externally-tagged serde with `#[serde(default)]`, so segments
        /// written before this field deserialize to `None` and replay exactly
        /// as they did before: unset, as today. Same mechanism as `labels` and
        /// `InsertEdge::edge_type_name`.
        #[serde(default)]
        created_at: Option<i64>,
        /// Wall-clock update time (nanos). Same compatibility rules as
        /// `created_at`.
        #[serde(default)]
        updated_at: Option<i64>,
    },
    DeleteVertex {
        vid: Vid,
        #[serde(default)]
        labels: Vec<String>,
    },
    /// Replaces a vertex's full label set (a `SET n:Label` / `REMOVE n:Label`
    /// that touched no properties). Carries the complete resolved label set so
    /// replay can REPLACE (removals included). Added after the original four
    /// variants — externally-tagged serde_json, so old WAL segments (which never
    /// contain it) deserialize unchanged.
    SetVertexLabels { vid: Vid, labels: Vec<String> },
}

/// WAL segment with LSN for idempotent recovery
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct WalSegment {
    /// Log Sequence Number - monotonically increasing per segment
    pub lsn: u64,
    /// Mutations in this segment
    pub mutations: Vec<Mutation>,
    /// Writer features of the binary that wrote the segment
    /// (`uni_common::core::schema::WRITER_FEATURES`). Empty in a segment an
    /// older binary wrote.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub writer_features: Vec<String>,
    /// The highest WAL LSN whose commit had been announced when this segment
    /// was written (the publish sequencer's mark). `0` in a segment an older
    /// binary wrote, which recovery reads as "nothing known announced".
    #[serde(default, skip_serializing_if = "is_zero")]
    pub announced_through: u64,
    /// The ranges of [`Self::mutations`] that are a transaction commit's own
    /// writes, in commit order. Other mutations in the segment (a declared
    /// trigger's action, written straight to main L0) were never announced as
    /// a commit, so recovery does not announce them either.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub commits: Vec<CommitSpan>,
}

/// A buffered commit, returned by [`WriteAheadLog::append_commit`] and
/// redeemed by [`WriteAheadLog::flush_commit`], which reports whether that
/// commit's own mutations became durable.
#[must_use = "a commit is durable only once `flush_commit` reports it"]
#[derive(Debug)]
pub struct CommitTicket(Option<u64>);

/// What became of a buffered commit's span.
#[derive(Debug, Clone, Copy)]
enum CommitOutcome {
    /// Written in the segment at this LSN.
    Durable(u64),
    /// Its flush failed; the span was dropped.
    Rejected,
}

/// The result of one flush attempt.
#[must_use]
enum FlushOutcome {
    /// Nothing to write; the highest flushed LSN.
    Unchanged(u64),
    /// The segment at this LSN is durable.
    Durable(u64),
    /// The flush failed. Its commits were dropped and its plain appends
    /// requeued (`reject_unflushed`).
    Rejected(anyhow::Error),
}

impl FlushOutcome {
    /// The flushed LSN, or the failure.
    fn into_result(self) -> Result<u64> {
        match self {
            Self::Unchanged(lsn) | Self::Durable(lsn) => Ok(lsn),
            Self::Rejected(e) => Err(e),
        }
    }
}

/// A transaction commit's mutations within a [`WalSegment`]:
/// `mutations[start..start + len]`.
#[derive(Serialize, Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
pub struct CommitSpan {
    /// Index of the commit's first mutation.
    pub start: usize,
    /// Number of the commit's mutations.
    pub len: usize,
}

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "serde's skip_serializing_if passes a reference"
)]
fn is_zero(v: &u64) -> bool {
    *v == 0
}

/// What [`WriteAheadLog::replay_segments_since`] recovered.
#[derive(Debug, Default)]
pub struct WalSegmentReplay {
    /// Every replayed segment, in LSN order.
    pub segments: Vec<WalSegment>,
    /// Replayed segments that carry no writer features; see
    /// [`WalReplay::unmarked_segments`].
    pub unmarked_segments: usize,
}

/// What [`WriteAheadLog::replay_since_with_provenance`] recovered.
#[derive(Debug, Default)]
pub struct WalReplay {
    /// Mutations of every replayed segment, in LSN order.
    pub mutations: Vec<Mutation>,
    /// Replayed segments that carry no writer features, i.e. were written by
    /// a binary that may not enforce declared edge endpoints.
    pub unmarked_segments: usize,
}

/// Borrowed serialization view of [`WalSegment`].
///
/// Field names and order match `WalSegment` exactly, so the serde output is
/// byte-identical; `flush` serializes through this to avoid deep-cloning the
/// whole mutation batch per flush.
#[derive(Serialize, Debug)]
struct WalSegmentRef<'a> {
    lsn: u64,
    mutations: &'a [Mutation],
    #[serde(skip_serializing_if = "<[String]>::is_empty")]
    writer_features: &'a [String],
    #[serde(skip_serializing_if = "is_zero")]
    announced_through: u64,
    #[serde(skip_serializing_if = "<[CommitSpan]>::is_empty")]
    commits: &'a [CommitSpan],
}

/// Seals handed to a runtime to finish in the background, by log (see
/// [`WriteAheadLog::announce_pending_seal`]).
static PENDING_SEALS: std::sync::LazyLock<
    Mutex<std::collections::HashMap<String, Vec<SealWatch>>>,
> = std::sync::LazyLock::new(Default::default);

/// Reports `true` once a pending seal has finished or been given up.
type SealWatch = tokio::sync::watch::Receiver<bool>;

/// A seal of a log that is still to run, in a task its owner spawned.
///
/// While it lives, opening the same log waits for it
/// ([`WriteAheadLog::initialize`]), so a reopen in the same process neither
/// misses the mark the seal records nor allocates the LSN it is writing.
/// Dropping it (the task finished, or its runtime went away and dropped the
/// task unrun) releases the waiters.
#[must_use = "the seal is pending only while this is held"]
pub struct PendingSeal {
    key: String,
    done: tokio::sync::watch::Sender<bool>,
    watch: SealWatch,
}

impl Drop for PendingSeal {
    fn drop(&mut self) {
        if let Ok(mut pending) = PENDING_SEALS.lock()
            && let Some(seals) = pending.get_mut(&self.key)
        {
            seals.retain(|other| !other.same_channel(&self.watch));
            if seals.is_empty() {
                pending.remove(&self.key);
            }
        }
        // No receiver left is fine: nobody was waiting.
        let _ = self.done.send(true);
    }
}

pub struct WriteAheadLog {
    store: Arc<dyn ObjectStore>,
    prefix: Path,
    /// Filesystem root backing `store` when it is a local store. When set,
    /// every flushed segment is fsync'd (file + parent directory) before the
    /// flush is reported durable — `object_store::LocalFileSystem` does not
    /// fsync on `put`, so without this a power loss can drop acknowledged
    /// commits. `None` for remote stores (the PUT ack is the durability
    /// point there).
    local_root: Option<std::path::PathBuf>,
    /// Recorded in every segment this log writes.
    writer_features: Vec<String>,
    /// The publish sequencer's announced mark, stamped into every segment;
    /// see [`WalSegment::announced_through`].
    announced: Arc<AtomicU64>,
    state: Mutex<WalState>,
    /// The damaged last segment the latest replay took for the end of the log,
    /// and whether it found no other; see
    /// [`WriteAheadLog::set_aside_torn_tail`].
    torn_tail: Mutex<Option<(Path, bool)>>,
}

struct WalState {
    /// Buffered mutations: commit spans and, between them, plain appends.
    buffer: Vec<Mutation>,
    /// The commits among `buffer`; see [`WalSegment::commits`].
    spans: Vec<CommitSpan>,
    /// The [`CommitTicket`] of each span, parallel to `spans`.
    span_tickets: Vec<u64>,
    /// The next [`CommitTicket`] id.
    next_ticket: u64,
    /// Outcomes of flushed commits not yet redeemed by `flush_commit`.
    outcomes: std::collections::HashMap<u64, CommitOutcome>,
    /// The highest announced mark a durable segment records.
    written_announced: u64,
    /// Current LSN counter (incremented per flush)
    next_lsn: u64,
    /// Highest LSN successfully flushed
    flushed_lsn: u64,
}

impl WriteAheadLog {
    pub fn new(store: Arc<dyn ObjectStore>, prefix: Path) -> Self {
        Self {
            store,
            prefix,
            local_root: None,
            writer_features: uni_common::core::schema::current_writer_features(),
            announced: Arc::new(AtomicU64::new(0)),
            state: Mutex::new(WalState {
                buffer: Vec::new(),
                spans: Vec::new(),
                span_tickets: Vec::new(),
                next_ticket: 0,
                outcomes: std::collections::HashMap::new(),
                written_announced: 0,
                next_lsn: 1, // Start at 1 so 0 means "no WAL"
                flushed_lsn: 0,
            }),
            torn_tail: Mutex::new(None),
        }
    }

    /// Set the local filesystem root backing the object store, enabling
    /// fsync-on-flush. See the field docs on `local_root`.
    #[must_use]
    pub fn with_local_root(mut self, local_root: Option<std::path::PathBuf>) -> Self {
        self.local_root = local_root;
        self
    }

    /// Write segments without writer features, as a binary that predates
    /// them does. Only for tests that simulate such a binary.
    #[doc(hidden)]
    #[must_use]
    pub fn without_writer_features(mut self) -> Self {
        self.writer_features.clear();
        self
    }

    /// Whether the log is on a store other than the local filesystem, where
    /// a write is a network request.
    #[must_use]
    pub fn is_remote(&self) -> bool {
        self.local_root.is_none()
    }

    /// Identifies the log across instances: its store and prefix.
    fn pending_key(&self) -> String {
        format!("{}|{}", self.store, self.prefix)
    }

    /// Marks a seal of this log as pending until the returned guard is
    /// dropped. Hold the guard in the task that runs the seal.
    pub fn announce_pending_seal(&self) -> PendingSeal {
        let (done, watch) = tokio::sync::watch::channel(false);
        let key = self.pending_key();
        if let Ok(mut pending) = PENDING_SEALS.lock() {
            pending.entry(key.clone()).or_default().push(watch.clone());
        }
        PendingSeal { key, done, watch }
    }

    /// Waits for every pending seal of this log (see [`PendingSeal`]).
    async fn wait_for_pending_seals(&self) {
        let seals: Vec<SealWatch> = PENDING_SEALS
            .lock()
            .ok()
            .and_then(|pending| pending.get(&self.pending_key()).cloned())
            .unwrap_or_default();
        for mut seal in seals {
            // An error means the guard is gone, which is "finished" too.
            let _ = seal.wait_for(|done| *done).await;
        }
    }

    /// Refuses a local log whose directory is something other than a
    /// directory.
    ///
    /// `object_store::LocalFileSystem::list` answers `Ok([])` for a prefix
    /// that is a regular file, so every reader of the log took a WAL it could
    /// not read for an empty one: the open succeeded and every acknowledged
    /// commit the log held was lost without a word. An absent directory is a
    /// log with no segments yet; anything else that is not a directory (or
    /// cannot be inspected) fails here. A no-op for remote stores, which have
    /// no such thing as a prefix that is a file.
    ///
    /// # Errors
    /// When the log's path exists and is not a directory, or its metadata
    /// cannot be read.
    async fn check_log_directory(&self) -> Result<()> {
        let Some(root) = &self.local_root else {
            return Ok(());
        };
        let dir = root.join(self.prefix.as_ref());
        match tokio::fs::metadata(&dir).await {
            Ok(meta) if meta.is_dir() => Ok(()),
            Ok(_) => Err(anyhow::anyhow!(
                "WAL directory {} is not a directory; refusing to read it as an empty log",
                dir.display()
            )),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(anyhow::Error::new(e)
                .context(format!("cannot inspect WAL directory {}", dir.display()))),
        }
    }

    /// Initialize WAL state from existing segments (called on startup)
    ///
    /// # Errors
    /// When the log's directory is not a directory
    /// (`check_log_directory`), or the log cannot be listed or read.
    pub async fn initialize(&self) -> Result<u64> {
        self.check_log_directory().await?;
        self.wait_for_pending_seals().await;
        let max_lsn = self.find_max_lsn().await?;
        {
            let mut state = acquire_mutex(&self.state, "wal_state")?;
            state.next_lsn = max_lsn + 1;
            state.flushed_lsn = max_lsn;
        }
        Ok(max_lsn)
    }

    /// Keep LSNs above `floor`, the WAL mark of the latest snapshot manifest.
    ///
    /// [`Self::initialize`] resumes after the highest LSN still on disk, but
    /// a flush truncates every segment at or below the mark it publishes, so
    /// a store shut down cleanly has none: the log restarted at LSN 1 while
    /// the manifest said 3, and recovery (`replay_since(3)`) skipped every
    /// segment written after the reopen -- a crash before the next flush lost
    /// those commits. Raises the next LSN to `floor + 1` and the flushed LSN
    /// to `floor`, so the marks a later flush publishes never go backwards.
    ///
    /// # Errors
    /// When the state lock is poisoned.
    pub fn ensure_lsn_above(&self, floor: u64) -> Result<()> {
        let mut state = acquire_mutex(&self.state, "wal_state")?;
        state.next_lsn = state.next_lsn.max(floor + 1);
        state.flushed_lsn = state.flushed_lsn.max(floor);
        Ok(())
    }

    /// Find the maximum LSN in existing WAL segments by parsing filenames.
    /// Only downloads segments if filename parsing fails (fallback).
    async fn find_max_lsn(&self) -> Result<u64> {
        self.check_log_directory().await?;
        let metas = list_with_timeout(&self.store, Some(&self.prefix), DEFAULT_TIMEOUT).await?;
        let mut max_lsn: u64 = 0;

        for meta in metas {
            // Try to parse LSN from filename first (fast path)
            if let Some(lsn) = parse_lsn_from_filename(&meta.location) {
                max_lsn = max_lsn.max(lsn);
            } else {
                // Fallback: download and parse segment if filename doesn't match expected format
                warn!(
                    path = %meta.location,
                    "WAL filename doesn't match expected format, downloading segment"
                );
                let get_result =
                    get_with_timeout(&self.store, &meta.location, DEFAULT_TIMEOUT).await?;
                let bytes = get_result.bytes().await?;
                if bytes.is_empty() {
                    continue;
                }
                // This is only a max-LSN probe; a corrupt segment is skipped
                // here (with a warning) and adjudicated by `replay_since`'s
                // tail-vs-middle policy during actual recovery.
                match decode_segment(&bytes) {
                    Ok(segment) => max_lsn = max_lsn.max(segment.lsn),
                    Err(reason) => {
                        warn!(path = %meta.location, reason = %reason,
                            "Skipping corrupt WAL segment during max-LSN probe");
                    }
                }
            }
        }

        Ok(max_lsn)
    }

    #[instrument(skip(self, mutation), level = "trace")]
    pub fn append(&self, mutation: Mutation) -> Result<()> {
        let mut state = acquire_mutex(&self.state, "wal_state")?;
        state.buffer.push(mutation);
        metrics::counter!("uni_wal_entries_total").increment(1);
        Ok(())
    }

    /// Append a transaction commit's mutations as one unit, recorded as a
    /// [`CommitSpan`] of the segment they are flushed in.
    ///
    /// The commit is durable only when [`Self::flush_commit`] says so. If the
    /// flush carrying it fails, its mutations are dropped, never carried into
    /// a later segment.
    ///
    /// # Errors
    /// When the state lock is poisoned.
    pub fn append_commit(&self, mutations: Vec<Mutation>) -> Result<CommitTicket> {
        if mutations.is_empty() {
            return Ok(CommitTicket(None));
        }
        let mut state = acquire_mutex(&self.state, "wal_state")?;
        let span = CommitSpan {
            start: state.buffer.len(),
            len: mutations.len(),
        };
        let ticket = state.next_ticket;
        state.next_ticket += 1;
        metrics::counter!("uni_wal_entries_total").increment(mutations.len() as u64);
        state.buffer.extend(mutations);
        state.spans.push(span);
        state.span_tickets.push(ticket);
        Ok(CommitTicket(Some(ticket)))
    }

    /// Flush, then report whether the commit behind `ticket` is durable.
    ///
    /// Returns the LSN of the segment holding the commit. The answer is the
    /// commit's own: if another caller's flush already wrote it, that
    /// segment's LSN is returned even when this flush finds nothing to write;
    /// if a flush dropped it, this fails even when a later flush succeeds.
    /// A commit with no mutations reports the flush's own result.
    ///
    /// # Errors
    /// When the flush carrying the commit failed, or the state lock is
    /// poisoned.
    pub async fn flush_commit(&self, ticket: CommitTicket) -> Result<u64> {
        let flushed = self.flush().await;
        let Some(id) = ticket.0 else {
            return flushed;
        };
        let outcome = acquire_mutex(&self.state, "wal_state")?
            .outcomes
            .remove(&id);
        match outcome {
            Some(CommitOutcome::Durable(lsn)) => Ok(lsn),
            Some(CommitOutcome::Rejected) => Err(flushed.err().unwrap_or_else(|| {
                anyhow::anyhow!("WAL commit was dropped by an earlier failed flush")
            })),
            None => Err(flushed
                .err()
                .unwrap_or_else(|| anyhow::anyhow!("WAL commit {id} has no flush outcome"))),
        }
    }

    /// The announced mark this log stamps into its segments. The writer's
    /// publish sequencer raises it (`PublishSequencer::with_announced_mark`).
    #[must_use]
    pub fn announced_mark(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.announced)
    }

    /// Raise the announced mark to `lsn`, a mark recovery read back from a
    /// durable segment (or the snapshot manifest): it is known announced and
    /// known recorded.
    ///
    /// # Errors
    /// When the state lock is poisoned.
    pub fn restore_announced_mark(&self, lsn: u64) -> Result<()> {
        self.announced.fetch_max(lsn, Ordering::AcqRel);
        let mut state = acquire_mutex(&self.state, "wal_state")?;
        state.written_announced = state.written_announced.max(lsn);
        Ok(())
    }

    /// Record the announced mark durably if a segment does not already: write
    /// an empty segment carrying it. A no-op when nothing was announced since
    /// the last segment.
    ///
    /// Without it, the commits announced after the last segment was written
    /// look unannounced to the next open, which announces them again. Call it
    /// when the log's owner closes.
    ///
    /// # Errors
    /// As [`Self::flush`].
    pub async fn seal(&self) -> Result<u64> {
        self.flush_inner(true).await?.into_result()
    }

    /// Whether [`Self::seal`] would write: the announced mark is ahead of
    /// every durable segment's and nothing buffered would carry it.
    #[must_use]
    pub fn needs_seal(&self) -> bool {
        let announced = self.announced.load(Ordering::Acquire);
        acquire_mutex(&self.state, "wal_state")
            .map(|state| announced > state.written_announced)
            .unwrap_or(false)
    }

    /// Flush buffered mutations to a WAL segment. Returns the LSN of the flushed segment.
    #[instrument(skip(self), fields(lsn, mutations_count, size_bytes))]
    pub async fn flush(&self) -> Result<u64> {
        self.flush_inner(false).await?.into_result()
    }

    /// [`Self::flush`]; with `seal`, also when the buffer is empty but the
    /// announced mark is ahead of every durable segment's (see [`Self::seal`]).
    ///
    /// Every failure branch (serialize, put, fsync) ends in
    /// [`FlushOutcome::Rejected`] through `reject_unflushed`: the batch's
    /// commits are dropped and its plain appends requeued.
    ///
    /// # Errors
    /// Only when the state lock is poisoned; a failed write is
    /// [`FlushOutcome::Rejected`].
    async fn flush_inner(&self, seal: bool) -> Result<FlushOutcome> {
        let start = std::time::Instant::now();
        let (batch, spans, tickets, announced_through, lsn) = {
            let mut state = acquire_mutex(&self.state, "wal_state")?;
            // Read under the state lock: a segment never records a mark from
            // after a later segment's.
            let announced_through = self.announced.load(Ordering::Acquire);
            if state.buffer.is_empty() && !(seal && announced_through > state.written_announced) {
                return Ok(FlushOutcome::Unchanged(state.flushed_lsn));
            }
            let lsn = state.next_lsn;
            state.next_lsn += 1;
            (
                std::mem::take(&mut state.buffer),
                std::mem::take(&mut state.spans),
                std::mem::take(&mut state.span_tickets),
                announced_through,
                lsn,
            )
        };

        tracing::Span::current().record("lsn", lsn);
        tracing::Span::current().record("mutations_count", batch.len());

        // Serialize a borrowed view of the segment (serde output is identical
        // to `WalSegment` — see `wal_segment_ref_serializes_identically`), so
        // the batch is not deep-cloned per flush. `batch` itself stays owned
        // so a failed flush can requeue its plain appends.
        let segment = WalSegmentRef {
            lsn,
            mutations: &batch,
            writer_features: &self.writer_features,
            announced_through,
            commits: &spans,
        };

        let serialized = serde_json::to_vec(&segment).map_err(anyhow::Error::from);
        #[cfg(test)]
        let serialized = serialized.and_then(|json| {
            if FAIL_NEXT_FLUSH
                .compare_exchange(
                    FAULT_SERIALIZE,
                    FAULT_NONE,
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                )
                .is_ok()
            {
                Err(anyhow::anyhow!(
                    "injected WAL segment serialization failure"
                ))
            } else {
                Ok(json)
            }
        });
        let json = match serialized {
            Ok(j) => j,
            Err(e) => {
                warn!(lsn, error = %e, "Failed to serialize WAL segment; rejecting its commits");
                // Don't roll back LSN - gap is harmless and maintains monotonicity
                return self.reject(batch, &spans, &tickets, e);
            }
        };
        // Wrap in the checksummed v2 envelope so torn/corrupt segments are
        // detected at replay instead of surfacing as opaque parse errors.
        let body = encode_segment_envelope(&json);
        tracing::Span::current().record("size_bytes", body.len());
        metrics::counter!("uni_wal_bytes_written_total").increment(body.len() as u64);

        // Include LSN in filename for easy ordering and identification. The
        // path is fixed for this flush, so `put_with_timeout`'s retries
        // overwrite one object rather than leaving several.
        let filename = format!("{:020}_{}.wal", lsn, Uuid::new_v4());
        let path = self.prefix.clone().join(filename);

        let put_result = self.put_segment(&path, body).await;
        if let Err(e) = put_result {
            warn!(
                lsn,
                error = %e,
                "Failed to flush WAL segment; rejecting its commits (LSN gap preserved for monotonicity)"
            );
            // The put may have landed even though it reported failure (a
            // timeout after the store accepted it). A segment left in place
            // would replay a commit this flush reports as failed, so remove
            // it, as the fsync branch does.
            let err = match self.delete_segment_if_present(&path).await {
                Ok(_) => e,
                Err(del_err) => anyhow::anyhow!(
                    "WAL segment put failed ({e}) and the cleanup delete of segment at \
                     lsn {lsn} also failed ({del_err}); the WAL may contain a segment \
                     for a commit reported as failed"
                ),
            };
            // Don't roll back LSN - gap is harmless and maintains strict monotonicity
            // All WAL consumers use `>` / `<=` comparisons, not equality checks
            return self.reject(batch, &spans, &tickets, err);
        }

        // Local stores: fsync the segment + its directory before reporting
        // the flush durable. On fsync failure we report failure (durability
        // cannot be guaranteed) AND delete the just-written segment: the bytes
        // are already on disk, so leaving them would let a later crash + replay
        // resurrect a transaction the caller was told had FAILED (ghost commit).
        // `flushed_lsn` is intentionally left un-advanced. (review H3)
        if let Some(root) = &self.local_root {
            let file_path = root.join(path.as_ref());
            #[cfg(test)]
            let synced = if FAIL_NEXT_FSYNC.swap(false, std::sync::atomic::Ordering::SeqCst) {
                Ok(Err(std::io::Error::other("injected fsync failure")))
            } else {
                tokio::task::spawn_blocking(move || sync_file_and_parent(&file_path)).await
            };
            #[cfg(not(test))]
            let synced =
                tokio::task::spawn_blocking(move || sync_file_and_parent(&file_path)).await;
            let fsync_err: Option<anyhow::Error> = match synced {
                Ok(Ok(())) => None,
                Ok(Err(e)) => Some(e.into()),
                Err(e) => Some(e.into()),
            };
            if let Some(err) = fsync_err {
                warn!(
                    lsn,
                    error = %err,
                    "WAL segment fsync failed — deleting the non-durable segment to avoid a ghost commit on replay"
                );
                // Best-effort clean abort. If the delete ALSO fails the WAL is
                // in an indeterminate state (a non-durable segment may survive
                // and replay); surface that as a hard error rather than a
                // routine flush failure so the caller does not silently retry.
                let err = match delete_with_timeout(&self.store, &path, DEFAULT_TIMEOUT).await {
                    Ok(()) => err,
                    Err(del_err) => anyhow::anyhow!(
                        "WAL segment fsync failed ({err}) and the cleanup delete \
                         of segment at lsn {lsn} also failed ({del_err}); the WAL \
                         may contain a non-durable segment"
                    ),
                };
                return self.reject(batch, &spans, &tickets, err);
            }
        }

        // Update flushed LSN on success
        {
            let mut state = acquire_mutex(&self.state, "wal_state")?;
            state.flushed_lsn = lsn;
            state.written_announced = state.written_announced.max(announced_through);
            for ticket in &tickets {
                state.outcomes.insert(*ticket, CommitOutcome::Durable(lsn));
            }
        }

        let duration = start.elapsed();
        metrics::histogram!("wal_flush_latency_ms").record(duration.as_millis() as f64);
        metrics::histogram!("uni_wal_flush_duration_seconds").record(duration.as_secs_f64());

        if duration.as_millis() > 100 {
            warn!(
                lsn,
                duration_ms = duration.as_millis(),
                "Slow WAL flush detected"
            );
        } else {
            debug!(
                lsn,
                duration_ms = duration.as_millis(),
                "WAL flush completed"
            );
        }

        Ok(FlushOutcome::Durable(lsn))
    }

    /// Put one segment, with the test-only put faults applied.
    async fn put_segment(&self, path: &Path, body: Vec<u8>) -> Result<()> {
        #[cfg(test)]
        if FAIL_NEXT_FLUSH
            .compare_exchange(FAULT_PUT, FAULT_NONE, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
        {
            return Err(anyhow::anyhow!("injected WAL segment put failure"));
        }
        put_with_timeout(&self.store, path, body.into(), DEFAULT_TIMEOUT).await?;
        #[cfg(test)]
        if FAIL_NEXT_FLUSH
            .compare_exchange(
                FAULT_PUT_LANDED,
                FAULT_NONE,
                Ordering::SeqCst,
                Ordering::SeqCst,
            )
            .is_ok()
        {
            return Err(anyhow::anyhow!(
                "injected: WAL segment put landed, then reported failure"
            ));
        }
        // Test-only seam for integration tests: the put landed, yet the caller
        // sees a failure (a timeout after the object store accepted it).
        #[cfg(feature = "failpoints")]
        if fail::eval("wal::put-landed-then-fail", |_| ()).is_some() {
            return Err(anyhow::anyhow!(
                "injected: WAL segment put landed, then reported failure"
            ));
        }
        Ok(())
    }

    /// The rejection branch shared by every flush failure.
    ///
    /// # Errors
    /// When the state lock is poisoned.
    fn reject(
        &self,
        batch: Vec<Mutation>,
        spans: &[CommitSpan],
        tickets: &[u64],
        err: anyhow::Error,
    ) -> Result<FlushOutcome> {
        let mut state = acquire_mutex(&self.state, "wal_state")?;
        reject_unflushed(&mut state, batch, spans, tickets);
        Ok(FlushOutcome::Rejected(err))
    }

    /// Get the highest LSN that has been flushed.
    ///
    /// # Errors
    ///
    /// Returns error if the WAL state lock is poisoned (see issue #18/#150).
    pub fn flushed_lsn(&self) -> Result<u64, uni_common::sync::LockPoisonedError> {
        let guard = uni_common::sync::acquire_mutex(&self.state, "wal_state")?;
        Ok(guard.flushed_lsn)
    }

    /// Replay WAL segments with LSN > high_water_mark.
    /// Returns mutations from segments that haven't been applied yet.
    /// Optimized to skip downloading segments with LSN <= high_water_mark (parsed from filename).
    ///
    /// Corruption policy: a corrupt (bad checksum / unparseable / empty)
    /// segment at the **tail** of the log is the classic torn write from a
    /// crash — it is logged prominently and treated as end-of-WAL, since the
    /// commit it belonged to was never acknowledged. A corrupt segment with
    /// valid segments **after** it is real data loss and fails recovery with
    /// an error naming the file.
    pub async fn replay_since(&self, high_water_mark: u64) -> Result<Vec<Mutation>> {
        Ok(self
            .replay_since_with_provenance(high_water_mark)
            .await?
            .mutations)
    }

    /// [`Self::replay_since`], also counting the replayed segments written
    /// without writer features (see [`WalReplay::unmarked_segments`]).
    ///
    /// # Errors
    /// As [`Self::replay_since`].
    #[instrument(skip(self), level = "debug")]
    pub async fn replay_since_with_provenance(&self, high_water_mark: u64) -> Result<WalReplay> {
        let replay = self.replay_segments_since(high_water_mark).await?;
        Ok(WalReplay {
            mutations: replay
                .segments
                .into_iter()
                .flat_map(|segment| segment.mutations)
                .collect(),
            unmarked_segments: replay.unmarked_segments,
        })
    }

    /// The segments [`Self::replay_since_with_provenance`] replays, whole and
    /// in LSN order, so a caller can apply them one at a time.
    ///
    /// # Errors
    /// As [`Self::replay_since`].
    #[instrument(skip(self), level = "debug")]
    pub async fn replay_segments_since(&self, high_water_mark: u64) -> Result<WalSegmentReplay> {
        self.check_log_directory().await?;
        self.wait_for_pending_seals().await;
        let start = std::time::Instant::now();
        debug!(high_water_mark, "Replaying WAL segments");
        let metas = list_with_timeout(&self.store, Some(&self.prefix), DEFAULT_TIMEOUT).await?;
        let mut segments = Vec::new();
        let mut mutations_count = 0;

        // Collect candidate paths and sort by LSN (filename prefix).
        // Lexicographical sort works for the zero-padded LSN prefix.
        let mut paths: Vec<_> = metas
            .into_iter()
            .map(|m| m.location)
            .filter(|p| {
                // Skip segments identifiable as <= high_water_mark without
                // downloading. Unparseable filenames stay in (legacy safety).
                parse_lsn_from_filename(p).is_none_or(|lsn| lsn > high_water_mark)
            })
            .collect();
        paths.sort();

        let mut segments_replayed = 0;
        let mut unmarked_segments = 0;
        *acquire_mutex(&self.torn_tail, "wal_torn_tail")? = None;
        // The previous replayed segment's LSN and bytes, to recognize a
        // second copy of one flush (defence in depth for an ambiguous put).
        let mut previous: Option<(u64, bytes::Bytes)> = None;

        for (idx, path) in paths.iter().enumerate() {
            // A segment can disappear between the listing above and this read.
            // Two benign, unavoidable causes:
            //   * a flush finalizer's `truncate_before` (writer.rs step K) is
            //     deleting segments concurrently. `Drop for Uni` only *signals*
            //     shutdown (`ShutdownHandle::shutdown_blocking` sends on a
            //     channel and returns without joining), so a spawned finalizer
            //     outlives the handle and can still be truncating while the next
            //     open replays.
            //   * an eventually-consistent object store returns an
            //     already-deleted key in a listing.
            //
            // Skipping costs no durability: `truncate_before` only deletes
            // segments whose mutations are already in L1, so a vanished segment
            // carries nothing that is not recovered anyway — and a listing taken
            // microseconds later would simply not have included it. Propagating
            // instead turns the race into a failed database open.
            //
            // ONLY `NotFound` is skipped. Any other read error still fails
            // recovery: treating a transient blip as "skip" would silently drop
            // committed mutations. Pinned by
            // `replay_still_fails_on_non_notfound_read_error`.
            let get_result = match get_with_timeout(&self.store, path, DEFAULT_TIMEOUT).await {
                Ok(result) => result,
                Err(e) if crate::store_utils::is_not_found(&e) => {
                    warn!(
                        path = %path,
                        "WAL segment vanished between listing and read (concurrent \
                         truncation); skipping — its mutations are already durable in L1"
                    );
                    continue;
                }
                Err(e) => return Err(e),
            };
            let bytes = get_result.bytes().await?;

            // Empty files and decode failures share one corruption policy.
            let decoded = if bytes.is_empty() {
                Err("empty segment file".to_string())
            } else {
                decode_segment(&bytes)
            };

            let segment = match decoded {
                Ok(segment) => segment,
                Err(reason) => {
                    let is_tail = idx + 1 == paths.len();
                    if is_tail {
                        warn!(
                            path = %path,
                            reason = %reason,
                            "Corrupt tail WAL segment — torn write from a crash; \
                             treating as end of WAL (the commit was never acknowledged)"
                        );
                        *acquire_mutex(&self.torn_tail, "wal_torn_tail")? =
                            Some((path.clone(), idx == 0));
                        break;
                    }
                    return Err(anyhow::anyhow!(
                        "corrupt WAL segment '{path}' ({reason}) with {} later segment(s) \
                         present; refusing to skip it, since its commits may have been \
                         acknowledged. Moving the file out of the log lets the store open: \
                         commits are lost only if this segment held any that were \
                         acknowledged. Keep the file",
                        paths.len() - idx - 1
                    ));
                }
            };

            // One flush writes one LSN, so two segments with the same LSN are
            // copies of one flush: replay it once. Different contents under
            // one LSN are not a copy, and nothing here can say which is right.
            if let Some((prev_lsn, prev_bytes)) = &previous
                && *prev_lsn == segment.lsn
            {
                if *prev_bytes == bytes {
                    warn!(path = %path, lsn = segment.lsn, "Duplicate WAL segment; replaying it once");
                    continue;
                }
                return Err(anyhow::anyhow!(
                    "two different WAL segments share lsn {} ('{path}'); refusing to replay \
                     either — manual inspection required",
                    segment.lsn
                ));
            }
            previous = Some((segment.lsn, bytes.clone()));

            // Double-check LSN from segment content (handles fallback case)
            if segment.lsn > high_water_mark {
                if !uni_common::core::schema::writer_enforces_endpoints(&segment.writer_features) {
                    unmarked_segments += 1;
                }
                mutations_count += segment.mutations.len();
                segments.push(segment);
                segments_replayed += 1;
            }
        }

        info!(segments_replayed, mutations_count, "WAL replay completed");
        metrics::histogram!("uni_wal_replay_duration_seconds")
            .record(start.elapsed().as_secs_f64());

        Ok(WalSegmentReplay {
            segments,
            unmarked_segments,
        })
    }

    /// Moves the damaged last segment that the latest replay took for the end
    /// of the log out of it, and returns where it is now; `None` when the log
    /// ended in an intact segment.
    ///
    /// Call it after the replay and before the first write. A segment is a torn
    /// tail only while it is the last one: the next commit's would follow it,
    /// and the open after that found damage before an intact segment and
    /// refused the whole log.
    ///
    /// The file goes to `wal_set_aside/`, which no log lists. It is deleted
    /// from the log only once its copy is durable, so a crash in between leaves
    /// both, and the next open does it again under another name.
    ///
    /// # Errors
    /// The file could not be copied, synced or deleted. Nothing may be written
    /// to the log then.
    pub async fn set_aside_torn_tail(&self) -> Result<Option<Path>> {
        let torn_tail = acquire_mutex(&self.torn_tail, "wal_torn_tail")?.clone();
        let Some((torn, alone)) = torn_tail else {
            return Ok(None);
        };
        let name = torn
            .filename()
            .ok_or_else(|| anyhow::anyhow!("WAL segment '{torn}' has no file name"))?;
        let stamp = chrono::Utc::now().format("%Y%m%dT%H%M%S%.3fZ");
        let target = Path::from(super::wal_lineage::SET_ASIDE_PREFIX)
            .join(format!("torn-{stamp}"))
            .join(name);
        let bytes = get_with_timeout(&self.store, &torn, DEFAULT_TIMEOUT)
            .await?
            .bytes()
            .await?;
        put_with_timeout(&self.store, &target, bytes, DEFAULT_TIMEOUT).await?;
        if let Some(root) = &self.local_root {
            let copy = root.join(target.as_ref());
            tokio::task::spawn_blocking(move || sync_file_and_new_parents(&copy)).await??;
        }
        fail::fail_point!("wal::torn-tail-copied", |_| Err(anyhow::anyhow!(
            "injected: stopped between copying a torn WAL tail and removing it"
        )));
        self.delete_segment_if_present(&torn).await?;
        #[cfg(unix)]
        if let Some(root) = &self.local_root
            && let Some(log) = root.join(torn.as_ref()).parent()
        {
            let log = log.to_path_buf();
            tokio::task::spawn_blocking(move || std::fs::File::open(log)?.sync_all()).await??;
        }
        if alone && parse_lsn_from_filename(&torn) == Some(1) {
            // The log is empty again. A log whose oldest segment is not the
            // first one reads as truncated, so its numbers start over.
            let mut state = acquire_mutex(&self.state, "wal_state")?;
            if state.next_lsn == 2 && state.buffer.is_empty() {
                state.next_lsn = 1;
                state.flushed_lsn = 0;
            }
        }
        *acquire_mutex(&self.torn_tail, "wal_torn_tail")? = None;
        warn!(
            segment = %torn,
            now_at = %target,
            "Set aside the damaged last WAL segment, so that new commits do not follow it"
        );
        Ok(Some(target))
    }

    /// Replay all WAL segments.
    pub async fn replay(&self) -> Result<Vec<Mutation>> {
        self.replay_since(0).await
    }

    /// Delete one WAL segment, treating "already absent" as success.
    ///
    /// `truncate_before` and `truncate` list segments and then delete them one
    /// at a time. Between the listing and any given delete, another truncation
    /// can remove the same segment: the flush finalizer runs `truncate_before`
    /// on a spawned task (`writer.rs` step K) which outlives the `Uni` handle,
    /// because `Drop for Uni` only *signals* shutdown
    /// (`ShutdownHandle::shutdown_blocking` sends on a channel and returns
    /// without joining). Reopening the same directory therefore gives two live
    /// truncators, and the loser of the race previously failed its whole flush
    /// with `Object at location ... not found`.
    ///
    /// A delete whose object is already gone has achieved its postcondition, so
    /// treating it as an error is wrong. Only `NotFound` is tolerated — every
    /// other delete error still propagates, so a permissions or I/O fault is
    /// never mistaken for "already truncated".
    ///
    /// Returns `true` when this call is the one that removed the object, so
    /// `deleted_count` stays an honest count rather than a count of attempts.
    async fn delete_segment_if_present(&self, path: &Path) -> Result<bool> {
        match delete_with_timeout(&self.store, path, DEFAULT_TIMEOUT).await {
            Ok(()) => Ok(true),
            Err(e) if crate::store_utils::is_not_found(&e) => {
                debug!(
                    path = %path,
                    "WAL segment already removed by a concurrent truncation; nothing to do"
                );
                Ok(false)
            }
            Err(e) => Err(e),
        }
    }

    /// Deletes WAL segments with LSN <= high_water_mark by parsing filenames.
    /// Only downloads segments if filename parsing fails (fallback).
    #[instrument(skip(self), level = "info")]
    pub async fn truncate_before(&self, high_water_mark: u64) -> Result<()> {
        info!(high_water_mark, "Truncating WAL segments");
        let metas = list_with_timeout(&self.store, Some(&self.prefix), DEFAULT_TIMEOUT).await?;

        let mut deleted_count = 0;
        for meta in metas {
            // Try to parse LSN from filename first (fast path)
            let should_delete = if let Some(lsn) = parse_lsn_from_filename(&meta.location) {
                lsn <= high_water_mark
            } else {
                // Fallback: download and parse segment if filename doesn't match expected format
                warn!(
                    path = %meta.location,
                    "WAL filename doesn't match expected format, downloading segment"
                );
                let get_result =
                    get_with_timeout(&self.store, &meta.location, DEFAULT_TIMEOUT).await?;
                let bytes = get_result.bytes().await?;
                if bytes.is_empty() {
                    // Empty segments should be deleted
                    true
                } else {
                    match decode_segment(&bytes) {
                        Ok(segment) => segment.lsn <= high_water_mark,
                        Err(reason) => {
                            // Never delete a corrupt segment during
                            // truncation — keep the evidence; replay's
                            // tail-vs-middle policy adjudicates it.
                            warn!(path = %meta.location, reason = %reason,
                                "Keeping corrupt WAL segment during truncation");
                            false
                        }
                    }
                }
            };

            if should_delete && self.delete_segment_if_present(&meta.location).await? {
                deleted_count += 1;
            }
        }
        info!(deleted_count, "WAL truncation completed");
        Ok(())
    }

    /// Check if any WAL segments exist (for detecting database with lost manifest).
    ///
    /// # Errors
    /// When the log's directory is not a directory
    /// (`check_log_directory`), or the log cannot be listed.
    pub async fn has_segments(&self) -> Result<bool> {
        self.check_log_directory().await?;
        let metas = list_with_timeout(&self.store, Some(&self.prefix), DEFAULT_TIMEOUT).await?;
        Ok(!metas.is_empty())
    }

    pub async fn truncate(&self) -> Result<()> {
        info!("Truncating all WAL segments");
        let metas = list_with_timeout(&self.store, Some(&self.prefix), DEFAULT_TIMEOUT).await?;

        let mut deleted_count = 0;
        for meta in metas {
            if self.delete_segment_if_present(&meta.location).await? {
                deleted_count += 1;
            }
        }
        info!(deleted_count, "Full WAL truncation completed");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::ObjectStoreExt;
    use object_store::local::LocalFileSystem;
    use std::collections::HashMap;
    use tempfile::tempdir;

    /// A freshly written file can be made durable. On Windows this failed with
    /// `Access is denied. (os error 5)` while the file was reopened read-only
    /// for `sync_all`, so the first write to any store failed there.
    #[test]
    fn sync_file_and_parent_syncs_a_written_file() -> std::io::Result<()> {
        let dir = tempdir()?;
        let file = dir.path().join("segment.wal");
        std::fs::write(&file, b"entry")?;
        sync_file_and_parent(&file)?;
        assert_eq!(std::fs::read(&file)?, b"entry");
        Ok(())
    }

    /// Opening a log waits for a seal of it still pending in a task, and no
    /// longer once the task is done or was dropped unrun. A seal of another
    /// log does not hold it up.
    #[tokio::test]
    async fn opening_a_log_waits_for_its_pending_seal() -> Result<()> {
        use std::time::Duration;
        let dir = tempdir()?;
        let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new_with_prefix(dir.path())?);
        let log = |prefix: &str| WriteAheadLog::new(store.clone(), Path::from(prefix));

        let sealing = log("wal_forks/a");
        let pending = sealing.announce_pending_seal();
        let reopened = log("wal_forks/a");
        let other = log("wal_forks/b");

        // Another log opens at once.
        tokio::time::timeout(Duration::from_secs(5), other.initialize()).await??;
        // The same log waits while the seal is pending.
        assert!(
            tokio::time::timeout(Duration::from_millis(100), reopened.initialize())
                .await
                .is_err(),
            "the open must wait for the pending seal"
        );
        // And proceeds when the guard goes, however that happens.
        drop(pending);
        tokio::time::timeout(Duration::from_secs(5), reopened.initialize()).await??;
        tokio::time::timeout(Duration::from_secs(5), reopened.replay_segments_since(0)).await??;

        // A second seal, dropped in a task that never ran, releases it too.
        let pending = sealing.announce_pending_seal();
        let task = tokio::spawn(async move {
            let _pending = pending;
            std::future::pending::<()>().await;
        });
        task.abort();
        let _ = task.await;
        tokio::time::timeout(Duration::from_secs(5), reopened.initialize()).await??;
        Ok(())
    }

    #[tokio::test]
    async fn test_wal_append_replay() -> Result<()> {
        let dir = tempdir()?;
        let store = Arc::new(LocalFileSystem::new_with_prefix(dir.path())?);
        let prefix = Path::from("wal");

        let wal = WriteAheadLog::new(store, prefix);

        let mutation = Mutation::InsertVertex {
            vid: Vid::new(1),
            properties: HashMap::new(),
            labels: vec![],
            created_at: None,
            updated_at: None,
        };

        wal.append(mutation)?;
        wal.flush().await?;

        let mutations = wal.replay().await?;
        assert_eq!(mutations.len(), 1);
        if let Mutation::InsertVertex { vid, .. } = &mutations[0] {
            assert_eq!(vid.as_u64(), Vid::new(1).as_u64());
        } else {
            panic!("Wrong mutation type");
        }

        wal.truncate().await?;
        let mutations2 = wal.replay().await?;
        assert_eq!(mutations2.len(), 0);

        Ok(())
    }

    #[tokio::test]
    async fn test_lsn_monotonicity() -> Result<()> {
        // Verify that LSN is strictly monotonic even across multiple flushes
        let dir = tempdir()?;
        let store = Arc::new(LocalFileSystem::new_with_prefix(dir.path())?);
        let prefix = Path::from("wal");

        let wal = WriteAheadLog::new(store, prefix);

        let mutation1 = Mutation::InsertVertex {
            vid: Vid::new(1),
            properties: HashMap::new(),
            labels: vec![],
            created_at: None,
            updated_at: None,
        };
        let mutation2 = Mutation::InsertVertex {
            vid: Vid::new(2),
            properties: HashMap::new(),
            labels: vec![],
            created_at: None,
            updated_at: None,
        };
        let mutation3 = Mutation::InsertVertex {
            vid: Vid::new(3),
            properties: HashMap::new(),
            labels: vec![],
            created_at: None,
            updated_at: None,
        };

        // First flush
        wal.append(mutation1)?;
        let lsn1 = wal.flush().await?;

        // Second flush
        wal.append(mutation2)?;
        let lsn2 = wal.flush().await?;

        // Third flush
        wal.append(mutation3)?;
        let lsn3 = wal.flush().await?;

        // Verify strict monotonicity
        assert!(lsn2 > lsn1, "LSN2 ({}) should be > LSN1 ({})", lsn2, lsn1);
        assert!(lsn3 > lsn2, "LSN3 ({}) should be > LSN2 ({})", lsn3, lsn2);

        // Verify LSNs are consecutive
        assert_eq!(lsn2, lsn1 + 1);
        assert_eq!(lsn3, lsn2 + 1);

        Ok(())
    }

    // ── #366: a failed commit has no effect; only plain appends are requeued ──

    fn delete_vertex(vid: u64) -> Mutation {
        Mutation::DeleteVertex {
            vid: Vid::new(vid),
            labels: vec![],
        }
    }

    fn deleted_vids(mutations: &[Mutation]) -> Vec<u64> {
        mutations
            .iter()
            .filter_map(|m| match m {
                Mutation::DeleteVertex { vid, .. } => Some(vid.as_u64()),
                _ => None,
            })
            .collect()
    }

    /// Drives one failure branch: a plain append (vid 1) and a commit
    /// (vids 2, 3) are flushed and the flush fails through `fault`. Then a
    /// later commit (vid 4) flushes successfully. The rejected commit must be
    /// absent from every durable segment; the plain append must be present.
    async fn rejected_commit_is_dropped_and_plain_appends_requeued(
        arm: impl FnOnce(),
    ) -> Result<()> {
        let dir = tempdir()?;
        let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new_with_prefix(dir.path())?);
        let wal = WriteAheadLog::new(store, Path::from("wal"))
            .with_local_root(Some(dir.path().to_path_buf()));

        wal.append(delete_vertex(1))?;
        let rejected = wal.append_commit(vec![delete_vertex(2), delete_vertex(3)])?;
        arm();
        assert!(
            wal.flush_commit(rejected).await.is_err(),
            "the commit whose flush failed must be reported as failed"
        );
        assert!(
            wal.replay().await?.is_empty(),
            "a failed flush must leave no durable segment"
        );

        let later = wal.append_commit(vec![delete_vertex(4)])?;
        let lsn = wal.flush_commit(later).await?;

        let replay = wal.replay_segments_since(0).await?;
        let durable: Vec<u64> = replay
            .segments
            .iter()
            .flat_map(|seg| deleted_vids(&seg.mutations))
            .collect();
        assert_eq!(
            durable,
            vec![1, 4],
            "the next segment carries the requeued plain append and the later commit, \
             never the rejected commit"
        );
        let segment = &replay.segments[0];
        assert_eq!(
            segment.lsn, lsn,
            "flush_commit reports the commit's own segment"
        );
        assert_eq!(
            segment.commits,
            vec![CommitSpan { start: 1, len: 1 }],
            "the requeued plain append is not a commit; the later commit's span follows it"
        );
        Ok(())
    }

    #[tokio::test]
    async fn serialize_failure_drops_commit_requeues_plain_appends() -> Result<()> {
        rejected_commit_is_dropped_and_plain_appends_requeued(|| {
            FAIL_NEXT_FLUSH.store(FAULT_SERIALIZE, Ordering::SeqCst);
        })
        .await
    }

    #[tokio::test]
    async fn put_failure_drops_commit_requeues_plain_appends() -> Result<()> {
        rejected_commit_is_dropped_and_plain_appends_requeued(|| {
            FAIL_NEXT_FLUSH.store(FAULT_PUT, Ordering::SeqCst);
        })
        .await
    }

    /// The put landed although it reported failure: the landed segment must
    /// be removed, or it replays a commit reported as failed.
    #[tokio::test]
    async fn landed_put_failure_drops_commit_requeues_plain_appends() -> Result<()> {
        rejected_commit_is_dropped_and_plain_appends_requeued(|| {
            FAIL_NEXT_FLUSH.store(FAULT_PUT_LANDED, Ordering::SeqCst);
        })
        .await
    }

    #[tokio::test]
    async fn fsync_failure_drops_commit_requeues_plain_appends() -> Result<()> {
        rejected_commit_is_dropped_and_plain_appends_requeued(|| {
            FAIL_NEXT_FSYNC.store(true, Ordering::SeqCst);
        })
        .await
    }

    /// A commit already written by another caller's flush is reported durable
    /// at that segment's LSN, even though its own flush writes nothing.
    #[tokio::test]
    async fn flush_commit_reports_a_commit_written_by_an_earlier_flush() -> Result<()> {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let wal = WriteAheadLog::new(store, Path::from("wal"));
        let ticket = wal.append_commit(vec![delete_vertex(1)])?;
        let lsn = wal.flush().await?;
        assert_eq!(wal.flush_commit(ticket).await?, lsn);
        Ok(())
    }

    /// Two byte-identical segments under one LSN replay once; two different
    /// ones under one LSN refuse to replay.
    #[tokio::test]
    async fn replay_deduplicates_copies_of_one_segment() -> Result<()> {
        use futures::StreamExt;
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let prefix = Path::from("wal");
        let wal = WriteAheadLog::new(Arc::clone(&store), prefix.clone());
        let ticket = wal.append_commit(vec![delete_vertex(1)])?;
        let lsn = wal.flush_commit(ticket).await?;
        let original = store
            .list(Some(&prefix))
            .next()
            .await
            .expect("one segment")?
            .location;
        let bytes = store.get(&original).await?.bytes().await?;
        let copy = prefix.clone().join(format!("{lsn:020}_copy.wal"));
        store.put(&copy, bytes.into()).await?;
        assert_eq!(
            deleted_vids(&wal.replay().await?),
            vec![1],
            "one flush replays once"
        );

        let other = WalSegment {
            lsn,
            mutations: vec![delete_vertex(9)],
            writer_features: vec![],
            announced_through: 0,
            commits: vec![],
        };
        let body = encode_segment_envelope(&serde_json::to_vec(&other)?);
        store.put(&copy, body.into()).await?;
        assert!(
            wal.replay().await.is_err(),
            "different segments under one LSN must not replay silently"
        );
        Ok(())
    }

    /// H3: when a segment's fsync fails, the just-written (non-durable) segment
    /// must be deleted so a later crash + replay cannot resurrect a transaction
    /// the caller was told had failed (ghost commit). `flush()` reports failure.
    #[tokio::test]
    async fn fsync_failure_deletes_segment_no_ghost_commit() -> Result<()> {
        let dir = tempdir()?;
        let store = Arc::new(LocalFileSystem::new_with_prefix(dir.path())?);
        let prefix = Path::from("wal");
        // local_root must be set for the fsync barrier (and thus the H3 path) to run.
        let wal = WriteAheadLog::new(store, prefix).with_local_root(Some(dir.path().to_path_buf()));

        wal.append(Mutation::InsertVertex {
            vid: Vid::new(1),
            properties: HashMap::new(),
            labels: vec![],
            created_at: None,
            updated_at: None,
        })?;

        // Force the next segment fsync to fail.
        FAIL_NEXT_FSYNC.store(true, std::sync::atomic::Ordering::SeqCst);
        let result = wal.flush().await;
        assert!(
            result.is_err(),
            "flush must report failure when the segment fsync fails"
        );

        // The non-durable segment must have been deleted: replay surfaces nothing.
        let replayed = wal.replay().await?;
        assert!(
            replayed.is_empty(),
            "a segment whose fsync failed must not be replayable (ghost commit); got {} mutations",
            replayed.len()
        );
        Ok(())
    }

    #[test]
    fn test_parse_lsn_from_filename() {
        // Standard format
        let path = Path::from("00000000000000000042_a1b2c3d4.wal");
        assert_eq!(parse_lsn_from_filename(&path), Some(42));

        let path = Path::from("00000000000000001234_e5f6a7b8.wal");
        assert_eq!(parse_lsn_from_filename(&path), Some(1234));

        // Leading zeros
        let path = Path::from("00000000000000000001_xyz.wal");
        assert_eq!(parse_lsn_from_filename(&path), Some(1));

        // Large LSN (within u64 range)
        let path = Path::from("12345678901234567890_uuid.wal");
        assert_eq!(parse_lsn_from_filename(&path), Some(12345678901234567890));

        // Invalid formats
        let path = Path::from("invalid.wal");
        assert_eq!(parse_lsn_from_filename(&path), None);

        let path = Path::from("123.wal"); // Too short
        assert_eq!(parse_lsn_from_filename(&path), None);

        let path = Path::from("abcdefghijklmnopqrst_uuid.wal"); // Non-numeric
        assert_eq!(parse_lsn_from_filename(&path), None);

        // Missing underscore separator (but first 20 chars are valid LSN)
        let path = Path::from("00000000000000000100.wal");
        assert_eq!(parse_lsn_from_filename(&path), Some(100));

        // Empty path
        let path = Path::from("");
        assert_eq!(parse_lsn_from_filename(&path), None);
    }

    /// Regression for Bug #30: `parse_lsn_from_filename` must not panic on a
    /// filename whose byte 20 falls in the middle of a multi-byte UTF-8 char.
    ///
    /// The length guard uses [`str::len`] (byte length), but the subsequent
    /// `filename[..20]` slice requires byte 20 to be a char boundary. A name of
    /// 19 ASCII bytes plus one 2-byte char ('é', bytes 19..21) has a byte length
    /// of at least 20, passes the guard, then slices mid-'é' and panics today.
    /// The correct behavior is to return `None` for a non-numeric/unparsable name.
    ///
    /// We use [`Path::parse`] (not [`Path::from`]) because `from` percent-encodes
    /// non-ASCII so that `filename()` would be pure ASCII and never reach the
    /// mid-char slice; `parse` preserves the raw multi-byte segment verbatim,
    /// which is exactly what a real on-disk listing can surface.
    #[test]
    fn test_parse_lsn_from_filename_multibyte_no_panic() {
        let name = format!("{}{}.wal", "0".repeat(19), "é"); // byte 20 falls mid-'é'
        let path = Path::parse(name).expect("multi-byte segment is a valid object_store path");
        assert_eq!(parse_lsn_from_filename(&path), None); // RED: panics today; correct = None
    }

    /// Test for Issue #6: WAL initialization should parse LSN from filenames
    /// without downloading all segments
    #[tokio::test]
    async fn test_find_max_lsn_scalability() -> Result<()> {
        let dir = tempdir()?;
        let store = Arc::new(LocalFileSystem::new_with_prefix(dir.path())?);
        let prefix = Path::from("wal");

        let wal = WriteAheadLog::new(store, prefix);

        // Create 100 WAL segments with increasing LSNs
        for i in 1..=100 {
            let mutation = Mutation::InsertVertex {
                vid: Vid::new(i),
                properties: HashMap::new(),
                labels: vec![],
                created_at: None,
                updated_at: None,
            };
            wal.append(mutation)?;
            wal.flush().await?;
        }

        // Measure initialization time - should be fast (parsing filenames, not downloading)
        let start = std::time::Instant::now();
        let max_lsn = wal.find_max_lsn().await?;
        let duration = start.elapsed();

        // Verify correctness
        assert_eq!(max_lsn, 100, "Max LSN should be 100");

        // Verify performance - should complete quickly even with many segments
        assert!(
            duration.as_millis() < 1000,
            "find_max_lsn took {}ms, expected < 1000ms (filename parsing should be fast)",
            duration.as_millis()
        );

        Ok(())
    }

    /// Test for Issue #11: LSN gaps are preserved on flush failures (watermark pattern)
    #[tokio::test]
    async fn test_lsn_gaps_preserved_on_flush_failure() -> Result<()> {
        let dir = tempdir()?;
        let store = Arc::new(LocalFileSystem::new_with_prefix(dir.path())?);
        let prefix = Path::from("wal");

        let wal = WriteAheadLog::new(store.clone(), prefix.clone());

        // Flush mutation 1 successfully
        wal.append(Mutation::InsertVertex {
            vid: Vid::new(1),
            properties: HashMap::new(),
            labels: vec![],
            created_at: None,
            updated_at: None,
        })?;
        let lsn1 = wal.flush().await?;
        assert_eq!(lsn1, 1);

        // Flush mutation 2 successfully
        wal.append(Mutation::InsertVertex {
            vid: Vid::new(2),
            properties: HashMap::new(),
            labels: vec![],
            created_at: None,
            updated_at: None,
        })?;
        let lsn2 = wal.flush().await?;
        assert_eq!(lsn2, 2);

        // Simulate a scenario where flush might fail by creating a read-only store
        // (In real scenario, network failures would cause this)
        // For now, verify that LSN assignment happens BEFORE write attempt
        // by checking that next_lsn increments even if we don't flush

        // Append mutation 3 but DON'T flush
        wal.append(Mutation::InsertVertex {
            vid: Vid::new(3),
            properties: HashMap::new(),
            labels: vec![],
            created_at: None,
            updated_at: None,
        })?;

        // Now flush mutation 4
        wal.append(Mutation::InsertVertex {
            vid: Vid::new(4),
            properties: HashMap::new(),
            labels: vec![],
            created_at: None,
            updated_at: None,
        })?;
        let lsn4 = wal.flush().await?;

        // LSN should be 3 (both mutations 3 and 4 flushed together)
        assert_eq!(lsn4, 3, "LSN should increment monotonically");

        // Verify all mutations can be replayed
        let mutations = wal.replay().await?;
        assert_eq!(mutations.len(), 4, "All 4 mutations should be replayed");

        Ok(())
    }

    /// Test for Issue #11: Verify LSN watermark pattern - no LSN reuse
    #[tokio::test]
    async fn test_lsn_watermark_no_reuse() -> Result<()> {
        let dir = tempdir()?;
        let store = Arc::new(LocalFileSystem::new_with_prefix(dir.path())?);
        let prefix = Path::from("wal");

        let wal = WriteAheadLog::new(store, prefix);

        // Track all LSNs we've seen
        let mut seen_lsns = std::collections::HashSet::new();

        // Perform 50 flushes
        for i in 1..=50 {
            wal.append(Mutation::InsertVertex {
                vid: Vid::new(i),
                properties: HashMap::new(),
                labels: vec![],
                created_at: None,
                updated_at: None,
            })?;
            let lsn = wal.flush().await?;

            // Verify no LSN reuse
            assert!(
                !seen_lsns.contains(&lsn),
                "LSN {} was reused! This violates monotonicity.",
                lsn
            );
            seen_lsns.insert(lsn);

            // Verify LSN is strictly increasing
            assert_eq!(lsn, i, "LSN should be {}, got {}", i, lsn);
        }

        Ok(())
    }

    /// Test for Issue #33: WAL truncation should parse LSN from filenames
    /// without downloading all segments
    #[tokio::test]
    async fn test_truncate_scalability() -> Result<()> {
        let dir = tempdir()?;
        let store = Arc::new(LocalFileSystem::new_with_prefix(dir.path())?);
        let prefix = Path::from("wal");

        let wal = WriteAheadLog::new(store, prefix);

        // Create 100 WAL segments
        for i in 1..=100 {
            let mutation = Mutation::InsertVertex {
                vid: Vid::new(i),
                properties: HashMap::new(),
                labels: vec![],
                created_at: None,
                updated_at: None,
            };
            wal.append(mutation)?;
            wal.flush().await?;
        }

        // A segment that is read and not understood is kept: only one whose
        // name alone decides goes.
        let old = list_with_timeout(&wal.store, Some(&wal.prefix), DEFAULT_TIMEOUT).await?;
        for meta in old {
            if parse_lsn_from_filename(&meta.location).is_some_and(|lsn| lsn <= 50) {
                wal.store
                    .put(&meta.location, "not a segment".into())
                    .await?;
            }
        }
        wal.truncate_before(50).await?;

        // Verify only segments 51-100 remain
        let mutations = wal.replay().await?;
        assert_eq!(
            mutations.len(),
            50,
            "Should have 50 mutations remaining (51-100)"
        );

        Ok(())
    }

    /// Test for Issue #6: replay_since should skip old segments by filename
    #[tokio::test]
    async fn test_replay_since_skips_old_segments() -> Result<()> {
        let dir = tempdir()?;
        let store = Arc::new(LocalFileSystem::new_with_prefix(dir.path())?);
        let prefix = Path::from("wal");

        let wal = WriteAheadLog::new(store, prefix);

        // Create 100 WAL segments
        for i in 1..=100 {
            let mutation = Mutation::InsertVertex {
                vid: Vid::new(i),
                properties: HashMap::new(),
                labels: vec![],
                created_at: None,
                updated_at: None,
            };
            wal.append(mutation)?;
            wal.flush().await?;
        }

        // Replay only segments with LSN > 90 (should skip 90 segments by filename)
        let start = std::time::Instant::now();
        let mutations = wal.replay_since(90).await?;
        let duration = start.elapsed();

        // Verify only 10 mutations returned (LSN 91-100)
        assert_eq!(mutations.len(), 10, "Should replay only LSNs 91-100");

        // Verify performance - should be fast (skips 90 segments by filename)
        assert!(
            duration.as_millis() < 500,
            "replay_since took {}ms, expected < 500ms (should skip by filename)",
            duration.as_millis()
        );

        Ok(())
    }

    /// Test for Issue #23: Vertex labels preserved through WAL replay
    #[tokio::test]
    async fn test_wal_replay_preserves_vertex_labels() -> Result<()> {
        let dir = tempdir()?;
        let store = Arc::new(LocalFileSystem::new_with_prefix(dir.path())?);
        let prefix = Path::from("wal");

        let wal = Arc::new(WriteAheadLog::new(store, prefix));

        // Append InsertVertex with labels
        wal.append(Mutation::InsertVertex {
            vid: Vid::new(42),
            properties: {
                let mut props = HashMap::new();
                props.insert(
                    "name".to_string(),
                    uni_common::Value::String("Alice".to_string()),
                );
                props
            },
            labels: vec!["Person".to_string(), "User".to_string()],
            created_at: None,
            updated_at: None,
        })?;

        // Flush to WAL
        wal.flush().await?;

        // Replay mutations
        let mutations = wal.replay().await?;
        assert_eq!(mutations.len(), 1);

        // Verify labels are preserved
        if let Mutation::InsertVertex { vid, labels, .. } = &mutations[0] {
            assert_eq!(vid.as_u64(), 42);
            assert_eq!(labels.len(), 2);
            assert!(labels.contains(&"Person".to_string()));
            assert!(labels.contains(&"User".to_string()));
        } else {
            panic!("Expected InsertVertex mutation");
        }

        Ok(())
    }

    /// Test for Issue #23: DeleteVertex labels preserved through WAL replay
    #[tokio::test]
    async fn test_wal_replay_preserves_delete_vertex_labels() -> Result<()> {
        let dir = tempdir()?;
        let store = Arc::new(LocalFileSystem::new_with_prefix(dir.path())?);
        let prefix = Path::from("wal");

        let wal = Arc::new(WriteAheadLog::new(store, prefix));

        // Append DeleteVertex with labels (needed for tombstone flushing - Issue #76)
        wal.append(Mutation::DeleteVertex {
            vid: Vid::new(99),
            labels: vec!["Person".to_string(), "Admin".to_string()],
        })?;

        // Flush to WAL
        wal.flush().await?;

        // Replay mutations
        let mutations = wal.replay().await?;
        assert_eq!(mutations.len(), 1);

        // Verify labels are preserved in DeleteVertex
        if let Mutation::DeleteVertex { vid, labels } = &mutations[0] {
            assert_eq!(vid.as_u64(), 99);
            assert_eq!(labels.len(), 2);
            assert!(labels.contains(&"Person".to_string()));
            assert!(labels.contains(&"Admin".to_string()));
        } else {
            panic!("Expected DeleteVertex mutation");
        }

        Ok(())
    }

    /// Test for Issue #28: Edge type name preserved through WAL replay
    #[tokio::test]
    async fn test_wal_replay_preserves_edge_type_name() -> Result<()> {
        let dir = tempdir()?;
        let store = Arc::new(LocalFileSystem::new_with_prefix(dir.path())?);
        let prefix = Path::from("wal");

        let wal = Arc::new(WriteAheadLog::new(store, prefix));

        // Append InsertEdge with edge_type_name
        wal.append(Mutation::InsertEdge {
            src_vid: Vid::new(1),
            dst_vid: Vid::new(2),
            edge_type: 100,
            eid: Eid::new(500),
            version: 1,
            properties: {
                let mut props = HashMap::new();
                props.insert("since".to_string(), uni_common::Value::Int(2020));
                props
            },
            edge_type_name: Some("KNOWS".to_string()),
            created_at: None,
            updated_at: None,
        })?;

        // Flush to WAL
        wal.flush().await?;

        // Replay mutations
        let mutations = wal.replay().await?;
        assert_eq!(mutations.len(), 1);

        // Verify edge_type_name is preserved
        if let Mutation::InsertEdge {
            eid,
            edge_type_name,
            ..
        } = &mutations[0]
        {
            assert_eq!(eid.as_u64(), 500);
            assert_eq!(edge_type_name.as_deref(), Some("KNOWS"));
        } else {
            panic!("Expected InsertEdge mutation");
        }

        Ok(())
    }

    /// Test for Issue #23: Backward compatibility with old WAL segments (no labels)
    #[tokio::test]
    async fn test_wal_backward_compatibility_labels() -> Result<()> {
        let dir = tempdir()?;
        let store = Arc::new(LocalFileSystem::new_with_prefix(dir.path())?);
        let prefix = Path::from("wal");

        // Manually create a WAL segment with old format (no labels field)
        let old_format_json = r#"{
            "lsn": 1,
            "mutations": [
                {
                    "InsertVertex": {
                        "vid": 123,
                        "properties": {}
                    }
                }
            ]
        }"#;

        let path = prefix.clone().join("00000000000000000001_test.wal");
        store.put(&path, old_format_json.into()).await?;

        // Create WAL and replay
        let wal = WriteAheadLog::new(store, prefix);
        let mutations = wal.replay().await?;

        // Verify old format deserializes with empty labels (via #[serde(default)])
        assert_eq!(mutations.len(), 1);
        if let Mutation::InsertVertex { vid, labels, .. } = &mutations[0] {
            assert_eq!(vid.as_u64(), 123);
            assert_eq!(
                labels.len(),
                0,
                "Old format should deserialize with empty labels"
            );
        } else {
            panic!("Expected InsertVertex mutation");
        }

        Ok(())
    }

    /// `flush` serializes through the borrowed `WalSegmentRef`; its bytes must
    /// be identical to the owned `WalSegment` so replay (which deserializes
    /// `WalSegment`) is unaffected.
    #[test]
    fn wal_segment_ref_serializes_identically() {
        let mut props = HashMap::new();
        props.insert("p".to_string(), uni_common::Value::Int(7));
        let mutations = vec![
            Mutation::InsertVertex {
                vid: Vid::new(1),
                properties: props,
                labels: vec!["L".to_string()],
                created_at: None,
                updated_at: None,
            },
            Mutation::DeleteEdge {
                eid: Eid::new(2),
                src_vid: Vid::new(1),
                dst_vid: Vid::new(3),
                edge_type: 4,
                version: 5,
                edge_type_name: Some("T".to_string()),
            },
        ];
        let spans = vec![CommitSpan { start: 0, len: 1 }];
        for (features, announced_through, commits) in [
            (
                uni_common::core::schema::current_writer_features(),
                7,
                spans.clone(),
            ),
            (Vec::new(), 0, Vec::new()),
        ] {
            let owned = WalSegment {
                lsn: 42,
                mutations: mutations.clone(),
                writer_features: features.clone(),
                announced_through,
                commits: commits.clone(),
            };
            let borrowed = WalSegmentRef {
                lsn: 42,
                mutations: &mutations,
                writer_features: &features,
                announced_through,
                commits: &commits,
            };
            assert_eq!(
                serde_json::to_vec(&owned).unwrap(),
                serde_json::to_vec(&borrowed).unwrap()
            );
        }
    }

    /// A segment this binary writes records its writer features; one written
    /// without them (an older binary) is counted as unmarked on replay.
    #[tokio::test]
    async fn replay_counts_segments_without_writer_features() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let store: Arc<dyn ObjectStore> = Arc::new(
            object_store::local::LocalFileSystem::new_with_prefix(dir.path())?,
        );
        let prefix = Path::from("wal");
        let mutation = || Mutation::DeleteVertex {
            vid: Vid::new(1),
            labels: vec![],
        };
        let marked = WriteAheadLog::new(store.clone(), prefix.clone());
        marked.initialize().await?;
        marked.append(mutation())?;
        marked.flush().await?;
        let replay = marked.replay_since_with_provenance(0).await?;
        assert_eq!((replay.mutations.len(), replay.unmarked_segments), (1, 0));

        let older = WriteAheadLog::new(store.clone(), prefix.clone()).without_writer_features();
        older.initialize().await?;
        older.append(mutation())?;
        older.flush().await?;
        let replay = WriteAheadLog::new(store, prefix)
            .replay_since_with_provenance(0)
            .await?;
        assert_eq!((replay.mutations.len(), replay.unmarked_segments), (2, 1));
        Ok(())
    }

    /// A commit appended as one unit is recorded as a span of the segment it
    /// is flushed in, after whatever was appended before it; each segment
    /// records the announced mark as of its write; and a seal records a mark
    /// raised since, once, in an empty segment.
    #[tokio::test]
    async fn segments_record_commit_spans_and_the_announced_mark() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let store: Arc<dyn ObjectStore> = Arc::new(
            object_store::local::LocalFileSystem::new_with_prefix(dir.path())?,
        );
        let prefix = Path::from("wal");
        let mutation = |vid| Mutation::DeleteVertex {
            vid: Vid::new(vid),
            labels: vec![],
        };
        let wal = WriteAheadLog::new(store.clone(), prefix.clone());
        wal.initialize().await?;
        let mark = wal.announced_mark();

        // A direct write, then a commit of two mutations.
        wal.append(mutation(1))?;
        let _ = wal.append_commit(vec![mutation(2), mutation(3)])?;
        let first = wal.flush().await?;
        assert!(!wal.needs_seal(), "nothing announced yet");

        // The commit is announced; the next segment records it.
        mark.store(first, Ordering::Release);
        assert!(wal.needs_seal());
        let _ = wal.append_commit(vec![mutation(4)])?;
        let second = wal.flush().await?;
        assert!(!wal.needs_seal(), "the second segment carries the mark");

        // The second commit is announced; only a seal records it.
        mark.store(second, Ordering::Release);
        assert!(wal.needs_seal());
        let sealed = wal.seal().await?;
        assert!(sealed > second);
        assert!(!wal.needs_seal());
        assert_eq!(wal.seal().await?, sealed, "a second seal writes nothing");

        let replay = WriteAheadLog::new(store, prefix)
            .replay_segments_since(0)
            .await?;
        let summary: Vec<_> = replay
            .segments
            .iter()
            .map(|s| {
                (
                    s.lsn,
                    s.mutations.len(),
                    s.announced_through,
                    s.commits.clone(),
                )
            })
            .collect();
        assert_eq!(
            summary,
            [
                (first, 3, 0, vec![CommitSpan { start: 1, len: 2 }]),
                (second, 1, first, vec![CommitSpan { start: 0, len: 1 }]),
                (sealed, 0, second, vec![]),
            ]
        );
        Ok(())
    }

    /// A mark recovery restores counts as recorded: no seal is needed for it.
    #[tokio::test]
    async fn a_restored_mark_needs_no_seal() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let store: Arc<dyn ObjectStore> = Arc::new(
            object_store::local::LocalFileSystem::new_with_prefix(dir.path())?,
        );
        let wal = WriteAheadLog::new(store, Path::from("wal"));
        wal.restore_announced_mark(7)?;
        assert_eq!(wal.announced_mark().load(Ordering::Acquire), 7);
        assert!(!wal.needs_seal());
        Ok(())
    }

    /// An `ObjectStore` that lists a chosen path but returns `NotFound` when it
    /// is read — modelling the window between `replay_since`'s listing and its
    /// per-segment `get`.
    ///
    /// Two real situations produce exactly this, and neither is a fault:
    ///   * a flush finalizer's `truncate_before` (`writer.rs` step K) deleting a
    ///     segment concurrently — `Drop for Uni` only *signals* shutdown
    ///     (`ShutdownHandle::shutdown_blocking` sends on a channel and returns),
    ///     so a spawned finalizer outlives the handle and can still be deleting
    ///     while the next open replays;
    ///   * an eventually-consistent object store returning a already-deleted key
    ///     in a listing.
    #[derive(Debug)]
    struct VanishingStore {
        inner: Arc<dyn ObjectStore>,
        vanish: Path,
    }

    impl std::fmt::Display for VanishingStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "VanishingStore")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for VanishingStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: object_store::PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &Path,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            if location == &self.vanish {
                return Err(object_store::Error::NotFound {
                    path: location.to_string(),
                    source: Box::new(std::io::Error::from(std::io::ErrorKind::NotFound)),
                });
            }
            self.inner.get_opts(location, options).await
        }

        fn delete_stream(
            &self,
            locations: futures::stream::BoxStream<'static, object_store::Result<Path>>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<Path>> {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    /// Build a WAL with `n` single-mutation segments and return their paths in
    /// LSN order.
    async fn seed_segments(store: &Arc<dyn ObjectStore>, prefix: &Path, n: u64) -> Vec<Path> {
        let wal = WriteAheadLog::new(store.clone(), prefix.clone());
        for i in 1..=n {
            wal.append(Mutation::InsertVertex {
                vid: Vid::new(i),
                properties: HashMap::new(),
                labels: vec![],
                created_at: None,
                updated_at: None,
            })
            .unwrap();
            wal.flush().await.unwrap();
        }
        let mut paths: Vec<Path> = list_with_timeout(store, Some(prefix), DEFAULT_TIMEOUT)
            .await
            .unwrap()
            .into_iter()
            .map(|m| m.location)
            .collect();
        paths.sort();
        paths
    }

    /// A WAL segment that disappears between the listing and its read must not
    /// fail recovery.
    ///
    /// `replay_since` lists segments and then `get`s each one. A concurrent
    /// `truncate_before` deletes segments whose mutations are already durable in
    /// L1, so a segment vanishing in that window carries nothing that is not
    /// already recovered — and a listing taken microseconds later would simply
    /// not have included it. Propagating the `NotFound` turns that benign,
    /// unavoidable race into a hard open failure.
    ///
    /// Observed in the wild as a load-dependent flake in
    /// `recovery_index_no_rebuild::scalar_recovered_delta_queryable_without_rebuild`:
    /// `Object at location .../wal/00000000000000000002_<uuid>.wal not found`.
    #[tokio::test]
    async fn replay_skips_segment_truncated_between_list_and_read() -> Result<()> {
        let dir = tempdir()?;
        let prefix = Path::from("wal");
        let base: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new_with_prefix(dir.path())?);
        let paths = seed_segments(&base, &prefix, 3).await;

        // Vanish a NON-tail segment: the tail has its own corrupt-tail policy,
        // so using the tail would pass for the wrong reason.
        let store: Arc<dyn ObjectStore> = Arc::new(VanishingStore {
            inner: base,
            vanish: paths[0].clone(),
        });
        let wal = WriteAheadLog::new(store, prefix);

        let mutations = wal.replay().await?;

        // The two readable segments still replay; only the vanished one is skipped.
        assert_eq!(
            mutations.len(),
            2,
            "a concurrently-truncated segment must be skipped, not fail the replay"
        );
        Ok(())
    }

    /// A store whose `list` hands back entries that it has *already* removed —
    /// the other truncator winning the race in the window between our listing
    /// and our deletes. The `NotFound` the truncation then sees is a real one
    /// raised by `LocalFileSystem`, not a synthesised error.
    #[derive(Debug)]
    struct DeletedAfterListStore {
        inner: Arc<dyn ObjectStore>,
    }

    impl std::fmt::Display for DeletedAfterListStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "DeletedAfterListStore")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for DeletedAfterListStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: object_store::PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &Path,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.inner.get_opts(location, options).await
        }

        fn delete_stream(
            &self,
            locations: futures::stream::BoxStream<'static, object_store::Result<Path>>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<Path>> {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            use futures::{StreamExt, TryStreamExt};
            let inner = self.inner.clone();
            let prefix = prefix.cloned();
            Box::pin(
                futures::stream::once(async move {
                    let metas: Vec<object_store::ObjectMeta> = inner
                        .list(prefix.as_ref())
                        .try_collect()
                        .await
                        .unwrap_or_default();
                    // The competing truncation completes here.
                    for m in &metas {
                        let _ = inner.delete(&m.location).await;
                    }
                    futures::stream::iter(metas.into_iter().map(Ok))
                })
                .flatten(),
            )
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    /// Truncation must not fail when a segment it listed was already deleted by
    /// a concurrent truncation.
    ///
    /// Two truncators exist whenever a spawned flush finalizer (`writer.rs`
    /// step K) outlives its `Uni` — `Drop for Uni` only signals shutdown — and
    /// the directory is reopened. The loser used to fail the enclosing flush
    /// with `Object at location .../wal/...wal not found`, which is how this
    /// surfaced as a load-dependent flake across the
    /// `recovery_index_no_rebuild` tests.
    ///
    /// Deleting an object that is already absent has achieved its
    /// postcondition, so it is success, not failure.
    #[tokio::test]
    async fn truncate_tolerates_segment_deleted_by_concurrent_truncation() -> Result<()> {
        let dir = tempdir()?;
        let prefix = Path::from("wal");
        let base: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new_with_prefix(dir.path())?);
        seed_segments(&base, &prefix, 3).await;

        let store: Arc<dyn ObjectStore> = Arc::new(DeletedAfterListStore { inner: base });
        let wal = WriteAheadLog::new(store, prefix);

        // Every segment this lists has already been removed by the time the
        // delete runs.
        wal.truncate_before(u64::MAX)
            .await
            .expect("truncate_before must tolerate an already-deleted segment");
        wal.truncate()
            .await
            .expect("truncate must tolerate an already-deleted segment");
        Ok(())
    }

    /// Inverse guard: a `NotFound` is the *only* read error that may be skipped.
    /// A transient read failure must still fail recovery loudly, or a blip
    /// silently drops committed mutations.
    #[tokio::test]
    async fn replay_still_fails_on_non_notfound_read_error() -> Result<()> {
        struct FailingStore(Arc<dyn ObjectStore>);

        impl std::fmt::Debug for FailingStore {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(f, "FailingStore")
            }
        }
        impl std::fmt::Display for FailingStore {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(f, "FailingStore")
            }
        }

        #[async_trait::async_trait]
        impl ObjectStore for FailingStore {
            async fn put_opts(
                &self,
                location: &Path,
                payload: object_store::PutPayload,
                opts: object_store::PutOptions,
            ) -> object_store::Result<object_store::PutResult> {
                self.0.put_opts(location, payload, opts).await
            }
            async fn put_multipart_opts(
                &self,
                location: &Path,
                opts: object_store::PutMultipartOptions,
            ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
                self.0.put_multipart_opts(location, opts).await
            }
            async fn get_opts(
                &self,
                _location: &Path,
                _options: object_store::GetOptions,
            ) -> object_store::Result<object_store::GetResult> {
                Err(object_store::Error::Generic {
                    store: "FailingStore",
                    source: Box::new(std::io::Error::other("injected transient read failure")),
                })
            }
            fn delete_stream(
                &self,
                locations: futures::stream::BoxStream<'static, object_store::Result<Path>>,
            ) -> futures::stream::BoxStream<'static, object_store::Result<Path>> {
                self.0.delete_stream(locations)
            }
            fn list(
                &self,
                prefix: Option<&Path>,
            ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
            {
                self.0.list(prefix)
            }
            async fn list_with_delimiter(
                &self,
                prefix: Option<&Path>,
            ) -> object_store::Result<object_store::ListResult> {
                self.0.list_with_delimiter(prefix).await
            }
            async fn copy_opts(
                &self,
                from: &Path,
                to: &Path,
                options: object_store::CopyOptions,
            ) -> object_store::Result<()> {
                self.0.copy_opts(from, to, options).await
            }
        }

        let dir = tempdir()?;
        let prefix = Path::from("wal");
        let base: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new_with_prefix(dir.path())?);
        seed_segments(&base, &prefix, 2).await;

        let store: Arc<dyn ObjectStore> = Arc::new(FailingStore(base));
        let wal = WriteAheadLog::new(store, prefix);

        assert!(
            wal.replay().await.is_err(),
            "a non-NotFound read error must still fail recovery"
        );
        Ok(())
    }

    /// A local log whose directory is a regular file is refused by every
    /// reader, not read as empty. `LocalFileSystem::list` answers `Ok([])`
    /// for such a prefix (asserted below, so the test notices if that
    /// changes), which made an open succeed and drop every acknowledged
    /// commit the log held.
    #[tokio::test]
    async fn log_directory_that_is_a_file_is_refused() -> Result<()> {
        use futures::TryStreamExt;
        let dir = tempdir()?;
        let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new_with_prefix(dir.path())?);
        let open = || {
            WriteAheadLog::new(store.clone(), Path::from("wal"))
                .with_local_root(Some(dir.path().to_path_buf()))
        };

        // Absent: a log with no segments yet.
        let wal = open();
        assert!(!wal.has_segments().await?);
        assert_eq!(wal.initialize().await?, 0);

        // A directory holding one acknowledged commit.
        let ticket = wal.append_commit(vec![delete_vertex(7)])?;
        wal.flush_commit(ticket).await?;
        assert!(open().has_segments().await?);

        // The directory replaced by a regular file.
        let wal_dir = dir.path().join("wal");
        std::fs::rename(&wal_dir, dir.path().join("wal.saved"))?;
        std::fs::File::create_new(&wal_dir)?;
        assert!(
            store
                .list(Some(&Path::from("wal")))
                .try_collect::<Vec<_>>()
                .await?
                .is_empty(),
            "premise: LocalFileSystem lists a file prefix as empty"
        );

        let wal = open();
        for (what, result) in [
            ("has_segments", wal.has_segments().await.map(|_| ())),
            ("initialize", wal.initialize().await.map(|_| ())),
            ("find_max_lsn", wal.find_max_lsn().await.map(|_| ())),
            (
                "replay_segments_since",
                wal.replay_segments_since(0).await.map(|_| ()),
            ),
            ("replay", wal.replay().await.map(|_| ())),
        ] {
            let err = result.expect_err(what);
            assert!(err.to_string().contains("not a directory"), "{what}: {err}");
        }
        Ok(())
    }
}
