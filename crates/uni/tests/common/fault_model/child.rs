// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! The child side: runs one epoch against the database and logs each outcome.
//!
//! An epoch is the operations between a `Reopen` and the `Crash` or
//! `Shutdown` that ends it. They run in a child process so a `Crash` can be a
//! real `SIGABRT` (see `crash_harness`) and so failpoints armed in one epoch
//! cannot leak into the next: fail-rs's registry is process-global.
//!
//! # The log
//!
//! One JSON object per line, written with an unbuffered `File::write_all` so
//! every line reaches the kernel before the next operation starts and survives
//! an abort. Each operation logs `start` before it runs and `end` after it
//! returns. An operation with a `start` and no `end` was interrupted by a
//! crash, and the parent treats its outcome as unknown.

// Rust guideline compliant

use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use uni_db::{DataType, Session, Uni, UniConfig, Value};

use super::model::{Row, Rows, State};
use super::ops::{FpAction, LABELS, Mode, Op, PROP_UNIVERSE, Side, WalDir, fork_name, index_name};

/// Full test path of the entry point, as `run_child_outcome` passes it.
pub const ENTRY: &str = "fault_model::child::fault_model_child";

/// What the parent hands a child.
#[derive(Debug, Serialize, Deserialize)]
pub struct EpochPlan {
    /// Where the child appends its log.
    pub log: PathBuf,
    /// Where an abort callback records the failpoint that fired.
    pub fired: PathBuf,
    /// `(global step, op)`; the first op is a `Reopen`.
    pub ops: Vec<(usize, Op)>,
}

/// One log line.
#[derive(Debug, Serialize, Deserialize)]
pub struct Entry {
    /// Global step index.
    pub step: usize,
    /// `false` for the `start` line, `true` for the `end` line.
    pub end: bool,
    /// On `end`: the engine's error, if the operation failed.
    pub err: Option<String>,
    /// On the `end` of a `Reopen` or `Query`: the engine's state.
    pub dump: Option<State>,
    /// On the `end` of a `Reopen` or `Query`: why the state could not be read.
    pub dump_err: Option<String>,
}

struct Log(File);

impl Log {
    fn write(&mut self, e: &Entry) {
        let mut line = serde_json::to_vec(e).expect("serialize log entry");
        line.push(b'\n');
        self.0.write_all(&line).expect("write fault-model log");
    }
}

/// Configuration for every handle the fault model opens.
///
/// No background flush timer, synchronous flushes, no background compaction
/// and no fork sweeper: every state change is caused by an operation in the
/// trace, so a seed replays to the same outcomes.
pub fn config() -> UniConfig {
    let mut c = UniConfig {
        auto_flush_interval: None,
        async_flush_enabled: false,
        disable_fork_sweeper: true,
        ..Default::default()
    };
    c.compaction.enabled = false;
    c
}

struct Epoch {
    db: Uni,
    path: PathBuf,
    forks: HashMap<String, Session>,
    fired: PathBuf,
}

fn err_text(e: impl std::fmt::Debug) -> String {
    format!("{e:?}")
}

fn cell(v: Option<&Value>) -> Result<Option<i64>, String> {
    match v {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Int(i)) => Ok(Some(*i)),
        Some(other) => Err(format!("unexpected value {other:?}")),
    }
}

async fn rows_of(s: &Session) -> Result<Rows, String> {
    let mut out = Rows::new();
    for l in LABELS {
        let r = s
            .query(&format!(
                "MATCH (n:{l}) RETURN n.uid AS uid, n.k AS k, n.v AS v"
            ))
            .await
            .map_err(|e| format!("reading :{l}: {e:?}"))?;
        let mut rows: Vec<Row> = Vec::new();
        for row in r.rows() {
            rows.push((
                cell(row.value("uid"))?,
                cell(row.value("k"))?,
                cell(row.value("v"))?,
            ));
        }
        if !rows.is_empty() {
            rows.sort();
            out.insert((*l).to_string(), rows);
        }
    }
    Ok(out)
}

impl Epoch {
    async fn fork_session(&mut self, f: u8) -> Result<&Session, String> {
        let name = fork_name(f);
        if !self.forks.contains_key(&name) {
            let listed = self.db.list_forks().await;
            let active = listed
                .iter()
                .any(|i| i.name == name && format!("{:?}", i.status) == "Active");
            if !active {
                return Err(format!("driver: no active fork {name}"));
            }
            let s = self
                .db
                .session()
                .fork(name.clone())
                .await
                .map_err(err_text)?;
            self.forks.insert(name.clone(), s);
        }
        Ok(&self.forks[&name])
    }

    async fn dump(&mut self) -> Result<State, String> {
        let primary = rows_of(&self.db.session()).await?;
        let mut forks = std::collections::BTreeMap::new();
        for info in self.db.list_forks().await {
            let status = format!("{:?}", info.status);
            if status != "Active" {
                forks.insert(format!("{}[{status}]", info.name), Rows::new());
                continue;
            }
            let Some(slot) = info
                .name
                .strip_prefix('f')
                .and_then(|n| n.parse::<u8>().ok())
            else {
                forks.insert(format!("{}[unknown]", info.name), Rows::new());
                continue;
            };
            let s = self.fork_session(slot).await?;
            forks.insert(info.name.clone(), rows_of(s).await?);
        }
        let schema = self.db.schema().current();
        let mut labels = std::collections::BTreeMap::new();
        for l in LABELS {
            let active = schema
                .labels
                .get(*l)
                .is_some_and(|m| format!("{:?}", m.state) == "Active");
            if !active {
                continue;
            }
            let props = schema
                .properties
                .get(*l)
                .map(|p| {
                    p.keys()
                        .filter(|k| PROP_UNIVERSE.contains(&k.as_str()))
                        .cloned()
                        .collect()
                })
                .unwrap_or_default();
            labels.insert((*l).to_string(), props);
        }
        let indexes = schema
            .indexes
            .iter()
            .map(|i| i.name().to_string())
            .filter(|n| n.starts_with("fm_"))
            .collect();
        Ok(State {
            primary,
            forks,
            labels,
            indexes,
        })
    }

    async fn write(&mut self, op: &Op) -> Result<(), String> {
        let (side, q) = match op {
            Op::Create {
                side,
                label,
                uid,
                k,
                v,
            } => (
                *side,
                format!("CREATE (:{label} {{uid: {uid}, k: {k}, v: {v}}})"),
            ),
            Op::Set { side, label, k, v } => {
                (*side, format!("MATCH (n:{label} {{k: {k}}}) SET n.v = {v}"))
            }
            Op::Delete { side, label, k } => (
                *side,
                format!("MATCH (n:{label} {{k: {k}}}) DETACH DELETE n"),
            ),
            Op::Merge {
                side,
                label,
                uid,
                k,
                v,
            } => (
                *side,
                format!(
                    "MERGE (n:{label} {{k: {k}}}) ON CREATE SET n.v = {v}, n.uid = {uid} \
                     ON MATCH SET n.v = {v}"
                ),
            ),
            Op::Relabel {
                side,
                label,
                k,
                to,
                v,
            } => {
                let write = v.map_or(String::new(), |v| format!(", n.v = {v}"));
                (
                    *side,
                    format!("MATCH (n:{label} {{k: {k}}}) REMOVE n:{label} SET n:{to}{write}"),
                )
            }
            other => unreachable!("not a data write: {other:?}"),
        };
        let s = match side {
            Side::Primary => self.db.session(),
            Side::Fork(f) => self.fork_session(f).await?.clone(),
        };
        let tx = s.tx().await.map_err(err_text)?;
        tx.execute(&q).await.map_err(err_text)?;
        tx.commit().await.map_err(err_text)?;
        Ok(())
    }

    async fn io_fault(&mut self, dir: WalDir, inner: &Op) -> Result<(), String> {
        let path = match dir {
            WalDir::Primary => self.path.join("wal"),
            WalDir::Fork(f) => {
                let name = fork_name(f);
                let Some(info) = self
                    .db
                    .list_forks()
                    .await
                    .into_iter()
                    .find(|i| i.name == name)
                else {
                    return Err(format!("driver: no fork {name} to fault"));
                };
                // The fork WAL lives on the storage store, rooted at
                // `<db>/storage` (the primary WAL is `<db>/wal`).
                self.path
                    .join("storage")
                    .join("wal_forks")
                    .join(info.id.to_string())
            }
        };
        let saved = path.with_extension("fm_saved");
        let existed = path.exists();
        if existed {
            std::fs::rename(&path, &saved).expect("move the WAL directory aside");
        } else if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).expect("create WAL parent");
        }
        File::create_new(&path).expect("put a regular file where the WAL directory was");
        let r = Box::pin(self.exec(inner)).await;
        std::fs::remove_file(&path).expect("remove the blocking file");
        if existed {
            std::fs::rename(&saved, &path).expect("restore the WAL directory");
        }
        r
    }

    fn arm(&self, name: &str, action: FpAction, once: bool) -> Result<(), String> {
        match action {
            FpAction::Return => fail::cfg(name, if once { "1*return" } else { "return" }),
            FpAction::Abort => {
                let (fired, n) = (self.fired.clone(), name.to_string());
                fail::cfg_callback(name, move || {
                    if let Ok(mut f) = OpenOptions::new().create(true).append(true).open(&fired) {
                        let _ = f.write_all(format!("{n}\n").as_bytes());
                    }
                    std::process::abort()
                })
            }
        }
    }

    async fn exec(&mut self, op: &Op) -> Result<(), String> {
        match op {
            Op::Create { .. }
            | Op::Set { .. }
            | Op::Delete { .. }
            | Op::Merge { .. }
            | Op::Relabel { .. } => self.write(op).await,
            Op::CreateLabel { label, valid } => {
                let props = "k: {type: 'INT64'}, v: {type: 'INT64'}, uid: {type: 'INT64'}";
                // An index with no property: refused by the procedure, after
                // it has started declaring the label.
                let bad = if *valid {
                    ""
                } else {
                    ", indexes: [{type: 'BTREE'}]"
                };
                let q = format!(
                    "CALL uni.schema.createLabel('{label}', {{properties: {{{props}}}{bad}}})"
                );
                self.db.session().run(q).await.map(|_| ()).map_err(err_text)
            }
            Op::AddProperty { label, prop } => self
                .db
                .schema()
                .label(label)
                .property_nullable(prop, DataType::Int64)
                .apply()
                .await
                .map_err(err_text),
            Op::CreateIndex { label, prop } => {
                let name = index_name(label, prop);
                let q = format!("CREATE INDEX {name} FOR (n:{label}) ON (n.{prop})");
                self.db.session().run(q).await.map(|_| ()).map_err(err_text)
            }
            Op::ForkCreate { fork } => {
                let name = fork_name(*fork);
                let s = self
                    .db
                    .session()
                    .fork(name.clone())
                    .new_()
                    .await
                    .map_err(err_text)?;
                self.forks.insert(name, s);
                Ok(())
            }
            Op::Flush {
                side: Side::Primary,
            } => self.db.flush().await.map_err(err_text),
            Op::Flush {
                side: Side::Fork(f),
            } => {
                let s = self.fork_session(*f).await?.clone();
                s.flush().await.map_err(err_text)
            }
            Op::Compact { label } => self
                .db
                .compaction()
                .compact(label)
                .await
                .map(|_| ())
                .map_err(err_text),
            Op::ArmFailpoint { name, action, once } => self.arm(name, *action, *once),
            Op::IoFault { dir, op } => self.io_fault(*dir, op).await,
            Op::Query | Op::Crash | Op::Shutdown | Op::Reopen(_) => {
                unreachable!("lifecycle op {op:?} is handled by the epoch loop")
            }
        }
    }
}

async fn open(path: &Path, mode: Mode) -> uni_db::Result<Uni> {
    let b = Uni::open(path.to_string_lossy()).config(config());
    match mode {
        Mode::ReadWrite => b.build().await,
        Mode::ReadOnly => b.read_only().build().await,
    }
}

/// Runs one epoch. Returns normally only after a `Shutdown` (or a failed
/// open); a `Crash` never returns.
async fn run_epoch(plan: EpochPlan, path: PathBuf) {
    let mut log = Log(OpenOptions::new()
        .create(true)
        .append(true)
        .open(&plan.log)
        .expect("open fault-model log"));
    let mut ops = plan.ops.into_iter();
    let (step0, first) = ops.next().expect("an epoch has a Reopen");
    let Op::Reopen(mode) = first else {
        panic!("epoch must start with Reopen, got {first:?}");
    };
    log.write(&Entry {
        step: step0,
        end: false,
        err: None,
        dump: None,
        dump_err: None,
    });
    let db = match open(&path, mode).await {
        Ok(db) => db,
        Err(e) => {
            log.write(&Entry {
                step: step0,
                end: true,
                err: Some(err_text(e)),
                dump: None,
                dump_err: None,
            });
            return;
        }
    };
    let mut ep = Epoch {
        db,
        path,
        forks: HashMap::new(),
        fired: plan.fired,
    };
    let (dump, dump_err) = split(ep.dump().await);
    log.write(&Entry {
        step: step0,
        end: true,
        err: None,
        dump,
        dump_err,
    });

    for (step, op) in ops {
        log.write(&Entry {
            step,
            end: false,
            err: None,
            dump: None,
            dump_err: None,
        });
        match op {
            Op::Crash => {
                log.write(&Entry {
                    step,
                    end: true,
                    err: None,
                    dump: None,
                    dump_err: None,
                });
                std::process::abort();
            }
            Op::Shutdown => {
                let Epoch { db, forks, .. } = ep;
                drop(forks);
                let err = db.shutdown().await.err().map(err_text);
                log.write(&Entry {
                    step,
                    end: true,
                    err,
                    dump: None,
                    dump_err: None,
                });
                return;
            }
            Op::Query => {
                let (dump, dump_err) = split(ep.dump().await);
                log.write(&Entry {
                    step,
                    end: true,
                    err: None,
                    dump,
                    dump_err,
                });
            }
            Op::Reopen(_) => panic!("Reopen inside an epoch at step {step}"),
            other => {
                let err = ep.exec(&other).await.err();
                // A commit failed after its commit point: it is already
                // visible here, so the state read now tells the parent
                // whether it applied (see `driver::Run::epoch`).
                let (dump, dump_err) = if err
                    .as_deref()
                    .is_some_and(|e| e.contains(AMBIGUOUS_COMMIT_ERR))
                {
                    split(ep.dump().await)
                } else {
                    (None, None)
                };
                log.write(&Entry {
                    step,
                    end: true,
                    err,
                    dump,
                    dump_err,
                });
            }
        }
    }
    panic!("epoch ended without Crash or Shutdown");
}

/// The error text of `commit::abandon-after-commit-point`, the seam that fails
/// a commit already durable and visible.
pub const AMBIGUOUS_COMMIT_ERR: &str = "after its commit point";

fn split(r: Result<State, String>) -> (Option<State>, Option<String>) {
    match r {
        Ok(s) => (Some(s), None),
        Err(e) => (None, Some(e)),
    }
}

/// Entry point the parent re-invokes in a child process.
///
/// Ignored so it never runs as a test of its own: with no scenario in the
/// environment (the nightly lane's `--run-ignored` pass) it returns at once.
/// The parent tests are the ones that assert.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "internal: child process entry point for the fault model"]
async fn fault_model_child() {
    let Some((scenario, path)) = crate::crash_harness::child_env() else {
        return;
    };
    let plan: EpochPlan =
        serde_json::from_slice(&std::fs::read(&scenario).expect("read epoch plan"))
            .expect("parse epoch plan");
    run_epoch(plan, path).await;
}
