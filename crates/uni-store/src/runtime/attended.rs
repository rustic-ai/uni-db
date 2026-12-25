// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Work that ends whatever becomes of whoever asked for it.
//!
//! A restore, or the rename or drop of a property, replaces the state of the
//! store in many steps, and stopped between two of them it leaves a handle that
//! can serve nothing. A statement is stopped at any `await`: by its deadline, by
//! a cancel, or by a caller that drops the future. So such work is a task of
//! its own ([`attended`]) that knows whether its [`Caller`] still waits. Up to
//! [`Caller::begin`] it stops when the caller leaves, and has replaced nothing;
//! from there on it goes on to its end.
//!
//! The task runs on the process-wide runtime, since the caller's may not
//! outlive the caller.

// Rust guideline compliant

use std::future::Future;
use std::sync::Arc;

use anyhow::{Result, anyhow};
use parking_lot::Mutex;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use uni_common::UniError;
use uni_common::core::names;

/// Takes a task that must be waited for before the store is given up.
pub type TaskTracker = Arc<dyn Fn(JoinHandle<()>) + Send + Sync>;

/// Whoever asked for some work, as the task that does it sees them.
#[derive(Clone, Debug, Default)]
pub(crate) struct Caller {
    gone: CancellationToken,
    /// Held to leave and to begin, so that one comes before the other.
    deciding: Arc<Mutex<()>>,
}

impl Caller {
    /// Does `work` unless the caller leaves before it is done.
    ///
    /// # Errors
    ///
    /// [`UniError::Cancelled`] when the caller leaves; the errors of `work`.
    pub(crate) async fn while_waiting<T>(
        &self,
        work: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        tokio::select! {
            biased;
            () = self.gone.cancelled() => Err(UniError::Cancelled.into()),
            done = work => done,
        }
    }

    /// Runs `start`, from which on the work does not stop for the caller.
    ///
    /// A caller that leaves meanwhile has not left until `start` returned.
    ///
    /// # Errors
    ///
    /// [`UniError::Cancelled`] when the caller has left already.
    pub(crate) fn begin<T>(&self, start: impl FnOnce() -> T) -> Result<T> {
        let _deciding = self.deciding.lock();
        if self.gone.is_cancelled() {
            return Err(UniError::Cancelled.into());
        }
        Ok(start())
    }
}

/// The caller's end of a [`Caller`]: they wait until it is dropped.
struct Waiting(Caller);

impl Drop for Waiting {
    fn drop(&mut self) {
        let _deciding = self.0.deciding.lock();
        self.0.gone.cancel();
    }
}

/// Runs `work` as a task of its own and waits for its result.
///
/// `track` gets the task, to wait for it when the store is closed. The names
/// that errors may show are those the caller may see.
///
/// # Errors
///
/// Those of `work`; the runtime cannot be started; `work` panicked.
pub(crate) async fn attended<F>(
    track: Option<&TaskTracker>,
    work: impl FnOnce(Caller) -> F,
) -> Result<()>
where
    F: Future<Output = Result<()>> + Send + 'static,
{
    let waiting = Waiting(Caller::default());
    // Boxed: the state machine of such work is large.
    let work = Box::pin(work(waiting.0.clone()));
    let may_show = names::current();
    let (answer, answered) = oneshot::channel();
    let task = super::io_runtime::io_runtime()?.spawn(async move {
        let done = match may_show {
            Some(may_show) => names::scope(may_show, work).await,
            None => work.await,
        };
        if let Err(Err(e)) = answer.send(done)
            && !matches!(e.downcast_ref::<UniError>(), Some(UniError::Cancelled))
        {
            tracing::error!(error = %e, "work failed after its caller had left");
        }
    });
    if let Some(track) = track {
        track(task);
    }
    let done = answered.await;
    drop(waiting);
    done.map_err(|_| anyhow!("the task that did the work panicked"))?
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Work whose caller leaves before it began ends there, and work that has
    /// begun goes on.
    #[tokio::test]
    async fn work_stops_for_its_caller_only_before_it_began() {
        for begun in [false, true] {
            let (reached, at) = oneshot::channel();
            let (go, wait) = oneshot::channel::<()>();
            let (ended, end) = oneshot::channel();
            let asked = tokio::spawn(attended(None, move |caller| async move {
                if begun {
                    caller.begin(|| ())?;
                }
                let _ = reached.send(());
                let waited = async { wait.await.map_err(anyhow::Error::from) };
                if begun {
                    waited.await?;
                } else {
                    caller.while_waiting(waited).await?;
                }
                let _ = ended.send(());
                Ok(())
            }));
            at.await.unwrap();
            asked.abort();
            assert!(asked.await.unwrap_err().is_cancelled());
            if begun {
                go.send(()).expect("it still waits");
                end.await.expect("it went on to its end");
            } else {
                // Before `go`, which it must not need.
                assert!(end.await.is_err(), "it stopped");
                drop(go);
            }
        }
    }

    async fn panics(_: Caller) -> Result<()> {
        panic!("no")
    }

    #[tokio::test]
    async fn the_caller_gets_the_result() {
        attended(None, |_| async { Ok(()) }).await.unwrap();
        let failed = attended(None, |_| async { Err(anyhow!("no")) }).await;
        assert_eq!(failed.unwrap_err().to_string(), "no");
        let panicked = attended(None, panics).await;
        assert!(panicked.unwrap_err().to_string().contains("panicked"));
    }

    #[test]
    fn nothing_begins_for_a_caller_who_left() {
        let caller = Caller::default();
        assert_eq!(caller.begin(|| 1).unwrap(), 1);
        drop(Waiting(caller.clone()));
        assert!(caller.begin(|| 1).is_err());
    }
}
