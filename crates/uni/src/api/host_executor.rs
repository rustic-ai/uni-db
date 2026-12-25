// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Host implementation of [`uni_plugin_host::host::HostCypherExecutor`].
//!
//! The plugin-host engines (meta-plugin persistence mirror, background-job
//! scheduler) need to run write-mode Cypher against the live database. They
//! hold this executor as a trait object rather than reaching into `UniInner`
//! directly (which would invert the crate dependency).

use std::collections::HashMap;
use std::sync::Weak;

use uni_common::{UniError, Value};
use uni_plugin::scheduler::{CallerContext, QueryRows};

use uni_plugin_host::host::HostCypherExecutor;

use crate::api::UniInner;

/// [`HostCypherExecutor`] over a live [`UniInner`]: opens a fresh `Session`
/// acting as the [`CallerContext`] it is given + write `Transaction`, runs
/// the statement, and commits.
///
/// Holds the host as `Weak<UniInner>` so the relationship (the executor is
/// owned by plugin-host sinks that are themselves reachable from `Uni`) does
/// not leak.
#[derive(Debug)]
pub struct UniInnerCypherExecutor {
    inner: Weak<UniInner>,
}

impl UniInnerCypherExecutor {
    /// Wrap a weak reference to the host.
    #[must_use]
    pub fn new(inner: Weak<UniInner>) -> Self {
        Self { inner }
    }
}

impl UniInnerCypherExecutor {
    /// Runs `work` over a fresh session of the host acting as `caller`,
    /// blocking this thread.
    ///
    /// The session carries the caller's principal (so every authorization
    /// check judges the caller), its session-scoped plugin registry, and the
    /// time left before its deadline as both the statement and the
    /// transaction timeout (never more than the configured query timeout).
    /// A deadline already passed runs nothing.
    ///
    /// The thread of a single-threaded runtime cannot wait for a statement,
    /// which needs that thread, so there nothing runs and the caller is told.
    /// The procedures and jobs that come here run on
    /// [`uni_plugin::host::spawn_blocking`], which works on every runtime.
    fn block_on_session<T, F, Fut>(&self, caller: &CallerContext, work: F) -> Result<T, UniError>
    where
        F: FnOnce(crate::api::session::Session) -> Fut,
        Fut: std::future::Future<Output = Result<T, UniError>>,
    {
        // No statement ran: reported as text (`Query`), as before, since no
        // typed variant names these conditions.
        let unavailable = |reason: String| UniError::Query {
            message: reason,
            query: None,
        };
        let inner = self
            .inner
            .upgrade()
            .ok_or_else(|| unavailable("UniInnerCypherExecutor: host inner dropped".to_owned()))?;
        let remaining = match caller.deadline {
            Some(deadline) => {
                let left = deadline.saturating_duration_since(std::time::Instant::now());
                if left.is_zero() {
                    return Err(unavailable(
                        "the calling statement's deadline has passed; the statement did not run"
                            .to_owned(),
                    ));
                }
                Some(left.min(inner.config.query_timeout))
            }
            None => None,
        };
        let handle = tokio::runtime::Handle::try_current()
            .map_err(|e| unavailable(format!("UniInnerCypherExecutor: no tokio handle: {e}")))?;
        if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::CurrentThread
            && !uni_plugin::host::on_blocking_thread()
        {
            return Err(unavailable(
                "the thread of a single-threaded runtime cannot wait for a statement; the \
                 statement did not run (call from `uni_plugin::host::spawn_blocking`)"
                    .to_owned(),
            ));
        }
        let mut session = crate::api::session::Session::new(inner);
        if let Some(principal) = &caller.principal {
            session = session.with_principal(std::sync::Arc::clone(principal));
        }
        if let Some(registry) = &caller.session_registry {
            session.session_plugin_registry = std::sync::Arc::clone(registry);
        }
        if let Some(left) = remaining {
            session.query_timeout = Some(left);
            session.transaction_timeout = Some(left);
        }
        tokio::task::block_in_place(|| handle.block_on(work(session)))
    }
}

impl HostCypherExecutor for UniInnerCypherExecutor {
    fn execute_write_cypher(&self, caller: &CallerContext, cypher: &str) -> Result<(), UniError> {
        self.execute_write_cypher_with_params(caller, cypher, &HashMap::new())
    }

    fn execute_write_cypher_with_params(
        &self,
        caller: &CallerContext,
        cypher: &str,
        params: &HashMap<String, Value>,
    ) -> Result<(), UniError> {
        let cypher = cypher.to_owned();
        let params = params.clone();
        self.block_on_session(caller, |session| async move {
            // Errors go back as they are: the caller (`uni.periodic.*`)
            // reports the statement's own variant.
            let tx = session.tx().await?;
            tx.execute_with(&cypher)
                .params(params.iter().map(|(k, v)| (k.as_str(), v.clone())))
                .run()
                .await?;
            tx.commit().await?;
            Ok(())
        })
    }

    fn write_system_record(&self, record: &uni_plugin::host::SystemRecord) -> Result<(), UniError> {
        let record = record.clone();
        self.block_on_session(&CallerContext::system(), |session| async move {
            let tx = session.tx().await?;
            tx.write_system_record(record).await?;
            tx.commit().await?;
            Ok(())
        })
    }

    fn has_authz_policy(&self) -> bool {
        // A dropped instance runs nothing.
        self.inner
            .upgrade()
            .is_none_or(|inner| !inner.plugin_registry.authz_policies().is_empty())
    }

    fn query_read_cypher(
        &self,
        caller: &CallerContext,
        cypher: &str,
        params: &HashMap<String, Value>,
    ) -> Result<QueryRows, UniError> {
        let cypher = cypher.to_owned();
        let params = params.clone();
        self.block_on_session(caller, |session| async move {
            let result = session
                .query_with(&cypher)
                .params(params.iter().map(|(k, v)| (k.as_str(), v.clone())))
                .fetch_all()
                .await?;
            let columns = result.columns().to_vec();
            let rows = result
                .into_rows()
                .into_iter()
                .map(|row| row.values().to_vec())
                .collect();
            Ok(QueryRows { columns, rows })
        })
    }
}
