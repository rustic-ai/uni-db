// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Labels and edge types whose rows come from outside the graph.
//!
//! A plugin can serve a name the graph does not declare: a catalog provider, or
//! a replacement scan. Reads of the name go to the plugin's table, so a row the
//! graph stored under it would never be read. Every write that takes a label or
//! an edge type asks [`refuse_claimed`] first; no route decides on its own.
//! The plugin registry implements [`NameClaims`], which this crate cannot see.

// Rust guideline compliant

use std::collections::HashSet;
use std::fmt::Debug;
use std::sync::{Arc, Mutex, PoisonError};

use crate::api::error::UniError;
use crate::core::names::NameKind;
use crate::core::schema::Schema;

/// Knows which undeclared names a plugin serves.
pub trait NameClaims: Debug + Send + Sync {
    /// Whether a plugin serves the label or edge type `name`.
    ///
    /// Asks the providers themselves, so it finds a name no query has read yet.
    /// A provider may be remote: ask through [`refuse_claimed`], which asks once
    /// per name.
    fn claims(&self, kind: NameKind, name: &str) -> bool;
}

/// The names one statement has found to be the graph's to write.
///
/// Clones share what they found: a statement plans its subqueries, some of them
/// once per row, with clones of its own.
#[derive(Clone, Debug, Default)]
pub struct FreeNames(Arc<Mutex<HashSet<(NameKind, String)>>>);

impl FreeNames {
    fn contains(&self, kind: NameKind, name: &str) -> bool {
        let free = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        free.contains(&(kind, name.to_owned()))
    }

    fn insert(&self, kind: NameKind, name: &str) {
        let mut free = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        free.insert((kind, name.to_owned()));
    }
}

/// Refuses a write that names a label or edge type a plugin serves.
///
/// A name `schema` declares is the graph's own, as it is for reads, and is not
/// asked about. Neither is one in `free`, where the names found free are kept.
/// `op` says what was attempted, up to the name: `"CREATE on"`.
///
/// # Errors
///
/// [`read_only_name`] for the first name that is claimed.
///
/// # Examples
///
/// ```
/// use uni_common::Schema;
/// use uni_common::core::name_claims::{FreeNames, NameClaims, refuse_claimed};
/// use uni_common::core::names::NameKind;
///
/// #[derive(Debug)]
/// struct Outside;
/// impl NameClaims for Outside {
///     fn claims(&self, kind: NameKind, name: &str) -> bool {
///         kind == NameKind::Label && name == "Outside"
///     }
/// }
///
/// let check = |name| {
///     let names = [(NameKind::Label, name)];
///     refuse_claimed(&Schema::default(), &Outside, names, "CREATE on", &FreeNames::default())
/// };
/// assert!(check("Person").is_ok());
/// assert!(check("Outside").is_err());
/// ```
pub fn refuse_claimed<'n>(
    schema: &Schema,
    claims: &dyn NameClaims,
    names: impl IntoIterator<Item = (NameKind, &'n str)>,
    op: &str,
    free: &FreeNames,
) -> Result<(), UniError> {
    for (kind, name) in names {
        let declared = match kind {
            NameKind::Label => schema.resolve_label(name).is_some(),
            NameKind::EdgeType => schema.resolve_edge_type(name).is_some(),
        };
        if declared || free.contains(kind, name) {
            continue;
        }
        if claims.claims(kind, name) {
            return Err(read_only_name(kind, name, op));
        }
        free.insert(kind, name);
    }
    Ok(())
}

/// The error of a write that names a label or edge type a plugin serves.
///
/// `op` is as for [`refuse_claimed`].
#[must_use]
pub fn read_only_name(kind: NameKind, name: &str, op: &str) -> UniError {
    let (arg, what) = match kind {
        NameKind::Label => ("label", "label"),
        NameKind::EdgeType => ("edge_type", "edge type"),
    };
    UniError::InvalidArgument {
        arg: arg.to_owned(),
        message: format!(
            "Cannot {op} virtual (catalog-resolved) {what} `{name}` — virtual {what}s are \
             read-only; write back via the originating catalog instead"
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// Claims the label `Out` and the edge type `OUT`; counts the questions.
    #[derive(Debug, Default)]
    struct Counting(AtomicUsize);

    impl NameClaims for Counting {
        fn claims(&self, kind: NameKind, name: &str) -> bool {
            self.0.fetch_add(1, Ordering::Relaxed);
            matches!(
                (kind, name),
                (NameKind::Label, "Out") | (NameKind::EdgeType, "OUT")
            )
        }
    }

    #[test]
    fn a_claimed_name_is_refused_as_its_own_kind_only() {
        let claims = Counting::default();
        let check = |kind, name| {
            let free = FreeNames::default();
            refuse_claimed(&Schema::default(), &claims, [(kind, name)], "SET", &free)
        };
        assert!(check(NameKind::Label, "Out").is_err());
        assert!(check(NameKind::EdgeType, "OUT").is_err());
        assert!(check(NameKind::Label, "OUT").is_ok());
        assert!(check(NameKind::EdgeType, "Out").is_ok());
    }

    #[test]
    fn a_free_name_is_asked_about_once_by_all_clones() {
        let claims = Counting::default();
        let free = FreeNames::default();
        for _ in 0..3 {
            let names = [(NameKind::Label, "A"), (NameKind::Label, "A")];
            refuse_claimed(&Schema::default(), &claims, names, "SET", &free.clone())
                .expect("nobody claims A");
        }
        assert_eq!(claims.0.load(Ordering::Relaxed), 1);
    }
}
