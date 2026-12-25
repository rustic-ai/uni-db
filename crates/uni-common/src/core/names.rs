// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Names of the catalog in messages, above all those that differ only in case.
//!
//! Case matters in labels and relationship types: `paper` is not `Paper`.
//! A lookup never ignores it ([`Schema::resolve_label`]); an error or warning
//! about an unknown name asks whether the known one was meant.
//!
//! A hint shows a name of the catalog, which an authorization policy may bar
//! the caller from. Each entry point installs what its caller may be shown
//! ([`scope`], [`unjudged`]). Where nothing is installed there is no hint: work
//! moved to another task loses the scope, and must not show more for it.
//!
//! [`Schema::resolve_label`]: crate::core::schema::Schema::resolve_label

// Rust guideline compliant

use std::fmt;
use std::future::Future;
use std::sync::Arc;

/// What a name stands for.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub enum NameKind {
    /// A label.
    Label,
    /// A relationship type.
    EdgeType,
}

impl fmt::Display for NameKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Label => "label",
            Self::EdgeType => "relationship type",
        })
    }
}

/// Which names of the catalog the caller may be shown in a hint.
#[derive(Clone)]
pub struct MayShow(Option<Decide>);

type Decide = Arc<dyn Fn(NameKind, &str) -> bool + Send + Sync>;

impl MayShow {
    /// Shows every name.
    #[must_use]
    pub fn all() -> Self {
        Self(None)
    }

    /// Shows the names `decide` returns `true` for.
    pub fn only(decide: impl Fn(NameKind, &str) -> bool + Send + Sync + 'static) -> Self {
        Self(Some(Arc::new(decide)))
    }

    fn shows(&self, kind: NameKind, name: &str) -> bool {
        self.0.as_ref().is_none_or(|decide| decide(kind, name))
    }
}

impl fmt::Debug for MayShow {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MayShow")
            .field("all", &self.0.is_none())
            .finish()
    }
}

tokio::task_local! {
    static MAY_SHOW: MayShow;
}

/// Runs `fut` with hints kept to what `may_show` lets through.
pub fn scope<F: Future>(
    may_show: MayShow,
    fut: F,
) -> tokio::task::futures::TaskLocalFuture<MayShow, F> {
    MAY_SHOW.scope(may_show, fut)
}

/// [`scope`] for synchronous work.
pub fn sync_scope<R>(may_show: MayShow, f: impl FnOnce() -> R) -> R {
    MAY_SHOW.sync_scope(may_show, f)
}

/// Runs `fut`, an operation of the database handle itself, which no policy
/// judges, with every hint shown; inside a [`scope`] it keeps to that one.
pub fn unjudged<F: Future>(fut: F) -> tokio::task::futures::TaskLocalFuture<MayShow, F> {
    let may_show = MAY_SHOW
        .try_with(Clone::clone)
        .unwrap_or_else(|_| MayShow::all());
    MAY_SHOW.scope(may_show, fut)
}

/// Whether the caller may be shown `name`; never outside a scope.
#[must_use]
pub fn may_show(kind: NameKind, name: &str) -> bool {
    MAY_SHOW
        .try_with(|may_show| may_show.shows(kind, name))
        .unwrap_or(false)
}

/// The first of `known`, in order, that differs from `name` only in case and
/// that the caller may be shown.
#[must_use]
pub fn in_other_case<'a>(
    kind: NameKind,
    name: &str,
    known: impl Iterator<Item = &'a str>,
) -> Option<&'a str> {
    known
        .filter(|other| *other != name && same_but_for_case(name, other))
        .filter(|other| may_show(kind, other))
        .min()
}

fn same_but_for_case(a: &str, b: &str) -> bool {
    if a.is_ascii() && b.is_ascii() {
        return a.eq_ignore_ascii_case(b);
    }
    a.to_lowercase() == b.to_lowercase()
}

/// The end of a message about an unknown name: whether `known` was meant, or
/// nothing.
///
/// # Examples
///
/// ```
/// use uni_common::core::names::did_you_mean;
///
/// assert_eq!(did_you_mean(Some("Paper")), "; did you mean `Paper`?");
/// assert_eq!(did_you_mean(None), "");
/// ```
#[must_use]
pub fn did_you_mean(known: Option<&str>) -> String {
    known.map_or_else(String::new, |known| format!("; did you mean `{known}`?"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hint(name: &str, known: &[&'static str]) -> Option<&'static str> {
        sync_scope(MayShow::all(), || {
            in_other_case(NameKind::Label, name, known.iter().copied())
        })
    }

    #[test]
    fn only_a_difference_in_case_is_a_hint() {
        assert_eq!(hint("paper", &["Author", "Paper"]), Some("Paper"));
        assert_eq!(hint("caf\u{c9}", &["Caf\u{e9}"]), Some("Caf\u{e9}"));
        assert_eq!(hint("paper", &["Papers", "Pap er"]), None);
        assert_eq!(hint("paper", &["paper"]), None);
        assert_eq!(hint("pAPER", &["paper", "Paper"]), Some("Paper"));
    }

    #[test]
    fn a_name_the_caller_may_not_see_is_no_hint() {
        let hint = |kind, name: &str, known: &'static [&'static str]| {
            in_other_case(kind, name, known.iter().copied())
        };
        let may_show = MayShow::only(|kind, name| kind == NameKind::Label && name != "Secret");
        sync_scope(may_show, || {
            assert_eq!(hint(NameKind::Label, "secret", &["Secret"]), None);
            assert_eq!(
                hint(NameKind::Label, "secret", &["Secret", "sECRET"]),
                Some("sECRET")
            );
            assert_eq!(hint(NameKind::EdgeType, "doc", &["Doc"]), None);
        });
    }

    #[test]
    fn there_is_no_hint_outside_a_scope() {
        assert_eq!(
            in_other_case(NameKind::Label, "paper", ["Paper"].into_iter()),
            None
        );
    }

    #[tokio::test]
    async fn an_unjudged_operation_keeps_to_the_scope_it_runs_in() {
        let hint = || async { in_other_case(NameKind::Label, "secret", ["Secret"].into_iter()) };
        assert_eq!(unjudged(hint()).await, Some("Secret"));
        let barred = scope(MayShow::only(|_, _| false), async {
            unjudged(hint()).await
        });
        assert_eq!(barred.await, None);
    }
}
