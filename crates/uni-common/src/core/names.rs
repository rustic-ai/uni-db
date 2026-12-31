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

use std::borrow::Cow;
use std::fmt;
use std::future::Future;
use std::sync::Arc;

use crate::api::error::UniError;
use crate::statement_limits;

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

/// What the caller may be shown, to [`scope`] a task it starts with; `None`
/// outside a scope.
#[must_use]
pub fn current() -> Option<MayShow> {
    MAY_SHOW.try_with(Clone::clone).ok()
}

/// [`scope`] for synchronous work.
pub fn sync_scope<R>(may_show: MayShow, f: impl FnOnce() -> R) -> R {
    MAY_SHOW.sync_scope(may_show, f)
}

/// Runs `fut`, an operation of the database handle itself, which no policy
/// judges, with every hint shown; inside a [`scope`] it keeps to that one.
pub fn unjudged<F: Future>(fut: F) -> tokio::task::futures::TaskLocalFuture<MayShow, F> {
    MAY_SHOW.scope(current().unwrap_or_else(MayShow::all), fut)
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

/// What stands for a `.` in the name of a variable inside a plan.
const DOT: char = '\u{1}';

/// The name a plan has for the variable written as `name`.
///
/// The property `b` of the variable `a` is the column `a.b`, and a variable can
/// be called `` `a.b` ``. So no variable of a plan has a `.` in its name: it
/// is written as a control character, that one itself as two. Any other name
/// stays as it is. [`as_written`] leads back.
///
/// # Examples
///
/// ```
/// use uni_common::core::names::{as_written, in_plan};
///
/// assert_eq!(in_plan("paper"), "paper");
/// assert_eq!(in_plan("a.id"), "a\u{1}0id");
/// assert_eq!(as_written("a\u{1}0id"), "a.id");
/// ```
#[must_use]
pub fn in_plan(name: &str) -> Cow<'_, str> {
    if !name.contains(['.', DOT]) {
        return name.into();
    }
    name.replace(DOT, "\u{1}1").replace('.', "\u{1}0").into()
}

/// What the name of a computed column starts with; no [`in_plan`] name does.
const COMPUTED: &str = "\u{1}2";

/// The name a plan has for the column that holds the value of an expression.
///
/// `text` identifies the expression. A variable can be called `` `count(*)` ``
/// and a property `x + 1`, so the name also says that it is of neither.
///
/// # Examples
///
/// ```
/// use uni_common::core::names::{as_written, computed_column, in_plan};
///
/// assert_ne!(computed_column("count(*)"), in_plan("count(*)"));
/// assert_eq!(as_written(&computed_column("count(*)")), "count(*)");
/// ```
#[must_use]
pub fn computed_column(text: &str) -> String {
    format!("{COMPUTED}{text}")
}

/// `text`, a name from a plan or a message about one, with every variable
/// called as in the statement.
#[must_use]
pub fn as_written(text: &str) -> Cow<'_, str> {
    if !text.contains(DOT) {
        return text.into();
    }
    text.replace(COMPUTED, "")
        .replace("\u{1}0", ".")
        .replace("\u{1}1", "\u{1}")
        .into()
}

/// The indented `Debug` text of a plan, with every variable called as in the
/// statement.
///
/// Indented text passes through one adapter per level, so a deep plan takes
/// long to write; the running statement's deadline stops that too.
///
/// # Errors
///
/// [`UniError::Timeout`] or [`UniError::Cancelled`] when the statement must
/// stop.
pub fn plan_as_written(plan: &impl fmt::Debug) -> Result<String, UniError> {
    let mut out = Interruptible::default();
    if fmt::write(&mut out, format_args!("{plan:#?}")).is_err() {
        return Err(out.stopped.unwrap_or_else(|| {
            UniError::Internal(anyhow::anyhow!("a plan could not be written as text"))
        }));
    }
    let text = out.text;
    // `Debug` writes the control character as an escape.
    if !text.contains("\\u{1}") {
        return Ok(text);
    }
    Ok(text
        .replace("\\u{1}2", "")
        .replace("\\u{1}0", ".")
        .replace("\\u{1}1", "\\u{1}"))
}

/// Text that stops growing once the running statement must stop.
#[derive(Default)]
struct Interruptible {
    text: String,
    writes: usize,
    stopped: Option<UniError>,
}

impl fmt::Write for Interruptible {
    fn write_str(&mut self, part: &str) -> fmt::Result {
        const WRITES_PER_CHECK: usize = 1024;
        if self.writes.is_multiple_of(WRITES_PER_CHECK)
            && let Err(stop) = statement_limits::check()
        {
            self.stopped = Some(stop);
            return Err(fmt::Error);
        }
        self.writes += 1;
        self.text.push_str(part);
        Ok(())
    }
}

/// What an [`escaped`] name starts with.
const ESCAPED: &str = "x-";

/// Whether a file can be called `name`, on every store and through every URL.
///
/// Whitespace, control characters and `/ \ ? : * < > | "` are what it cannot
/// hold. It cannot end with a dot, which Windows drops, nor be the name of a
/// Windows device, with or without an extension.
///
/// # Examples
///
/// ```
/// use uni_common::core::names::is_file_safe;
///
/// assert!(is_file_safe("Paper") && is_file_safe("Caf\u{e9}") && is_file_safe("v1.2"));
/// assert!(!is_file_safe("is:a") && !is_file_safe("etc.") && !is_file_safe("Con"));
/// ```
#[must_use]
pub fn is_file_safe(name: &str) -> bool {
    let reserved = |c| matches!(c, ':' | '*' | '<' | '>' | '|' | '"');
    was_file_safe(name) && !name.contains(reserved) && !name.ends_with('.') && !is_device(name)
}

/// What [`is_file_safe`] was up to 7.1.0, when it did not think of Windows.
///
/// Files that got their names by it are still there.
#[must_use]
pub fn was_file_safe(name: &str) -> bool {
    !name.contains(|c: char| c.is_control() || c.is_whitespace() || matches!(c, '/' | '\\' | '?'))
}

/// Whether Windows takes `name` for a device: `con`, `nul.txt`, `COM1`.
fn is_device(name: &str) -> bool {
    let stem = name.split('.').next().unwrap_or(name).to_lowercase();
    match stem.as_str() {
        "con" | "prn" | "aux" | "nul" | "conin$" | "conout$" => true,
        port => ["com", "lpt"]
            .iter()
            .filter_map(|kind| port.strip_prefix(kind))
            .any(|number| {
                matches!(
                    number,
                    "0" | "1"
                        | "2"
                        | "3"
                        | "4"
                        | "5"
                        | "6"
                        | "7"
                        | "8"
                        | "9"
                        | "\u{b9}"
                        | "\u{b2}"
                        | "\u{b3}"
                )
            }),
    }
}

/// `name` in letters, digits, `_` and `-` of ASCII only, behind an `x-`.
///
/// Every other character, `-` among them, is written as `-<hex>-`, so
/// [`unescaped`] leads back to `name` and no two names become one.
///
/// # Examples
///
/// ```
/// use uni_common::core::names::{escaped, unescaped};
///
/// assert_eq!(escaped("a b-c"), "x-a-20-b-2d-c");
/// assert_eq!(unescaped("x-a-20-b-2d-c").as_deref(), Some("a b-c"));
/// assert_eq!(unescaped("x-ray"), Some("ray".to_owned()));
/// assert_eq!(unescaped("x-a-b"), None);
/// ```
#[must_use]
pub fn escaped(name: &str) -> String {
    let mut out = ESCAPED.to_owned();
    for c in name.chars() {
        if c.is_ascii_alphanumeric() || c == '_' {
            out.push(c);
        } else {
            out.push_str(&format!("-{:x}-", u32::from(c)));
        }
    }
    out
}

/// The name that [`escaped`] writes as `text`, if there is one.
#[must_use]
pub fn unescaped(text: &str) -> Option<String> {
    let mut out = String::new();
    // Every other part is the code of a character.
    for (i, part) in text.strip_prefix(ESCAPED)?.split('-').enumerate() {
        if i % 2 == 0 {
            out.push_str(part);
        } else {
            out.push(char::from_u32(u32::from_str_radix(part, 16).ok()?)?);
        }
    }
    (escaped(&out) == text).then_some(out)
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
    fn a_variable_of_a_plan_has_no_dot_and_leads_back_to_its_name() {
        let mut seen = std::collections::HashSet::new();
        for name in [
            "a",
            "a.b",
            "a\u{1}b",
            "a\u{1}0b",
            "a.\u{1}.b",
            ".",
            "a\u{1}1b",
        ] {
            let inside = in_plan(name);
            assert!(!inside.contains('.'), "{name:?}");
            assert_eq!(as_written(&inside), name);
            assert!(seen.insert(inside.into_owned()), "{name:?}");
        }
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
