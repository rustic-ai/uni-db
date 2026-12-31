//! Allow-lists: which resources a capability reaches.
//!
//! An [`AllowList`] is either everything or a list of patterns, and an empty
//! list is nothing. The two are different values, so a list that a computation
//! emptied (two grants with nothing in common, a filter, an omitted manifest
//! field) can never be taken for an unrestricted one.
//!
//! Each kind of resource has its own [`Pattern`] type, because `*` must not
//! mean the same thing in all of them: a secret id is opaque text, a path has
//! segments, and a URL has a scheme, a host, a port and a path
//! ([`UrlPattern`](crate::url_pattern::UrlPattern)). A pattern that does not
//! parse is an error where it is written, never a pattern that matches less or
//! more than its author meant.
//!
//! In manifests, stored grants and the bindings an allow-list is a list of
//! strings: `[]` is nothing and `["**"]` (or `["*"]`) is everything.

// Rust guideline compliant

use std::borrow::Cow;
use std::fmt;

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use smol_str::SmolStr;

/// The spelling of "everything" in the serialized form.
const EVERYTHING: &str = "**";

/// A pattern that does not parse.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("invalid pattern `{pattern}`: {reason}")]
pub struct PatternError {
    pattern: String,
    reason: String,
}

impl PatternError {
    pub(crate) fn new(pattern: &str, reason: impl Into<String>) -> Self {
        Self {
            pattern: pattern.to_owned(),
            reason: reason.into(),
        }
    }

    /// The text that was refused.
    #[must_use]
    pub fn pattern(&self) -> &str {
        &self.pattern
    }

    /// Why it was refused.
    #[must_use]
    pub fn reason(&self) -> &str {
        &self.reason
    }
}

mod sealed {
    pub trait Sealed {}
    impl Sealed for super::IdPattern {}
    impl Sealed for super::PathPattern {}
    impl Sealed for super::ScopePattern {}
    impl Sealed for crate::url_pattern::UrlPattern {}
}

/// One entry of an [`AllowList`].
///
/// Implemented by the pattern types of this crate only: [`AllowList`] relies
/// on [`Self::meet`] never admitting what one of its inputs refuses.
pub trait Pattern: Clone + Eq + Ord + fmt::Debug + sealed::Sealed {
    /// Parses one pattern. `*` and `**` alone are handled by [`AllowList`].
    ///
    /// # Errors
    ///
    /// Returns [`PatternError`] when `text` is not a pattern of this kind.
    fn parse(text: &str) -> Result<Self, PatternError>;

    /// The pattern as it is written.
    fn as_str(&self) -> &str;

    /// A pattern admitting only what both `self` and `other` admit.
    ///
    /// `None` when they have nothing in common, or when what they have in
    /// common is not itself a pattern: the answer may be too narrow, never too
    /// wide.
    fn meet(&self, other: &Self) -> Option<Self>;
}

/// What a capability reaches: everything, or what one of its patterns admits.
///
/// # Examples
///
/// ```
/// use uni_plugin::allow::{AllowList, IdPattern};
///
/// let host = AllowList::<IdPattern>::only(["db/*"])?;
/// let guest = AllowList::only(["mail/*"])?;
/// let common = guest.meet(&host);
/// assert!(common.is_nothing());
/// assert_ne!(common, AllowList::everything());
/// # Ok::<(), uni_plugin::allow::PatternError>(())
/// ```
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct AllowList<P>(Extent<P>);

/// The two shapes, private so that a caller asks what is allowed instead of
/// reading an empty list its own way.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Extent<P> {
    /// What one of these admits, in the order written; empty is nothing.
    Only(Vec<P>),
    /// No restriction.
    Everything,
}

impl<P> Default for AllowList<P> {
    /// Nothing.
    fn default() -> Self {
        Self::nothing()
    }
}

impl<P> AllowList<P> {
    /// Allows nothing.
    #[must_use]
    pub const fn nothing() -> Self {
        Self(Extent::Only(Vec::new()))
    }

    /// Allows everything of this kind.
    #[must_use]
    pub const fn everything() -> Self {
        Self(Extent::Everything)
    }

    /// Whether nothing is allowed.
    #[must_use]
    pub fn is_nothing(&self) -> bool {
        matches!(&self.0, Extent::Only(patterns) if patterns.is_empty())
    }

    /// Whether everything is allowed.
    #[must_use]
    pub fn is_everything(&self) -> bool {
        matches!(self.0, Extent::Everything)
    }

    /// Whether everything is allowed, or a pattern satisfies `admits`.
    pub(crate) fn admits(&self, admits: impl FnMut(&P) -> bool) -> bool {
        match &self.0 {
            Extent::Everything => true,
            Extent::Only(patterns) => patterns.iter().any(admits),
        }
    }
}

impl<P: Pattern> AllowList<P> {
    /// Allows what one of `patterns` admits; no pattern allows nothing.
    ///
    /// `*` or `**` alone is everything, and makes the other patterns moot.
    ///
    /// # Errors
    ///
    /// Returns [`PatternError`] for the first pattern that does not parse,
    /// also when another one is `**`.
    pub fn only<I>(patterns: I) -> Result<Self, PatternError>
    where
        I: IntoIterator,
        I::Item: AsRef<str>,
    {
        let mut everything = false;
        let mut parsed = Vec::new();
        for text in patterns {
            match text.as_ref() {
                "*" | EVERYTHING => everything = true,
                text => parsed.push(P::parse(text)?),
            }
        }
        Ok(if everything {
            Self::everything()
        } else {
            Self(Extent::Only(parsed))
        })
    }

    /// Allows only what both `self` and `other` allow.
    #[must_use]
    pub fn meet(&self, other: &Self) -> Self {
        let (a, b) = match (&self.0, &other.0) {
            (Extent::Everything, _) => return other.clone(),
            (_, Extent::Everything) => return self.clone(),
            (Extent::Only(a), Extent::Only(b)) => (a, b),
        };
        let mut common: Vec<P> = Vec::new();
        for pattern in a.iter().flat_map(|p| b.iter().filter_map(|q| p.meet(q))) {
            if !common.contains(&pattern) {
                common.push(pattern);
            }
        }
        Self(Extent::Only(common))
    }

    /// Allows what `self` or `other` allows.
    #[must_use]
    pub(crate) fn join(mut self, other: &Self) -> Self {
        match (&mut self.0, &other.0) {
            (Extent::Everything, _) | (_, Extent::Everything) => Self::everything(),
            (Extent::Only(a), Extent::Only(b)) => {
                a.extend(b.iter().cloned());
                self
            }
        }
    }

    /// The list as it is serialized; `**` stands for everything.
    #[must_use]
    pub fn to_strings(&self) -> Vec<&str> {
        match &self.0 {
            Extent::Everything => vec![EVERYTHING],
            Extent::Only(patterns) => patterns.iter().map(P::as_str).collect(),
        }
    }
}

impl AllowList<ScopePattern> {
    /// Whether the label or edge type `name` is allowed.
    #[must_use]
    pub fn admits_name(&self, name: &str) -> bool {
        self.admits(|scope| scope.admits(name))
    }
}

impl<P: Pattern> fmt::Debug for AllowList<P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.to_strings().fmt(f)
    }
}

impl<P: Pattern> Serialize for AllowList<P> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.to_strings().serialize(serializer)
    }
}

impl<'de, P: Pattern> Deserialize<'de> for AllowList<P> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let patterns = Vec::<String>::deserialize(deserializer)?;
        Self::only(patterns).map_err(serde::de::Error::custom)
    }
}

/// Text where `*` stands for any run of characters, as in `prod-*`.
///
/// Used for one unit (an id, a path segment, a host label); what a unit is,
/// and so what `*` cannot cross, is up to the pattern that holds the glob.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Glob(SmolStr);

impl Glob {
    pub(crate) fn new(text: impl Into<SmolStr>) -> Self {
        Self(text.into())
    }

    pub(crate) fn as_str(&self) -> &str {
        &self.0
    }

    pub(crate) fn has_wildcard(&self) -> bool {
        self.0.contains('*')
    }

    /// Whether the whole of `text` matches.
    pub(crate) fn matches(&self, text: &str) -> bool {
        let (pattern, text) = (self.0.as_bytes(), text.as_bytes());
        let (mut p, mut t) = (0, 0);
        // Where to resume when a literal run fails: after the last `*`, and
        // the first byte that `*` has not swallowed yet.
        let mut resume: Option<(usize, usize)> = None;
        while t < text.len() {
            if pattern.get(p) == Some(&b'*') {
                p += 1;
                resume = Some((p, t));
            } else if pattern.get(p) == Some(&text[t]) {
                p += 1;
                t += 1;
            } else if let Some((after, swallowed)) = resume {
                p = after;
                t = swallowed + 1;
                resume = Some((after, t));
            } else {
                return false;
            }
        }
        pattern[p..].iter().all(|b| *b == b'*')
    }

    /// The narrower of two globs, when one covers the other.
    ///
    /// A literal character never equals `*`, so a glob that matches the *text*
    /// of another absorbs each of its `*` with one of its own, and matches
    /// everything the other matches.
    pub(crate) fn meet(&self, other: &Self) -> Option<Self> {
        if self.matches(&other.0) {
            Some(other.clone())
        } else if other.matches(&self.0) {
            Some(self.clone())
        } else {
            None
        }
    }
}

/// An identifier pattern: opaque text where `*` matches any run.
///
/// For KMS key ids, secret ids and configuration keys. `/` and `.` mean
/// nothing here, so `*` crosses them.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct IdPattern(Glob);

impl IdPattern {
    /// Whether `id` is admitted.
    #[must_use]
    pub fn admits(&self, id: &str) -> bool {
        self.0.matches(id)
    }
}

impl Pattern for IdPattern {
    fn parse(text: &str) -> Result<Self, PatternError> {
        if text.is_empty() {
            return Err(PatternError::new(text, "an id pattern cannot be empty"));
        }
        Ok(Self(Glob::new(text)))
    }

    fn as_str(&self) -> &str {
        self.0.as_str()
    }

    fn meet(&self, other: &Self) -> Option<Self> {
        self.0.meet(&other.0).map(Self)
    }
}

/// A label / edge-type scope: a name prefix, optionally written with a final
/// `*`.
///
/// `Person` and `Person*` both admit `Person` and `PersonKnows`. Names are
/// compared as they are declared, case included.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ScopePattern(SmolStr);

impl ScopePattern {
    fn prefix(&self) -> &str {
        self.0.strip_suffix('*').unwrap_or(&self.0)
    }

    /// Whether the label or edge type `name` is admitted.
    #[must_use]
    pub fn admits(&self, name: &str) -> bool {
        name.starts_with(self.prefix())
    }
}

impl Pattern for ScopePattern {
    fn parse(text: &str) -> Result<Self, PatternError> {
        let prefix = text.strip_suffix('*').unwrap_or(text);
        if prefix.is_empty() {
            return Err(PatternError::new(
                text,
                "a scope is a non-empty name prefix; write `**` for every label and edge type",
            ));
        }
        if prefix.contains('*') {
            return Err(PatternError::new(
                text,
                "`*` is allowed only at the end of a scope",
            ));
        }
        Ok(Self(text.into()))
    }

    fn as_str(&self) -> &str {
        &self.0
    }

    fn meet(&self, other: &Self) -> Option<Self> {
        if other.admits(self.prefix()) {
            Some(self.clone())
        } else if self.admits(other.prefix()) {
            Some(other.clone())
        } else {
            None
        }
    }
}

/// Segments of a path, each a [`Glob`], and whether more may follow.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Segments {
    globs: Vec<Glob>,
    /// Ended by `**`: one or more further segments.
    open: bool,
}

impl Segments {
    /// Splits `segments` and takes a final `**` off.
    ///
    /// # Errors
    ///
    /// Returns why the segments are not a pattern: `**` before the end or
    /// inside a segment.
    pub(crate) fn parse<'a>(segments: impl Iterator<Item = &'a str>) -> Result<Self, &'static str> {
        let mut globs: Vec<Glob> = segments.map(Glob::new).collect();
        let open = globs.last().is_some_and(|g| g.as_str() == EVERYTHING);
        if open {
            globs.pop();
        }
        if globs.iter().any(|g| g.as_str().contains(EVERYTHING)) {
            return Err("`**` is allowed only as the whole last segment");
        }
        Ok(Self { globs, open })
    }

    pub(crate) fn globs(&self) -> &[Glob] {
        &self.globs
    }

    /// Whether `segments` match one by one under `matches`.
    pub(crate) fn admits(&self, segments: &[&str], matches: impl Fn(&Glob, &str) -> bool) -> bool {
        let long_enough = if self.open {
            segments.len() > self.globs.len()
        } else {
            segments.len() == self.globs.len()
        };
        long_enough
            && self
                .globs
                .iter()
                .zip(segments)
                .all(|(glob, segment)| matches(glob, segment))
    }

    /// Segments only both admit, comparing pairs with `meet`.
    pub(crate) fn meet(
        &self,
        other: &Self,
        meet: impl Fn(&Glob, &Glob) -> Option<Glob>,
    ) -> Option<Self> {
        let (short, long) = if self.globs.len() <= other.globs.len() {
            (self, other)
        } else {
            (other, self)
        };
        // The shorter one covers the rest of the longer one only through `**`,
        // which stands for at least one segment.
        let covered = if long.globs.len() == short.globs.len() {
            short.open == long.open
        } else {
            short.open
        };
        if !covered {
            return None;
        }
        let mut globs = short
            .globs
            .iter()
            .zip(&long.globs)
            .map(|(a, b)| meet(a, b))
            .collect::<Option<Vec<_>>>()?;
        globs.extend_from_slice(&long.globs[short.globs.len()..]);
        Some(Self {
            globs,
            open: long.open,
        })
    }
}

impl fmt::Display for Segments {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for glob in &self.globs {
            write!(f, "/{}", glob.as_str())?;
        }
        if self.open {
            write!(f, "/{EVERYTHING}")?;
        }
        Ok(())
    }
}

/// An absolute file path pattern, matched segment by segment.
///
/// `*` stands for any run of characters inside one segment (`/data/*.csv`) and
/// a final `**` for one or more further segments (`/data/**`). `.` and `..`
/// segments and doubled separators are refused: a pattern names a place, not a
/// way to it.
///
/// A pattern for Windows starts with a drive: `C:/data/**` or `C:\data\**`. It
/// is read alike everywhere, and admits nothing where there are no drives. Case
/// matters but for the letter of the drive, so write a path as it is stored.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct PathPattern {
    text: SmolStr,
    /// The letter of the drive, in upper case.
    drive: Option<char>,
    segments: Segments,
}

impl PathPattern {
    /// Whether `path` is admitted.
    ///
    /// `path` must be resolved: absolute, without `.`, `..` or links. Anything
    /// else, and a path that is not UTF-8, is refused.
    #[must_use]
    pub fn admits(&self, path: &std::path::Path) -> bool {
        use std::path::{Component, Prefix};
        let mut components = path.components().peekable();
        let drive = components.next_if(|c| matches!(c, Component::Prefix(_)));
        let drive = match drive {
            None => None,
            Some(Component::Prefix(prefix)) => match prefix.kind() {
                Prefix::Disk(letter) | Prefix::VerbatimDisk(letter) => {
                    Some(char::from(letter).to_ascii_uppercase())
                }
                // A share of another machine, or a device.
                _ => return false,
            },
            Some(_) => return false,
        };
        if drive != self.drive || components.next() != Some(Component::RootDir) {
            return false;
        }
        let segments = components
            .map(|c| match c {
                Component::Normal(name) => name.to_str(),
                _ => None,
            })
            .collect::<Option<Vec<_>>>();
        segments.is_some_and(|s| self.segments.admits(&s, Glob::matches))
    }
}

impl Pattern for PathPattern {
    fn parse(text: &str) -> Result<Self, PatternError> {
        let refuse = |reason: &str| PatternError::new(text, reason);
        let (drive, path) = split_drive(text);
        let path = if drive.is_some() {
            Cow::Owned(path.replace('\\', "/"))
        } else {
            Cow::Borrowed(path)
        };
        let rest = path
            .strip_prefix('/')
            .ok_or_else(|| refuse("a path pattern must be absolute"))?;
        if text.contains('\0') {
            return Err(refuse("a path cannot contain NUL"));
        }
        let segments = Segments::parse(rest.split('/')).map_err(refuse)?;
        for glob in segments.globs() {
            match glob.as_str() {
                "" => return Err(refuse("a path segment is empty")),
                "." | ".." => return Err(refuse("`.` and `..` are not allowed")),
                name if drive.is_some() && name.contains(':') => {
                    return Err(refuse("a name on a drive cannot contain `:`"));
                }
                _ => {}
            }
        }
        Ok(Self {
            text: written(drive, &path).into(),
            drive,
            segments,
        })
    }

    fn as_str(&self) -> &str {
        &self.text
    }

    fn meet(&self, other: &Self) -> Option<Self> {
        if self.drive != other.drive {
            return None;
        }
        let segments = self.segments.meet(&other.segments, Glob::meet)?;
        Some(Self {
            text: written(self.drive, &segments.to_string()).into(),
            drive: self.drive,
            segments,
        })
    }
}

/// The letter of the drive that `text` starts with, in upper case, and the rest.
///
/// A resolved path of Windows has `\\\\?\\` before its drive.
fn split_drive(text: &str) -> (Option<char>, &str) {
    let mut chars = text.strip_prefix(r"\\?\").unwrap_or(text).chars();
    match (chars.next(), chars.next()) {
        (Some(letter), Some(':')) if letter.is_ascii_alphabetic() => {
            (Some(letter.to_ascii_uppercase()), chars.as_str())
        }
        _ => (None, text),
    }
}

/// `path` behind its drive, if it has one.
fn written(drive: Option<char>, path: &str) -> String {
    match drive {
        Some(letter) => format!("{letter}:{path}"),
        None => path.to_owned(),
    }
}
