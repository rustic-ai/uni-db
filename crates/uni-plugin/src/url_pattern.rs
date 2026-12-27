//! Which URLs a `Network` grant reaches.
//!
//! A URL is parsed once, by the parser the HTTP client uses, and its scheme,
//! host, port and path are matched separately. The result is a
//! [`PermittedUrl`], the only form in which the HTTP egress accepts a URL, so
//! what was checked and what is requested are the same value.
//!
//! # Pattern syntax
//!
//! ```text
//! scheme://host[:port][/path]
//! ```
//!
//! | Part | Accepted | Meaning |
//! |------|----------|---------|
//! | scheme | `http`, `https` | that scheme only |
//! | host | `api.example.com`, `10.0.0.1`, `[::1]` | that host |
//! | | `*.example.com`, `api-*.example.com` | `*` stays inside one label |
//! | | `**.example.com` | one or more labels in front, not `example.com` itself |
//! | | `**` | any host, addresses included |
//! | port | absent | the scheme's default port |
//! | | `:8443`, `:*` | that port, any port |
//! | path | absent | `/` only |
//! | | `/v1/*/items` | `*` stays inside one segment |
//! | | `/v1/**` | anything below `/v1/`, not `/v1` itself |
//!
//! `**` alone is every `http` and `https` URL. The query is not matched, and a
//! fragment is never sent. User names and passwords are refused in patterns
//! and in URLs.
//!
//! # What is compared
//!
//! Hosts compare after the client's normalization (case, internationalized
//! names, and every spelling of an IPv4 address), with one final dot dropped.
//! Paths compare after resolving `.` and `..` and decoding escapes that did
//! not need to be escapes. A path that would gain a `..` segment if it were
//! decoded again, by a proxy or by the server, is refused.
//!
//! # What is not checked
//!
//! Names are not resolved. A permitted name whose address is private, or
//! changes between two requests, is still requested. Grant names whose DNS you
//! trust, and block private ranges in the network the process runs in if they
//! must be out of reach. `**` as a host includes private addresses.

// Rust guideline compliant

use std::fmt;

use smol_str::SmolStr;
use url::{Host, Url};

use crate::allow::{Glob, Pattern, PatternError, Segments};

/// A URL that a `Network` grant admits, normalized.
///
/// Built only by [`CapabilitySet::permit_url`](crate::CapabilitySet::permit_url).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PermittedUrl(Url);

impl PermittedUrl {
    /// The URL to request.
    #[must_use]
    pub fn as_url(&self) -> &Url {
        &self.0
    }

    /// The URL to request, as text.
    #[must_use]
    pub fn as_str(&self) -> &str {
        self.0.as_str()
    }
}

impl fmt::Display for PermittedUrl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// Why a URL was not permitted.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum UrlRefusal {
    /// No granted pattern admits it.
    #[error("not in granted Network allow-list")]
    NotGranted,
    /// It can be admitted by no pattern.
    #[error("not in granted Network allow-list: {0}")]
    Unacceptable(String),
}

/// A URL in the form patterns are compared with.
#[derive(Debug)]
pub(crate) struct Target {
    url: Url,
    port: u16,
    /// Normalized path segments; a path always has at least one.
    path: Vec<String>,
}

impl Target {
    /// Parses and normalizes `text`.
    ///
    /// # Errors
    ///
    /// Returns [`UrlRefusal::Unacceptable`] when `text` is not an `http` or
    /// `https` URL, names a user, or has an ambiguous host or path.
    pub(crate) fn parse(text: &str) -> Result<Self, UrlRefusal> {
        let refuse = |reason: &str| UrlRefusal::Unacceptable(reason.to_owned());
        let mut url = Url::parse(text).map_err(|e| UrlRefusal::Unacceptable(e.to_string()))?;
        if !matches!(url.scheme(), "http" | "https") {
            return Err(refuse("the scheme is not http or https"));
        }
        if !url.username().is_empty() || url.password().is_some() {
            return Err(refuse("a user name or password is not allowed"));
        }
        if let Some(Host::Domain(name)) = url.host() {
            let name = normal_name(name).map_err(refuse)?.to_owned();
            url.set_host(Some(&name))
                .map_err(|e| UrlRefusal::Unacceptable(e.to_string()))?;
        }
        url.set_fragment(None);
        let port = url
            .port_or_known_default()
            .ok_or_else(|| refuse("the port is unknown"))?;
        let path = normal_path(url.path()).map_err(refuse)?;
        Ok(Self { url, port, path })
    }

    pub(crate) fn into_permitted(self) -> PermittedUrl {
        PermittedUrl(self.url)
    }
}

/// A domain name without its final dot; the parser has lowercased it.
fn normal_name(name: &str) -> Result<&str, &'static str> {
    let name = name.strip_suffix('.').unwrap_or(name);
    if name.split('.').any(str::is_empty) {
        return Err("the host has an empty label");
    }
    Ok(name)
}

/// The value of two hexadecimal digits.
fn hex_pair(digits: &[u8]) -> Option<u8> {
    let digits = std::str::from_utf8(digits).ok()?;
    if digits.len() != 2 || !digits.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    u8::from_str_radix(digits, 16).ok()
}

/// Decodes every escape once, leaving malformed ones as they are.
fn decode_once(text: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(text.len());
    let mut i = 0;
    while i < text.len() {
        let escaped = (text[i] == b'%')
            .then(|| text.get(i + 1..i + 3).and_then(hex_pair))
            .flatten();
        out.push(escaped.unwrap_or(text[i]));
        i += if escaped.is_some() { 3 } else { 1 };
    }
    out
}

/// Whether decoding `path`, however often, yields a `.` or `..` segment.
///
/// A segment is taken as the servers that disagree with the URL standard take
/// it: `\` separates too, and `;` starts parameters that are cut off.
fn hides_dot_segment(path: &str) -> bool {
    let mut current = path.as_bytes().to_vec();
    loop {
        let dotted = current.split(|b| matches!(b, b'/' | b'\\')).any(|segment| {
            let name = segment.split(|b| *b == b';').next().unwrap_or_default();
            matches!(name, b"." | b"..")
        });
        if dotted {
            return true;
        }
        let decoded = decode_once(&current);
        // Decoding only ever shortens the text, so this ends.
        if decoded.len() == current.len() {
            return false;
        }
        current = decoded;
    }
}

/// Splits a parsed URL's path into segments with one spelling each.
///
/// Escapes of unreserved characters are decoded and the others are written in
/// upper case, which RFC 3986 calls equivalent. Everything else stays escaped:
/// `%2F` is not a separator.
fn normal_path(path: &str) -> Result<Vec<String>, &'static str> {
    if hides_dot_segment(path) {
        return Err("the path hides a `.` or `..` segment");
    }
    let bytes = path.as_bytes();
    let mut out = String::with_capacity(path.len());
    let mut i = 0;
    while i < bytes.len() {
        // The parser leaves a path in ASCII.
        if bytes[i] != b'%' {
            out.push(char::from(bytes[i]));
            i += 1;
            continue;
        }
        let byte = bytes
            .get(i + 1..i + 3)
            .and_then(hex_pair)
            .ok_or("the path has a malformed escape")?;
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            out.push(char::from(byte));
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
        i += 3;
    }
    Ok(out
        .strip_prefix('/')
        .unwrap_or(&out)
        .split('/')
        .map(str::to_owned)
        .collect())
}

/// Whether a normalized segment escapes something a server may split on.
fn has_escaped_separator(segment: &str) -> bool {
    ["%2F", "%5C", "%00"].iter().any(|e| segment.contains(e))
}

/// Matches one path segment. A wildcard admits no escaped separator, which a
/// server may turn into further segments.
fn segment_matches(glob: &Glob, segment: &str) -> bool {
    glob.matches(segment) && !(glob.has_wildcard() && has_escaped_separator(segment))
}

/// The narrower of two segment globs under [`segment_matches`].
fn segment_meet(a: &Glob, b: &Glob) -> Option<Glob> {
    if segment_matches(a, b.as_str()) {
        Some(b.clone())
    } else if segment_matches(b, a.as_str()) {
        Some(a.clone())
    } else {
        None
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Scheme {
    Http,
    Https,
}

impl Scheme {
    fn as_str(self) -> &'static str {
        match self {
            Self::Http => "http",
            Self::Https => "https",
        }
    }

    fn default_port(self) -> u16 {
        match self {
            Self::Http => 80,
            Self::Https => 443,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum HostPattern {
    /// `**`.
    Any,
    /// A name or address, as the parser writes it.
    Exact(SmolStr),
    /// A name with wildcards. Never an address.
    Name {
        /// Whether further labels may stand in front (`**.example.com`).
        deep: bool,
        /// Labels from left to right, each matched on its own.
        labels: Vec<Glob>,
    },
}

impl HostPattern {
    fn parse(text: &str) -> Result<Self, String> {
        if text == "**" {
            return Ok(Self::Any);
        }
        let canonical = |host: &str| -> Result<Url, String> {
            Url::parse(&format!("http://{host}/")).map_err(|e| e.to_string())
        };
        if !text.contains('*') {
            let url = canonical(text)?;
            return Ok(match url.host() {
                Some(Host::Domain(name)) => Self::Exact(normal_name(name)?.into()),
                _ => Self::Exact(url.host_str().ok_or("the host is empty")?.into()),
            });
        }
        let (deep, rest) = match text.strip_prefix("**.") {
            Some(rest) => (true, rest),
            None => (false, text),
        };
        if rest.contains("**") {
            return Err("`**` in a host must be the whole first label".to_owned());
        }
        let rest = rest.strip_suffix('.').unwrap_or(rest);
        let written: Vec<&str> = rest.split('.').collect();
        if written.last().is_some_and(|label| label.contains('*')) {
            return Err("the last label of a host cannot have a wildcard; \
                        write `**` for any host"
                .to_owned());
        }
        // Wildcard labels are replaced by a plain one while the parser
        // normalizes the rest, which also refuses numeric names.
        let mut plain = Vec::with_capacity(written.len());
        for label in &written {
            if !label.contains('*') {
                plain.push(*label);
            } else if label
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'*'))
            {
                plain.push("x");
            } else {
                return Err(format!("`{label}` is not a host label"));
            }
        }
        let url = canonical(&plain.join("."))?;
        let Some(Host::Domain(name)) = url.host() else {
            return Err("an address cannot have a wildcard".to_owned());
        };
        let name = normal_name(name)?;
        let parsed: Vec<&str> = name.split('.').collect();
        if parsed.len() != written.len() {
            return Err("the host changes shape when it is normalized".to_owned());
        }
        let labels = written
            .iter()
            .zip(parsed)
            .map(|(written, parsed)| {
                Glob::new(if written.contains('*') {
                    written.to_ascii_lowercase()
                } else {
                    parsed.to_owned()
                })
            })
            .collect();
        Ok(Self::Name { deep, labels })
    }

    fn admits(&self, url: &Url) -> bool {
        match (self, url.host()) {
            (_, None) => false,
            (Self::Any, Some(_)) => true,
            (Self::Exact(host), Some(_)) => url.host_str() == Some(host),
            (Self::Name { .. }, Some(Host::Domain(name))) => self.admits_name(name),
            (Self::Name { .. }, Some(_)) => false,
        }
    }

    /// Whether the name, or the labels of another pattern, are covered.
    fn admits_name(&self, name: &str) -> bool {
        let Self::Name { deep, labels } = self else {
            return false;
        };
        let name: Vec<&str> = name.split('.').collect();
        let Some(front) = name.len().checked_sub(labels.len()) else {
            return false;
        };
        (if *deep { front > 0 } else { front == 0 })
            && labels.iter().zip(&name[front..]).all(|(g, l)| g.matches(l))
    }

    fn meet(&self, other: &Self) -> Option<Self> {
        match (self, other) {
            (Self::Any, _) => Some(other.clone()),
            (_, Self::Any) => Some(self.clone()),
            (Self::Exact(a), Self::Exact(b)) => (a == b).then(|| self.clone()),
            (Self::Exact(host), name) | (name, Self::Exact(host)) => {
                // An address is not a name, though its text could match one.
                let is_name = matches!(Host::parse(host), Ok(Host::Domain(_)));
                (is_name && name.admits_name(host)).then(|| Self::Exact(host.clone()))
            }
            (
                Self::Name {
                    deep: da,
                    labels: a,
                },
                Self::Name {
                    deep: db,
                    labels: b,
                },
            ) => {
                let (short_deep, short, long_deep, long) = if a.len() <= b.len() {
                    (*da, a, *db, b)
                } else {
                    (*db, b, *da, a)
                };
                let extra = long.len() - short.len();
                let covered = if extra == 0 {
                    short_deep == long_deep
                } else {
                    short_deep
                };
                if !covered {
                    return None;
                }
                let mut labels = long[..extra].to_vec();
                for (a, b) in short.iter().zip(&long[extra..]) {
                    labels.push(a.meet(b)?);
                }
                Some(Self::Name {
                    deep: long_deep,
                    labels,
                })
            }
        }
    }
}

impl fmt::Display for HostPattern {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Any => f.write_str("**"),
            Self::Exact(host) => f.write_str(host),
            Self::Name { deep, labels } => {
                if *deep {
                    f.write_str("**.")?;
                }
                for (i, label) in labels.iter().enumerate() {
                    if i > 0 {
                        f.write_str(".")?;
                    }
                    f.write_str(label.as_str())?;
                }
                Ok(())
            }
        }
    }
}

/// A URL pattern; see the [module documentation](self) for the syntax.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct UrlPattern {
    text: SmolStr,
    scheme: Scheme,
    host: HostPattern,
    /// `None` is any port.
    port: Option<u16>,
    path: Segments,
}

impl UrlPattern {
    pub(crate) fn admits(&self, target: &Target) -> bool {
        let path: Vec<&str> = target.path.iter().map(String::as_str).collect();
        target.url.scheme() == self.scheme.as_str()
            && self.port.is_none_or(|p| p == target.port)
            && self.host.admits(&target.url)
            && self.path.admits(&path, segment_matches)
    }
}

/// Splits `host[:port]`, where the host may be a bracketed IPv6 address.
fn split_port(authority: &str) -> (&str, Option<&str>) {
    let after_host = authority.rfind(']').map_or(0, |i| i + 1);
    match authority[after_host..].rfind(':') {
        Some(colon) => {
            let colon = after_host + colon;
            (&authority[..colon], Some(&authority[colon + 1..]))
        }
        None => (authority, None),
    }
}

impl Pattern for UrlPattern {
    fn parse(text: &str) -> Result<Self, PatternError> {
        let refuse = |reason: String| PatternError::new(text, reason);
        if let Some(bad) = text
            .chars()
            .find(|c| matches!(c, '?' | '#' | '@' | '\\') || c.is_whitespace() || c.is_control())
        {
            return Err(refuse(format!("{bad:?} is not allowed in a URL pattern")));
        }
        let (scheme, rest) = text
            .split_once("://")
            .ok_or_else(|| refuse("expected `scheme://host[:port][/path]`".to_owned()))?;
        let scheme = match scheme.to_ascii_lowercase().as_str() {
            "http" => Scheme::Http,
            "https" => Scheme::Https,
            _ => return Err(refuse("the scheme must be `http` or `https`".to_owned())),
        };
        let (authority, path) = match rest.find('/') {
            Some(slash) => rest.split_at(slash),
            None => (rest, "/"),
        };
        let (host, port) = split_port(authority);
        if host.is_empty() {
            return Err(refuse("the host is empty".to_owned()));
        }
        let host = HostPattern::parse(host).map_err(refuse)?;
        let port = match port {
            None => Some(scheme.default_port()),
            Some("*") => None,
            Some(port) => Some(
                port.parse::<u16>()
                    .map_err(|_| refuse(format!("`{port}` is not a port or `*`")))?,
            ),
        };
        if hides_dot_segment(path) {
            return Err(refuse("`.` and `..` path segments are not allowed".into()));
        }
        // The parser escapes what a request would escape; it leaves `*` alone.
        let parsed = Url::parse(&format!("http://x{path}")).map_err(|e| refuse(e.to_string()))?;
        let segments = normal_path(parsed.path()).map_err(|e| refuse(e.to_owned()))?;
        let path = Segments::parse(segments.iter().map(String::as_str))
            .map_err(|e| refuse(e.to_owned()))?;
        if path
            .globs()
            .iter()
            .any(|g| g.has_wildcard() && has_escaped_separator(g.as_str()))
        {
            return Err(refuse(
                "a segment with a wildcard cannot escape a separator".to_owned(),
            ));
        }
        Ok(Self {
            text: text.into(),
            scheme,
            host,
            port,
            path,
        })
    }

    fn as_str(&self) -> &str {
        &self.text
    }

    fn meet(&self, other: &Self) -> Option<Self> {
        if self.scheme != other.scheme {
            return None;
        }
        let port = match (self.port, other.port) {
            (Some(a), Some(b)) if a != b => return None,
            (Some(port), _) | (_, Some(port)) => Some(port),
            (None, None) => None,
        };
        let host = self.host.meet(&other.host)?;
        let path = self.path.meet(&other.path, segment_meet)?;
        let (scheme, default) = (self.scheme.as_str(), self.scheme.default_port());
        let shown_port = match port {
            None => ":*".to_owned(),
            Some(port) if port == default => String::new(),
            Some(port) => format!(":{port}"),
        };
        Some(Self {
            text: format!("{scheme}://{host}{shown_port}{path}").into(),
            scheme: self.scheme,
            host,
            port,
            path,
        })
    }
}
