// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Names and strings as query text.
//!
//! A value goes into a statement as a parameter, never as text. A name cannot:
//! no statement takes a label or a property key as a parameter, so one is
//! quoted, here and nowhere else (rule `query-text` of
//! `scripts/ci/check_source_patterns.py`).

// Rust guideline compliant

/// `name` as an identifier of a query, whatever characters it has.
///
/// # Examples
///
/// ```
/// use uni_common::cypher_text::quote_identifier;
///
/// assert_eq!(quote_identifier("Person"), "`Person`");
/// assert_eq!(quote_identifier("a`) DETACH DELETE n //"), "`a``) DETACH DELETE n //`");
/// ```
#[must_use]
pub fn quote_identifier(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

/// `text` as a string literal of a query.
///
/// For text that is stored and read back as an expression. A statement that is
/// about to run binds the value as a parameter instead.
///
/// # Examples
///
/// ```
/// use uni_common::cypher_text::quote_string;
///
/// assert_eq!(quote_string("it's \\"), r"'it\'s \\'");
/// ```
#[must_use]
pub fn quote_string(text: &str) -> String {
    format!("'{}'", text.replace('\\', "\\\\").replace('\'', "\\'"))
}
