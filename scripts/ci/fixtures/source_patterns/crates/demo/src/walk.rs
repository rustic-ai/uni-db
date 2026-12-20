// Negative-control fixture for the exhaustive-match rule. Not built.

/// Carries the lint.
#[deny(clippy::wildcard_enum_match_arm)]
#[must_use]
pub fn keeps_lint(e: &E) -> bool {
    match e {
        E::A => true,
        E::B => false,
    }
}

/// The attribute was removed.
#[must_use]
pub(crate) fn lost_lint(e: &E) -> bool {
    match e {
        E::A => true,
        _ => false,
    }
}
