// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

fn read(text: &str) -> Option<i64> {
    chrono::DateTime::parse_from_rfc3339(text)
        .ok()
        .map(|at| at.timestamp_nanos_opt().unwrap_or(0))
}

fn read_naive(text: &str) -> bool {
    chrono::NaiveDate::parse_from_str(text, "%Y-%m-%d").is_ok()
}

fn moved(at: chrono::NaiveDateTime, hours: i64) -> chrono::NaiveDateTime {
    at + chrono::Duration::hours(hours)
}

// A literal cannot overflow, and an error is not a default.
fn fine(at: chrono::DateTime<chrono::Utc>) -> Option<i64> {
    (at + chrono::Duration::days(7)).timestamp_nanos_opt()
}

// `parse_from_str(` in prose is not a call.

#[cfg(test)]
mod tests {
    fn helper(text: &str) {
        chrono::NaiveDate::parse_from_str(text, "%Y").unwrap();
    }
}
