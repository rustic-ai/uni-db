// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

fn job(name: &str) -> Option<QName> {
    QName::parse(name).ok()
}

fn local(name: &str) -> Option<&str> {
    name.rsplit_once('.').map(|(_, local)| local)
}

// Every split is tried.
fn found(name: &str) -> Option<QName> {
    QName::candidate_splits(name).next()
}

// `QName::parse(` in prose is not a call.

#[cfg(test)]
mod tests {
    fn helper(name: &str) {
        QName::parse(name).unwrap();
    }
}
