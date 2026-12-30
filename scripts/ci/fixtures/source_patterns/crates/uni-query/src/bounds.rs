// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

const MAX_ROWS: usize = 1000;
pub(crate) const HOP_LIMIT: u32 = 100;
const MAX_KEYS: usize = 1024;
// `const MAX_PROSE: usize = 1` in prose is no bound.
const BATCH_CAPACITY: usize = 8192;
const MAX_RATIO: f64 = 0.5;

#[cfg(test)]
mod tests {
    const MAX_CASES: usize = 10;
}
