// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

fn row_sort_key(v: &Value) -> Vec<u8> {
    v.as_f64().to_bits().to_le_bytes().to_vec()
}

fn listed_values_equal(a: &Value, b: &Value) -> bool {
    a == b
}

fn shrunk(rows: Vec<ScalarKey>) {}

// fn prose_value_key(v: &Value) is exempt, and so is a call:
fn uses(v: &Value) -> Vec<u8> {
    order_key(v)
}

fn canonical_label_name() {}

#[cfg(test)]
mod tests {
    fn unit_value_key(v: &Value) {}
}
