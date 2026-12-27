// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

fn own_key() {
    let _ = serialize_constraint_key("L", &[]);
}

fn own_members(c: &ConstraintType) {
    let _ = c.unique_properties();
}

// serialize_constraint_key( in prose is exempt.

#[cfg(test)]
mod tests {
    fn unit() {
        let _ = serialize_constraint_key("L", &[]);
    }
}
