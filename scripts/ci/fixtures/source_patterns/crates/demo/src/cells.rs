// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

fn read(a: &Int64Array, f: &Float64Array, i: usize) -> (Value, Value) {
    (Value::Int(a.value(i)), Value::Float(f.value(i)))
}

fn arrow_cell_to_json(a: &dyn Array) {}

fn write(b: &mut LargeBinaryBuilder, v: &Value) {
    b.append_value(serde_json::to_vec(v).unwrap());
}

fn value_to_array(v: &Value) -> ArrayRef {}

// Value::Bool(a.value(i)) in prose is exempt, and so is a value of no cell:
fn made(s: &str) -> Value {
    Value::String(s.to_owned())
}

#[cfg(test)]
mod tests {
    fn unit(a: &BooleanArray) -> Value {
        Value::Bool(a.value(0))
    }
}
