fn second_table(name: &str) -> i64 {
    match name.to_uppercase().as_str() {
        "ABS" => 1,
        "LOWER" | "TOLOWER" => 2,
        "SIZE" if name.is_ascii() => 3,
        _ => 0,
    }
}

// Three names of the table, and others.
fn a_few(name: &str) -> i64 {
    match name {
        "abs" => 1,
        "size" => 3,
        "btic.lo" => 4,
        "year" | "month" | "day" => 5,
        _ => 0,
    }
}

fn keeps(value: &Value) -> bool {
    value.as_bool().unwrap_or(false)
}

fn is_true(value: &Value) -> bool {
    value.as_bool() == Some(true)
}

// A value read as a boolean: `.as_bool().unwrap_or(false)`.
fn asks(value: &Value) -> Option<bool> {
    value.as_bool()
}

#[cfg(test)]
mod tests {
    fn holds(value: &Value) -> bool {
        value.as_bool().unwrap_or(false)
    }
}
