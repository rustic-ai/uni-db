// Negative-control fixture for scripts/ci/check_source_patterns.py. Not built.

fn registered() {
    fail::fail_point!("demo::registered");
}

fn unregistered() -> Result<(), String> {
    fail::fail_point!(
        "demo::unregistered",
        |_| Err("injected".to_string())
    );
    Ok(())
}

fn wrong_kind() {
    // Listed as `error`, but the macro has no closure.
    fail::fail_point!("demo::wrong-kind");
}

// fail_point!("demo::in-comment") is prose and must not count.

fn eval_unregistered() {
    // A direct `fail::eval` is a seam like the macro.
    if fail::eval("demo::eval-unregistered", |_| ()).is_some() {}
}

// if fail::eval("demo::eval-in-comment", |_| ()).is_some() {}

#[cfg(test)]
mod tests {
    fn unit() {
        fail::fail_point!("demo::in-unit-test");
    }
}
