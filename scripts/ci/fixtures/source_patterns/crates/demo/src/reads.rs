// Fixture for free-variables.

fn names_alone(expr: &Expr) -> Vec<String> {
    expr.free_variables().names
}

/// Kept in a variable, still without `complete`; `expr.free_variables()` is prose.
fn kept(expr: &Expr) -> usize {
    let free = expr.free_variables();
    free.names.len()
}

fn asked(expr: &Expr) -> bool {
    let free = expr.free_variables();
    free.complete && free.names.is_empty()
}

#[cfg(test)]
mod tests {
    fn in_a_test(expr: &Expr) -> Vec<String> {
        expr.free_variables().names
    }
}
