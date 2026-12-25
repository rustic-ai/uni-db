// Fixture for expression-text.
fn listed(expr: &Expr) -> String {
    expr.to_string_repr()
}
fn unlisted(aliases: &HashMap<String, Expr>, expr: &Expr) -> bool {
    aliases.contains_key(&expr.to_string_repr())
}
fn named(expr: &Expr) -> String {
    expr.column_name()
}
// expr.to_string_repr() in prose

#[cfg(test)]
mod tests {
    fn in_unit_test(expr: &Expr) -> String {
        expr.to_string_repr()
    }
}
