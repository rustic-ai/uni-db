// Fixture for query-text.
fn escapes(s: &str) -> String {
    s.replace('`', "``")
}
fn quotes(s: &str) -> String {
    s.replace('\'', "\\'")
}
fn raw(s: String) -> FilterExpr {
    FilterExpr::Raw(s)
}
fn statement(label: &str) -> String {
    format!("MATCH (n:{label}) RETURN n")
}
fn written(out: &mut String, columns: &str) {
    write!(out, "UNWIND $rows AS r WITH {columns}")
}
fn bound() -> String {
    format!("MATCH (n {{id: $id}}) RETURN n")
}
fn message(n: usize) -> String {
    format!("{n} rows MATCH nothing")
}
// s.replace('`', "``"), FilterExpr::Raw(s), format!("MATCH (n:{label})")

#[cfg(test)]
mod tests {
    fn in_unit_test(label: &str) -> String {
        format!("MATCH (n:{label}) RETURN n").replace('`', "")
    }
}
