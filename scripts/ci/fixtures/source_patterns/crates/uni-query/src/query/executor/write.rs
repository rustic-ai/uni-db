// Fixture for write-target.

fn skipped(target: &Expr) {
    if let Expr::Property(base, name) = target {
        write(base, name);
    }
}

fn kept_quiet(expr: Option<&Expr>) {
    let mut properties = HashMap::new();
    if let Some(expr) = expr
        && let Value::Map(map) = evaluate(expr)
    {
        properties.extend(map);
    }
}

fn refused(value: Value) -> Result<()> {
    if let Value::Map(map) = value {
        write_map(map)
    } else {
        Err(no_map(&value))
    }
}
