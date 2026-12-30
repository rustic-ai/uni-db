fn copy(table_name: &str) -> String {
    format!("{table_name}_copy")
}

fn staging(label: &str) -> String {
    format!("{}_staging", vertex_table_name(label))
}

fn message(table: &str) -> String {
    // No name: `format!("{table}_copy")`.
    format!("{table} is not there")
}

#[cfg(test)]
mod tests {
    fn in_unit_test(table: &str) -> String {
        format!("{table}_copy")
    }
}
