// name-lookup: lookups beside the catalog's, and one through it.

fn bad(schema: &Schema, label: &str, m: &Manager) {
    let _ = schema.labels.get(label);
    let _ = m
        .schema()
        .edge_types
        .contains_key(label);
    let _ = schema.labels.keys().find(|k| label.eq_ignore_ascii_case(k));
}

fn good(schema: &Schema, buffer: &Buffer, label: &str) {
    // `schema.labels.get(label)` in prose.
    let _ = schema.resolve_label(label);
    let _ = buffer.vertex_labels.get(label);
    let _ = function_name.eq_ignore_ascii_case("labels");
}

#[cfg(test)]
mod tests {
    fn t(schema: &Schema) {
        let _ = schema.labels.get("A");
    }
}
