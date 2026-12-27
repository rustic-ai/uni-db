use object_store::path::Path;

fn marker(label: &str) -> Path {
    Path::from(format!("catalog/markers/{label}"))
}

fn below(root: &std::path::Path, label: &str) -> std::path::PathBuf {
    root.join(label)
}

fn dataset(root: &str, label: &str) -> String {
    format!("{root}/vertices_{label}.lance")
}

fn constant(root: &std::path::Path, parts: &[&str]) -> (Path, std::path::PathBuf, String) {
    // A label of `Path::from(label)` in prose is no site.
    (Path::from("catalog/latest"), root.join(TABLES), parts.join(", "))
}

#[cfg(test)]
mod tests {
    fn in_unit_test(label: &str) -> Path {
        Path::from(label)
    }
}
