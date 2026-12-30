// The files an open reads were written by another process.
fn manifest(bytes: &[u8]) -> Manifest {
    serde_json::from_slice(bytes).expect("a manifest")
}

fn kind(tag: u8) -> Kind {
    match tag {
        0 => Kind::Flush,
        _ => unreachable!("no other kind is written"),
    }
}

// A poisoned lock is not the file's fault: `.unwrap()` in prose neither.
fn cached(&self) -> Manifest {
    self.cached.lock().expect("poisoned").clone()
}

#[cfg(test)]
mod tests {
    fn unit() {
        super::manifest(b"{}").check().unwrap();
    }
}
