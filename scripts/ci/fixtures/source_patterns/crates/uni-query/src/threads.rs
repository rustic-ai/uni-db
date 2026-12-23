// Fixture: threads and tasks started without the statement's scope.

fn blocks(rt: &Runtime) {
    std::thread::scope(|s| s.join());
    tokio::task::spawn_blocking(|| ());
    rt.spawn(async {});
}

// A comment: std::thread::spawn(|| ()) is not a call.
fn starts() {
    CdcRuntime::spawn(());
}

#[cfg(test)]
mod tests {
    fn helper() {
        std::thread::spawn(|| ());
    }
}
