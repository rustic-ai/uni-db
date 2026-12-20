// Fixture: integration tests are exempt.
fn t(b: &[u8]) {
    let _ = uni_crdt::Crdt::from_msgpack(b);
}
