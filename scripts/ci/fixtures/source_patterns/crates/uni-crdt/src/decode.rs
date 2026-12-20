// Fixture: the allowlisted decoder may decode.
pub fn decode(b: &[u8]) -> Crdt {
    rmp_serde::from_slice::<Crdt>(b).unwrap()
}
