// Fixture for the crdt-decode rule: lines 6, 10, 14, 18, 22 must be reported;
// the comment on line 25 and the unit-test module (line 30) must not.
use uni_crdt::Crdt;

pub fn a(v: serde_json::Value) -> Crdt {
    serde_json::from_value::<Crdt>(v).unwrap()
}

pub fn b(s: &str) -> uni_crdt::Crdt {
    serde_json::from_str::<uni_crdt::Crdt>(s).unwrap()
}

pub fn c(b: &[u8]) -> Crdt {
    rmp_serde::from_slice::<Crdt>(b).unwrap()
}

pub fn d(b: &[u8]) -> Crdt {
    Crdt::from_msgpack(b).unwrap()
}

pub fn e(v: serde_json::Value) -> Crdt {
    let x: Crdt = serde_json::from_value(v).unwrap();
    x
}
// not code: Crdt::from_msgpack(bytes)

#[cfg(test)]
mod tests {
    fn t(b: &[u8]) {
        let _ = uni_crdt::Crdt::from_msgpack(b);
    }
}
