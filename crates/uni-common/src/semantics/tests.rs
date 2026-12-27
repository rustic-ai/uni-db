// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! The laws of the module, over generated values, and the openCypher rows they
//! rest on.

// Rust guideline compliant

use proptest::collection::{hash_map, vec};
use proptest::prelude::*;
use proptest::sample::select;

use super::*;
use crate::core::id::{Eid, Vid};
use crate::{Edge, Node};

const HOUR: i64 = 3_600 * 1_000_000_000;
/// 2020-01-01T10:00:00Z.
const INSTANT: i64 = 1_577_872_800_000_000_000;
const TWO_53: i64 = 1 << 53;

fn int(i: i64) -> Value {
    Value::Int(i)
}

fn float(f: f64) -> Value {
    Value::Float(f)
}

fn text(s: &str) -> Value {
    Value::String(s.to_string())
}

fn list(items: Vec<Value>) -> Value {
    Value::List(items)
}

fn map(entries: Vec<(&str, Value)>) -> Value {
    Value::Map(
        entries
            .into_iter()
            .map(|(k, v)| (k.to_string(), v))
            .collect(),
    )
}

fn datetime(nanos: i64, offset: i32, zone: Option<&str>) -> Value {
    Value::Temporal(TemporalValue::DateTime {
        nanos_since_epoch: nanos,
        offset_seconds: offset,
        timezone_name: zone.map(str::to_string),
    })
}

fn time(nanos: i64, offset: i32) -> Value {
    Value::Temporal(TemporalValue::Time {
        nanos_since_midnight: nanos,
        offset_seconds: offset,
    })
}

fn duration(months: i64, days: i64, nanos: i64) -> Value {
    Value::Temporal(TemporalValue::Duration {
        months,
        days,
        nanos,
    })
}

fn date(days: i32) -> Value {
    Value::Temporal(TemporalValue::Date {
        days_since_epoch: days,
    })
}

fn point(crs: &str, x: f64, z: Option<Value>) -> Value {
    let mut entries = vec![
        ("type", text("Point")),
        ("crs", text(crs)),
        ("x", float(x)),
        ("y", float(2.0)),
    ];
    entries.extend(z.map(|z| ("z", z)));
    map(entries)
}

fn node(id: u64, name: &str) -> Node {
    Node {
        vid: Vid::new(id),
        labels: vec![name.to_string()],
        properties: HashMap::from([("name".to_string(), text(name))]),
    }
}

fn edge(id: u64, src: u64, dst: u64) -> Edge {
    Edge {
        eid: Eid::new(id),
        edge_type: "R".to_string(),
        src: Vid::new(src),
        dst: Vid::new(dst),
        properties: HashMap::new(),
    }
}

fn path(nodes: &[u64], edges: &[u64]) -> Value {
    Value::Path(Path {
        nodes: nodes.iter().map(|id| node(*id, "p")).collect(),
        edges: edges.iter().map(|id| edge(*id, 0, 0)).collect(),
    })
}

/// Values without members, chosen so that generated pairs are often equal,
/// nearly equal, or equal in another form.
fn atoms() -> Vec<Value> {
    vec![
        Value::Null,
        Value::Bool(false),
        Value::Bool(true),
        int(0),
        int(1),
        int(7),
        int(TWO_53),
        int(TWO_53 + 1),
        int(i64::MAX),
        int(i64::MIN),
        float(0.0),
        float(-0.0),
        float(1.0),
        float(1.5),
        float(f64::from_bits(1)),
        float(TWO_53 as f64),
        float(9_223_372_036_854_775_808.0),
        float(-9_223_372_036_854_775_808.0),
        float(1e300),
        float(f64::INFINITY),
        float(f64::NEG_INFINITY),
        float(f64::NAN),
        float(-f64::NAN),
        text(""),
        text("a"),
        text("a\0"),
        text("a\0b"),
        text("1"),
        text("2020-01-01"),
        text("\u{e9}"),
        text("e\u{301}"),
        date(18_262),
        date(-1),
        Value::Temporal(TemporalValue::LocalTime {
            nanos_since_midnight: 10 * HOUR,
        }),
        time(10 * HOUR, 0),
        time(11 * HOUR, 3_600),
        time(0, 3_600),
        time(23 * HOUR, 0),
        Value::Temporal(TemporalValue::LocalDateTime {
            nanos_since_epoch: INSTANT,
        }),
        datetime(INSTANT, 0, None),
        datetime(INSTANT, 3_600, None),
        datetime(INSTANT, 3_600, Some("Europe/Berlin")),
        datetime(INSTANT + 1, 0, None),
        duration(0, 1, 0),
        duration(0, 0, 24 * HOUR),
        duration(1, 0, 0),
        duration(0, 30, 0),
        duration(0, 0, 0),
        duration(i64::MAX, i64::MAX, i64::MAX),
        Value::Temporal(TemporalValue::Btic {
            lo: 1,
            hi: 2,
            meta: 0,
        }),
        // Not a valid interval: it still has an order of its own.
        Value::Temporal(TemporalValue::Btic {
            lo: 2,
            hi: 1,
            meta: 5,
        }),
        Value::Temporal(TemporalValue::Btic {
            lo: 2,
            hi: 1,
            meta: 6,
        }),
        point("cartesian", 1.0, None),
        point("cartesian", 1.0, Some(Value::Null)),
        point("cartesian", 1.0, Some(float(0.0))),
        point("wgs-84", 1.0, None),
        Value::Bytes(vec![0]),
        Value::Bytes(vec![0, 0]),
        Value::BinaryVector(vec![0]),
        Value::Vector(vec![]),
        Value::Vector(vec![0.0]),
        Value::Vector(vec![-0.0]),
        Value::Vector(vec![f32::NAN]),
        Value::Vector(vec![0.0, 1.0]),
        Value::SparseVector {
            indices: vec![1],
            values: vec![1.0],
        },
        Value::SparseVector {
            indices: vec![1, 2],
            values: vec![1.0, 1.0],
        },
        // One vertex, in both encodings and with other properties.
        Value::Node(node(7, "a")),
        Value::Node(node(7, "b")),
        map(vec![("_vid", int(7)), ("_labels", list(vec![]))]),
        Value::Node(node(8, "a")),
        Value::Edge(edge(7, 1, 2)),
        map(vec![
            ("_eid", int(7)),
            ("_type", text("R")),
            ("_src", int(1)),
            ("_dst", int(2)),
        ]),
        path(&[1, 2], &[7]),
        path(&[1, 2], &[8]),
        path(&[1], &[]),
    ]
}

fn value() -> impl Strategy<Value = Value> {
    let atom = prop_oneof![
        8 => select(atoms()),
        1 => any::<i64>().prop_map(int),
        1 => any::<f64>().prop_map(float),
        1 => ".{0,3}".prop_map(|s| text(&s)),
    ];
    atom.prop_recursive(4, 24, 3, |inner| {
        prop_oneof![
            vec(inner.clone(), 0..3).prop_map(list),
            hash_map(select(vec!["a", "b", "a\0"]), inner, 0..3)
                .prop_map(|m| map(m.into_iter().collect())),
        ]
    })
}

/// `value` written differently, with the same meaning.
fn respelled(value: &Value) -> Value {
    match value {
        Value::Int(i) if (*i as f64) as i128 == i128::from(*i) => float(*i as f64),
        Value::Float(f) if *f == 0.0 => float(-*f),
        Value::Float(f) if f.is_nan() => float(-*f),
        Value::Float(f) => f64_to_exact_i64(*f).map_or_else(|| float(*f), int),
        Value::Temporal(TemporalValue::DateTime {
            nanos_since_epoch,
            offset_seconds,
            ..
        }) => datetime(*nanos_since_epoch, offset_seconds + 1_800, Some("X")),
        Value::Temporal(TemporalValue::Time {
            nanos_since_midnight,
            offset_seconds,
        }) => time(nanos_since_midnight + HOUR, offset_seconds + 3_600),
        Value::Node(n) => map(vec![
            ("_vid", int(n.vid.as_u64() as i64)),
            ("_labels", list(vec![text("other")])),
        ]),
        Value::List(items) => list(items.iter().map(respelled).collect()),
        Value::Map(m) if value.entity_ref().is_none() => {
            let mut out: HashMap<_, _> = m.iter().map(|(k, v)| (k.clone(), respelled(v))).collect();
            if is_point(m) && !m.contains_key("z") {
                out.insert("z".to_string(), Value::Null);
            }
            Value::Map(out)
        }
        other => other.clone(),
    }
}

/// Two values: unrelated, or the second one a respelling of the first.
fn pair() -> impl Strategy<Value = (Value, Value)> {
    prop_oneof![
        (value(), value()),
        value().prop_map(|v| {
            let other = respelled(&v);
            (v, other)
        }),
    ]
}

/// `=` written down once more from the reference, without keys.
fn spec_equals(a: &Value, b: &Value) -> Option<bool> {
    match (a, b) {
        (Value::Null, _) | (_, Value::Null) => None,
        _ if a.entity_ref().is_some() || b.entity_ref().is_some() => {
            Some(a.entity_ref() == b.entity_ref())
        }
        (Value::Int(a), Value::Int(b)) => Some(a == b),
        (Value::Float(a), Value::Float(b)) => Some(a == b),
        (Value::Int(i), Value::Float(f)) | (Value::Float(f), Value::Int(i)) => {
            // Finite, integral, and the same integer in a wider type.
            Some(f.fract() == 0.0 && f.abs() < 1e30 && *f as i128 == i128::from(*i))
        }
        (Value::List(a), Value::List(b)) => {
            let members: Vec<_> = a.iter().zip(b).map(|(a, b)| spec_equals(a, b)).collect();
            if a.len() != b.len() || members.contains(&Some(false)) {
                Some(false)
            } else if members.contains(&None) {
                None
            } else {
                Some(true)
            }
        }
        (Value::Map(a), Value::Map(b)) => {
            // A null coordinate of a point is an absent one.
            let points = is_point(a) && is_point(b);
            let present = |m: &HashMap<String, Value>, k: &str| {
                m.get(k).filter(|v| !(points && v.is_null())).cloned()
            };
            let keys = a.keys().chain(b.keys());
            let members: Vec<_> = keys
                .map(|k| match (present(a, k), present(b, k)) {
                    (Some(a), Some(b)) => spec_equals(&a, &b),
                    (None, None) => Some(true),
                    _ => Some(false),
                })
                .collect();
            if members.contains(&Some(false)) {
                Some(false)
            } else if members.contains(&None) {
                None
            } else {
                Some(true)
            }
        }
        (
            Value::Temporal(TemporalValue::Time {
                nanos_since_midnight: a,
                offset_seconds: p,
            }),
            Value::Temporal(TemporalValue::Time {
                nanos_since_midnight: b,
                offset_seconds: q,
            }),
        ) => Some(i128::from(a - b) == i128::from(p - q) * NANOS_PER_SECOND),
        (
            Value::Temporal(TemporalValue::DateTime {
                nanos_since_epoch: a,
                ..
            }),
            Value::Temporal(TemporalValue::DateTime {
                nanos_since_epoch: b,
                ..
            }),
        ) => Some(a == b),
        (Value::Path(a), Value::Path(b)) => Some(
            a.nodes
                .iter()
                .map(|n| n.vid)
                .eq(b.nodes.iter().map(|n| n.vid))
                && a.edges
                    .iter()
                    .map(|e| e.eid)
                    .eq(b.edges.iter().map(|e| e.eid)),
        ),
        // Structural equality of the kinds that have one form.
        _ => Some(a == b),
    }
}

proptest! {
    // Miri interprets every case: thousands of them take hours there.
    #![proptest_config(ProptestConfig::with_cases(if cfg!(miri) { 4 } else { 20_000 }))]

    #[test]
    fn equality_is_the_reference_and_the_keys((a, b) in pair()) {
        let equal = equals(&a, &b);
        prop_assert_eq!(equal, spec_equals(&a, &b));
        prop_assert_eq!(equal, equals(&b, &a));
        let keys = (equality_key(&a), equality_key(&b));
        prop_assert_eq!(equal == Some(true), keys.0.is_some() && keys.0 == keys.1);
        // A value has an equality key exactly when it equals itself.
        prop_assert_eq!(keys.0.is_some(), equals(&a, &a) == Some(true));
        if let Some(key) = keys.0 {
            prop_assert_eq!(key, equivalence_key(&a));
        }
    }

    #[test]
    fn order_equivalence_and_comparison_agree((a, b) in pair()) {
        let order = order_key(&a).cmp(&order_key(&b));
        let equivalent = equivalence_key(&a) == equivalence_key(&b);
        prop_assert_eq!(order == Ordering::Equal, equivalent);
        let compared = compare(&a, &b);
        prop_assert_eq!(compared == Comparison::Equal, equals(&a, &b) == Some(true));
        match compared {
            Comparison::Less => prop_assert_eq!(order, Ordering::Less),
            Comparison::Equal => prop_assert_eq!(order, Ordering::Equal),
            Comparison::Greater => prop_assert_eq!(order, Ordering::Greater),
            Comparison::Unordered | Comparison::Unknown => {}
        }
        prop_assert_eq!(
            compare(&b, &a),
            match compared {
                Comparison::Less => Comparison::Greater,
                Comparison::Greater => Comparison::Less,
                other => other,
            }
        );
        // `a = b` is `a <= b AND a >= b`.
        let both = compared.test(Ordering::is_le) == Some(true)
            && compared.test(Ordering::is_ge) == Some(true);
        prop_assert_eq!(both, equals(&a, &b) == Some(true));
    }

    #[test]
    fn a_respelled_value_is_equivalent(v in value()) {
        prop_assert_eq!(equivalence_key(&v), equivalence_key(&respelled(&v)));
    }

    #[test]
    fn relations_are_transitive(a in value(), b in value(), c in value()) {
        let mut sorted = [a, b, c];
        sorted.sort_by_key(order_key);
        let [a, b, c] = &sorted;
        prop_assert!(order_key(a) <= order_key(c));
        if equals(a, b) == Some(true) && equals(b, c) == Some(true) {
            prop_assert_eq!(equals(a, c), Some(true));
        }
        if compare(a, b) == Comparison::Less && compare(b, c) == Comparison::Less {
            prop_assert_eq!(compare(a, c), Comparison::Less);
        }
    }

    /// Neither key of a value begins another's, so keys can follow each other
    /// in one buffer.
    #[test]
    fn keys_are_self_delimiting((a, b) in pair()) {
        for key in [equivalence_key as fn(&Value) -> Vec<u8>, order_key] {
            let (a, b) = (key(&a), key(&b));
            prop_assert!(a == b || !(a.starts_with(&b) || b.starts_with(&a)));
        }
    }
}

const T: Option<bool> = Some(true);
const F: Option<bool> = Some(false);

/// Every pair of [`atoms`], which the generator meets only by chance.
#[test]
#[cfg_attr(miri, ignore = "every pair of values: too many for Miri")]
fn atoms_agree_pairwise() {
    for a in atoms() {
        for b in atoms() {
            let equal = equals(&a, &b);
            assert_eq!(equal, spec_equals(&a, &b), "{a:?} = {b:?}");
            assert_eq!(
                compare(&a, &b) == Comparison::Equal,
                equal == T,
                "{a:?} {b:?}"
            );
            assert_eq!(
                order_key(&a) == order_key(&b),
                equivalence_key(&a) == equivalence_key(&b),
                "{a:?} {b:?}"
            );
        }
    }
}

/// TCK Comparison1 \[6\]-\[9\], `=`.
#[test]
fn equality_follows_the_tck() {
    let null = || Value::Null;
    let nan = || float(f64::NAN);
    let l = list;
    let rows = [
        (l(vec![int(1), int(2)]), l(vec![int(1)]), F),
        (l(vec![null()]), l(vec![int(1)]), None),
        (l(vec![text("a")]), l(vec![int(1)]), F),
        (
            l(vec![l(vec![int(1)]), l(vec![int(2)])]),
            l(vec![l(vec![int(1)]), l(vec![null()])]),
            None,
        ),
        (
            l(vec![l(vec![int(1)]), l(vec![int(2), int(3)])]),
            l(vec![l(vec![int(1)]), l(vec![null()])]),
            F,
        ),
        (map(vec![]), map(vec![]), T),
        (map(vec![("k", float(1.0))]), map(vec![("k", int(1))]), T),
        (map(vec![]), map(vec![("k", null())]), F),
        (
            map(vec![("k", null())]),
            map(vec![("k", null()), ("l", null())]),
            F,
        ),
        (map(vec![("k", null())]), map(vec![("k", null())]), None),
        (
            map(vec![("k", int(1)), ("l", null())]),
            map(vec![("k", null()), ("l", int(1))]),
            None,
        ),
        (nan(), int(1), F),
        (nan(), float(1.0), F),
        (nan(), nan(), F),
        (nan(), text("a"), F),
        (int(1), float(1.0), T),
        (text("1.0"), float(1.0), F),
        (text("1"), int(1), F),
    ];
    for (a, b, answer) in rows {
        assert_eq!(equals(&a, &b), answer, "{a:?} = {b:?}");
        assert_eq!(equals(&b, &a), answer, "{b:?} = {a:?}");
    }
}

/// TCK Comparison2 \[3\]-\[6\] and the examples of OC9 p. 28.
#[test]
fn comparison_follows_the_tck() {
    let null = || Value::Null;
    let l = list;
    for (a, b, ge) in [
        (l(vec![int(1), int(0)]), l(vec![int(1)]), T),
        (l(vec![int(1), null()]), l(vec![int(1)]), T),
        (l(vec![int(1), int(2)]), l(vec![int(1), null()]), None),
        (l(vec![int(1), text("a")]), l(vec![int(1), null()]), None),
        (l(vec![int(1), int(2)]), l(vec![int(3), null()]), F),
        (l(vec![null(), int(1)]), l(vec![null(), int(2)]), None),
        (float(f64::NAN), int(1), F),
        (float(f64::NAN), float(f64::NAN), F),
        (float(f64::NAN), text("a"), None),
        (float(1.0), text("1.0"), None),
        (Value::Bool(true), int(1), None),
        (Value::Bool(true), Value::Bool(false), T),
        (text("a"), text("aa"), F),
        (
            map(vec![("a", int(1))]),
            map(vec![("a", int(1)), ("b", null())]),
            None,
        ),
        (map(vec![("a", int(1))]), map(vec![("a", int(1))]), T),
        (datetime(0, 0, None), date(0), None),
        (duration(0, 1, 0), duration(0, 0, HOUR), None),
        (duration(0, 1, 0), duration(0, 1, 0), T),
        (Value::Node(node(2, "a")), Value::Node(node(1, "a")), T),
        (Value::Node(node(2, "a")), Value::Edge(edge(1, 0, 0)), None),
    ] {
        assert_eq!(compare(&a, &b).test(Ordering::is_ge), ge, "{a:?} >= {b:?}");
    }
    // OC9 p. 29: p1 = [n1, r1, n3], p2 = [n1, r2, n2].
    assert_eq!(
        compare(&path(&[1, 3], &[1]), &path(&[1, 2], &[2])),
        Comparison::Less
    );
}

/// TCK ReturnOrderBy1 \[9\] and \[11\], with the kinds openCypher leaves open
/// between booleans and numbers.
#[test]
fn order_follows_the_tck() {
    let null = || Value::Null;
    let l = list;
    let sorted = [
        map(vec![("a", text("map"))]),
        Value::Node(node(9, "N")),
        Value::Edge(edge(1, 0, 0)),
        l(vec![]),
        l(vec![text("a")]),
        l(vec![text("a"), int(1)]),
        l(vec![int(1)]),
        l(vec![int(1), text("a")]),
        l(vec![int(1), null()]),
        l(vec![null(), int(1)]),
        l(vec![null(), int(2)]),
        path(&[1, 2], &[1]),
        text("2020-01-01"),
        text("text"),
        Value::Bool(false),
        Value::Bool(true),
        date(0),
        Value::Bytes(vec![1]),
        Value::Vector(vec![1.0]),
        float(f64::NEG_INFINITY),
        int(i64::MIN),
        float(-1.5),
        float(0.0),
        float(1.5),
        int(TWO_53),
        int(TWO_53 + 1),
        int(i64::MAX),
        float(9_223_372_036_854_775_808.0),
        float(f64::INFINITY),
        float(f64::NAN),
        null(),
    ];
    for pair in sorted.windows(2) {
        assert!(
            order_key(&pair[0]) < order_key(&pair[1]),
            "{:?} before {:?}",
            pair[0],
            pair[1]
        );
    }
}

/// Durations sort by average length, then by components.
#[test]
fn durations_sort_by_length() {
    let sorted = [
        duration(0, 0, HOUR),
        duration(0, 0, 24 * HOUR),
        duration(0, 1, 0),
        duration(0, 0, 48 * HOUR),
        duration(0, 30, 0),
        duration(1, 0, 0),
        duration(0, 31, 0),
    ];
    for pair in sorted.windows(2) {
        assert!(order_key(&pair[0]) < order_key(&pair[1]), "{pair:?}");
    }
}

#[test]
fn truth_accepts_booleans_and_null_only() {
    for v in atoms() {
        match &v {
            Value::Bool(b) => assert_eq!(truth(&v), Ok(Some(*b))),
            Value::Null => assert_eq!(truth(&v), Ok(None)),
            other => assert_eq!(truth(&v).unwrap_err().found(), other.type_name()),
        }
    }
    let message = truth(&text("yes")).unwrap_err().to_string();
    assert!(message.contains("InvalidArgumentType"), "{message}");
}

#[test]
fn types_with_a_second_form_have_no_native_key() {
    use DataType::{Binary, Date32, Date64, Float32, Float64, LargeBinary, Utf8, Utf8View};
    for t in [Float32, Float64, LargeBinary, Binary, Date64] {
        assert_eq!(key_domain(&t), None, "{t}");
    }
    let zoned = DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()));
    assert_eq!(key_domain(&zoned), None);
    assert_eq!(key_domain(&Utf8), key_domain(&Utf8View));
    assert_eq!(key_domain(&Date32), Some(KeyDomain::Date));
    assert_ne!(key_domain(&DataType::Boolean), key_domain(&DataType::Int8));
}

/// Text is ordered by its characters; a datetime past the range of a value,
/// which exists as text alone, by its instant.
#[test]
fn text_is_text_unless_it_carries_a_datetime() {
    use Comparison::{Greater, Less, Unknown};

    for (a, b, want) in [
        ("10", "9", Less),
        ("P30D", "P4D", Less),
        ("P1M", "P30D", Less),
        // 14:00Z and 10:00Z.
        ("2020-01-01T09:00-05:00", "2020-01-01T10:00Z", Less),
        // 05:00Z and 04:30Z, in a year no value reaches.
        ("1600-01-01T00:00-05:00", "1600-01-01T04:30Z", Greater),
        ("9999-01-01T00:00", "+12000-01-01T00:00", Less),
        ("1600-01-01T00:00", "paris", Less),
    ] {
        assert_eq!(compare(&text(a), &text(b)), want, "{a} {b}");
    }

    let local =
        |nanos_since_epoch| Value::Temporal(TemporalValue::LocalDateTime { nanos_since_epoch });
    let rows = [
        text("2020-01-01T00:00"),
        text("P1D"),
        text("0001-01-01T00:00"),
        text("1600-01-01T00:00"),
        local(i64::MIN),
        local(0),
        local(i64::MAX),
        text("9999-01-01T00:00"),
        text("1600-01-01T00:00-05:00"),
        datetime(0, 0, None),
        text("9999-01-01T00:00Z"),
    ];
    for pair in rows.windows(2) {
        assert!(order_key(&pair[0]) < order_key(&pair[1]), "{pair:?}");
    }

    // `<` agrees with that order wherever it answers: on datetimes of one type.
    for (a, b, want) in [
        (text("9999-01-01T00:00"), local(i64::MAX), Greater),
        (local(i64::MIN), text("1600-01-01T00:00"), Greater),
        (text("1600-01-01T00:00Z"), datetime(0, 0, None), Less),
        (datetime(0, 3600, None), text("9999-01-01T00:00Z"), Less),
        // A local datetime and one with an offset.
        (text("9999-01-01T00:00Z"), local(0), Unknown),
        (datetime(0, 0, None), text("9999-01-01T00:00"), Unknown),
        // Text of a datetime a value can hold, and of none.
        (text("2020-01-01T00:00"), local(0), Unknown),
        (text("paris"), local(0), Unknown),
    ] {
        assert_eq!(compare(&a, &b), want, "{a:?} {b:?}");
        assert_eq!(equals(&a, &b), Some(false), "{a:?} {b:?}");
    }
}
