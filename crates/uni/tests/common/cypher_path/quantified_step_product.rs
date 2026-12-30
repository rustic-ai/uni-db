// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A quantified group in every surrounding a relationship step can have.
//!
//! `(x) ((u)-[:R]->(v)){1} (b)` means what `(x)-[:R]->(b)` means, whatever the
//! end `b` is and whatever follows the group: the end may be named, unnamed or
//! left out, carry any label expression, be bound by the same or an earlier
//! `MATCH`, and be followed by a group or a relationship, and the clause may be
//! optional. The tests run the product of these.
//!
//! The expected rows come from [`Case::expected`], a walk over the graph
//! written down in [`NODES`] and [`EDGES`] that follows openCypher 9:
//! relationships are unique within one `MATCH`, `A|B` is either label, `A:B` is
//! both, and an optional clause without a match gives one row of nulls. The
//! `written_out` tests hold the model to the fixed-length patterns.

// Rust guideline compliant

use anyhow::{Result, anyhow, ensure};
use uni_db::{DataType, Session, Uni, Value};

/// The labels of each node; a node's index is its `id`.
const NODES: &[&[&str]] = &[&["A"], &["A"], &["B"], &["C"], &["A", "B"], &["C"]];

/// Type, start and end of each relationship. `Q` is never declared.
const EDGES: &[(&str, usize, usize)] = &[
    ("R", 0, 2),
    ("R", 0, 1),
    ("R", 0, 3),
    ("R", 1, 2),
    ("R", 2, 0),
    ("R", 1, 4),
    ("S", 2, 3),
    ("S", 4, 3),
    ("Q", 0, 2),
    ("Q", 2, 5),
];

#[derive(Clone, Copy, Debug)]
struct Hop {
    types: &'static [&'static str],
    /// Whether the hop has no arrow; otherwise it points to the right.
    undirected: bool,
}

const fn out(types: &'static [&'static str]) -> Hop {
    Hop {
        types,
        undirected: false,
    }
}

const R: Hop = out(&["R"]);
const S: Hop = out(&["S"]);
const R_OR_Q: Hop = out(&["R", "Q"]);
const R_EITHER_WAY: Hop = Hop {
    types: &["R"],
    undirected: true,
};

/// A quantified group and the hops it stands for.
#[derive(Clone, Copy, Debug)]
struct Group {
    text: &'static str,
    hops: &'static [Hop],
    /// A variable of the group, null exactly when an optional clause failed.
    witness: Option<&'static str>,
}

const ONE_HOP: Group = Group {
    text: "((u)-[:R]->(v)){1}",
    hops: &[R],
    witness: Some("u"),
};
const ONE_HOP_UNNAMED: Group = Group {
    text: "(()-[:R]->()){1}",
    hops: &[R],
    witness: None,
};
const TWO_STEPS_UNNAMED: Group = Group {
    text: "(()-[:R]->()-[:S]->()){1}",
    hops: &[R, S],
    witness: None,
};
const TWO_ITERATIONS: Group = Group {
    text: "((u)-[:R]->(v)){2}",
    hops: &[R, R],
    witness: Some("u"),
};
const UNNAMED_WITH_UNDECLARED_TYPE: Group = Group {
    text: "(()-[:R|Q]->()){1}",
    hops: &[R_OR_Q],
    witness: None,
};

const THEN_S: Group = Group {
    text: "((s)-[:S]->(t)){1}",
    hops: &[S],
    witness: Some("s"),
};
/// Undirected, so that it could walk the relationship before it back.
const THEN_R_EITHER_WAY: Group = Group {
    text: "((s)-[:R]-(t)){1}",
    hops: &[R_EITHER_WAY],
    witness: Some("s"),
};

const LABELS: &[&str] = &["", ":B", ":B|C", ":A:B", ":Nope", ":Nope|B"];

/// The node after the group, with its label expression.
#[derive(Clone, Copy, Debug)]
enum End {
    Named(&'static str),
    Unnamed(&'static str),
    Absent,
}

impl End {
    fn admits(self, node: usize) -> bool {
        let (Self::Named(label) | Self::Unnamed(label)) = self else {
            return true;
        };
        let Some(label) = label.strip_prefix(':') else {
            return true;
        };
        let has = |name: &str| NODES[node].contains(&name);
        if label.contains('|') {
            label.split('|').any(has)
        } else {
            label.split(':').all(has)
        }
    }
}

/// Where the end `b` is bound before the group reaches it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Bound {
    No,
    SameMatch,
    /// By a relationship of an earlier clause, which this one may walk again.
    EarlierMatch,
}

/// What the clause has after the end.
#[derive(Clone, Copy, Debug)]
enum Then {
    Nothing,
    Group(Group),
    /// A relationship out of `x`, in a pattern of its own.
    Relationship,
}

#[derive(Clone, Copy, Debug)]
struct Case {
    group: Group,
    end: End,
    bound: Bound,
    then: Then,
    optional: bool,
}

impl Case {
    /// Every surrounding of `group`.
    fn product(group: Group) -> Vec<Self> {
        let mut ends = vec![(End::Absent, Bound::No)];
        for &label in LABELS {
            ends.push((End::Unnamed(label), Bound::No));
            for bound in [Bound::No, Bound::SameMatch, Bound::EarlierMatch] {
                ends.push((End::Named(label), bound));
            }
        }
        let mut cases = Vec::new();
        for (end, bound) in ends {
            for then in [
                Then::Nothing,
                Then::Group(THEN_S),
                Then::Group(THEN_R_EITHER_WAY),
                Then::Relationship,
            ] {
                for optional in [false, true] {
                    cases.push(Self {
                        group,
                        end,
                        bound,
                        then,
                        optional,
                    });
                }
            }
        }
        cases
    }

    /// The query with its groups.
    fn quantified(&self) -> String {
        let end = match self.end {
            End::Named(label) => format!("(b{label})"),
            End::Unnamed(label) => format!("({label})"),
            End::Absent => String::new(),
        };
        self.text(
            &format!(" {} {end}", self.group.text),
            |group| format!(" {} ", group.text),
            self.group.witness,
        )
    }

    /// The same query with every group written out as relationships.
    fn written_out(&self) -> String {
        let end = match self.end {
            End::Named(label) => format!("(b{label})"),
            End::Unnamed(label) => format!("({label})"),
            End::Absent => "()".to_owned(),
        };
        self.text(
            &format!("{}{end}", written_hops(self.group.hops, "r1")),
            |group| written_hops(group.hops, ""),
            self.group.witness.map(|_| "r1"),
        )
    }

    fn text(&self, first: &str, next: impl Fn(&Group) -> String, witness: Option<&str>) -> String {
        let (before, source) = match (self.bound, self.optional) {
            (Bound::EarlierMatch, _) => ("MATCH (x:A)-[:R]->(b) ", "(x)"),
            (_, true) => ("MATCH (x:A) ", "(x)"),
            (_, false) => ("", "(x:A)"),
        };
        let optional = if self.optional { "OPTIONAL " } else { "" };
        let bind_end = if self.bound == Bound::SameMatch {
            "(b), "
        } else {
            ""
        };
        let then = match &self.then {
            Then::Nothing => String::new(),
            Then::Group(group) => format!("{}(c)", next(group)),
            Then::Relationship => ", (x)-[:R]->(c)".to_owned(),
        };
        let mut columns = vec!["x.id".to_owned()];
        if matches!(self.end, End::Named(_)) {
            columns.push("b.id".to_owned());
        }
        if !matches!(self.then, Then::Nothing) {
            columns.push("c.id".to_owned());
        }
        if let Some(witness) = witness.filter(|_| self.optional) {
            columns.push(format!("{witness} IS NULL"));
        }
        format!(
            "{before}{optional}MATCH {bind_end}{source}{first}{then} RETURN {}",
            columns.join(", ")
        )
    }

    /// The rows openCypher gives, worked out on [`EDGES`].
    fn expected(&self) -> Vec<String> {
        let mut rows = Vec::new();
        for x in (0..NODES.len()).filter(|&n| NODES[n].contains(&"A")) {
            let entering: Vec<Option<usize>> = if self.bound == Bound::EarlierMatch {
                walk(x, &[R], &[])
                    .into_iter()
                    .map(|(b, _)| Some(b))
                    .collect()
            } else {
                vec![None]
            };
            for bound in entering {
                let found = self.matches(x, bound);
                if found.is_empty() && self.optional {
                    rows.push(self.row(x, bound, None, true));
                }
                for (b, c) in found {
                    rows.push(self.row(x, Some(b), c, false));
                }
            }
        }
        rows.sort();
        rows
    }

    /// The pairs of end and `c` that one entering row matches.
    fn matches(&self, x: usize, bound: Option<usize>) -> Vec<(usize, Option<usize>)> {
        let mut found = Vec::new();
        for (b, used) in walk(x, self.group.hops, &[]) {
            if !self.end.admits(b) || bound.is_some_and(|bound| bound != b) {
                continue;
            }
            let after = match &self.then {
                Then::Nothing => {
                    found.push((b, None));
                    continue;
                }
                Then::Group(group) => walk(b, group.hops, &used),
                Then::Relationship => walk(x, &[R], &used),
            };
            found.extend(after.into_iter().map(|(c, _)| (b, Some(c))));
        }
        found
    }

    fn row(&self, x: usize, b: Option<usize>, c: Option<usize>, failed: bool) -> String {
        let id = |n: Option<usize>| {
            n.map_or(Value::Null, |n| {
                Value::Int(i64::try_from(n).expect("a node index is small"))
            })
        };
        let mut values = vec![id(Some(x))];
        if matches!(self.end, End::Named(_)) {
            values.push(id(b));
        }
        if !matches!(self.then, Then::Nothing) {
            values.push(id(c));
        }
        if self.optional && self.group.witness.is_some() {
            values.push(Value::Bool(failed));
        }
        row_text(&values)
    }
}

/// Every walk of `hops` from `from` that reuses no relationship of `used`: its
/// last node, and the relationships used then.
fn walk(from: usize, hops: &[Hop], used: &[usize]) -> Vec<(usize, Vec<usize>)> {
    let Some((hop, rest)) = hops.split_first() else {
        return vec![(from, used.to_vec())];
    };
    let mut walks = Vec::new();
    for (i, &(ty, start, end)) in EDGES.iter().enumerate() {
        if used.contains(&i) || !hop.types.contains(&ty) {
            continue;
        }
        let to = if start == from {
            end
        } else if hop.undirected && end == from {
            start
        } else {
            continue;
        };
        let mut used = used.to_vec();
        used.push(i);
        walks.extend(walk(to, rest, &used));
    }
    walks
}

/// `-[:R]->()-[:S]->`, the first relationship called `name`.
fn written_hops(hops: &[Hop], name: &str) -> String {
    hops.iter()
        .enumerate()
        .map(|(i, hop)| {
            let name = if i == 0 { name } else { "" };
            let arrow = if hop.undirected { "-" } else { "->" };
            format!("-[{name}:{}]{arrow}", hop.types.join("|"))
        })
        .collect::<Vec<_>>()
        .join("()")
}

fn row_text(values: &[Value]) -> String {
    values
        .iter()
        .map(|value| match value {
            Value::Int(i) => i.to_string(),
            other => format!("{other:?}"),
        })
        .collect::<Vec<_>>()
        .join("|")
}

async fn rows(session: &Session, query: &str) -> Result<Vec<String>> {
    let result = session
        .query(query)
        .await
        .map_err(|e| anyhow!("{query}: {e}"))?;
    let mut rows: Vec<String> = result.rows().iter().map(|r| row_text(r.values())).collect();
    rows.sort();
    Ok(rows)
}

/// The graph of [`NODES`] and [`EDGES`], with `R` and `S` declared.
async fn graph(flushed: bool) -> Result<Uni> {
    let db = Uni::in_memory().build().await?;
    let all = ["A", "B", "C"];
    let mut schema = db.schema();
    for label in all {
        schema = schema.label(label).property("id", DataType::Int64).done();
    }
    schema
        .edge_type("R", &all, &all)
        .edge_type("S", &all, &all)
        .apply()
        .await?;
    let nodes = NODES
        .iter()
        .enumerate()
        .map(|(id, labels)| format!("(n{id}:{} {{id: {id}}})", labels.join(":")));
    let edges = EDGES
        .iter()
        .map(|(ty, start, end)| format!("(n{start})-[:{ty}]->(n{end})"));
    let parts: Vec<String> = nodes.chain(edges).collect();
    let tx = db.session().tx().await?;
    tx.execute(&format!("CREATE {}", parts.join(", "))).await?;
    tx.commit().await?;
    if flushed {
        db.flush().await?;
    }
    Ok(db)
}

/// Runs every case as `text` writes it and compares the rows with the model.
async fn check(cases: &[Case], flushed: bool, text: impl Fn(&Case) -> String) -> Result<()> {
    let db = graph(flushed).await?;
    let session = db.session();
    let mut wrong = Vec::new();
    for case in cases {
        let query = text(case);
        let want = case.expected();
        match rows(&session, &query).await {
            Ok(got) if got == want => {}
            Ok(got) => wrong.push(format!("{query}\n  got:  {got:?}\n  want: {want:?}")),
            Err(e) => wrong.push(format!("failed: {e}")),
        }
    }
    ensure!(
        wrong.is_empty(),
        "flushed: {flushed}, {} of {} cases differ, the first:\n{}",
        wrong.len(),
        cases.len(),
        wrong[..wrong.len().min(20)].join("\n")
    );
    Ok(())
}

/// The model against answers read off the graph by hand.
#[test]
fn the_model_agrees_with_answers_counted_by_hand() {
    let case = |group, end, bound, then| Case {
        group,
        end,
        bound,
        then,
        optional: false,
    };
    // `R` leaves 0 for 2 (B), 1 (A) and 3 (C), and 1 for 2 (B) and 4 (A, B).
    assert_eq!(
        case(ONE_HOP, End::Named(":B|C"), Bound::No, Then::Nothing).expected(),
        ["0|2", "0|3", "1|2", "1|4"]
    );
    assert_eq!(
        case(ONE_HOP, End::Named(""), Bound::EarlierMatch, Then::Nothing).expected(),
        ["0|1", "0|2", "0|3", "1|2", "1|4"]
    );
    // Two different relationships out of `x`: three of 0 in 6 orders, two of 1
    // in 2.
    assert_eq!(
        case(ONE_HOP, End::Named(""), Bound::No, Then::Relationship).expected(),
        [
            "0|1|2", "0|1|3", "0|2|1", "0|2|3", "0|3|1", "0|3|2", "1|2|4", "1|4|2"
        ]
    );
    // `S` leaves 2 and 4, both for 3.
    assert_eq!(
        case(ONE_HOP, End::Absent, Bound::No, Then::Group(THEN_S)).expected(),
        ["0|3", "1|3", "1|3"]
    );
}

/// The tests of one group: its 200 surroundings, before and after a flush, as
/// quantified and as written out. One test each, to stay far below the time a
/// test may take.
macro_rules! matches_the_model {
    ($($(#[$doc:meta])* $name:ident: $group:expr;)*) => {$(
        $(#[$doc])*
        mod $name {
            use super::*;

            #[tokio::test(flavor = "multi_thread")]
            async fn quantified() -> Result<()> {
                check(&Case::product($group), false, Case::quantified).await
            }

            #[tokio::test(flavor = "multi_thread")]
            async fn quantified_after_a_flush() -> Result<()> {
                check(&Case::product($group), true, Case::quantified).await
            }

            #[tokio::test(flavor = "multi_thread")]
            async fn written_out() -> Result<()> {
                check(&Case::product($group), false, Case::written_out).await
            }

            #[tokio::test(flavor = "multi_thread")]
            async fn written_out_after_a_flush() -> Result<()> {
                check(&Case::product($group), true, Case::written_out).await
            }
        }
    )*};
}

matches_the_model! {
    one_hop: ONE_HOP;
    one_hop_unnamed: ONE_HOP_UNNAMED;
    two_steps_unnamed: TWO_STEPS_UNNAMED;
    two_iterations: TWO_ITERATIONS;
    /// An unnamed group of one hop is a variable-length relationship, which
    /// walks undeclared types too.
    unnamed_with_undeclared_type: UNNAMED_WITH_UNDECLARED_TYPE;
}

/// Any other group walks declared types only. An undeclared one beside a
/// declared one is refused as it is alone, not left out of the answer.
#[tokio::test(flavor = "multi_thread")]
async fn a_group_refuses_an_undeclared_type_beside_a_declared_one() -> Result<()> {
    let db = graph(false).await?;
    let session = db.session();
    let mut wrong = Vec::new();
    for group in [
        "((u)-[:Q]->(v)){1}",
        "((u)-[:R|Q]->(v)){1}",
        "((u)-[:Q|R]->(v)){1,2}",
        "(()-[:R]->()-[:S|Q]->()){1}",
        "(()-[:R|Q]->()-[:S]->()){1}",
    ] {
        for query in [
            format!("MATCH (x:A) {group} (b) RETURN x.id, b.id"),
            format!("MATCH (x:A) OPTIONAL MATCH (x) {group} (b) RETURN x.id, b.id"),
            format!("MATCH (x:A) RETURN x.id, COUNT {{ MATCH (x) {group} (b) }}"),
        ] {
            match rows(&session, &query).await {
                Ok(got) => wrong.push(format!("{query}: answered {got:?}")),
                Err(e) => {
                    let text = e.to_string();
                    if !text.contains("'Q'") || !text.contains("not declared") {
                        wrong.push(format!("{query}: another error: {text}"));
                    }
                }
            }
        }
    }
    ensure!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// Label expressions on the end of a group that may take no step at all, and
/// of a group inside a subquery.
#[tokio::test(flavor = "multi_thread")]
async fn either_label_ends_a_group() -> Result<()> {
    for flushed in [false, true] {
        let db = graph(flushed).await?;
        let session = db.session();
        let mut wrong = Vec::new();
        for (query, want) in [
            // No step ends at `x` itself, and of the three only 4 is a B.
            (
                "MATCH (x:A) ((u)-[:R]->(v)){0,1} (b:B|C) RETURN x.id, b.id",
                vec!["0|2", "0|3", "1|2", "1|4", "4|4"],
            ),
            (
                "MATCH (x) RETURN x.id, COUNT { MATCH (x) ((u)-[:R]->(v)){1} (b:A|C) }",
                vec!["0|2", "1|1", "2|1", "3|0", "4|0", "5|0"],
            ),
            (
                "MATCH (x) WHERE EXISTS { MATCH (x) (()-[:R]->()-[:S]->()){1} (b:B|C) } \
                 RETURN x.id",
                vec!["0", "1"],
            ),
        ] {
            match rows(&session, query).await {
                Ok(got) if got == want => {}
                Ok(got) => wrong.push(format!("{query}\n  got:  {got:?}\n  want: {want:?}")),
                Err(e) => wrong.push(format!("failed: {e}")),
            }
        }
        ensure!(wrong.is_empty(), "flushed: {flushed}\n{}", wrong.join("\n"));
    }
    Ok(())
}

/// A relationship cannot be the node a step ends at, in a group or not.
#[tokio::test(flavor = "multi_thread")]
async fn a_relationship_variable_does_not_end_a_group() -> Result<()> {
    let db = graph(false).await?;
    let session = db.session();
    for step in ["-[:R]->", " ((u)-[:R]->(v)){1} "] {
        let query = format!("MATCH (x:A)-[r:R]->() MATCH (x){step}(r) RETURN x.id");
        let refused = rows(&session, &query)
            .await
            .expect_err("a relationship is not a node")
            .to_string();
        ensure!(refused.contains("VariableTypeConflict"), "{refused}");
    }
    Ok(())
}

/// A relationship follows a group as it follows another relationship, and does
/// not walk what the group walked.
#[tokio::test(flavor = "multi_thread")]
async fn a_relationship_follows_a_group() -> Result<()> {
    for flushed in [false, true] {
        let db = graph(flushed).await?;
        let session = db.session();
        for group in ["((u)-[:R]->(v)){1}", "(()-[:R]->()){1}"] {
            let query = format!("MATCH (x:A) {group} (b)-[:R]-(c) RETURN x.id, b.id, c.id");
            let written = "MATCH (x:A)-[:R]->(b)-[:R]-(c) RETURN x.id, b.id, c.id";
            // From 0: 2 has 1 and 0 (by the relationship back), 1 has 2 and 4,
            // 3 has none left. From 1: 2 has 0 twice, 4 has none left.
            let want = ["0|1|2", "0|1|4", "0|2|0", "0|2|1", "1|2|0", "1|2|0"];
            ensure!(rows(&session, written).await? == want, "written out");
            let got = rows(&session, &query).await?;
            ensure!(got == want, "flushed: {flushed}, {query}: {got:?}");
        }
    }
    Ok(())
}
