//! Multi-clause query generator with a brute-force reference evaluator.
//!
//! [`Pipeline`] covers what the single-`MATCH` [`Case`](super::Case) cannot
//! reach: a `WHERE` whose variable an *earlier* clause bound. Queries mix
//! `MATCH`, `OPTIONAL MATCH`, `WITH` (which drops, renames and swaps names),
//! `UNWIND`, `CALL { }`, `CALL .. YIELD .. WHERE` and `UNION`. All variables come
//! from a pool of four names, so a dropped name is soon bound again, often to
//! another kind of value.
//!
//! Each pipeline renders in two forms, and has a third answer:
//!
//! - [`Pipeline::optimized`]: the query as a user would write it.
//! - [`Pipeline::reference`]: every `WHERE` is hidden from predicate placement,
//!   by `WITH *, (p) AS keep WHERE keep`, or by a `CASE` in an `OPTIONAL MATCH`,
//!   where dropping rows afterwards would not mean the same.
//! - [`Pipeline::eval`]: the answer openCypher defines, computed by nested loops
//!   over [`GRAPH`]. It catches what the two forms get wrong together.
//!
//! Generation decodes a tape of numbers: 0 is always the simplest choice and an
//! exhausted tape reads as 0, so proptest shrinks a query by shortening its tape.

// Rust guideline compliant

use std::collections::{BTreeMap, HashSet};
use std::fmt::Write as _;

/// A value of the reference evaluator. Entities are indexes into [`GRAPH`].
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Val {
    Int(i64),
    Text(String),
    Node(usize),
    Edge(usize),
    /// Last, as an ascending `ORDER BY` sorts it.
    Null,
}

/// One node: labels, `v`, `w`. Its `uid` is its index.
pub type NodeRow = (&'static [&'static str], Option<i64>, Option<i64>);
/// One relationship: type, source, target, `k`. Its `uid` is 100 + its index.
pub type EdgeRow = (&'static str, usize, usize, Option<i64>);

/// The graph every pipeline runs on.
pub struct Graph {
    pub nodes: &'static [NodeRow],
    pub edges: &'static [EdgeRow],
}

/// Labels P, Q and R are declared and S is not; R's properties differ from P's.
/// Type B declares its endpoints (P to Q), A declares none, C is not declared.
pub const GRAPH: Graph = Graph {
    nodes: &[
        (&["P"], Some(1), Some(1)),
        (&["P"], Some(2), None),
        (&["P", "Q"], Some(3), Some(3)),
        (&["Q"], Some(1), Some(5)),
        (&["Q"], None, Some(2)),
        (&["S"], Some(2), Some(2)),
        (&["S"], Some(5), None),
        (&["R"], Some(3), Some(1)),
        (&[], Some(2), Some(4)),
    ],
    edges: &[
        ("A", 0, 1, Some(1)),
        ("A", 1, 2, Some(2)),
        ("B", 0, 3, Some(3)),
        ("C", 0, 5, Some(1)),
        ("A", 0, 1, None),
        ("B", 2, 3, Some(1)),
        ("A", 2, 2, Some(5)),
        ("B", 2, 4, Some(2)),
        ("C", 5, 6, Some(2)),
        ("A", 3, 2, Some(3)),
        ("B", 1, 4, None),
        ("C", 4, 7, Some(4)),
        ("A", 8, 0, Some(2)),
    ],
};

const NAMES: [&str; 4] = ["a", "b", "c", "d"];
/// Z has no node.
const LABELS: [&str; 5] = ["P", "Q", "S", "R", "Z"];
const TYPES: [&str; 3] = ["A", "B", "C"];
/// Beyond this many rows a case is skipped instead of evaluated.
const MAX_ROWS: usize = 3000;
/// Beyond this many bindings in one clause a case is skipped too. A binding is
/// one way to match a pattern up to one of its nodes, for one entering row and
/// before the `WHERE`: rows an engine has to build, whatever is left of them.
///
/// Of 20,000 random cases it skips 14 that [`MAX_ROWS`] keeps.
const MAX_BINDINGS: usize = 3000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Node,
    Edge,
    /// An entity a `CALL { }` returned: a value to later clauses, whose
    /// properties can be read. The engine refuses it as a pattern element.
    NodeValue,
    EdgeValue,
    Int,
    Text,
}

impl Kind {
    fn is_entity(self) -> bool {
        !matches!(self, Kind::Int | Kind::Text)
    }
}

type Scope = Vec<(String, Kind)>;
type Row = BTreeMap<String, Val>;

#[derive(Clone, Debug)]
enum Term {
    Prop(String, &'static str),
    Var(String),
    Const(i64),
}

#[derive(Clone, Debug)]
enum Pred {
    Cmp(Term, &'static str, Term),
    IsNull(Term, bool),
    /// `x:P OR x:Q ..`, or a single check.
    Labels(String, Vec<&'static str>),
    /// `type(x) = 'A' OR ..`, or a single comparison.
    Types(String, Vec<&'static str>),
    In(Term, Vec<i64>),
    TextEq(String, &'static str),
    Or(Box<Pred>, Box<Pred>),
    Not(Box<Pred>),
}

#[derive(Clone, Debug)]
struct NodePat {
    var: Option<String>,
    /// Alternatives; empty means any node.
    labels: Vec<&'static str>,
}

#[derive(Clone, Debug)]
struct RelPat {
    var: Option<String>,
    types: Vec<&'static str>,
    /// 1 outgoing, -1 incoming, 0 either.
    direction: i8,
    range: Option<(usize, usize)>,
}

#[derive(Clone, Debug)]
struct Path {
    start: NodePat,
    hops: Vec<(RelPat, NodePat)>,
}

#[derive(Clone, Debug)]
enum Item {
    Var(String),
    Prop(String, &'static str),
    Const(i64),
    Count,
}

#[derive(Clone, Debug)]
enum Step {
    Match {
        optional: bool,
        paths: Vec<Path>,
        /// The variables this clause binds.
        created: Vec<String>,
        preds: Vec<Pred>,
    },
    With {
        items: Vec<(String, Item, Kind)>,
        distinct: bool,
        limit: Option<usize>,
        preds: Vec<Pred>,
    },
    Unwind(Vec<i64>, String),
    /// `CALL uni.schema.labels() YIELD label AS x WHERE ..`.
    Procedure(String, Vec<Pred>),
    Subquery(Pipeline),
}

/// A generated query, or the body of a `CALL { }`.
#[derive(Clone, Debug)]
pub struct Pipeline {
    /// Variables a `CALL { }` body imports with its leading `WITH`. Without
    /// any it has no such clause, and sees every name of the enclosing row.
    imports: Vec<String>,
    steps: Vec<(Step, Vec<String>)>,
    ret: Vec<(Option<Item>, String)>,
    /// `UNION` (`false`) or `UNION ALL` (`true`) with another arm.
    union: Option<(bool, Box<Pipeline>)>,
}

// ── Generation ───────────────────────────────────────────────────────────────

struct Tape<'t> {
    data: &'t [u16],
    at: usize,
}

impl Tape<'_> {
    fn exhausted(&self) -> bool {
        self.at >= self.data.len()
    }

    fn pick(&mut self, n: usize) -> usize {
        let v = self.data.get(self.at).copied().unwrap_or(0);
        self.at += 1;
        usize::from(v) % n
    }

    /// True in one case of `n`; false on an exhausted tape.
    fn one_in(&mut self, n: usize) -> bool {
        self.pick(n) == n - 1
    }

    fn of<T: Clone>(&mut self, items: &[T]) -> T {
        items[self.pick(items.len())].clone()
    }

    /// One or more distinct members of `all`.
    fn some_of(&mut self, all: &[&'static str], most: usize) -> Vec<&'static str> {
        let mut out: Vec<&'static str> = Vec::new();
        for _ in 0..=self.pick(most) {
            let one = self.of(all);
            if !out.contains(&one) {
                out.push(one);
            }
        }
        out
    }
}

fn free_name(t: &mut Tape<'_>, scope: &Scope) -> Option<String> {
    let free: Vec<&str> = NAMES
        .into_iter()
        .filter(|n| scope.iter().all(|(s, _)| s != n))
        .collect();
    (!free.is_empty()).then(|| t.of(&free).to_string())
}

fn of_kind(scope: &Scope, kind: Kind) -> Vec<String> {
    scope
        .iter()
        .filter(|(_, k)| *k == kind)
        .map(|(n, _)| n.clone())
        .collect()
}

fn gen_node(t: &mut Tape<'_>, scope: &mut Scope, must_name: bool) -> NodePat {
    let bound = of_kind(scope, Kind::Node);
    let choice = if must_name { 0 } else { t.pick(5) };
    let var = match choice {
        0..=2 => free_name(t, scope).inspect(|n| scope.push((n.clone(), Kind::Node))),
        3 if !bound.is_empty() => Some(t.of(&bound)),
        _ => None,
    };
    let labels = match t.pick(5) {
        0 | 1 => vec![],
        2 | 3 => vec![t.of(&LABELS)],
        _ => t.some_of(&LABELS, 2),
    };
    NodePat { var, labels }
}

fn gen_paths(t: &mut Tape<'_>, scope: &mut Scope) -> Vec<Path> {
    let before = scope.clone();
    let mut used_rels: Vec<String> = Vec::new();
    let mut paths = Vec::new();
    for _ in 0..=usize::from(t.one_in(4)) {
        let start = gen_node(t, scope, scope.is_empty());
        let mut hops = Vec::new();
        for _ in 0..[0, 1, 1, 2][t.pick(4)] {
            let range = t.one_in(8).then(|| {
                let lo = t.pick(2);
                (lo, lo + 1)
            });
            let rebind: Vec<String> = of_kind(&before, Kind::Edge)
                .into_iter()
                .filter(|v| !used_rels.contains(v))
                .collect();
            let var = if range.is_some() {
                None
            } else if !rebind.is_empty() && t.one_in(8) {
                let v = t.of(&rebind);
                used_rels.push(v.clone());
                Some(v)
            } else if t.one_in(2) {
                free_name(t, scope).inspect(|n| scope.push((n.clone(), Kind::Edge)))
            } else {
                None
            };
            let types = if t.one_in(2) {
                t.some_of(&TYPES, 2)
            } else {
                vec![]
            };
            let direction = t.of(&[1, 1, -1, 0]);
            let rel = RelPat {
                var,
                types,
                direction,
                range,
            };
            hops.push((rel, gen_node(t, scope, false)));
        }
        paths.push(Path { start, hops });
    }
    paths
}

fn gen_term(t: &mut Tape<'_>, scope: &Scope) -> Option<Term> {
    let (name, kind) = t.of(scope);
    match kind {
        Kind::Node | Kind::NodeValue => Some(Term::Prop(name, t.of(&["v", "w"]))),
        Kind::Edge | Kind::EdgeValue => Some(Term::Prop(name, "k")),
        Kind::Int => Some(Term::Var(name)),
        Kind::Text => None,
    }
}

fn gen_pred(t: &mut Tape<'_>, scope: &Scope, depth: usize) -> Option<Pred> {
    let nodes = of_kind(scope, Kind::Node);
    let edges = of_kind(scope, Kind::Edge);
    let texts = of_kind(scope, Kind::Text);
    Some(match t.pick(12) {
        0..=2 => Pred::Cmp(
            gen_term(t, scope)?,
            t.of(&["=", ">", "<", "<>"]),
            Term::Const(1 + t.pick(4) as i64),
        ),
        3 | 4 => Pred::Cmp(gen_term(t, scope)?, t.of(&["=", "<"]), gen_term(t, scope)?),
        5 => Pred::IsNull(gen_term(t, scope)?, t.one_in(2)),
        6 => Pred::IsNull(Term::Var(t.of(scope).0), t.one_in(2)),
        7 if !nodes.is_empty() => Pred::Labels(t.of(&nodes), t.some_of(&LABELS, 3)),
        8 if !edges.is_empty() => Pred::Types(t.of(&edges), t.some_of(&TYPES, 3)),
        9 => Pred::In(gen_term(t, scope)?, vec![1, 2 + t.pick(3) as i64]),
        10 if !texts.is_empty() => Pred::TextEq(t.of(&texts), t.of(&["P", "Z"])),
        _ if depth > 0 => return None,
        10 => Pred::Not(Box::new(gen_pred(t, scope, 1)?)),
        11 => Pred::Or(
            Box::new(gen_pred(t, scope, 1)?),
            Box::new(gen_pred(t, scope, 1)?),
        ),
        _ => return None,
    })
}

fn gen_preds(t: &mut Tape<'_>, scope: &Scope) -> Vec<Pred> {
    if scope.is_empty() {
        return Vec::new();
    }
    let n = [1, 1, 2, 3, 0][t.pick(5)];
    (0..n).filter_map(|_| gen_pred(t, scope, 0)).collect()
}

fn gen_with(t: &mut Tape<'_>, scope: &mut Scope) -> Step {
    let mut items: Vec<(String, Item, Kind)> = Vec::new();
    let taken = |items: &[(String, Item, Kind)], n: &str| items.iter().any(|(o, _, _)| o == n);
    for (name, kind) in scope.iter() {
        let out = match t.pick(4) {
            0 => name.clone(),
            1 | 2 => t.of(&NAMES).to_string(),
            _ => continue,
        };
        if !taken(&items, &out) {
            items.push((out, Item::Var(name.clone()), *kind));
        }
    }
    let extra = t.of(&NAMES).to_string();
    if (items.is_empty() || t.one_in(3)) && !taken(&items, &extra) {
        let item = match t.pick(3) {
            0 => Item::Const(t.pick(3) as i64),
            1 => match gen_term(t, scope) {
                Some(Term::Prop(v, p)) => Item::Prop(v, p),
                _ => Item::Const(1),
            },
            _ => Item::Count,
        };
        items.push((extra, item, Kind::Int));
    }
    *scope = items.iter().map(|(n, _, k)| (n.clone(), *k)).collect();
    let distinct = t.one_in(4);
    let limit = t.one_in(3).then(|| 1 + t.pick(4));
    let preds = if t.one_in(3) {
        gen_preds(t, scope)
    } else {
        Vec::new()
    };
    Step::With {
        items,
        distinct,
        limit,
        preds,
    }
}

fn names(scope: &Scope) -> Vec<String> {
    scope.iter().map(|(n, _)| n.clone()).collect()
}

/// One small `MATCH`: a node, or one relationship.
fn gen_small_match(t: &mut Tape<'_>, scope: &mut Scope, optional: bool, filtered: bool) -> Step {
    let before = scope.len();
    let label = |t: &mut Tape<'_>| {
        if t.one_in(2) {
            vec![t.of(&LABELS)]
        } else {
            vec![]
        }
    };
    let fresh = |t: &mut Tape<'_>, scope: &mut Scope, kind: Kind| {
        free_name(t, scope).inspect(|n| scope.push((n.clone(), kind)))
    };
    let bound = of_kind(scope, Kind::Node);
    let var = if !bound.is_empty() && t.one_in(3) {
        Some(t.of(&bound))
    } else {
        fresh(t, scope, Kind::Node)
    };
    let labels = label(t);
    let start = NodePat { var, labels };
    let mut hops = Vec::new();
    if t.one_in(2) {
        let types = if t.one_in(2) {
            t.some_of(&TYPES, 2)
        } else {
            vec![]
        };
        let rel = RelPat {
            var: fresh(t, scope, Kind::Edge),
            types,
            direction: 1,
            range: None,
        };
        let var = fresh(t, scope, Kind::Node);
        let labels = label(t);
        hops.push((rel, NodePat { var, labels }));
    }
    let created = names(&scope[before..].to_vec());
    let preds = if filtered {
        gen_placeable_preds(t, scope, before)
    } else {
        Vec::new()
    };
    Step::Match {
        optional,
        paths: vec![Path { start, hops }],
        created,
        preds,
    }
}

/// One or two predicates of the shapes the planner moves: a property against
/// a constant (9 is none's value), a label or type disjunction, and an equality
/// with a number bound earlier. Half name one of the first `earlier` variables,
/// which the clause did not bind itself.
fn gen_placeable_preds(t: &mut Tape<'_>, scope: &Scope, earlier: usize) -> Vec<Pred> {
    let mut out = Vec::new();
    for _ in 0..=usize::from(t.one_in(4)) {
        let among = if earlier > 0 && !t.one_in(2) {
            &scope[..earlier]
        } else {
            &scope[..]
        };
        if among.is_empty() {
            break;
        }
        let among = among.to_vec();
        let (name, kind) = t.of(&among);
        let choice = t.pick(4);
        out.extend(match kind {
            Kind::Node if choice == 3 => Some(Pred::Labels(name, two_of(t, &LABELS))),
            Kind::Edge if choice >= 2 => Some(Pred::Types(name, two_of(t, &TYPES))),
            Kind::Text => Some(Pred::TextEq(name, t.of(&["P", "Z"]))),
            _ => gen_term(t, &among).and_then(|term| {
                Some(match t.pick(7) {
                    0..=2 => Pred::Cmp(
                        term,
                        t.of(&["=", ">", "<"]),
                        Term::Const([9, 1, 2, 9, 3][t.pick(5)]),
                    ),
                    3 => Pred::IsNull(term, t.one_in(3)),
                    4 => Pred::In(term, vec![1, [2, 9][t.pick(2)]]),
                    _ => {
                        let ints = of_kind(scope, Kind::Int);
                        let other = if ints.is_empty() {
                            gen_term(t, scope)?
                        } else {
                            Term::Var(t.of(&ints))
                        };
                        Pred::Cmp(term, "=", other)
                    }
                })
            }),
        });
    }
    out
}

/// Two different members of `all`.
fn two_of(t: &mut Tape<'_>, all: &[&'static str]) -> Vec<&'static str> {
    let first = t.pick(all.len());
    let second = (first + 1 + t.pick(all.len() - 1)) % all.len();
    vec![all[first], all[second]]
}

/// The shape the placement rules are about: variables bound by one or two
/// small clauses, something in between that drops, renames, limits or
/// aggregates them, then a filtered `MATCH`.
fn gen_focused_steps(t: &mut Tape<'_>, scope: &mut Scope) -> Vec<(Step, Vec<String>)> {
    let mut steps = Vec::new();
    for _ in 0..=usize::from(t.one_in(3)) {
        let step = match (t.pick(5), free_name(t, scope)) {
            (0, Some(var)) => {
                scope.push((var.clone(), Kind::Int));
                Step::Unwind(vec![1, 1 + t.pick(3) as i64], var)
            }
            // A leading OPTIONAL MATCH has no entering rows, so what its own
            // WHERE rejects must still leave one NULL row.
            (choice, _) => {
                let filtered = t.one_in(3);
                gen_small_match(t, scope, choice % 2 == 1, filtered)
            }
        };
        steps.push((step, names(scope)));
    }
    let between = match t.pick(8) {
        0 | 1 => None,
        2..=5 => Some(gen_with(t, scope)),
        6 => free_name(t, scope).map(|var| {
            scope.push((var.clone(), Kind::Text));
            let preds = gen_placeable_preds(t, scope, scope.len());
            Step::Procedure(var, preds)
        }),
        _ => gen_subquery(t, scope),
    };
    steps.extend(between.map(|step| (step, names(scope))));
    let optional = t.one_in(5);
    let last = gen_small_match(t, scope, optional, true);
    steps.push((last, names(scope)));
    steps
}

/// The clauses of one query arm; `scope` ends as the variables it leaves live.
fn gen_steps(t: &mut Tape<'_>, scope: &mut Scope, nested: bool) -> Vec<(Step, Vec<String>)> {
    let mut steps = Vec::new();
    let count = if nested { 1 + t.pick(2) } else { 1 + t.pick(5) };
    for i in 0..count {
        if i > 0 && t.exhausted() {
            break;
        }
        let choice = if i == 0 { t.pick(3) } else { t.pick(12) };
        let step = match choice {
            0 | 1 | 3 | 4 => gen_match(t, scope, false),
            2 | 5 => gen_match(t, scope, true),
            6..=8 => gen_with(t, scope),
            9 => match free_name(t, scope) {
                Some(var) => {
                    scope.push((var.clone(), Kind::Int));
                    Step::Unwind((0..=t.pick(3)).map(|_| 1 + t.pick(3) as i64).collect(), var)
                }
                None => gen_with(t, scope),
            },
            10 if !nested => match free_name(t, scope) {
                Some(var) => {
                    scope.push((var.clone(), Kind::Text));
                    let preds = gen_preds(t, scope);
                    Step::Procedure(var, preds)
                }
                None => gen_with(t, scope),
            },
            11 if !nested => gen_subquery(t, scope).unwrap_or_else(|| gen_with(t, scope)),
            _ => gen_match(t, scope, false),
        };
        steps.push((step, names(scope)));
    }
    steps
}

fn gen_match(t: &mut Tape<'_>, scope: &mut Scope, optional: bool) -> Step {
    let before = scope.len();
    let paths = gen_paths(t, scope);
    let created = names(&scope[before..].to_vec());
    let preds = gen_preds(t, scope);
    Step::Match {
        optional,
        paths,
        created,
        preds,
    }
}

fn gen_subquery(t: &mut Tape<'_>, scope: &mut Scope) -> Option<Step> {
    let out = free_name(t, scope)?;
    // Without a leading `WITH` the body sees every name of the enclosing row.
    let imports: Scope = if t.one_in(3) {
        Vec::new()
    } else {
        vec![t.of(scope)]
    };
    let visible = if imports.is_empty() {
        scope.clone()
    } else {
        imports.clone()
    };
    let arm = |t: &mut Tape<'_>, entity: bool| {
        let mut inner = visible.clone();
        let steps = gen_steps(t, &mut inner, true);
        let (name, kind) = t.of(&inner);
        let (item, kind) = match kind {
            Kind::Node | Kind::NodeValue if !entity => (Item::Prop(name, "v"), Kind::Int),
            Kind::Edge | Kind::EdgeValue if !entity => (Item::Prop(name, "k"), Kind::Int),
            Kind::Text => (Item::Const(1), Kind::Int),
            Kind::Node | Kind::NodeValue => (Item::Var(name), Kind::NodeValue),
            Kind::Edge | Kind::EdgeValue => (Item::Var(name), Kind::EdgeValue),
            Kind::Int => (Item::Var(name), Kind::Int),
        };
        let body = Pipeline {
            imports: names(&imports),
            steps,
            ret: vec![(Some(item), out.clone())],
            union: None,
        };
        (body, kind)
    };
    let union = t.one_in(3);
    let (mut body, kind) = arm(t, !union);
    if union {
        body.union = Some((t.one_in(2), Box::new(arm(t, false).0)));
    }
    scope.push((out, kind));
    Some(Step::Subquery(body))
}

fn gen_arm(t: &mut Tape<'_>, pad: bool) -> Pipeline {
    let mut scope = Vec::new();
    let steps = if t.one_in(3) {
        gen_steps(t, &mut scope, false)
    } else {
        gen_focused_steps(t, &mut scope)
    };
    let mut ret: Vec<(Option<Item>, String)> = Vec::new();
    for (i, slot) in scope
        .iter()
        .map(Some)
        .chain(std::iter::repeat(None))
        .take(4)
        .enumerate()
    {
        let item = match slot {
            Some((n, k)) if k.is_entity() => Some(Item::Prop(n.clone(), "uid")),
            Some((n, _)) => Some(Item::Var(n.clone())),
            None if pad => None,
            None => break,
        };
        ret.push((item, format!("r{i}")));
    }
    Pipeline {
        imports: Vec::new(),
        steps,
        ret,
        union: None,
    }
}

impl Pipeline {
    /// Decodes `tape` into a query.
    pub fn decode(tape: &[u16]) -> Self {
        let mut t = Tape { data: tape, at: 0 };
        let union = t.one_in(10);
        let mut first = gen_arm(&mut t, union);
        if union {
            first.union = Some((t.one_in(2), Box::new(gen_arm(&mut t, true))));
        }
        first
    }
}

// ── Rendering ────────────────────────────────────────────────────────────────

impl Term {
    fn render(&self) -> String {
        match self {
            Term::Prop(v, p) => format!("{v}.{p}"),
            Term::Var(v) => v.clone(),
            Term::Const(c) => c.to_string(),
        }
    }
}

impl Pred {
    fn render(&self) -> String {
        let any = |parts: Vec<String>| match parts.len() {
            1 => parts[0].clone(),
            _ => format!("({})", parts.join(" OR ")),
        };
        match self {
            Pred::Cmp(l, op, r) => format!("{} {op} {}", l.render(), r.render()),
            Pred::IsNull(t, negated) => {
                format!(
                    "{} IS {}NULL",
                    t.render(),
                    if *negated { "NOT " } else { "" }
                )
            }
            Pred::Labels(v, labels) => any(labels.iter().map(|l| format!("{v}:{l}")).collect()),
            Pred::Types(v, types) => {
                any(types.iter().map(|x| format!("type({v}) = '{x}'")).collect())
            }
            Pred::In(t, list) => format!("{} IN {list:?}", t.render()),
            Pred::TextEq(v, s) => format!("{v} = '{s}'"),
            Pred::Or(l, r) => format!("({} OR {})", l.render(), r.render()),
            Pred::Not(p) => format!("NOT ({})", p.render()),
        }
    }
}

fn conjunction(preds: &[Pred]) -> String {
    preds
        .iter()
        .map(Pred::render)
        .collect::<Vec<_>>()
        .join(" AND ")
}

impl NodePat {
    fn render(&self) -> String {
        let labels = if self.labels.is_empty() {
            String::new()
        } else {
            format!(":{}", self.labels.join("|"))
        };
        format!("({}{labels})", self.var.as_deref().unwrap_or(""))
    }
}

impl RelPat {
    fn render(&self) -> String {
        let mut inner = self.var.clone().unwrap_or_default();
        if !self.types.is_empty() {
            let _ = write!(inner, ":{}", self.types.join("|"));
        }
        if let Some((lo, hi)) = self.range {
            let _ = write!(inner, "*{lo}..{hi}");
        }
        match self.direction {
            1 => format!("-[{inner}]->"),
            -1 => format!("<-[{inner}]-"),
            _ => format!("-[{inner}]-"),
        }
    }
}

fn render_paths(paths: &[Path]) -> String {
    paths
        .iter()
        .map(|p| {
            let mut s = p.start.render();
            for (rel, node) in &p.hops {
                s += &rel.render();
                s += &node.render();
            }
            s
        })
        .collect::<Vec<_>>()
        .join(", ")
}

impl Item {
    fn render(&self) -> String {
        match self {
            Item::Var(v) => v.clone(),
            Item::Prop(v, p) => format!("{v}.{p}"),
            Item::Const(c) => c.to_string(),
            Item::Count => "count(*)".to_string(),
        }
    }
}

/// ` WHERE p`, or in the reference form the barrier that hides `p`.
fn render_where(preds: &[Pred], live: &[String], hide: bool) -> String {
    match (preds.is_empty(), hide) {
        (true, _) => String::new(),
        (false, false) => format!(" WHERE {}", conjunction(preds)),
        (false, true) => format!(
            " WITH *, ({}) AS keep WHERE keep WITH {}",
            conjunction(preds),
            live.join(", ")
        ),
    }
}

impl Pipeline {
    fn render(&self, hide: bool) -> String {
        let mut out = String::new();
        if !self.imports.is_empty() {
            let _ = write!(out, "WITH {} ", self.imports.join(", "));
        }
        for (step, live) in &self.steps {
            match step {
                Step::Match {
                    optional,
                    paths,
                    preds,
                    ..
                } => {
                    let opt = if *optional { "OPTIONAL " } else { "" };
                    let _ = write!(out, "{opt}MATCH {}", render_paths(paths));
                    if *optional && hide && !preds.is_empty() {
                        let p = conjunction(preds);
                        let _ = write!(out, " WHERE CASE WHEN {p} THEN true ELSE false END");
                    } else {
                        out += &render_where(preds, live, hide);
                    }
                }
                Step::With {
                    items,
                    distinct,
                    limit,
                    preds,
                } => {
                    let list: Vec<String> = items
                        .iter()
                        .map(|(o, i, _)| format!("{} AS {o}", i.render()))
                        .collect();
                    let d = if *distinct { "DISTINCT " } else { "" };
                    let _ = write!(out, "WITH {d}{}", list.join(", "));
                    if let Some(n) = limit {
                        let keys: Vec<String> = items
                            .iter()
                            .map(|(o, _, k)| match k {
                                k if k.is_entity() => format!("{o}.uid"),
                                _ => o.clone(),
                            })
                            .collect();
                        let _ = write!(out, " ORDER BY {} LIMIT {n}", keys.join(", "));
                    }
                    out += &render_where(preds, live, false);
                }
                Step::Unwind(values, var) => {
                    let _ = write!(out, "UNWIND {values:?} AS {var}");
                }
                Step::Procedure(var, preds) => {
                    let _ = write!(out, "CALL uni.schema.labels() YIELD label AS {var}");
                    out += &render_where(preds, live, hide);
                }
                Step::Subquery(body) => {
                    let _ = write!(out, "CALL {{ {} }}", body.render(hide));
                }
            }
            out.push(' ');
        }
        let ret: Vec<String> = self
            .ret
            .iter()
            .map(|(i, a)| {
                let e = i.as_ref().map_or("null".to_string(), Item::render);
                format!("{e} AS {a}")
            })
            .collect();
        let _ = write!(out, "RETURN {}", ret.join(", "));
        if let Some((all, other)) = &self.union {
            let kw = if *all { "UNION ALL" } else { "UNION" };
            let _ = write!(out, " {kw} {}", other.render(hide));
        }
        out
    }

    /// The query with every predicate where a user would write it.
    pub fn optimized(&self) -> String {
        self.render(false)
    }

    /// The same query with every predicate hidden from placement.
    pub fn reference(&self) -> String {
        self.render(true)
    }

    /// Whether some clause has a predicate, so the two forms differ.
    pub fn has_predicate(&self) -> bool {
        self.optimized() != self.reference()
    }
}

// ── Reference evaluation ─────────────────────────────────────────────────────

/// What a pipeline is evaluated against besides [`GRAPH`].
pub struct World {
    /// The rows of `CALL uni.schema.labels()`.
    pub labels: Vec<String>,
}

fn property(v: &Val, prop: &str) -> Val {
    let int = |o: Option<i64>| o.map_or(Val::Null, Val::Int);
    match (v, prop) {
        (Val::Node(n), "uid") => Val::Int(*n as i64),
        (Val::Edge(e), "uid") => Val::Int(100 + *e as i64),
        (Val::Node(n), "v") => int(GRAPH.nodes[*n].1),
        (Val::Node(n), "w") => int(GRAPH.nodes[*n].2),
        (Val::Edge(e), "k") => int(GRAPH.edges[*e].3),
        _ => Val::Null,
    }
}

impl Term {
    fn eval(&self, row: &Row) -> Val {
        match self {
            Term::Prop(v, p) => property(&row[v], p),
            Term::Var(v) => row[v].clone(),
            Term::Const(c) => Val::Int(*c),
        }
    }
}

/// Three-valued OR.
fn or3(l: Option<bool>, r: Option<bool>) -> Option<bool> {
    match (l, r) {
        (Some(true), _) | (_, Some(true)) => Some(true),
        (Some(false), Some(false)) => Some(false),
        _ => None,
    }
}

impl Pred {
    fn eval(&self, row: &Row) -> Option<bool> {
        match self {
            Pred::Cmp(l, op, r) => match (l.eval(row), r.eval(row)) {
                (Val::Null, _) | (_, Val::Null) => None,
                (l, r) => Some(match *op {
                    "=" => l == r,
                    "<>" => l != r,
                    "<" => l < r,
                    _ => l > r,
                }),
            },
            Pred::IsNull(t, negated) => Some((t.eval(row) == Val::Null) != *negated),
            Pred::Labels(v, labels) => match &row[v] {
                Val::Node(n) => Some(labels.iter().any(|l| GRAPH.nodes[*n].0.contains(l))),
                _ => None,
            },
            Pred::Types(v, types) => match &row[v] {
                Val::Edge(e) => Some(types.contains(&GRAPH.edges[*e].0)),
                _ => None,
            },
            Pred::In(t, list) => match t.eval(row) {
                Val::Int(i) => Some(list.contains(&i)),
                _ => None,
            },
            Pred::TextEq(v, s) => match &row[v] {
                Val::Text(x) => Some(x == s),
                _ => None,
            },
            Pred::Or(l, r) => or3(l.eval(row), r.eval(row)),
            Pred::Not(p) => p.eval(row).map(|b| !b),
        }
    }
}

fn passes(preds: &[Pred], row: &Row) -> bool {
    preds.iter().all(|p| p.eval(row) == Some(true))
}

/// Binds `name` to `val`, or checks it when bound. A bound NULL never matches.
fn bind(row: &mut Row, name: &Option<String>, val: Val) -> bool {
    match name {
        None => true,
        Some(n) => match row.get(n) {
            Some(old) => *old == val,
            None => {
                row.insert(n.clone(), val);
                true
            }
        },
    }
}

fn node_matches(pat: &NodePat, n: usize, row: &mut Row) -> bool {
    let labels = GRAPH.nodes[n].0;
    (pat.labels.is_empty() || pat.labels.iter().any(|l| labels.contains(l)))
        && bind(row, &pat.var, Val::Node(n))
}

/// The ends reached from `at` by one relationship: `(edge, other end)`.
fn step_from(rel: &RelPat, at: usize) -> Vec<(usize, usize)> {
    let mut out = Vec::new();
    for (i, (ty, from, to, _)) in GRAPH.edges.iter().enumerate() {
        if !rel.types.is_empty() && !rel.types.contains(ty) {
            continue;
        }
        if rel.direction >= 0 && *from == at {
            out.push((i, *to));
        }
        // A self-loop is one match of an undirected pattern, not two.
        if rel.direction <= 0 && *to == at && !(rel.direction == 0 && from == to) {
            out.push((i, *from));
        }
    }
    out
}

/// Every way to walk `rel` from `at`, reusing no relationship in `used`.
fn walks(rel: &RelPat, at: usize, used: &[usize]) -> Vec<(Vec<usize>, usize)> {
    let (lo, hi) = rel.range.unwrap_or((1, 1));
    let mut out = Vec::new();
    let mut frontier = vec![(Vec::new(), at)];
    for depth in 0..=hi {
        if depth >= lo {
            out.extend(frontier.iter().cloned());
        }
        if depth == hi {
            break;
        }
        let mut next = Vec::new();
        for (edges, end) in &frontier {
            for (e, to) in step_from(rel, *end) {
                if !used.contains(&e) && !edges.contains(&e) {
                    let mut longer: Vec<usize> = edges.clone();
                    longer.push(e);
                    next.push((longer, to));
                }
            }
        }
        frontier = next;
    }
    out
}

fn match_hops(
    path: &Path,
    hop: usize,
    at: usize,
    row: &Row,
    used: &[usize],
    bindings: &mut usize,
    out: &mut Vec<(Row, Vec<usize>)>,
) {
    *bindings += 1;
    let Some((rel, node)) = path.hops.get(hop) else {
        out.push((row.clone(), used.to_vec()));
        return;
    };
    for (edges, end) in walks(rel, at, used) {
        let mut row = row.clone();
        if rel.range.is_none() && !bind(&mut row, &rel.var, Val::Edge(edges[0])) {
            continue;
        }
        if node_matches(node, end, &mut row) {
            let used = [used, edges.as_slice()].concat();
            match_hops(path, hop + 1, end, &row, &used, bindings, out);
        }
    }
}

/// Every match of `paths` for `row`, or `None` once `bindings`, which counts on
/// over the rows of a clause, passes [`MAX_BINDINGS`].
fn eval_match(paths: &[Path], row: &Row, bindings: &mut usize) -> Option<Vec<Row>> {
    let mut states = vec![(row.clone(), Vec::new())];
    let mut matched = true;
    for path in paths {
        let mut next = Vec::new();
        for (row, used) in &states {
            for n in 0..GRAPH.nodes.len() {
                let mut row = row.clone();
                if node_matches(&path.start, n, &mut row) {
                    match_hops(path, 0, n, &row, used, bindings, &mut next);
                }
                if *bindings > MAX_BINDINGS {
                    return None;
                }
            }
        }
        // Nothing matched, but an engine may carry the row through the other
        // paths before it finds that out, so their bindings count.
        if next.is_empty() {
            matched = false;
        } else {
            states = next;
        }
    }
    if !matched {
        states.clear();
    }
    Some(states.into_iter().map(|(row, _)| row).collect())
}

fn eval_item(item: &Item, row: &Row) -> Val {
    match item {
        Item::Var(v) => row[v].clone(),
        Item::Prop(v, p) => property(&row[v], p),
        Item::Const(c) => Val::Int(*c),
        Item::Count => Val::Null,
    }
}

fn eval_with(items: &[(String, Item, Kind)], rows: &[Row]) -> Vec<Vec<Val>> {
    let project =
        |row: &Row| -> Vec<Val> { items.iter().map(|(_, i, _)| eval_item(i, row)).collect() };
    let Some(slot) = items.iter().position(|(_, i, _)| matches!(i, Item::Count)) else {
        return rows.iter().map(project).collect();
    };
    let mut groups: BTreeMap<Vec<Val>, i64> = BTreeMap::new();
    for row in rows {
        *groups.entry(project(row)).or_default() += 1;
    }
    // An aggregate without a grouping key answers once for no rows.
    if groups.is_empty() && items.len() == 1 {
        groups.insert(vec![Val::Null], 0);
    }
    groups
        .into_iter()
        .map(|(mut key, n)| {
            key[slot] = Val::Int(n);
            key
        })
        .collect()
}

fn dedup(rows: Vec<Vec<Val>>) -> Vec<Vec<Val>> {
    let mut seen = HashSet::new();
    rows.into_iter()
        .filter(|r| seen.insert(r.clone()))
        .collect()
}

impl Pipeline {
    /// The rows openCypher defines, or `None` when the case grows too large.
    ///
    /// `rejected` counts the rows a predicate dropped or null-extended.
    pub fn eval(&self, world: &World, rejected: &mut usize) -> Option<Vec<Vec<Val>>> {
        self.eval_from(&Row::new(), world, rejected)
    }

    fn eval_from(&self, outer: &Row, world: &World, rejected: &mut usize) -> Option<Vec<Vec<Val>>> {
        let start: Row = if self.imports.is_empty() {
            outer.clone()
        } else {
            self.imports
                .iter()
                .map(|n| (n.clone(), outer[n].clone()))
                .collect()
        };
        let mut rows = vec![start];
        for (step, _) in &self.steps {
            let mut next: Vec<Row> = Vec::new();
            match step {
                Step::Match {
                    optional,
                    paths,
                    created,
                    preds,
                } => {
                    let mut bindings = 0;
                    for row in &rows {
                        let mut found = eval_match(paths, row, &mut bindings)?;
                        let before = found.len();
                        found.retain(|r| passes(preds, r));
                        *rejected += before - found.len();
                        if found.is_empty() && *optional {
                            let mut null = row.clone();
                            null.extend(created.iter().map(|c| (c.clone(), Val::Null)));
                            found.push(null);
                        }
                        next.extend(found);
                        if next.len() > MAX_ROWS {
                            return None;
                        }
                    }
                }
                Step::With {
                    items,
                    distinct,
                    limit,
                    preds,
                } => {
                    let mut out = eval_with(items, &rows);
                    if *distinct {
                        out = dedup(out);
                    }
                    if let Some(n) = limit {
                        out.sort();
                        out.truncate(*n);
                    }
                    next = out
                        .into_iter()
                        .map(|vals| items.iter().map(|(o, _, _)| o.clone()).zip(vals).collect())
                        .filter(|r| passes(preds, r))
                        .collect();
                }
                Step::Unwind(values, var) => {
                    for row in &rows {
                        for v in values {
                            let mut row = row.clone();
                            row.insert(var.clone(), Val::Int(*v));
                            next.push(row);
                        }
                    }
                }
                Step::Procedure(var, preds) => {
                    for row in &rows {
                        for l in &world.labels {
                            let mut row = row.clone();
                            row.insert(var.clone(), Val::Text(l.clone()));
                            if passes(preds, &row) {
                                next.push(row);
                            } else {
                                *rejected += 1;
                            }
                        }
                    }
                }
                Step::Subquery(body) => {
                    for row in &rows {
                        for vals in body.eval_from(row, world, rejected)? {
                            let mut row = row.clone();
                            row.insert(body.ret[0].1.clone(), vals[0].clone());
                            next.push(row);
                        }
                    }
                }
            }
            if next.len() > MAX_ROWS {
                return None;
            }
            rows = next;
        }
        let mut out: Vec<Vec<Val>> = rows
            .iter()
            .map(|row| {
                self.ret
                    .iter()
                    .map(|(i, _)| i.as_ref().map_or(Val::Null, |i| eval_item(i, row)))
                    .collect()
            })
            .collect();
        if let Some((all, other)) = &self.union {
            out.extend(other.eval_from(outer, world, rejected)?);
            if !all {
                out = dedup(out);
            }
        }
        Some(out)
    }
}
