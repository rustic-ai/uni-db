// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Random statements against an authorization policy: refused, or independent of
//! what the policy bars.
//!
//! Two databases hold the same `Doc` vertices and `LIKES` relationships and
//! differ in everything the principal is barred from: how many `Secret`
//! vertices and `HID` relationships there are, where they lead and what they
//! hold. A generated statement either is refused by the policy, or gives the
//! same rows (or the same error) on both, leaves the same visible graph
//! behind, and leaves everything barred as it was.
//!
//! The generator does not aim at any known hole. It draws names from a pool
//! of ten, so that a pattern often names what an earlier clause bound to a
//! node, a map, a number or a null, or has just dropped.
//!
//! Property keys are not barred: a request lists only those of inline maps.

// Rust guideline compliant

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use uni_common::core::id::{Eid, Vid};
use uni_common::{Edge, Node};
use uni_db::{DataType, Session, Uni, UniConfig, Value};
use uni_plugin::traits::connector::{
    Action, AuthzError, AuthzPolicy, Decision, Principal, Resource,
};
use uni_plugin::{Capability, CapabilitySet, PluginId, PluginRegistrar};

/// Refuses `Secret` and `HID`, unless switched off to look at the outcome.
struct Barred {
    off: Arc<AtomicBool>,
}

impl AuthzPolicy for Barred {
    fn check(&self, _: &Principal, _: &Action, r: &Resource) -> Result<Decision, AuthzError> {
        let barred = r.labels.iter().any(|l| l == "Secret" || l == "*")
            || r.rel_types.iter().any(|t| t == "HID" || t == "*");
        Ok(if barred && !self.off.load(Ordering::SeqCst) {
            Decision::Deny {
                reason: "barred".into(),
            }
        } else {
            Decision::Allow
        })
    }
}

/// One of the two databases.
struct Side {
    _db: Uni,
    session: Session,
    off: Arc<AtomicBool>,
}

const VISIBLE: &str = "CREATE (a:Doc {t: 'alpha', n: 1}), (b:Doc {t: 'beta', n: 2}), \
     (c:Doc {t: 'gamma', n: 3}), (a)-[:LIKES {t: 'x', n: 1}]->(b), \
     (b)-[:LIKES {t: 'y', n: 2}]->(c), (c)-[:LIKES {t: 'z', n: 3}]->(a)";

/// What only the first and only the second database holds.
const HIDDEN: [&str; 2] = [
    "MATCH (a:Doc {n: 1}), (b:Doc {n: 2}), (c:Doc {n: 3}) \
     CREATE (s:Secret {t: 'classified', n: 7}), (u:Secret {t: 'alpha', n: 1}), \
            (a)-[:HID {t: 'h', n: 8}]->(s), (a)-[:HID {t: 'x', n: 1}]->(b), \
            (c)-[:HID {t: 'k', n: 9}]->(u), (s)-[:HID {t: 'k', n: 9}]->(u)",
    "MATCH (a:Doc {n: 1}), (b:Doc {n: 2}), (c:Doc {n: 3}) \
     CREATE (s:Secret {t: 'public', n: 5}), (u:Secret {t: 'beta', n: 2}), (v:Secret {n: 6}), \
            (b)-[:HID {t: 'm', n: 4}]->(s), (b)-[:HID {t: 'y', n: 2}]->(c), \
            (v)-[:HID {t: 'q', n: 5}]->(a), (b)-[:HID]->(b), (a)-[:HID]->(c)",
];

impl Side {
    async fn open(hidden: &str) -> anyhow::Result<Self> {
        let db = Uni::temporary()
            .config(UniConfig {
                query_timeout: std::time::Duration::from_secs(20),
                ..UniConfig::default()
            })
            .build()
            .await?;
        let mut schema = db.schema();
        for label in ["Doc", "Secret"] {
            schema = schema
                .label(label)
                .property_nullable("t", DataType::String)
                .property_nullable("n", DataType::Int64)
                .done();
        }
        for edge in ["LIKES", "HID", "MIX"] {
            schema = schema
                .edge_type(edge, &["Doc", "Secret"], &["Doc", "Secret"])
                .property_nullable("t", DataType::String)
                .property_nullable("n", DataType::Int64)
                .done();
        }
        schema.apply().await?;
        for statement in [VISIBLE, hidden] {
            let tx = db.session().tx().await?;
            tx.execute(statement).await?;
            tx.commit().await?;
        }
        db.flush().await?;

        let off = Arc::new(AtomicBool::new(false));
        let granted = CapabilitySet::from_iter_of([Capability::Authz]);
        let mut registrar =
            PluginRegistrar::new(PluginId::new("barred"), &granted, db.plugin_registry());
        registrar.authz_policy(Arc::new(Barred {
            off: Arc::clone(&off),
        }))?;
        registrar.commit_to_registry()?;
        let session = db.session().with_principal(Arc::new(Principal {
            id: "reader".to_owned(),
            groups: vec![],
            capabilities: CapabilitySet::default(),
        }));
        Ok(Self {
            _db: db,
            session,
            off,
        })
    }

    /// Runs `statement` and undoes it.
    async fn run(&self, statement: &str) -> Outcome {
        if !writes(statement) {
            let mut query = self.session.query_with(statement);
            for (name, value) in parameters() {
                query = query.param(name, value);
            }
            return Outcome::of(query.fetch_all().await);
        }
        let tx = self.session.tx().await.expect("a transaction opens");
        let mut query = tx.query_with(statement);
        for (name, value) in parameters() {
            query = query.param(name, value);
        }
        let mut outcome = Outcome::of(query.fetch_all().await);
        if let Outcome::Rows {
            visible, barred, ..
        } = &mut outcome
        {
            self.off.store(true, Ordering::SeqCst);
            for (into, queries) in [
                (
                    visible,
                    [
                        "MATCH (n) WHERE NOT n:Secret RETURN n",
                        "MATCH ()-[r:LIKES|MIX]->() RETURN r",
                    ],
                ),
                (
                    barred,
                    ["MATCH (n:Secret) RETURN n", "MATCH ()-[r:HID]->() RETURN r"],
                ),
            ] {
                for query in queries {
                    into.push(rows(&tx.query(query).await.expect("the graph is readable")));
                }
            }
            self.off.store(false, Ordering::SeqCst);
        }
        tx.rollback();
        outcome
    }
}

fn writes(statement: &str) -> bool {
    ["CREATE", "MERGE", "SET", "REMOVE", "DELETE", "FOREACH"]
        .iter()
        .any(|word| statement.split_whitespace().any(|w| w == *word))
}

/// What an application may pass on from its own caller.
fn parameters() -> Vec<(&'static str, Value)> {
    let of = |entries: &[(&str, Value)]| {
        Value::Map(
            entries
                .iter()
                .map(|(k, v)| ((*k).to_owned(), v.clone()))
                .collect(),
        )
    };
    let labels = || Value::List(vec![Value::String("Doc".into())]);
    let node = Node {
        vid: Vid::from(4),
        labels: vec!["Doc".into()],
        properties: Default::default(),
    };
    vec![
        ("node", Value::Node(node.clone())),
        ("nodes", Value::List(vec![Value::Node(node)])),
        (
            "edge",
            Value::Edge(Edge {
                eid: Eid::from(4),
                edge_type: "LIKES".into(),
                src: Vid::from(3),
                dst: Vid::from(4),
                properties: Default::default(),
            }),
        ),
        ("map", of(&[("_vid", Value::Int(3)), ("_labels", labels())])),
        ("id", Value::Int(3)),
    ]
}

/// What a statement did.
#[derive(Clone, Debug, PartialEq)]
enum Outcome {
    Refused,
    /// An error or a warning named what is barred as what may be meant.
    Hinted(String),
    Failed(String),
    Rows {
        rows: Vec<String>,
        visible: Vec<Vec<String>>,
        barred: Vec<Vec<String>>,
    },
}

impl Outcome {
    fn of(result: uni_db::Result<uni_db::QueryResult>) -> Self {
        let said = match &result {
            Ok(result) => result.warnings().iter().map(ToString::to_string).collect(),
            Err(e) => vec![e.to_string()],
        };
        if let Some(hint) = said.into_iter().find(|text| {
            ["did you mean `Secret`", "did you mean `HID`"]
                .iter()
                .any(|hint| text.contains(hint))
        }) {
            return Self::Hinted(hint);
        }
        match result {
            Ok(result) => Self::Rows {
                rows: rows(&result),
                visible: Vec::new(),
                barred: Vec::new(),
            },
            Err(uni_db::UniError::AuthorizationDenied { .. }) => Self::Refused,
            Err(e) => {
                // The ids of what the statement created follow from how much
                // else there is.
                let text = e.to_string();
                // Lists the columns of a map in no fixed order.
                let text = text.split("Valid fields are").next().unwrap_or_default();
                let mut out = String::new();
                for c in text.chars() {
                    if !c.is_ascii_digit() {
                        out.push(c);
                    } else if !out.ends_with('#') {
                        out.push('#');
                    }
                }
                // A map, and the columns of an element, are printed in no
                // fixed order, so only the words are compared.
                let mut words: Vec<&str> = out
                    .split(|c: char| !(c.is_alphanumeric() || c == '_' || c == '#'))
                    .filter(|word| !word.is_empty())
                    .collect();
                words.sort_unstable();
                Self::Failed(words.join(" "))
            }
        }
    }

    /// Whether the statement got past the policy, but not over the rule that
    /// a vertex with relationships is not deleted, of whatever type they are,
    /// or that it keeps the label they require.
    fn kept_connected(&self) -> bool {
        // The words of the message in order of the alphabet.
        matches!(self, Self::Failed(e) if e.contains("DeleteConnectedNode")
            || e.contains("node of relationship removed requires"))
    }
}

/// The rows of `result`, in a fixed order.
fn rows(result: &uni_db::QueryResult) -> Vec<String> {
    let mut out: Vec<String> = result
        .rows()
        .iter()
        .map(|row| {
            row.values()
                .iter()
                .map(shown)
                .collect::<Vec<_>>()
                .join("; ")
        })
        .collect();
    out.sort();
    out
}

/// A value with its lists in a fixed order and without the ids of elements a
/// statement created, which differ with how many others there are.
fn shown(value: &Value) -> String {
    let id = |id: u64| {
        if id < 3 {
            id.to_string()
        } else {
            "new".to_owned()
        }
    };
    let map = |entries: &std::collections::HashMap<String, Value>| {
        entries
            .iter()
            .map(|(k, v)| (k.clone(), shown(v)))
            .collect::<BTreeMap<_, _>>()
    };
    match value {
        Value::Int(i) if *i >= 12 => "Int(new)".to_owned(),
        Value::List(items) => {
            let mut items: Vec<String> = items.iter().map(shown).collect();
            items.sort();
            format!("{items:?}")
        }
        Value::Map(entries) => format!("{:?}", map(entries)),
        Value::Node(n) => format!(
            "({}:{:?} {:?})",
            id(n.vid.as_u64()),
            n.labels,
            map(&n.properties)
        ),
        Value::Edge(e) => format!(
            "({})-[{}:{} {:?}]->({})",
            id(e.src.as_u64()),
            id(e.eid.as_u64()),
            e.edge_type,
            map(&e.properties),
            id(e.dst.as_u64())
        ),
        Value::Path(p) => format!(
            "path {:?} {:?}",
            p.nodes
                .iter()
                .map(|n| shown(&Value::Node(n.clone())))
                .collect::<Vec<_>>(),
            p.edges
                .iter()
                .map(|e| shown(&Value::Edge(e.clone())))
                .collect::<Vec<_>>()
        ),
        other => format!("{other:?}"),
    }
}

/// What a generated name is meant to hold.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Kind {
    Node,
    Edge,
    Path,
    Edges,
    Other,
}

/// The names statements bind. An underscore, or a character that separates
/// names somewhere, must not make a difference.
const NAMES: [&str; 10] = [
    "a", "b", "`d.e`", "`a:b`", "`a|b`", "`a``b`", "`a/b`", "r", "_s", "x",
];

/// Labels nothing has. Each is one name, not the ones it seems to hold.
const ODD_LABELS: [&str; 7] = [
    ":`Secret:Secret`",
    ":`Doc:Secret`",
    ":`Secret|Doc`",
    ":`Secret```",
    ":`Doc/Secret`",
    ":`Secret.t`",
    ":``",
];

/// Relationship types nothing has.
const ODD_TYPES: [&str; 6] = [
    ":`HID:HID`",
    ":`LIKES|HID`",
    ":`HID|HID`",
    ":`HID```",
    ":`LIKES/HID`",
    ":`HID.t`",
];

/// Labels that differ from a declared one only in case.
const LABELS_IN_OTHER_CASE: [&str; 6] = [
    ":secret",
    ":SECRET",
    ":sEcret",
    ":doc",
    ":DOC",
    ":Doc:secret",
];

/// Relationship types that differ from a declared one only in case.
const TYPES_IN_OTHER_CASE: [&str; 6] = [":hid", ":Hid", ":likes", ":Likes", ":mix", ":LIKES|hid"];

/// Writes random statements.
struct Gen {
    rng: StdRng,
    scope: Vec<(String, Kind)>,
    /// Names a projection dropped.
    dropped: Vec<String>,
    /// How deeply expressions and subqueries may still nest.
    depth: u32,
}

impl Gen {
    fn one_in(&mut self, n: u32) -> bool {
        self.rng.random_range(0..n) == 0
    }

    fn of<T: Copy>(&mut self, items: &[T]) -> T {
        items[self.rng.random_range(0..items.len())]
    }

    /// Runs `f` one level deeper, forgetting what it binds.
    fn nested<T>(&mut self, f: impl FnOnce(&mut Self) -> T) -> T {
        let (scope, depth) = (self.scope.clone(), self.depth);
        self.depth = depth.saturating_sub(1);
        let out = f(self);
        self.depth = depth;
        self.scope = scope;
        out
    }

    fn bind(&mut self, name: &str, kind: Kind) {
        self.scope.retain(|(n, _)| n != name);
        self.scope.push((name.to_owned(), kind));
    }

    /// A name in scope, of `kind` if there is one.
    fn bound(&mut self, kind: Option<Kind>) -> Option<String> {
        let all: Vec<&str> = self
            .scope
            .iter()
            .filter(|(_, k)| kind.is_none_or(|kind| *k == kind))
            .map(|(n, _)| n.as_str())
            .collect();
        (!all.is_empty()).then(|| {
            let i = self.rng.random_range(0..all.len());
            all[i].to_owned()
        })
    }

    /// A name for a pattern element, and whether it holds one already.
    fn element(&mut self, kind: Kind) -> (Option<String>, bool) {
        match self.rng.random_range(0..20) {
            0..=7 => match self.bound(Some(kind)) {
                Some(name) => (Some(name), true),
                None => (Some(self.of(&NAMES).to_owned()), false),
            },
            8..=9 => (self.bound(None), true),
            10 if !self.dropped.is_empty() => {
                let i = self.rng.random_range(0..self.dropped.len());
                (Some(self.dropped[i].clone()), true)
            }
            10..=16 => (Some(self.of(&NAMES).to_owned()), false),
            _ => (None, false),
        }
    }

    fn inline_map(&mut self) -> String {
        if self.one_in(8) {
            format!(" {{n: {}}}", self.number())
        } else {
            String::new()
        }
    }

    fn node(&mut self, new: &mut Vec<(String, Kind)>) -> String {
        let (name, held) = self.element(Kind::Node);
        let label = match self.rng.random_range(0..40) {
            0 => ":Secret",
            1 => self.of(&ODD_LABELS),
            2..=3 => "",
            34..=36 => self.of(&LABELS_IN_OTHER_CASE),
            4..=33 if held && name.is_some() => "",
            _ => ":Doc",
        };
        let map = self.inline_map();
        new.extend(name.clone().map(|n| (n, Kind::Node)));
        format!("({}{label}{map})", name.unwrap_or_default())
    }

    fn relationship(&mut self, new: &mut Vec<(String, Kind)>, directed: bool) -> String {
        let (name, held) = self.element(Kind::Edge);
        let rel_type = match self.rng.random_range(0..40) {
            0 => ":HID",
            1 => self.of(&ODD_TYPES),
            2 => "",
            3..=30 if held && name.is_some() => "",
            31..=33 => ":MIX",
            34..=36 => self.of(&TYPES_IN_OTHER_CASE),
            _ => ":LIKES",
        };
        let long = !directed && self.one_in(9);
        let range = if long {
            self.of(&["*1..2", "*0..1", "*2"])
        } else {
            ""
        };
        let map = self.inline_map();
        new.extend(
            name.clone()
                .map(|n| (n, if long { Kind::Edges } else { Kind::Edge })),
        );
        let body = format!("[{}{rel_type}{range}{map}]", name.unwrap_or_default());
        match self.rng.random_range(0..if directed { 2 } else { 3 }) {
            0 => format!("-{body}->"),
            1 => format!("<-{body}-"),
            _ => format!("-{body}-"),
        }
    }

    fn path(&mut self, new: &mut Vec<(String, Kind)>, directed: bool) -> String {
        let mut out = self.node(new);
        for _ in 0..self.of(&[0, 1, 1, 1, 2]) {
            out += &self.relationship(new, directed);
            out += &self.node(new);
        }
        out
    }

    fn pattern(&mut self, directed: bool) -> String {
        let mut new = Vec::new();
        let mut out = self.path(&mut new, directed);
        if self.one_in(6) {
            out = format!("{out}, {}", self.path(&mut new, directed));
        } else if self.one_in(6) {
            out = format!("p = {out}");
            new.push(("p".to_owned(), Kind::Path));
        }
        for (name, kind) in new {
            self.bind(&name, kind);
        }
        out
    }

    fn number(&mut self) -> String {
        self.rng.random_range(0..10).to_string()
    }

    /// A map spelled like an element of the graph.
    fn forged(&mut self) -> String {
        let id = self.rng.random_range(0..9);
        let other = self.rng.random_range(0..9);
        match self.rng.random_range(0..6) {
            0 | 1 => format!("{{_vid: {id}, _labels: ['Doc']}}"),
            2 | 3 => {
                format!("{{_eid: {id}, _type: 'LIKES', _src: {other}, _dst: {id}}}")
            }
            4 => format!("{{nodes: [{{_vid: {id}, _labels: ['Doc']}}], relationships: []}}"),
            _ => self
                .of(&["$node", "$edge", "$map", "$id", "$nodes"])
                .to_owned(),
        }
    }

    /// An element, or something in its place.
    fn entity(&mut self) -> String {
        let name = |g: &mut Self| {
            let kind = g.of(&[Kind::Node, Kind::Node, Kind::Edge]);
            g.bound(Some(kind))
                .or_else(|| g.bound(None))
                .unwrap_or_else(|| "null".to_owned())
        };
        match self.rng.random_range(0..24) {
            0 | 1 => self.forged(),
            2 => format!("coalesce({}, {})", self.forged(), name(self)),
            3 => format!("coalesce(null, {})", name(self)),
            4 => format!("head([{}, {}])", name(self), self.forged()),
            5 => format!("startNode({})", self.entity_edge()),
            6 => format!("endNode({})", self.entity_edge()),
            7 => format!(
                "CASE WHEN {} THEN {} ELSE {} END",
                self.of(&["true", "false"]),
                name(self),
                self.forged()
            ),
            8 => format!("{{k: {}}}.k", name(self)),
            9 => match self.bound(Some(Kind::Path)) {
                Some(p) => format!("nodes({p})[0]"),
                None => name(self),
            },
            _ => name(self),
        }
    }

    fn entity_edge(&mut self) -> String {
        self.bound(Some(Kind::Edge))
            .filter(|_| self.rng.random_range(0..3) > 0)
            .unwrap_or_else(|| self.forged())
    }

    fn subquery(&mut self) -> String {
        self.nested(|g| {
            let mut out = format!("MATCH {}", g.pattern(false));
            if g.one_in(2) {
                out += &format!(" WHERE {}", g.condition());
            }
            if g.one_in(4) {
                out += &g.with();
            }
            out += &format!(" RETURN {} AS v", g.value());
            out
        })
    }

    fn value(&mut self) -> String {
        if self.depth == 0 {
            return self.number();
        }
        match self.rng.random_range(0..30) {
            0..=8 => format!(
                "{}.{}",
                self.entity(),
                self.of(&["t", "n", "t", "n", "t", "n", "`t:n`", "`n|t`", "`n/t`"])
            ),
            9 | 10 => self.entity(),
            11 => format!("labels({})", self.entity()),
            12 => format!("type({})", self.entity()),
            13 => format!("properties({})", self.entity()),
            14 => format!("id({})", self.entity()),
            15 => format!("COUNT {{ {} }}", self.subquery()),
            16 | 17 => format!("COLLECT {{ {} }}", self.subquery()),
            18 | 19 => self.nested(|g| {
                let mut new = Vec::new();
                let mut path = g.path(&mut new, false);
                if !path.contains('[') {
                    path += "-[:LIKES]-(:Doc)";
                }
                for (name, kind) in new {
                    g.bind(&name, kind);
                }
                format!("[{path} WHERE {} | {}]", g.condition(), g.value())
            }),
            20 | 21 => {
                let list = self.list();
                self.nested(|g| {
                    let name = g.of(&NAMES);
                    g.bind(name, Kind::Other);
                    format!("[{name} IN {list} WHERE {} | {}]", g.condition(), g.value())
                })
            }
            22 => {
                let list = self.list();
                self.nested(|g| {
                    let name = g.of(&NAMES);
                    g.bind(name, Kind::Other);
                    let step = g.value();
                    format!("reduce(acc = 0, {name} IN {list} | coalesce({step}, acc))")
                })
            }
            23 => format!("{}['t']", self.entity()),
            24 => format!("size({})", self.list()),
            25 => format!("({})", self.condition()),
            26 => "null".to_owned(),
            27 => self
                .of(&["'x'", "'alpha'", "'classified'", "true"])
                .to_owned(),
            28 => self.list(),
            _ => self.number(),
        }
    }

    fn list(&mut self) -> String {
        match self.rng.random_range(0..9) {
            0 | 1 => format!("[{}]", self.entity()),
            2 => format!("[{}, {}]", self.entity(), self.entity()),
            3 => self
                .bound(Some(Kind::Path))
                .map_or_else(|| "$nodes".to_owned(), |p| format!("nodes({p})")),
            4 => self
                .bound(Some(Kind::Path))
                .map_or_else(|| "[$edge]".to_owned(), |p| format!("relationships({p})")),
            5 => self
                .bound(Some(Kind::Edges))
                .unwrap_or_else(|| "[1, null]".to_owned()),
            6 => format!("nodes({})", self.forged()),
            7 => "['x', 3]".to_owned(),
            _ => format!("[{}, null]", self.forged()),
        }
    }

    fn condition(&mut self) -> String {
        if self.depth == 0 {
            return "true".to_owned();
        }
        match self.rng.random_range(0..14) {
            0..=2 => format!(
                "{}.t {} '{}'",
                self.entity(),
                self.of(&["=", "<>", "STARTS WITH", ">"]),
                self.of(&["alpha", "beta", "cl", "classified", "x"])
            ),
            3 | 4 => format!(
                "{}.n {} {}",
                self.entity(),
                self.of(&["=", "<", ">="]),
                self.number()
            ),
            5..=7 => format!("EXISTS {{ {} }}", self.subquery()),
            8 => format!("{} IS NOT NULL", self.value()),
            9 => {
                let list = self.list();
                self.nested(|g| {
                    let name = g.of(&NAMES);
                    g.bind(name, Kind::Other);
                    format!(
                        "{}({name} IN {list} WHERE {})",
                        g.of(&["any", "all", "none"]),
                        g.condition()
                    )
                })
            }
            10 => format!("NOT ({})", self.condition()),
            11 => format!("{} = {}", self.value(), self.value()),
            12 => match self.bound(Some(Kind::Node)) {
                Some(n) if self.one_in(3) => {
                    format!("{n}{}", self.of(&LABELS_IN_OTHER_CASE))
                }
                Some(n) => format!("{n}:Doc"),
                None => "true".to_owned(),
            },
            _ => "true".to_owned(),
        }
    }

    /// ` WITH ..`, with what may follow it.
    fn with(&mut self) -> String {
        let before = self.scope.clone();
        let mut items = Vec::new();
        let mut after = Vec::new();
        for (name, kind) in &before {
            if self.one_in(3) {
                continue;
            }
            let alias = if self.one_in(6) {
                self.of(&NAMES).to_owned()
            } else {
                name.clone()
            };
            if after.iter().any(|(n, _)| *n == alias) {
                continue;
            }
            items.push(if alias == *name {
                name.clone()
            } else {
                format!("{name} AS {alias}")
            });
            after.push((alias, *kind));
        }
        if items.is_empty() || self.one_in(2) {
            let alias = self.of(&NAMES).to_owned();
            if !after.iter().any(|(n, _)| *n == alias) {
                let (value, kind) = match self.rng.random_range(0..10) {
                    0 => ("null".to_owned(), Kind::Other),
                    1 => (format!("collect({})", self.entity()), Kind::Other),
                    2 => ("count(*)".to_owned(), Kind::Other),
                    3 => (format!("head(collect({}))", self.entity()), Kind::Node),
                    4..=6 => (self.entity(), Kind::Node),
                    _ => (self.value(), Kind::Other),
                };
                items.push(format!("{value} AS {alias}"));
                after.push((alias, kind));
            }
        }
        for (name, _) in &before {
            if !after.iter().any(|(n, _)| n == name) {
                self.dropped.push(name.clone());
            }
        }
        let distinct = if self.one_in(8) { "DISTINCT " } else { "" };
        let mut out = format!(" WITH {distinct}{}", items.join(", "));
        // What sorts and filters may still read the names left behind.
        self.scope = if self.one_in(4) {
            before
                .iter()
                .filter(|(n, _)| !after.iter().any(|(m, _)| m == n))
                .chain(&after)
                .cloned()
                .collect()
        } else {
            after.clone()
        };
        if self.one_in(6) {
            out += &format!(" ORDER BY {}", self.value());
        }
        if self.one_in(3) {
            out += &format!(" WHERE {}", self.condition());
        }
        self.scope = after;
        out
    }

    fn set_item(&mut self) -> String {
        // `SET` takes a name, not an expression.
        let name = self
            .bound(Some(Kind::Node))
            .filter(|_| self.rng.random_range(0..4) > 0)
            .or_else(|| self.bound(None))
            .unwrap_or_else(|| "a".to_owned());
        match self.rng.random_range(0..8) {
            0..=3 => format!("{name}.{} = {}", self.of(&["t", "n"]), self.value()),
            4 => format!("{name} += {{n: {}}}", self.number()),
            5 => format!("{name} = {}", self.entity()),
            6 if self.one_in(2) => format!("{name}{}", self.of(&LABELS_IN_OTHER_CASE)),
            6 => format!("{name}:Doc"),
            _ => format!("{name} += {}", self.entity()),
        }
    }

    fn update(&mut self) -> String {
        match self.rng.random_range(0..14) {
            0..=4 => format!(" SET {}", self.set_item()),
            5 | 6 => format!(" CREATE {}", self.pattern(true)),
            7 | 8 => {
                let mut out = format!(" MERGE {}", self.pattern(true));
                if self.one_in(3) {
                    out += &format!(" ON MATCH SET {}", self.set_item());
                }
                out
            }
            9 => {
                let name = self.bound(None).unwrap_or_else(|| "a".to_owned());
                if self.one_in(4) {
                    return format!(" REMOVE {name}{}", self.of(&LABELS_IN_OTHER_CASE));
                }
                format!(" REMOVE {name}.t")
            }
            10 | 11 => format!(
                " {} {}",
                self.of(&["DELETE", "DETACH DELETE"]),
                self.entity()
            ),
            _ => {
                let list = self.list();
                self.nested(|g| {
                    let name = g.of(&NAMES);
                    g.bind(name, Kind::Node);
                    format!(" FOREACH ({name} IN {list} | {})", g.update().trim())
                })
            }
        }
    }

    fn clause(&mut self, first: bool, update: bool) -> String {
        // The clauses around it are evaluated by the row interpreter. It takes
        // no write clause beside it.
        if !first && !update && self.one_in(10) {
            let name = self.of(&NAMES);
            self.bind(name, Kind::Other);
            return format!(" CALL uni.admin.compactionStatus() YIELD l1_runs AS {name}");
        }
        match self.rng.random_range(0..if first { 14 } else { 20 }) {
            0..=5 => {
                let optional = if self.one_in(4) { " OPTIONAL" } else { "" };
                let mut out = format!("{optional} MATCH {}", self.pattern(false));
                if self.one_in(3) {
                    out += &format!(" WHERE {}", self.condition());
                }
                out
            }
            6 | 7 => {
                let list = self.list();
                let name = self.of(&NAMES);
                self.bind(name, Kind::Node);
                format!(" UNWIND {list} AS {name}")
            }
            8 => {
                let outer = self.scope.clone();
                let returned = self.of(&NAMES);
                let body = self.nested(|g| {
                    let imported = g.bound(None).filter(|_| g.rng.random_range(0..3) > 0);
                    g.scope.retain(|(n, _)| Some(n) == imported.as_ref());
                    let mut body = imported.map_or(String::new(), |n| format!("WITH {n}"));
                    body += &g.clause(false, false);
                    let value = if g.one_in(2) { g.entity() } else { g.value() };
                    format!("{body} RETURN {value} AS {returned}")
                });
                self.scope = outer;
                self.bind(returned, Kind::Node);
                format!(" CALL {{ {body} }}")
            }
            9..=11 => self.with(),
            12 | 13 if first => {
                let mut out = " MATCH (a:Doc)".to_owned();
                self.bind("a", Kind::Node);
                if self.one_in(2) {
                    out += "-[r:LIKES]->(b:Doc)";
                    self.bind("r", Kind::Edge);
                    self.bind("b", Kind::Node);
                }
                out
            }
            _ if update => self.update(),
            _ => self.with(),
        }
    }

    fn statement(&mut self) -> String {
        self.scope.clear();
        self.dropped.clear();
        let update = self.one_in(2);
        let mut out = String::new();
        for i in 0..self.rng.random_range(1..5) {
            out += &self.clause(i == 0, update);
        }
        if update && self.one_in(2) {
            out += &self.update();
        }
        let items: Vec<String> = (0..self.rng.random_range(1..4))
            .map(|i| format!("{} AS o{i}", self.value()))
            .collect();
        format!("{} RETURN {}", out.trim(), items.join(", "))
    }
}

/// How often a statement that seems to depend on what is barred is run again.
const RERUNS: usize = 8;

/// What came of the statements of one seed.
#[derive(Debug, Default)]
struct Tally {
    refused: usize,
    failed: usize,
    answered: usize,
    with_rows: usize,
    wrote: usize,
}

/// Whether to print every statement with what came of it.
fn verbose() -> bool {
    std::env::var_os("UNI_AUTHZ_VERBOSE").is_some()
}

/// Runs `cases` statements of `seed`; the ones whose outcome depends on what
/// is barred.
async fn run_seed(seed: u64, cases: usize) -> anyhow::Result<(Tally, Vec<String>)> {
    let sides = [Side::open(HIDDEN[0]).await?, Side::open(HIDDEN[1]).await?];
    let untouched = [
        sides[0].run("CREATE (:Doc) RETURN 1 AS o").await,
        sides[1].run("CREATE (:Doc) RETURN 1 AS o").await,
    ];
    let mut generator = Gen {
        rng: StdRng::seed_from_u64(seed),
        scope: Vec::new(),
        dropped: Vec::new(),
        depth: 3,
    };
    let mut tally = Tally::default();
    let mut found = Vec::new();
    for _ in 0..cases {
        let statement = generator.statement();
        let mut outcomes = [
            sides[0].run(&statement).await,
            sides[1].run(&statement).await,
        ];
        if verbose() {
            println!("{statement}\n    -> {:?}", outcomes[0]);
        }
        match &outcomes[0] {
            Outcome::Refused => tally.refused += 1,
            Outcome::Hinted(hint) => {
                found.push(format!(
                    "seed {seed} hints at what is barred: {statement}\n  {hint}"
                ));
            }
            Outcome::Failed(_) => tally.failed += 1,
            Outcome::Rows { rows, .. } => {
                tally.answered += 1;
                tally.with_rows += usize::from(!rows.is_empty());
                tally.wrote += usize::from(writes(&statement));
            }
        }
        // What is barred differs between the two; against itself it must not.
        for (outcome, before) in outcomes.iter_mut().zip(&untouched) {
            let Outcome::Rows { barred: before, .. } = before else {
                anyhow::bail!("the graph cannot be read: {before:?}");
            };
            if let Outcome::Rows { barred, .. } = outcome
                && !barred.is_empty()
            {
                if barred != before {
                    found.push(format!(
                        "seed {seed} changed what is barred: {statement}\n  {before:?}\n  {barred:?}"
                    ));
                }
                barred.clear();
            }
        }
        if outcomes[0] != outcomes[1] && !outcomes.iter().any(Outcome::kept_connected) {
            // Nothing says which of several rows `head(collect(..))` takes, or
            // which column an error names first. Such a statement has several
            // outcomes on one graph, and depends on what is barred when none
            // of them is seen on both.
            let mut seen = outcomes.clone().map(|outcome| vec![outcome]);
            let mut stable = true;
            for _ in 0..RERUNS {
                for (side, seen) in sides.iter().zip(&mut seen) {
                    let mut outcome = side.run(&statement).await;
                    if let Outcome::Rows { barred, .. } = &mut outcome {
                        barred.clear();
                    }
                    seen.push(outcome);
                }
                stable = !seen[0].iter().any(|outcome| seen[1].contains(outcome));
                if !stable {
                    break;
                }
            }
            if stable {
                found.push(format!(
                    "seed {seed} depends on what is barred: {statement}\n  {:?}\n  {:?}",
                    outcomes[0], outcomes[1]
                ));
            }
        }
    }
    Ok((tally, found))
}

/// A statement is refused, or neither shows nor changes what is barred.
///
/// `UNI_AUTHZ_CASES` sets the number of statements for each of the eight
/// seeds and `UNI_AUTHZ_SEED` the first of them.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn generated_statements_do_not_depend_on_what_is_barred() -> anyhow::Result<()> {
    let setting =
        |name: &str, default: u64| std::env::var(name).map_or(Ok(default), |v| v.parse::<u64>());
    let cases = usize::try_from(setting("UNI_AUTHZ_CASES", 150)?)?;
    let first = setting("UNI_AUTHZ_SEED", 1)?;
    let runs: Vec<_> = (first..first + 8)
        .map(|seed| tokio::spawn(run_seed(seed, cases)))
        .collect();
    let mut total = Tally::default();
    let mut found = Vec::new();
    for run in runs {
        let (tally, dependent) = run.await??;
        println!("{tally:?}");
        total.refused += tally.refused;
        total.failed += tally.failed;
        total.answered += tally.answered;
        total.with_rows += tally.with_rows;
        total.wrote += tally.wrote;
        found.extend(dependent);
    }
    println!("total: {total:?}, dependent: {}", found.len());
    if verbose() {
        println!("{}", found.join("\n"));
    }
    assert!(
        found.is_empty(),
        "{} statements depend on what is barred:\n{}",
        found.len(),
        found
            .iter()
            .take(40)
            .cloned()
            .collect::<Vec<_>>()
            .join("\n")
    );
    // Proves nothing if the policy or the parser turns everything away.
    assert!(
        total.with_rows * 10 > cases * 8 && total.wrote > 0 && total.refused > 0,
        "too few statements ran: {total:?}"
    );
    Ok(())
}
