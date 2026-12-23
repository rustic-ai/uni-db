//! The parser's work must not multiply with nesting, for any bracketed form.
//!
//! pest does not remember what it parsed. When two alternatives of a rule start
//! alike, and the first fails only after a nested expression, the second parses
//! that expression again: twice the work per level, on valid text as well as on
//! broken text. Four such pairs were found one at a time, each by a fuzzer or a
//! hung query, and each test added since covered the pair that had just failed.
//!
//! So these tests cover the grammar instead. [`EXPRESSIONS`] has a form for
//! every bracketed rule an expression can nest in; each is nested in itself and
//! in every other, with a valid, a malformed and a missing innermost expression,
//! and the parser's own call count is limited in proportion to the text.
//! [`every_bracketed_rule_has_a_form`] reads the grammar files and fails when a
//! bracket is added that no form covers.
//!
//! [`pest::set_call_limit`] is process-wide, so these tests rely on nextest
//! running each in a process of its own, as the repository requires anyway.

// Rust guideline compliant

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;

use pest::Parser;

use super::locy_parser::{LocyParser, Rule as LocyRule};
use super::{CypherParser, Rule};

/// Forms that take an expression at `@` and are one themselves.
const EXPRESSIONS: &[&str] = &[
    // Grouping, lists, maps, calls and suffixes.
    "(@)",
    "-(@)",
    "NOT (@)",
    "[@]",
    "[1, @]",
    "{k: @}",
    "{k: 1, `l`: @}",
    "f(@)",
    "f(DISTINCT 1, @)",
    "x.f(@)",
    "(f)(@)",
    "a[@]",
    "a[@..2]",
    "a[1..@]",
    "a[..@]",
    "n{k: @}",
    "n{.*, k: @}",
    "(n){k: @}",
    "a IN [@]",
    "CASE WHEN a THEN @ END",
    "CASE @ WHEN 1 THEN 2 END",
    "CASE (@) WHEN 1 THEN 2 END",
    "CASE WHEN @ THEN 1 END",
    "CASE WHEN a THEN 1 ELSE @ END",
    // Keywords that are also function names.
    "count(@)",
    "count(DISTINCT @)",
    "count(@) OVER (PARTITION BY a)",
    "exists(@)",
    "exists(DISTINCT @)",
    "collect(@)",
    "all(x IN [1] WHERE @)",
    "all(x IN @ WHERE true)",
    "any(x IN [1] WHERE @)",
    "any(x IN @)",
    "none(x IN n.where WHERE @)",
    "single(x IN [@])",
    "reduce(a = 0, x IN [1] | @)",
    "reduce(a = @, x IN [1] | a)",
    "reduce(a = 0, x IN @ | a)",
    "reduce(a = @)",
    "sum(@) OVER (PARTITION BY a)",
    "sum(a) OVER (PARTITION BY @)",
    "sum(a) OVER (ORDER BY @)",
    // List comprehensions, and the literals that start like one.
    "[x IN @ | x]",
    "[x IN @]",
    "[x IN [1] WHERE @ | x]",
    "[x IN [1] | @]",
    "[x IN [1] AND @]",
    "[x IN [1] OR @]",
    "[x IN [1] XOR @, 2]",
    "[x IN [1], @]",
    // Pattern comprehensions.
    "[(a)-->(b) | @]",
    "[(a)-->(b) WHERE @ | 1]",
    "[(a {k: @})-->(b) | 1]",
    "[(a {k: @})]",
    "[p = (a)-->(b) | @]",
    "[(a)-[r {k: @}]->(b) | 1]",
    "[(a)<-[r {k: @}]-(b) | 1]",
    "[p = shortestPath((a {k: @})-->(b)) | 1]",
    // Patterns as expressions, and the arithmetic that looks like one.
    "(a {k: @})",
    "(a {k: @})-->(b)",
    "(a WHERE @)-->(b)",
    "(a {k: 1} WHERE @)-->(b)",
    "(a)-->(b {k: @})",
    "(a)-->(b {k: @})-->(c)",
    "(a)-[r {k: @}]->(b)",
    "(a)-[r {k: @}]-(b)",
    "(a)<-[r {k: @}]-(b)",
    "(a)<-[r {k: @}]->(b)",
    "(a)-[r WHERE @]-(b)",
    "(a)<-[r WHERE @]-(b)",
    "(a)--(b)-[r {k: @}]-(c)",
    "(a)--(b)-[r {k: @}]",
    "(a)-->(b)--(c {k: @} + 1)",
    "(a {k: @, .x})--(b)",
    "(a)-[r {k: @, .x}]-(b)",
    "(a {k: @}) - 1",
    // Subqueries, and the clauses only they can nest.
    "EXISTS { MATCH (a) WHERE @ RETURN a }",
    "EXISTS { (a)-->(b) WHERE @ }",
    "EXISTS { (a {k: @})-->(b) }",
    "EXISTS { ((a {k: @})-->(b)){1,2} }",
    "EXISTS { ((a)-->(b) WHERE @){1,2} }",
    "EXISTS { MATCH p = shortestPath((a {k: @})-[*]-(b)) RETURN p }",
    "EXISTS { CALL { RETURN @ AS x } RETURN x }",
    "EXISTS { CALL a.b(@) YIELD c RETURN c }",
    "EXISTS { WITH RECURSIVE r AS (RETURN @) RETURN 1 }",
    "EXISTS { FOREACH (x IN @ | SET n.a = 1) }",
    "EXISTS { FOREACH (x IN [1] | SET n.a = @) }",
    "COUNT { MATCH (a) WHERE @ RETURN a }",
    "COUNT { (a {k: @})-->(b) }",
    "COLLECT { MATCH (a) RETURN @ }",
    "n VALID_AT (@)",
    "n VALID_AT @",
    "n VALID_AT (@) + 1",
    "n VALID_AT (@, 'a', 'b')",
];

/// Texts that take an expression at `@` and cannot be nested in one: they may
/// parse it a fixed number of times, not more often the deeper it nests.
const CYPHER_STATEMENTS: &[&str] = &[
    "RETURN @",
    "MATCH (n) WHERE @ RETURN n",
    "MATCH (n) SET n.x = @",
    "MATCH (n) SET n = @",
    "MATCH (n) SET n += @",
    "MATCH (a)-[r {k: @}]-(b) RETURN a",
    "MATCH ((a {k: @})-->(b)) RETURN a",
    "MERGE (a {k: @})",
    "UNWIND @ AS x RETURN x",
    "CREATE CONSTRAINT c ON (n:L) ASSERT @",
    "CREATE INDEX i FOR (n:L) ON (@)",
    "CREATE INDEX i FOR (n:L) ON (n.x) OPTIONS {k: @}",
    "CREATE VECTOR INDEX i FOR (n:L) ON (n.x) OPTIONS {k: @}",
    "CREATE FULLTEXT INDEX i FOR (n:L) ON EACH [n.x] OPTIONS {k: @}",
    "CREATE INVERTED INDEX i FOR (n:L) ON (n.x) OPTIONS {k: @}",
    "CREATE JSON FULLTEXT INDEX i FOR (n:L) ON x OPTIONS {k: @}",
    "CREATE LABEL L (p INT DEFAULT @)",
    "CREATE EDGE TYPE T (p INT DEFAULT @) FROM L TO L",
    "COPY L TO 'f' WITH {k: @}",
];

const LOCY_STATEMENTS: &[&str] = &[
    "CREATE RULE r AS MATCH (n) WHERE @ YIELD KEY n",
    "CREATE RULE r AS MATCH (n) WHERE @ AND x IS s YIELD KEY n",
    "CREATE RULE r AS MATCH (n) WHERE f(@) -> (x) YIELD KEY n",
    "CREATE RULE r AS MATCH (n) YIELD @ AS z",
    "CREATE RULE r AS MATCH (n) YIELD @ PROB",
    "CREATE RULE r AS MATCH (n) YIELD KEY @",
    "CREATE RULE r AS MATCH (n) ALONG a = @ YIELD KEY n",
    "CREATE RULE r AS MATCH (n) FOLD a = SUM(@) YIELD KEY n",
    "CREATE RULE r AS MATCH (n) FOLD a = SUM(n.x) REQUIRE @ YIELD KEY n",
    "CREATE RULE r AS MATCH (n) BEST BY @ YIELD KEY n",
    "CREATE RULE r AS MATCH (n) DERIVE (a {k: @})-[:T]->(b)",
    "CREATE RULE r AS MATCH (n) DERIVE (a {k: @})<-[:T]-(b)",
    "QUERY r WHERE @",
    "DERIVE r WHERE @",
    "ABDUCE r WHERE @",
    "EXPLAIN RULE r WHERE @",
    "ASSUME { CREATE (a {k: @}) } THEN { QUERY r }",
    "ASSUME { } THEN { RETURN @ }",
    "CREATE MODEL m AS INPUT (n) FEATURES @ OUTPUT PROB p USING XERVO('x')",
];

/// How the innermost expression of a nest looks.
#[derive(Clone, Copy, Debug)]
enum Leaf {
    Valid,
    /// Two operands with no operator: every enclosing level fails, last.
    Malformed,
    /// The text ends there.
    Missing,
}

/// The text of `forms`, nested outermost first, `depth` levels in all.
fn nest(statement: &str, forms: &[&str], depth: usize, leaf: Leaf) -> String {
    let mut before = String::new();
    let mut after = Vec::new();
    let levels = std::iter::once(&statement).chain(forms.iter().cycle().take(depth));
    for form in levels {
        let (head, tail) = form.split_once('@').expect("a form has a hole");
        before.push_str(head);
        after.push(tail);
    }
    match leaf {
        Leaf::Valid => before.push('1'),
        Leaf::Malformed => before.push_str("1 1"),
        Leaf::Missing => return before,
    }
    before.extend(after.into_iter().rev());
    before
}

/// Parses `text` within `limit` parser calls. `None` when they run out, else
/// whether the text is valid.
fn parses_within(locy: bool, text: &str, limit: usize) -> Option<bool> {
    pest::set_call_limit(NonZeroUsize::new(limit));
    let error = if locy {
        LocyParser::parse(LocyRule::locy_query, text)
            .err()
            .map(|e| e.to_string())
    } else {
        CypherParser::parse(Rule::query, text)
            .err()
            .map(|e| e.to_string())
    };
    pest::set_call_limit(None);
    match error {
        None => Some(true),
        Some(e) if e.contains("call limit reached") => None,
        Some(_) => Some(false),
    }
}

/// Parser calls `text` takes, to within 2%.
fn calls(locy: bool, text: &str) -> usize {
    let mut high = 256;
    while parses_within(locy, text, high).is_none() {
        high *= 2;
    }
    let mut low = high / 2;
    while high - low > high / 50 {
        let middle = low + (high - low) / 2;
        match parses_within(locy, text, middle) {
            None => low = middle,
            Some(_) => high = middle,
        }
    }
    high
}

/// Levels of each nest of two forms in turn. Work that doubles once per pair of
/// levels is 16 times too much here.
const PAIR_DEPTH: usize = 8;

/// Levels of each nest of one form.
const SELF_DEPTH: usize = 12;

/// Parser calls allowed for `text`, about 1.5 times the most any nest takes.
///
/// The share per level pays for the chain of rules from `expression` down to a
/// bracket, which one byte can cost. The share per byte is so large because the
/// lookaheads scan each level's text again from that level; it holds at
/// [`PAIR_DEPTH`], not beyond.
fn allowed_calls(text: &str) -> usize {
    700 * text.len() + 2000 * PAIR_DEPTH
}

/// Nests every form in itself and in every other, alternating.
fn nest_all_pairs(leaf: Leaf) {
    let mut over = Vec::new();
    let mut valid = 0;
    for outer in EXPRESSIONS {
        for inner in EXPRESSIONS {
            let text = nest("RETURN @", &[outer, inner], PAIR_DEPTH, leaf);
            match parses_within(false, &text, allowed_calls(&text)) {
                Some(parsed) => valid += usize::from(parsed),
                None => over.push(format!("{outer}  in turn with  {inner}")),
            }
        }
    }
    let nests = EXPRESSIONS.len() * EXPRESSIONS.len();
    // `x IN @` and `VALID_AT @` take no NOT, so not every pair is valid.
    match leaf {
        Leaf::Valid => assert!(valid * 10 > nests * 9, "only {valid} of {nests} parse"),
        Leaf::Malformed | Leaf::Missing => assert_eq!(valid, 0, "{leaf:?}"),
    }
    assert!(
        over.is_empty(),
        "{leaf:?}: {} of {nests} nests take too many parser calls: some alternative parses an \
         expression that another has already parsed\n{}",
        over.len(),
        over.join("\n")
    );
}

#[test]
fn valid_nests_cost_in_proportion_to_their_length() {
    nest_all_pairs(Leaf::Valid);
}

#[test]
fn malformed_nests_cost_in_proportion_to_their_length() {
    nest_all_pairs(Leaf::Malformed);
}

#[test]
fn truncated_nests_cost_in_proportion_to_their_length() {
    nest_all_pairs(Leaf::Missing);
}

/// Doubling the depth doubles the text. It may do no worse than square the
/// lookaheads' share of the work, in either parser and in every statement.
#[test]
fn doubling_the_depth_never_multiplies_the_work() {
    let mut over = Vec::new();
    let mut check = |locy: bool, statement: &str, form: &str, leaf: Leaf| {
        let [shallow, deep] =
            [SELF_DEPTH / 2, SELF_DEPTH].map(|d| nest(statement, &[form], d, leaf));
        let calls = calls(locy, &shallow);
        if parses_within(locy, &deep, calls * 9 / 2).is_none() {
            over.push(format!(
                "{statement} / {form}, {leaf:?}, locy {locy}: {calls} calls, then over 4.5 times that"
            ));
        }
    };
    for leaf in [Leaf::Valid, Leaf::Malformed, Leaf::Missing] {
        for form in EXPRESSIONS {
            check(false, "RETURN @", form, leaf);
            check(true, "RETURN @", form, leaf);
        }
        for statement in CYPHER_STATEMENTS {
            check(false, statement, "(@)", leaf);
        }
        for statement in LOCY_STATEMENTS {
            check(true, statement, "(@)", leaf);
        }
    }
    assert!(over.is_empty(), "{}", over.join("\n"));
}

/// Opening brackets per rule that can hold an expression, as registered with
/// the forms above.
///
/// A rule missing here, or with another count, has a bracket nobody has nested
/// yet. Add a form whose expression sits in that bracket to [`EXPRESSIONS`] (or
/// to a statement list if no expression can contain it), then update the count.
const REGISTERED: &[(&str, usize)] = &[
    ("assume_block", 1),
    ("assume_body", 1),
    ("call_clause", 2),
    ("collect_subquery", 1),
    ("comparison_tail", 1),
    ("constraint_assertion", 2),
    ("count_subquery", 1),
    ("create_edge_type", 1),
    ("create_fulltext_index", 2),
    ("create_inverted_index", 2),
    ("create_json_index", 1),
    ("create_label", 1),
    ("create_scalar_index", 2),
    ("create_vector_index", 2),
    ("derive_backward_pattern", 3),
    ("derive_forward_pattern", 3),
    ("exists_expression", 1),
    ("foreach_clause", 1),
    ("generator_reference", 2),
    ("list_expression", 4),
    ("map_literal", 1),
    ("node_pattern", 1),
    ("parenthesized_pattern", 1),
    ("postfix_suffix", 3),
    ("primary_expression", 4),
    ("quantifier_expression", 1),
    ("reduce_expression", 1),
    ("relationship_pattern", 2),
    ("shortest_path_pattern", 1),
    ("window_spec", 1),
    ("with_recursive_clause", 1),
];

/// A rule's body in the grammar files.
struct GrammarRule {
    /// Names of the rules it mentions.
    names: BTreeSet<String>,
    /// Opening brackets among its literals.
    brackets: usize,
}

/// Reads the rules of `.pest` `sources`.
fn grammar_rules(sources: &[&str]) -> BTreeMap<String, GrammarRule> {
    let mut rules = BTreeMap::new();
    for source in sources {
        let mut chars = source.chars().peekable();
        let mut tokens: Vec<String> = Vec::new();
        while let Some(c) = chars.next() {
            if c == '/' && chars.peek() == Some(&'/') {
                while chars.next_if(|c| *c != '\n').is_some() {}
            } else if c == '"' {
                let mut literal = String::from('"');
                while let Some(c) = chars.next() {
                    match c {
                        '"' => break,
                        '\\' => literal.extend(chars.next()),
                        c => literal.push(c),
                    }
                }
                tokens.push(literal);
            } else if c.is_ascii_alphabetic() || c == '_' {
                let mut name = String::from(c);
                while let Some(c) = chars.next_if(|c| c.is_ascii_alphanumeric() || *c == '_') {
                    name.push(c);
                }
                tokens.push(name);
            } else if !c.is_whitespace() {
                tokens.push(String::from(c));
            }
        }
        let is_name = |t: &str| t.starts_with(|c: char| c.is_ascii_alphabetic());
        let starts: Vec<usize> = (0..tokens.len().saturating_sub(1))
            .filter(|&i| is_name(&tokens[i]) && tokens[i + 1] == "=")
            .collect();
        for (n, &start) in starts.iter().enumerate() {
            let end = starts.get(n + 1).copied().unwrap_or(tokens.len());
            let body = &tokens[start + 2..end];
            let rule = GrammarRule {
                names: body.iter().filter(|t| is_name(t)).cloned().collect(),
                brackets: body
                    .iter()
                    .filter(|t| t.starts_with('"') && t.contains(['(', '[', '{']))
                    .count(),
            };
            rules.insert(tokens[start].clone(), rule);
        }
    }
    rules
}

/// Names of the rules that can contain an `expression`, however deep.
fn rules_reaching_expression(rules: &BTreeMap<String, GrammarRule>) -> BTreeSet<&str> {
    let mut reaching = BTreeSet::from(["expression"]);
    loop {
        let before = reaching.len();
        for (name, rule) in rules {
            if rule.names.iter().any(|n| reaching.contains(n.as_str())) {
                reaching.insert(name);
            }
        }
        if reaching.len() == before {
            return reaching;
        }
    }
}

#[test]
fn every_bracketed_rule_has_a_form() {
    let rules = grammar_rules(&[include_str!("cypher.pest"), include_str!("locy.pest")]);
    let reaching = rules_reaching_expression(&rules);
    let bracketed: BTreeMap<&str, usize> = rules
        .iter()
        .filter(|(name, rule)| rule.brackets > 0 && reaching.contains(name.as_str()))
        .map(|(name, rule)| (name.as_str(), rule.brackets))
        .collect();
    assert!(
        bracketed.contains_key("postfix_suffix") && bracketed.contains_key("assume_block"),
        "the grammar files were not read: {bracketed:?}"
    );
    let registered: BTreeMap<&str, usize> = REGISTERED.iter().copied().collect();
    assert_eq!(
        bracketed, registered,
        "a bracket that can hold an expression was added or removed; see REGISTERED"
    );

    // Registration is a claim; the forms' parse trees are the evidence.
    let mut seen = BTreeSet::new();
    let statements = CYPHER_STATEMENTS.iter().chain(LOCY_STATEMENTS);
    let texts = EXPRESSIONS
        .iter()
        .map(|form| nest("RETURN @", &[form], 1, Leaf::Valid))
        .chain(statements.map(|s| nest(s, &[], 0, Leaf::Valid)));
    for text in texts {
        let tree = LocyParser::parse(LocyRule::locy_query, &text)
            .unwrap_or_else(|e| panic!("{text} does not parse: {e}"));
        seen.extend(tree.flatten().map(|pair| format!("{:?}", pair.as_rule())));
    }
    let unseen: Vec<&&str> = bracketed.keys().filter(|r| !seen.contains(**r)).collect();
    assert!(unseen.is_empty(), "no form reaches {unseen:?}");
}
