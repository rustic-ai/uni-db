//! Limits on the shape of a query, checked before anything recurses over it.
//!
//! Three things grow with a query's text and are walked by recursion on the
//! native stack, where running out aborts the process: the nesting of its
//! brackets (the parser), the depth of its expression trees and the depth of its
//! plan (everything after the parser). One O(n) pass over the text measures all
//! three.

// Rust guideline compliant

use super::{CYPHER_RESERVED_KEYWORDS, ParseError};

/// Maximum supported nesting depth of bracketing constructs and `CASE`
/// expressions in a query.
///
/// Both the pest parser and the AST walker are recursive-descent, so a query
/// with thousands of nested parens / lists / maps / `CASE` expressions (or
/// nested parenthesized patterns) would otherwise exhaust the thread stack and
/// `abort()` the host process — an uncatchable crash for an embedded library
/// triggered by a query string. The ceiling sits far above any legitimate
/// query's nesting yet well below the depth at which the parser overflows even
/// a small (1 MiB) stack.
const MAX_NESTING_DEPTH: usize = 200;

/// Maximum depth of an expression tree.
///
/// `a OR b OR c ...` is one level per operator, with no bracket for
/// [`MAX_NESTING_DEPTH`] to count.
const MAX_EXPRESSION_DEPTH: usize = 4096;

/// Maximum depth of a statement's plan: about one level per clause, per pattern
/// step of a MATCH, and two per branch of a UNION.
///
/// More than any statement could have had before the limit existed: the shortest
/// clause overflowed the 8 MB of a main thread at about 1,900 repetitions.
const MAX_PLAN_DEPTH: usize = 2500;

/// How deep a statement's expression trees and its plan are, at most.
///
/// Whoever plans or runs the statement recurses this far, and sizes the stack
/// for it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StatementDepth {
    /// Levels of the deepest expression tree.
    pub expression: usize,
    /// Levels of the plan, subqueries included.
    pub plan: usize,
}

/// Measures a Cypher statement without parsing it.
///
/// An upper bound for text that parses, and meaningless for text that does not.
///
/// # Examples
///
/// ```
/// let depth = uni_cypher::statement_depth("MATCH (n) WHERE n.a OR n.b OR n.c RETURN n");
/// assert!(depth.expression >= 2 && depth.plan >= 3);
/// ```
#[must_use]
pub fn statement_depth(input: &str) -> StatementDepth {
    Scanner::new(Dialect::Cypher)
        .scan(input)
        .unwrap_or_default()
}

/// [`statement_depth`] for a Locy program: its deepest statement or rule.
#[must_use]
pub fn locy_statement_depth(input: &str) -> StatementDepth {
    Scanner::new(Dialect::Locy).scan(input).unwrap_or_default()
}

/// Which grammar the text is about to be parsed with.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Dialect {
    Cypher,
    Locy,
}

/// Rejects an `input` that nests, chains operators or chains clauses deeper
/// than the engine supports, before any recursion over it begins.
///
/// String and backtick literals and comments are skipped. The counts are
/// conservative: they may exceed the depth reached later, but must never fall
/// short of it. So a closer closes only its own opener, and `case`, `end`,
/// `list` and `map` count only where the grammar cannot read them as names.
///
/// # Errors
///
/// Returns [`ParseError`] naming the limit that is exceeded.
pub(super) fn check_limits(input: &str, dialect: Dialect) -> Result<(), ParseError> {
    let depth = Scanner::new(dialect).scan(input)?;
    if depth.expression > MAX_EXPRESSION_DEPTH {
        return Err(ParseError::new(format!(
            "SyntaxError: ExpressionTooDeep - an expression chains more than \
             {MAX_EXPRESSION_DEPTH} operators; for a long list of values, use IN \
             with a list or a parameter"
        )));
    }
    if depth.plan > MAX_PLAN_DEPTH {
        return Err(ParseError::new(format!(
            "SyntaxError: StatementTooDeep - a statement chains more than \
             {MAX_PLAN_DEPTH} clauses, pattern steps and UNION branches; split it \
             into several statements"
        )));
    }
    Ok(())
}

/// A construct that has been opened and not closed.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Opener {
    /// The text itself.
    Text,
    /// `(`, `[` or `{`, by its byte.
    Bracket(u8),
    /// `LIST<` or `MAP<` in a property type.
    Type,
    /// A `CASE` expression.
    Case,
    /// `ASSUME`, whose `THEN` body may be a further `ASSUME` with no bracket.
    Assume,
}

/// The token before the one being read, as far as the counts depend on it.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Previous {
    /// The end of an operand: a name, a literal or a closing bracket.
    Operand,
    /// A single `.` or a `$`, after which any word is a name.
    NamePrefix,
    /// A `:`, before a label, a type or a map entry's value.
    Colon,
    /// The keyword `AS`, before an alias.
    As,
    /// The keyword `THEN`.
    Then,
    /// `STARTS` or `ENDS`, before a `WITH` that is no clause.
    StartsEnds,
    /// Any other operator, separator, keyword or opening bracket.
    Other,
}

/// Operator precedence, loosest first.
#[derive(Clone, Copy)]
enum Precedence {
    Or,
    Xor,
    And,
    Not,
    Comparison,
    Additive,
    Multiplicative,
    Power,
    Sign,
    Postfix,
}

const PRECEDENCES: usize = Precedence::Postfix as usize + 1;

/// Depth of the expression being read, per precedence of its open operators.
///
/// All binary operators here build left-deep trees, so an operator's node sits
/// one above everything read so far that binds at least as tightly.
#[derive(Clone, Copy, Default)]
struct ExpressionDepth([usize; PRECEDENCES]);

impl ExpressionDepth {
    fn operator(&mut self, precedence: Precedence) {
        let at = precedence as usize;
        let below = Self::tree(&self.0[at..]);
        self.0[at..].fill(0);
        self.0[at] = below + 1;
    }

    /// An operand that is itself `depth` deep.
    fn operand(&mut self, depth: usize) {
        let at = Precedence::Postfix as usize;
        self.0[at] = self.0[at].max(depth);
    }

    /// Depth of the whole tree read so far.
    fn total(&self) -> usize {
        Self::tree(&self.0)
    }

    /// Depth of the tree `open` operators build, loosest first: each holds the
    /// next tighter one's tree as its right operand.
    fn tree(open: &[usize]) -> usize {
        open.iter().rev().fold(
            0,
            |right, &own| {
                if own == 0 { right } else { own.max(right + 1) }
            },
        )
    }
}

/// Which clause the text at one level is in, as far as its commas and arrows
/// matter.
#[derive(Clone, Copy, PartialEq, Eq)]
enum ClauseKind {
    /// Each path and each hop is a step of the plan.
    Match,
    /// One step, however long its pattern; so is a run of CREATE clauses.
    Create,
    Other,
}

/// One open construct and what its content amounts to so far.
struct Level {
    opener: Opener,
    clause: ClauseKind,
    /// Plan steps chained since the last UNION or statement.
    steps: usize,
    /// The deepest plan of a subquery in them.
    subquery: usize,
    /// The deepest plan completed before them.
    completed_plan: usize,
    expression: ExpressionDepth,
    /// The deepest expression completed before it.
    completed_expression: usize,
}

impl Level {
    fn new(opener: Opener) -> Self {
        Self {
            opener,
            clause: ClauseKind::Other,
            steps: 0,
            subquery: 0,
            completed_plan: 0,
            expression: ExpressionDepth::default(),
            completed_expression: 0,
        }
    }

    fn end_expression(&mut self) {
        let depth = std::mem::take(&mut self.expression).total();
        self.completed_expression = self.completed_expression.max(depth);
    }

    fn start_clause(&mut self, kind: ClauseKind) {
        self.end_expression();
        if !(kind == ClauseKind::Create && self.clause == ClauseKind::Create) {
            self.steps += 1;
        }
        self.clause = kind;
    }

    fn plan(&self) -> usize {
        self.completed_plan.max(self.steps + self.subquery)
    }

    /// UNION: the next branch is planned beside everything before it, under a
    /// node of their own (two for a distinct one).
    fn end_branch(&mut self) {
        self.end_expression();
        self.completed_plan = self.plan() + 2;
        self.steps = 0;
        self.subquery = 0;
        self.clause = ClauseKind::Other;
    }

    /// A new statement of a program, planned on its own.
    fn end_statement(&mut self) {
        self.end_expression();
        self.completed_plan = self.plan();
        self.steps = 0;
        self.subquery = 0;
        self.clause = ClauseKind::Other;
    }

    fn depth(&self) -> StatementDepth {
        StatementDepth {
            expression: self.completed_expression.max(self.expression.total()),
            plan: self.plan(),
        }
    }
}

struct Scanner {
    dialect: Dialect,
    /// The text itself, then every open construct, outermost first.
    open: Vec<Level>,
    previous: Previous,
}

impl Scanner {
    fn new(dialect: Dialect) -> Self {
        Self {
            dialect,
            open: vec![Level::new(Opener::Text)],
            previous: Previous::Other,
        }
    }

    fn level(&mut self) -> &mut Level {
        self.open
            .last_mut()
            .expect("the text itself is never closed")
    }

    fn is_in(&self, opener: Opener) -> bool {
        self.open.last().is_some_and(|level| level.opener == opener)
    }

    fn enter(&mut self, opener: Opener) {
        self.open.push(Level::new(opener));
    }

    /// Closes the innermost construct, which becomes an operand of the one
    /// around it.
    fn leave(&mut self) {
        if self.open.len() > 1
            && let Some(inner) = self.open.pop()
        {
            let depth = inner.depth();
            let outer = self.level();
            outer.expression.operand(depth.expression + 1);
            outer.subquery = outer.subquery.max(depth.plan);
        }
    }

    fn leave_while(&mut self, opener: Opener) {
        while self.is_in(opener) {
            self.leave();
        }
    }

    /// Reads all of `input` and returns what it amounts to.
    fn scan(mut self, input: &str) -> Result<StatementDepth, ParseError> {
        let bytes = input.as_bytes();
        let mut i = 0usize;
        while i < bytes.len() {
            i = self.token(input, i);
            if self.open.len() > MAX_NESTING_DEPTH + 1 {
                return Err(ParseError::new(format!(
                    "SyntaxError: NestingTooDeep - query nesting exceeds the maximum \
                     supported depth ({MAX_NESTING_DEPTH})"
                )));
            }
        }
        while self.open.len() > 1 {
            self.leave();
        }
        Ok(self.level().depth())
    }

    /// Reads the token at byte `i` and returns where the next one starts.
    fn token(&mut self, input: &str, mut i: usize) -> usize {
        let bytes = input.as_bytes();
        match bytes[i] {
            quote @ (b'\'' | b'"') => {
                // String literal: skip to the matching quote, honoring `\` escapes.
                i += 1;
                while i < bytes.len() {
                    match bytes[i] {
                        b'\\' => i += 2,
                        c if c == quote => {
                            i += 1;
                            break;
                        }
                        _ => i += 1,
                    }
                }
                self.previous = Previous::Operand;
            }
            b'`' => {
                // Backtick-quoted identifier. A doubled backtick (the escape)
                // scans as two adjacent quoted spans, which skips the same text.
                i += 1;
                while i < bytes.len() && bytes[i] != b'`' {
                    i += 1;
                }
                i += 1;
                self.previous = Previous::Operand;
            }
            b'/' if bytes.get(i + 1) == Some(&b'/') => {
                i += 2;
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
            }
            b'/' if bytes.get(i + 1) == Some(&b'*') => {
                i += 2;
                while i < bytes.len() && !(bytes[i] == b'*' && bytes.get(i + 1) == Some(&b'/')) {
                    i += 1;
                }
                i += 2;
            }
            bracket @ (b'(' | b'[' | b'{') => {
                self.opening_bracket(bracket, &bytes[..i]);
                i += 1;
            }
            closer @ (b')' | b']' | b'}') => {
                let opener = Opener::Bracket(match closer {
                    b')' => b'(',
                    b']' => b'[',
                    _ => b'{',
                });
                // Whatever opened inside the bracket and is still open is not
                // valid text, or not an opener after all; it ends here.
                if let Some(at) = self.open.iter().rposition(|level| level.opener == opener) {
                    while self.open.len() > at {
                        self.leave();
                    }
                }
                i += 1;
                self.previous = Previous::Operand;
            }
            b' ' | b'\t' | b'\n' | b'\r' => {
                // A property type holds whitespace only after a comma, so this
                // ends one: `list<x AND list<x` nests nothing.
                if i > 0 && !matches!(bytes[i - 1], b',' | b' ') {
                    self.leave_while(Opener::Type);
                }
                i += 1;
            }
            b if b.is_ascii_alphabetic() || b == b'_' => {
                let start = i;
                while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                    i += 1;
                }
                let word = &input[start..i];
                self.previous = self.word(word, &bytes[i..]);
                if self.previous == Previous::Operand
                    && bytes.get(i) == Some(&b'<')
                    && (word.eq_ignore_ascii_case("list") || word.eq_ignore_ascii_case("map"))
                    && bytes
                        .get(i + 1)
                        .is_some_and(|b| b.is_ascii_alphabetic() || *b == b'_')
                {
                    self.enter(Opener::Type);
                    i += 1;
                    self.previous = Previous::Other;
                }
            }
            b if b.is_ascii_digit() => {
                while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                    i += 1;
                }
                self.previous = Previous::Operand;
            }
            b'.' if bytes.get(i + 1) == Some(&b'.') => {
                i += 2;
                self.previous = Previous::Other;
            }
            symbol => {
                self.previous = self.symbol(symbol);
                i += 1;
            }
        }
        i
    }

    /// Opens `bracket`, which follows the text `before`.
    fn opening_bracket(&mut self, bracket: u8, before: &[u8]) {
        let previous = self.previous;
        let level = self.level();
        if previous == Previous::Operand {
            // A call, an index or a projection.
            level.expression.operator(Precedence::Postfix);
        } else if bracket == b'(' {
            let before = before.iter().rev().find(|b| !b.is_ascii_whitespace());
            if matches!(before, Some(b'-' | b'>')) {
                // The node after a relationship: `-->(`, `]-(`.
                match level.clause {
                    ClauseKind::Match => {
                        level.steps += 1;
                        level.end_expression();
                    }
                    ClauseKind::Create => level.end_expression(),
                    ClauseKind::Other => {}
                }
            }
        }
        self.enter(Opener::Bracket(bracket));
        self.previous = Previous::Other;
    }

    /// Counts a symbol that is no bracket, and says what it is to the token
    /// after it.
    fn symbol(&mut self, symbol: u8) -> Previous {
        let previous = self.previous;
        if symbol == b'>' && self.is_in(Opener::Type) {
            self.leave();
            return Previous::Other;
        }
        let level = self.level();
        match symbol {
            b'.' if previous == Previous::Operand => {
                level.expression.operator(Precedence::Postfix);
            }
            b'+' | b'-' if previous == Previous::Operand => {
                level.expression.operator(Precedence::Additive);
            }
            b'+' | b'-' => level.expression.operator(Precedence::Sign),
            b'*' | b'/' | b'%' => level.expression.operator(Precedence::Multiplicative),
            b'^' => level.expression.operator(Precedence::Power),
            b'=' | b'<' | b'>' | b'!' | b'~' if previous == Previous::Operand => {
                level.expression.operator(Precedence::Comparison);
            }
            b',' => {
                if level.clause == ClauseKind::Match {
                    level.steps += 1;
                }
                level.end_expression();
            }
            b'|' | b';' => level.end_expression(),
            _ => {}
        }
        match symbol {
            b'.' | b'$' => Previous::NamePrefix,
            b':' => Previous::Colon,
            _ => Previous::Other,
        }
    }

    /// Counts `word` and says what it is to the token after it.
    ///
    /// `rest` is the text after the word. `case` is reserved, so it opens an
    /// expression wherever a name cannot stand. `end` is not: it closes a `CASE`
    /// only straight after an operand, where no name can follow. Anywhere else it
    /// is a variable, a function, a map key or a label called `end`.
    fn word(&mut self, word: &str, rest: &[u8]) -> Previous {
        let previous = self.previous;
        let next = rest.iter().find(|b| !b.is_ascii_whitespace());
        // Directly inside `{`, a colon comes before an entry's value; elsewhere it
        // comes before a label or a type.
        let is_name = match previous {
            Previous::NamePrefix | Previous::As => true,
            Previous::Colon => !self.is_in(Opener::Bracket(b'{')),
            _ => next == Some(&b':'),
        };
        if is_name {
            return Previous::Operand;
        }
        let mut lower = [0u8; 16];
        let Some(lower) = lower.get_mut(..word.len()) else {
            return Previous::Operand;
        };
        lower.copy_from_slice(word.as_bytes());
        lower.make_ascii_lowercase();

        let is_locy = self.dialect == Dialect::Locy;
        let level = self.level();
        match &*lower {
            b"case" => self.enter(Opener::Case),
            b"end" => {
                if previous == Previous::Operand && self.is_in(Opener::Case) {
                    self.leave();
                }
                return Previous::Operand;
            }
            b"when" | b"else" => level.end_expression(),
            b"then" => {
                level.end_expression();
                return Previous::Then;
            }
            b"as" => return Previous::As,

            b"or" => level.expression.operator(Precedence::Or),
            b"xor" => level.expression.operator(Precedence::Xor),
            b"and" => level.expression.operator(Precedence::And),
            b"not" => level.expression.operator(Precedence::Not),
            b"in" | b"is" | b"contains" | b"valid_at" => {
                level.expression.operator(Precedence::Comparison);
            }
            b"starts" | b"ends" => {
                level.expression.operator(Precedence::Comparison);
                return Previous::StartsEnds;
            }
            b"with" if previous == Previous::StartsEnds => {}

            b"match" => level.start_clause(ClauseKind::Match),
            b"create" => level.start_clause(ClauseKind::Create),
            b"with" | b"where" | b"return" | b"unwind" | b"call" | b"merge" | b"set"
            | b"remove" | b"delete" | b"foreach" | b"order" | b"skip" | b"limit" => {
                level.start_clause(ClauseKind::Other);
            }
            b"union" => level.end_branch(),

            b"assume" if is_locy => {
                if previous != Previous::Then {
                    // A new statement: the chain of bodies before it is complete.
                    self.leave_while(Opener::Assume);
                    self.level().end_statement();
                }
                self.enter(Opener::Assume);
            }
            b"rule" | b"query" | b"derive" | b"abduce" | b"model" if is_locy => {
                level.end_statement();
            }

            _ if self.is_reserved(word) => {}
            _ => return Previous::Operand,
        }
        Previous::Other
    }

    /// Whether `word` is a keyword rather than an operand, where that matters:
    /// only an `end` directly inside a CASE asks.
    fn is_reserved(&self, word: &str) -> bool {
        self.is_in(Opener::Case)
            && CYPHER_RESERVED_KEYWORDS
                .iter()
                .any(|keyword| word.eq_ignore_ascii_case(keyword))
            && !["null", "true", "false"]
                .iter()
                .any(|literal| word.eq_ignore_ascii_case(literal))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn depth(text: &str) -> (usize, usize) {
        let depth = statement_depth(text);
        (depth.expression, depth.plan)
    }

    #[test]
    fn operators_count_by_the_tree_they_build() {
        let chain = |op: &str| format!("RETURN {}", vec!["x"; 101].join(op));
        for op in [
            " OR ", " XOR ", " AND ", " + ", "-", " * ", " ^ ", " < ", ".",
        ] {
            assert_eq!(depth(&chain(op)).0, 100, "{op}");
        }
        assert_eq!(depth(&format!("RETURN {}x", "NOT ".repeat(100))).0, 100);
        assert_eq!(depth(&format!("RETURN {}x", "- ".repeat(100))).0, 100);
        // Operands of a chain are beside each other, not on top.
        let terms = vec!["n.a = 1 + 2 AND x IN [1, 2]"; 101].join(" OR ");
        let deep = depth(&format!("RETURN {terms}")).0;
        assert!((100..110).contains(&deep), "{deep}");
        // Items of a list, arguments and WHEN branches likewise.
        for text in [
            format!("RETURN [{}]", vec!["1 + 2"; 500].join(", ")),
            format!("RETURN {}", vec!["f(x) + 2 AS y"; 500].join(", ")),
            format!("RETURN CASE {} END", "WHEN a = 1 THEN b + 2 ".repeat(500)),
        ] {
            assert!(depth(&text).0 < 8, "{text:.60}: {:?}", depth(&text));
        }
    }

    #[test]
    fn clauses_and_pattern_steps_count_toward_the_plan() {
        assert_eq!(depth(&"WITH 1 AS x ".repeat(100)).1, 100);
        assert_eq!(depth(&"WITH x ORDER BY x LIMIT 1 ".repeat(100)).1, 300);
        let hops = format!("MATCH (a){} RETURN a", "-[:R]->()".repeat(100));
        let (expression, plan) = depth(&hops);
        assert!(expression < 8 && plan == 102, "{expression}, {plan}");
        let paths = format!("MATCH {} RETURN 1", vec!["(a)"; 100].join(", "));
        assert_eq!(depth(&paths).1, 101);
        assert!(depth(&vec!["RETURN 1 AS x"; 100].join(" UNION ALL ")).1 >= 100);
        // A subquery adds to the clauses around it.
        let inner = "WITH 1 AS x ".repeat(100);
        let outer = "WITH 2 AS y ".repeat(50);
        let text = format!("{outer} CALL {{ {inner} RETURN x }} RETURN x");
        assert_eq!(depth(&text).1, 50 + 2 + 101);
        // STARTS WITH and names are no clauses.
        assert_eq!(depth("RETURN a STARTS WITH b, n.match, {set: 1}").1, 1);
    }

    #[test]
    fn long_flat_statements_are_not_deep() {
        for text in [
            "CREATE (:A {k: 1}) ".repeat(10_000),
            format!("CREATE {}", vec!["(:A {k: 1})"; 10_000].join(", ")),
            format!("CREATE (a){}", "-[:R]->()".repeat(10_000)),
            format!("MATCH (n) SET {}", vec!["n.k = 1"; 10_000].join(", ")),
            format!(
                "UNWIND [{}] AS x RETURN x",
                vec!["{a: 1}"; 10_000].join(", ")
            ),
        ] {
            let (expression, plan) = depth(&text);
            assert!(
                expression < 10 && plan < 10,
                "{text:.40}: {expression}, {plan}"
            );
            check_limits(&text, Dialect::Cypher).expect("accepted");
        }
        let rules = "CREATE RULE r AS MATCH (n) WHERE n.k = 1 YIELD KEY n ".repeat(5_000);
        assert!(locy_statement_depth(&rules).plan < 10);
        check_limits(&rules, Dialect::Locy).expect("accepted");
    }

    #[test]
    fn each_limit_admits_its_own_value_and_no_more() {
        let operators = |n: usize| format!("RETURN 1{}", " + 1".repeat(n));
        check_limits(&operators(MAX_EXPRESSION_DEPTH), Dialect::Cypher).expect("at the limit");
        let refused = check_limits(&operators(MAX_EXPRESSION_DEPTH + 1), Dialect::Cypher);
        assert!(
            refused
                .unwrap_err()
                .to_string()
                .contains("ExpressionTooDeep")
        );

        let clauses = |n: usize| format!("{}RETURN 1", "WITH 1 AS x ".repeat(n - 1));
        check_limits(&clauses(MAX_PLAN_DEPTH), Dialect::Cypher).expect("at the limit");
        let refused = check_limits(&clauses(MAX_PLAN_DEPTH + 1), Dialect::Cypher);
        assert!(
            refused
                .unwrap_err()
                .to_string()
                .contains("StatementTooDeep")
        );
    }
}
