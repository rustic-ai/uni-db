use std::collections::HashMap;

use crate::binding_plan::ClauseBinding;

use uni_cypher::ast::{Clause, Expr, Pattern, Query};
use uni_cypher::locy_ast::{
    AbduceQuery, AlongBinding, BestByClause, DeriveCommand, ExplainRule, FoldBinding, GoalQuery,
    RuleCondition, RuleOutput,
};

/// A fully validated and stratified Locy program, ready for the orchestrator.
#[derive(Debug, Clone)]
pub struct CompiledProgram {
    pub strata: Vec<Stratum>,
    pub rule_catalog: HashMap<String, CompiledRule>,
    /// Compiled neural-predicate declarations from `CREATE MODEL`
    /// statements (Phase B preview). Empty unless
    /// `LocyConfig::neural_predicates_preview` is set.
    pub model_catalog: HashMap<String, CompiledModel>,
    pub warnings: Vec<CompilerWarning>,
    pub commands: Vec<CompiledCommand>,
}

impl CompiledProgram {
    /// Whether running this program needs a provenance tracker.
    ///
    /// True when the program has an `EXPLAIN RULE` command, or a rule folds
    /// with `MNOR` or `MPROD` (shared-proof detection and exact inference
    /// for probabilistic folds), anywhere: at the top level or in an
    /// `ASSUME` body, its own rules and commands included, at any depth.
    /// The runtime attaches a tracker when this holds, and under exact or
    /// top-k inference also when [`Self::derives_probabilities`] does (under
    /// default inference that attaches one which only warns, changes no value
    /// and leaves strata reusable in a hypothetical state), to the
    /// program's own run and to every re-evaluation of it (after a write, in
    /// a hypothetical state), unless the planned program shows it has nothing
    /// to record (no `EXPLAIN RULE`, no fact that can share a proof, default
    /// inference: `uni_query`'s `program_can_share_proofs`), and with a
    /// tracker reuses no stratum across states: the
    /// tracker can change `PROB` values (shared-proof BDD), and a reused
    /// stratum would carry no provenance. So `hypothetical_strata_reused` is
    /// always zero for such a program.
    #[must_use]
    pub fn needs_provenance_tracker(&self) -> bool {
        let has_prob_fold = self.strata.iter().any(|s| {
            s.rules.iter().any(|r| {
                r.clauses.iter().any(|c| {
                    c.fold.iter().any(|f| {
                        if let Expr::FunctionCall { name, .. } = &f.aggregate {
                            matches!(name.to_uppercase().as_str(), "MNOR" | "MPROD")
                        } else {
                            false
                        }
                    })
                })
            })
        });
        has_prob_fold || commands_need_provenance_tracker(&self.commands)
    }

    /// Whether a rule of this program has a PROB column, folded or not.
    ///
    /// The rules of `ASSUME` bodies count, at any depth. Exact and top-k
    /// inference need the lineage of every such rule: a fact of a rule
    /// without a fold can have several derivations, or read one piece of
    /// evidence twice, as a folded one can. Default inference warns of such
    /// a fact.
    #[must_use]
    pub fn derives_probabilities(&self) -> bool {
        fn any_body(commands: &[CompiledCommand]) -> bool {
            commands.iter().any(|c| match c {
                CompiledCommand::Assume(ca) => {
                    ca.body_program.derives_probabilities() || any_body(&ca.body_commands)
                }
                _ => false,
            })
        }
        self.strata
            .iter()
            .flat_map(|s| &s.rules)
            .any(|r| r.yield_schema.iter().any(|c| c.is_prob))
            || any_body(&self.commands)
    }

    /// Whether something in this program reads recorded derivations: an
    /// `EXPLAIN RULE` at the top level or in an `ASSUME` body, at any depth.
    ///
    /// Narrower than [`Self::needs_provenance_tracker`], which is also true
    /// for a probabilistic fold. The fold needs its lineage analysed, not its
    /// derivations kept, and only when its rows can share a proof.
    #[must_use]
    pub fn reads_derivations(&self) -> bool {
        fn any_explain(commands: &[CompiledCommand]) -> bool {
            commands.iter().any(|c| match c {
                CompiledCommand::ExplainRule(_) => true,
                CompiledCommand::Assume(ca) => any_explain(&ca.body_commands),
                _ => false,
            })
        }
        any_explain(&self.commands)
    }

    /// Whether an `ASSUME` body, at any depth, declares rules of its own that
    /// need a provenance tracker.
    #[must_use]
    pub fn assume_body_needs_provenance_tracker(&self) -> bool {
        fn any_body(commands: &[CompiledCommand]) -> bool {
            commands.iter().any(|c| match c {
                CompiledCommand::Assume(ca) => {
                    ca.body_program.needs_provenance_tracker() || any_body(&ca.body_commands)
                }
                _ => false,
            })
        }
        any_body(&self.commands)
    }
}

/// Whether any of `commands` needs a provenance tracker: an `EXPLAIN RULE`,
/// or an `ASSUME` whose body needs one (see
/// [`CompiledProgram::needs_provenance_tracker`]).
fn commands_need_provenance_tracker(commands: &[CompiledCommand]) -> bool {
    commands.iter().any(|c| match c {
        CompiledCommand::ExplainRule(_) => true,
        CompiledCommand::Assume(ca) => {
            ca.body_program.needs_provenance_tracker()
                || commands_need_provenance_tracker(&ca.body_commands)
        }
        _ => false,
    })
}

/// A compiled `CREATE MODEL` declaration (Phase B preview).
///
/// Lowered from `uni_cypher::locy_ast::ModelDefinition`. The feature
/// expressions are kept as Cypher AST; the runtime evaluates them per
/// row in a future slice (`LocyModelInvoke`).
#[derive(Debug, Clone)]
pub struct CompiledModel {
    pub name: String,
    pub inputs: Vec<CompiledInputBinding>,
    pub features: Vec<uni_cypher::ast::Expr>,
    /// Phase D D3: optional path-context feature `FEATURES (subject, col) FROM rule_name`.
    pub path_context: Option<uni_cypher::locy_ast::PathContextFeature>,
    pub output_type: uni_cypher::locy_ast::OutputType,
    pub output_name: String,
    pub xervo_alias: String,
    /// Phase D D2 follow-up: optional embedder alias surfaced via
    /// `USING xervo('classify/X', embedder='alias')`. When `None`,
    /// `semantic_match` query-text embedding falls back to `"default"`.
    pub embedder_alias: Option<String>,
    /// `CALIBRATION <method>`: a contract that the registered classifier
    /// carries a fitted calibrator of this method, checked by
    /// [`crate::check_declared_calibrations`] before evaluation.
    pub calibration: Option<uni_cypher::locy_ast::CalibrationMethod>,
    /// `VERSION 'string'`, reported on EXPLAIN's `NeuralProvenance`.
    pub version: Option<String>,
    pub annotations: uni_cypher::locy_ast::ModelAnnotations,
}

#[derive(Debug, Clone)]
pub struct CompiledInputBinding {
    pub variable: String,
    pub label: Option<String>,
}

/// A compiled command (non-rule statement) ready for execution.
#[derive(Debug, Clone)]
pub enum CompiledCommand {
    GoalQuery(GoalQuery),
    Assume(CompiledAssume),
    Abduce(AbduceQuery),
    ExplainRule(ExplainRule),
    DeriveCommand(DeriveCommand),
    Cypher(Query),
    /// Phase C C2: `CALIBRATE` statement — collects `(pred, label)`
    /// pairs from the MATCH pattern, invokes the registered classifier,
    /// fits the chosen calibrator on a holdout split.
    Calibrate(CompiledCalibrate),
    /// Phase C C3: `VALIDATE` statement — joins a rule's PROB output
    /// against ground truth and reports requested metrics.
    Validate(CompiledValidate),
}

/// Compiled `CALIBRATE` command — Phase C C2.
#[derive(Debug, Clone)]
pub struct CompiledCalibrate {
    pub model_name: String,
    pub pattern: uni_cypher::ast::Pattern,
    pub where_expr: Option<uni_cypher::ast::Expr>,
    pub target_expr: uni_cypher::ast::Expr,
    pub method: uni_cypher::locy_ast::CalibrationMethod,
    /// Resolved holdout fraction (default 0.2 when the source omitted it).
    pub holdout: f64,
}

/// Compiled `VALIDATE` command — Phase C C3.
#[derive(Debug, Clone)]
pub struct CompiledValidate {
    pub rule_name: String,
    pub pattern: uni_cypher::ast::Pattern,
    pub where_expr: Option<uni_cypher::ast::Expr>,
    pub target_expr: uni_cypher::ast::Expr,
    pub metrics: Vec<uni_cypher::locy_ast::ValidationMetric>,
    /// Name of the rule's PROB column (resolved from `rule_catalog`).
    /// Used by the runtime to find the prediction value in derived facts.
    pub prob_column: String,
}

/// A compiled ASSUME block with mutations and body program.
#[derive(Debug, Clone)]
pub struct CompiledAssume {
    pub mutations: Vec<Clause>,
    pub body_program: CompiledProgram,
    pub body_commands: Vec<CompiledCommand>,
}

/// A group of rules that must be evaluated together (one SCC).
#[derive(Debug, Clone)]
pub struct Stratum {
    pub id: usize,
    pub rules: Vec<CompiledRule>,
    pub is_recursive: bool,
    pub depends_on: Vec<usize>,
}

/// A named rule with all its clauses merged and validated.
#[derive(Debug, Clone)]
pub struct CompiledRule {
    pub name: String,
    pub clauses: Vec<CompiledClause>,
    pub yield_schema: Vec<YieldColumn>,
    pub priority: Option<i64>,
    /// Every parameter (`$name`) the rule's definitions reference, in order
    /// of first appearance and without repeats. A rule the goal-directed
    /// rewrite generates carries those of the rules it was generated from.
    ///
    /// Read when a program runs a previously registered rule: the program's
    /// own text does not name the rule's parameters, so they are checked
    /// from here, before evaluation, with every missing name reported.
    pub parameters: Vec<String>,
}

/// A single clause (one CREATE RULE ... AS ... definition).
#[derive(Debug, Clone)]
pub struct CompiledClause {
    pub match_pattern: Pattern,
    pub where_conditions: Vec<RuleCondition>,
    pub along: Vec<AlongBinding>,
    pub fold: Vec<FoldBinding>,
    /// Post-FOLD definitional threshold (`REQUIRE`, issue #265).
    ///
    /// Applied to each iteration's folded snapshot — the view a same-stratum
    /// self-reference reads — so it constrains what the recursion derives,
    /// unlike [`Self::having`], which filters the converged answer.
    pub require: Vec<Expr>,
    /// Post-FOLD filter conditions (HAVING semantics).
    pub having: Vec<Expr>,
    pub best_by: Option<BestByClause>,
    pub output: RuleOutput,
    pub priority: Option<i64>,
    /// Phase B Slice 3: neural-model invocations extracted from this
    /// clause's YIELD items (or, in future slices, other body sites).
    /// Each invocation produces a synthetic output column whose values
    /// are filled at runtime by the registered [`crate::NeuralClassifier`];
    /// the original `model(args)` expression in YIELD has been rewritten
    /// to a [`uni_cypher::ast::Expr::Variable`] reference to that column.
    pub model_invocations: Vec<ModelInvocation>,
    /// Column names that the compiler appended to this clause's YIELD
    /// as hidden materialization items (e.g. `"s.tier"` for
    /// `scorer(s.tier)`). They flow through projection/fixpoint to feed
    /// `apply_model_invocations`, then get stripped from the final
    /// `LocyResult` rows by the runtime.
    pub hidden_yield_cols: Vec<String>,
    /// Which occurrence of each body variable binds it and which ones test
    /// it; see [`crate::binding_plan`]. [`ClauseBinding::Pending`] until the
    /// compiler knows every rule the clause references.
    pub binding: ClauseBinding,
}

/// Prefix of the hidden body columns that carry a model invocation's
/// property features (`__feat_<var>_<prop>`, see [`feature_column_name`]).
///
/// The body batch carries them so the invocation can read the property per
/// row. They are inputs to the classifier, never columns of the rule: a fact
/// does not hold them, and a rule reading the relation through `IS` scans
/// the rule's declared columns only.
pub const FEATURE_COL_PREFIX: &str = "__feat_";

/// The hidden body column carrying property `prop` of `var` for a model
/// invocation's features.
pub fn feature_column_name(var: &str, prop: &str) -> String {
    format!("{FEATURE_COL_PREFIX}{var}_{prop}")
}

/// A single neural-model invocation site extracted from a clause body.
///
/// At runtime, after the clause body produces a batch of rows, each
/// invocation evaluates its `feature_exprs` per row, packs them into
/// [`crate::ClassifyInput`]s, calls the classifier in one batched
/// `classify` call, then appends the result vector as a new column
/// `output_column` to the batch.
#[derive(Debug, Clone)]
pub struct ModelInvocation {
    /// Name of the model from `CREATE MODEL <name>`.
    pub model_name: String,
    /// Synthetic column name where the per-row probabilities are
    /// written. Generated as `__model_<name>_<idx>` where `idx` is a
    /// dedup index for repeated invocations of the same model.
    pub output_column: String,
    /// Argument expressions from the invocation — one per declared
    /// `INPUT` binding. Evaluated in clause-body scope to produce the
    /// per-row feature value passed under the binding's `variable` name.
    pub feature_exprs: Vec<Expr>,
    /// Names of the model's `INPUT` bindings in declaration order, used
    /// as feature keys when building [`crate::ClassifyInput`].
    pub feature_names: Vec<String>,
    /// Property-access expressions referenced by `feature_exprs`,
    /// recorded as `(variable, property)` pairs (e.g. for
    /// `scorer(s.tier)` → `[("s", "tier")]`). The compiler appends a
    /// matching hidden YIELD item for each so the planner's standard
    /// property-materialization pipeline produces a column named
    /// `"<variable>.<property>"` in the body batch; runtime then
    /// reads from that column.
    pub feature_property_refs: Vec<(String, String)>,
    /// Phase C B1–B3: when the invocation appears in a YIELD item
    /// (e.g. `scorer(s) AS risk`), this carries the user-visible
    /// alias (`risk`) — distinct from the synthetic
    /// `output_column` (`__model_scorer_0`). Allows EXPLAIN to look
    /// up the model output by the column name that survives
    /// `LocyProject`'s projection. `None` when the invocation lives
    /// only inside an ALONG / FOLD expression and never surfaces
    /// as a user-visible YIELD column.
    pub yield_alias: Option<String>,
    /// Phase C B1-B3 follow-up: the user-authored feature
    /// expressions BEFORE the `InvocationLifter` rewrote them to
    /// `Variable("__model_<n>_<idx>")` references. Preserved so
    /// EXPLAIN can reconstruct `ClassifyInput` per fact at lookup
    /// time (the rewritten `feature_exprs` carry synthetic-column
    /// references that can't be evaluated against a post-projection
    /// fact_row). Same length and ordering as `feature_exprs` and
    /// `feature_names`.
    pub original_feature_exprs: Vec<Expr>,
    /// Phase D D3: snapshot of the model's `path_context` declaration
    /// (if any) carried onto the invocation so the runtime can pull
    /// the named column from the source rule's derived facts at
    /// classify time without re-consulting the model catalog.
    pub path_context: Option<uni_cypher::locy_ast::PathContextFeature>,
    /// Phase D D2 follow-up: optional embedder alias from the model's
    /// `USING xervo('classify/X', embedder='alias')` clause. When
    /// `None`, the runtime falls back to alias `"default"` for
    /// `semantic_match` query-text embedding.
    pub embedder_alias: Option<String>,
    /// The model's `VERSION 'string'`, copied onto every
    /// [`crate::NeuralProvenance`] EXPLAIN reports for this invocation.
    pub model_version: Option<String>,
}

/// A column in a rule's YIELD schema.
#[derive(Debug, Clone, PartialEq)]
pub struct YieldColumn {
    pub name: String,
    pub is_key: bool,
    pub is_prob: bool,
}

/// A non-fatal compiler diagnostic.
#[derive(Debug, Clone)]
pub struct CompilerWarning {
    pub code: WarningCode,
    pub message: String,
    pub rule_name: String,
}

#[derive(Debug, Clone, PartialEq)]
pub enum WarningCode {
    MsumNonNegativity,
    ProbabilityDomainViolation,
    /// Phase B F1: a clause has a recursive IS-ref and a FOLD aggregate
    /// but no ALONG clause. Not an error — a recursive FOLD rolls up per KEY,
    /// composing one level at a time (a self-reference reads the folded value,
    /// issue #162). The warning flags the choice because authors who wanted a
    /// value accumulated along each *path* want ALONG instead.
    /// (Stress Corpus B3.)
    FoldInRecursivePath,
    /// Phase C C4: `VALIDATE METRICS ece` was requested; the equal-width
    /// binning ECE is biased in the small-sample regime (Kumar et al.
    /// NeurIPS 2019). Use `DEBIASED_ECE` instead for an unbiased
    /// estimator. The bare ECE value is still reported.
    EceBinningBias,
    /// Phase B G1-lite: a `CREATE MODEL` declares no CALIBRATION (or
    /// `CALIBRATION None`) AND the `xervo_alias` heuristically looks like
    /// an LLM provider (`generate/...`, `chat/...`, `llm/...`). Raw LLM
    /// logprobs are not calibrated probabilities (rollout D-10). Treat
    /// as a documentation hint until Xervo exposes `calibration_source`.
    UncalibratedLLMLogprobs,
    /// Phase C C4: a rule body invokes a `CREATE MODEL` whose output
    /// is PROB AND which declares no CALIBRATION (or `CALIBRATION None`).
    /// The fitted probability flows into the probabilistic stack
    /// (MNOR / MPROD / complement) — without calibration, the
    /// downstream aggregates compound the miscalibration. Run a
    /// `CALIBRATE` statement to fit a transform, register the classifier
    /// wrapped with it and declare `CALIBRATION <method>` (enforced by
    /// [`crate::check_declared_calibrations`] before evaluation), or explicitly mark
    /// the choice with `CALIBRATION none` to acknowledge the risk
    /// (the warning still fires for the explicit-`none` case to keep
    /// the acknowledgement visible — same pattern as Phase A's
    /// `FuzzyNotProbabilistic`, rollout D-9).
    UncalibratedNeuralPredicate,
    /// Phase C F2a: two or more neural-model invocations in the
    /// same rule share an INPUT VARIABLE argument
    /// (e.g. `model_a(s)` and `model_b(s)`). Under
    /// independence-by-default composing the probabilities via
    /// MNOR/MPROD is likely wrong since both share the random
    /// variable `s`. Suppressed when ALL invocations involved
    /// carry the `@independent` annotation on their `CREATE MODEL`
    /// declaration. Rollout D-8.
    SharedNeuralInputArgument,
    /// Phase C F2b: two or more neural-model invocations in the
    /// same rule share an equivalent FEATURE VALUE expression
    /// (e.g. `model_a(s.tier)` and `model_b(s.tier)`). Different
    /// from F2a — even when binding variables differ, the feature
    /// input is structurally identical so the same correlation
    /// concern applies. Suppression by `@independent` annotation.
    SharedNeuralFeatureValue,
    /// Phase D F3 case 3: a rule body has both a positive IS-ref
    /// and an IS NOT (complement) to *different* rules on the
    /// *same* subject variable. When the positive and negated
    /// rules share base facts, the independence assumption that
    /// underlies the probabilistic complement / aggregation is
    /// violated. This is a structural over-detection (the MVP
    /// fires whenever the pattern matches, even if no actual base
    /// overlap exists at runtime); a future refinement will gate
    /// on runtime support-set intersection.
    PositiveComplementCorrelation,
    /// Phase D F3 case 2: a rule body has two or more positive
    /// IS-refs to *different* PROB-bearing rules on the *same*
    /// subject variable. The implicit `p AND q` conjunction
    /// assumes independence between `p` and `q`, which is wrong
    /// when the two rules share base facts. Structural
    /// over-detection (the MVP fires whenever the pattern
    /// matches, even if no actual support overlap exists at
    /// runtime); a future refinement will gate on runtime
    /// support-set intersection.
    CrossPredicateCorrelation,
    /// Phase D F3 case 4 (F2c): two or more neural-model
    /// invocations in the same rule receive retrieval-backed
    /// features (`similar_to(prop, _)` / `semantic_match(prop,
    /// _)`) over the *same* node property. The two models
    /// condition on the same retrieval evidence, so the implicit
    /// independence assumption that underlies composition via
    /// MNOR/MPROD/etc. is suspect. Suppressed when all involved
    /// models carry `@independent`. Structural over-detection;
    /// a future refinement could gate on cosine similarity of
    /// the pre-embedded query vectors (queries are constants per
    /// `apply_model_invocations` call).
    SharedRetrievalContext,
    /// Issue #265: a rule that self-references *and* carries a post-FOLD
    /// `WHERE` (HAVING). The filter is applied once to the converged answer,
    /// not per iteration, so the self-reference reads the rule's *unfiltered*
    /// folded value and can derive facts from groups the threshold excluded.
    ///
    /// That is deliberate — a non-monotone filter applied per iteration would
    /// let a fact appear, vanish and reappear, defeating the whole-row change
    /// test, and the post-fixpoint reading is the intended one for the PROB
    /// case of issue #162. It is also the *only* available reading, and the two
    /// are indistinguishable from the syntax: "filter the answer" and "the
    /// threshold is part of the definition" are written identically. So this
    /// warns rather than rejecting.
    ///
    /// The author who wanted the threshold to constrain the recursion wants
    /// `REQUIRE`, which is applied per iteration; the message says so.
    ///
    /// Still fires when a rule carries both: a `REQUIRE` alongside a post-FOLD
    /// `WHERE` does not make the `WHERE` any less post-fixpoint.
    HavingInRecursivePath,
    /// A clause with no FOLD seeds a `COUNT` / `MCOUNT` column with a non-NULL
    /// literal (`YIELD KEY e, 0 AS n` beside `FOLD n = MCOUNT(r)`).
    ///
    /// A FOLD aggregates every row of its rule, so the seed is one counted row
    /// and the key comes out as 1, not 0 — the value itself is never read, as
    /// with SQL's `COUNT` over a `UNION ALL`. That is consistent with how a seed
    /// feeds `MSUM` (its value is added), but a literal seed into a count reads
    /// like a starting value, so it warns. `NULL AS n` seeds the key without
    /// counting it.
    CountFoldSeedCounted,
}

impl WarningCode {
    /// The stable snake_case identifier for this code, as it crosses a language
    /// or wire boundary — the `code` field of the Python bindings' warning
    /// dicts, and anything else that has to name a warning without holding the
    /// Rust type.
    ///
    /// It lives here, beside the variants, rather than in the consumer that
    /// needs it. `bindings/uni-db` is excluded from every workspace build lane
    /// for linker reasons, so an exhaustive match over this enum living *there*
    /// is compiled only by the one CI job that builds a wheel: adding a variant
    /// then breaks a build the author is not running, three commits later and
    /// somewhere else. `HavingInRecursivePath` did exactly that. Keeping the
    /// match in this crate means a new variant fails `cargo check` in the crate
    /// the author is already editing.
    ///
    /// The strings are API: Python callers match on them, so a variant may be
    /// renamed in Rust without renaming its code here, and renaming a code is a
    /// breaking change.
    pub fn as_str(&self) -> &'static str {
        // Exhaustive with no catch-all, deliberately: a `_` arm here would
        // restore the silent version of the same failure, reporting a new
        // warning under an old name instead of refusing to compile.
        match self {
            WarningCode::MsumNonNegativity => "msum_non_negativity",
            WarningCode::ProbabilityDomainViolation => "probability_domain_violation",
            WarningCode::FoldInRecursivePath => "fold_in_recursive_path",
            WarningCode::EceBinningBias => "ece_binning_bias",
            WarningCode::UncalibratedLLMLogprobs => "uncalibrated_llm_logprobs",
            WarningCode::UncalibratedNeuralPredicate => "uncalibrated_neural_predicate",
            WarningCode::SharedNeuralInputArgument => "shared_neural_input_argument",
            WarningCode::SharedNeuralFeatureValue => "shared_neural_feature_value",
            WarningCode::PositiveComplementCorrelation => "positive_complement_correlation",
            WarningCode::CrossPredicateCorrelation => "cross_predicate_correlation",
            WarningCode::SharedRetrievalContext => "shared_retrieval_context",
            WarningCode::HavingInRecursivePath => "having_in_recursive_path",
            WarningCode::CountFoldSeedCounted => "count_fold_seed_counted",
        }
    }
}

/// Probability semiring used to evaluate MNOR/MPROD aggregates, PROB
/// complement, and cross-predicate combination.
///
/// `AddMultProb` is the Phase 1/2 default (noisy-OR and product under the
/// independence assumption). `MaxMinProb` is the Viterbi/fuzzy semiring
/// and triggers a non-suppressible `RuntimeWarningCode::FuzzyNotProbabilistic`
/// whenever it evaluates a PROB-bearing rule (rollout decision D-9).
/// `BddExact` is whole-group weighted model counting (Phase 7) and is
/// dispatched outside the row-at-a-time `LocySemiring` trait.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum SemiringKind {
    #[default]
    AddMultProb,
    MaxMinProb,
    BddExact,
    /// Phase C C0: top-K proof tracking with per-row dependency DNFs
    /// (impl plan §1.6, decision D-7). Each row carries up to `k`
    /// proofs whose `base_rvs` flag shared dependencies; the per-tag
    /// probability is computed via inclusion-exclusion over the DNF.
    ///
    /// Stage 1 (this slice): library-layer math complete; runtime
    /// `SemiringDispatch` falls back to `AddMultProb` row math with a
    /// loud tracing warn. Stage 2 wires tag flow through
    /// `MonotonicAggState` and `FoldExec`.
    TopKProofs {
        k: u32,
    },
}

impl SemiringKind {
    /// Whether shared proofs are evaluated exactly, over possible worlds.
    ///
    /// Of a [`LocyConfig`](crate::LocyConfig), ask this of the semiring that
    /// [`resolve`](crate::LocyConfig::resolve) gives, never of
    /// `exact_probability` alone: either setting selects exact inference.
    ///
    /// # Examples
    ///
    /// ```
    /// use uni_locy::{LocyConfig, SemiringKind};
    ///
    /// let config = LocyConfig {
    ///     semiring: SemiringKind::BddExact,
    ///     ..Default::default()
    /// };
    /// assert!(config.resolve().unwrap().kind.is_exact());
    /// assert!(!SemiringKind::AddMultProb.is_exact());
    /// ```
    #[must_use]
    pub fn is_exact(self) -> bool {
        matches!(self, Self::BddExact)
    }
}

/// Classification of runtime warnings emitted during evaluation.
#[derive(Debug, Clone, PartialEq)]
pub enum RuntimeWarningCode {
    /// Two or more proof paths aggregated by MNOR/MPROD share an
    /// intermediate fact, violating the independence assumption, and the
    /// value was computed as if they did not: exact inference was off, or a
    /// shared group fell back to the independence value. The result may
    /// overestimate. [`RuntimeWarning::probability`] says which.
    ///
    /// Also raised for a PROB rule without a FOLD, when one of its facts has
    /// several derivations or reads one piece of evidence twice. Its value is
    /// that of one derivation, which can be too low as well.
    SharedProbabilisticDependency,
    /// Proof paths share an intermediate fact, and inference evaluated every
    /// shared group under possible-worlds semantics, so the values are not
    /// inflated by the sharing. Informational
    /// ([`RuntimeWarningCode::is_informational`]): it reports what was
    /// detected and how it was resolved, not a problem.
    SharedDependencyResolved,
    /// A shared-proof group exceeded `max_bdd_variables`, so the BDD
    /// computation fell back to the independence-mode result.
    BddLimitExceeded,
    /// Base facts are shared across different KEY groups within the same
    /// rule. The BDD corrects per-group probabilities but cannot account
    /// for cross-group correlations.
    CrossGroupCorrelationNotExact,
    /// The `MaxMinProb` (fuzzy / Viterbi) semiring evaluated a PROB-bearing
    /// rule. Per rollout decision D-9 this warning is **unsuppressible**:
    /// fuzzy truth values are not probabilities, and silent conflation is
    /// the dominant pitfall in neuro-symbolic systems (LTN, NTP).
    FuzzyNotProbabilistic,
    /// Entity hydration did not complete, so KEY columns for the named rule
    /// carry raw integer VIDs instead of full `Value::Node` objects.
    ///
    /// The encoding of a result must not depend on timing. When the VID lookup
    /// cannot finish, callers that reach for node properties (`r.properties`)
    /// silently see nothing rather than an error, so this degradation is
    /// reported rather than swallowed.
    EntityHydrationIncomplete,
    /// Phase C C0: a `TopKProofs::plus` operation discarded a proof
    /// whose `base_rvs` overlapped a retained proof — top-K is too
    /// small for the program's dependency structure (impl plan §3.0,
    /// rollout doc §6). Increase `k` or accept the
    /// approximation. Emitted from library code; Stage 2 wires it
    /// into the runtime tag flow.
    TopKPruningCrossedDependency,
    /// A clause's PROB value reads the probability of a positive `IS`
    /// reference other than as one product factor (`1 - p`, `p * p`). The
    /// referenced probability is not multiplied in a second time, and exact
    /// inference treats each such row as an independent event.
    ProbabilityReadNotFactor,
}

impl RuntimeWarningCode {
    /// The stable snake_case identifier for this code, as it crosses a language
    /// or wire boundary.
    ///
    /// Here for the same reason as [`WarningCode::as_str`]: the binding that
    /// needs it lives in a crate no workspace build lane compiles, so an
    /// exhaustive match over this enum is only checked there when a wheel is
    /// built. It was additionally written out twice in that file, so a new
    /// variant meant two identical edits in a build the author is not running.
    ///
    /// The strings are API: Python callers match on them.
    pub fn as_str(&self) -> &'static str {
        match self {
            RuntimeWarningCode::SharedProbabilisticDependency => "shared_probabilistic_dependency",
            RuntimeWarningCode::SharedDependencyResolved => "shared_dependency_resolved",
            RuntimeWarningCode::BddLimitExceeded => "bdd_limit_exceeded",
            RuntimeWarningCode::CrossGroupCorrelationNotExact => {
                "cross_group_correlation_not_exact"
            }
            RuntimeWarningCode::FuzzyNotProbabilistic => "fuzzy_not_probabilistic",
            RuntimeWarningCode::EntityHydrationIncomplete => "entity_hydration_incomplete",
            RuntimeWarningCode::TopKPruningCrossedDependency => "top_k_pruning_crossed_dependency",
            RuntimeWarningCode::ProbabilityReadNotFactor => "probability_read_not_factor",
        }
    }

    /// Whether this code reports a status rather than a problem: the result
    /// is what it claims to be, and the entry says how it was reached.
    pub fn is_informational(&self) -> bool {
        match self {
            RuntimeWarningCode::SharedDependencyResolved => true,
            RuntimeWarningCode::SharedProbabilisticDependency
            | RuntimeWarningCode::BddLimitExceeded
            | RuntimeWarningCode::CrossGroupCorrelationNotExact
            | RuntimeWarningCode::FuzzyNotProbabilistic
            | RuntimeWarningCode::EntityHydrationIncomplete
            | RuntimeWarningCode::TopKPruningCrossedDependency
            | RuntimeWarningCode::ProbabilityReadNotFactor => false,
        }
    }
}

/// How a rule's PROB values were computed where its proofs share evidence.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InferenceMode {
    /// Independence evaluation (`exact_probability` off): shared proofs are
    /// combined as if unrelated.
    Approximate,
    /// Possible-worlds evaluation over a BDD (`exact_probability`).
    Exact,
    /// The `TopKProofs` semiring: each fact over its most probable proofs,
    /// shared evidence counted once among them.
    TopKProofs,
}

impl InferenceMode {
    /// The stable snake_case identifier, as it crosses a language boundary.
    pub fn as_str(&self) -> &'static str {
        match self {
            InferenceMode::Approximate => "approximate",
            InferenceMode::Exact => "exact",
            InferenceMode::TopKProofs => "top_k_proofs",
        }
    }
}

/// What became of a rule's shared probabilistic dependencies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DependencyResolution {
    /// Every shared group was evaluated without the independence assumption.
    Completed,
    /// At least one shared group kept its independence value
    /// ([`ProbabilityDiagnostic::reason`] says why).
    Fallback,
    /// No resolution was attempted: the mode does not resolve sharing.
    NotAttempted,
}

impl DependencyResolution {
    /// The stable snake_case identifier, as it crosses a language boundary.
    pub fn as_str(&self) -> &'static str {
        match self {
            DependencyResolution::Completed => "completed",
            DependencyResolution::Fallback => "fallback",
            DependencyResolution::NotAttempted => "not_attempted",
        }
    }
}

/// The structured part of a shared-dependency diagnostic (issue #315): what
/// was detected, how the rule was evaluated, and how that ended, so an
/// application can render the outcome without parsing the message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProbabilityDiagnostic {
    /// How the rule's values were computed.
    pub inference_mode: InferenceMode,
    /// What became of the shared groups.
    pub resolution: DependencyResolution,
    /// Why a group was not resolved: `exact_probability_disabled` when no
    /// resolution was attempted, `bdd_variable_limit_exceeded` when a group
    /// needed more variables than the limit. `None` when completed.
    pub reason: Option<String>,
    /// KEY groups (facts) found to rest on shared evidence.
    pub groups_detected: usize,
    /// Of those, the groups that kept their independence value.
    pub groups_fallen_back: usize,
    /// `max_bdd_variables` as configured, when a resolution was attempted.
    pub configured_bdd_variable_limit: Option<usize>,
    /// The limit actually applied: the configured one, capped by the BDD
    /// library's variable range.
    pub effective_bdd_variable_limit: Option<usize>,
}

/// A non-fatal runtime diagnostic collected during evaluation.
#[derive(Debug, Clone)]
pub struct RuntimeWarning {
    /// Warning classification.
    pub code: RuntimeWarningCode,
    /// Human-readable explanation.
    pub message: String,
    /// Rule that triggered the warning, when applicable.
    pub rule_name: String,
    /// BDD variable count for the affected group: the count that exceeded
    /// the limit (`BddLimitExceeded`, and `SharedProbabilisticDependency`
    /// after a fallback, the largest such group).
    pub variable_count: Option<usize>,
    /// Human-readable KEY group description: the group that exceeded the
    /// limit, or the first shared group.
    pub key_group: Option<String>,
    /// The structured shared-dependency diagnostic
    /// (`SharedProbabilisticDependency`, `SharedDependencyResolved`,
    /// `BddLimitExceeded`); `None` for other codes.
    pub probability: Option<ProbabilityDiagnostic>,
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every variant, for the one property `as_str`'s exhaustive match cannot
    /// itself enforce: that no two codes share a string.
    ///
    /// This list is *not* compiler-checked — a new variant added without adding
    /// it here leaves the test passing on a smaller set. That is deliberate
    /// rather than overlooked: the thing worth protecting is the mapping, which
    /// the exhaustive match already fails to compile without, and a
    /// hand-maintained `ALL` cannot be made authoritative without a derive. It
    /// sits beside the enum so the omission is visible while editing it.
    const ALL: &[WarningCode] = &[
        WarningCode::MsumNonNegativity,
        WarningCode::ProbabilityDomainViolation,
        WarningCode::FoldInRecursivePath,
        WarningCode::EceBinningBias,
        WarningCode::UncalibratedLLMLogprobs,
        WarningCode::UncalibratedNeuralPredicate,
        WarningCode::SharedNeuralInputArgument,
        WarningCode::SharedNeuralFeatureValue,
        WarningCode::PositiveComplementCorrelation,
        WarningCode::CrossPredicateCorrelation,
        WarningCode::SharedRetrievalContext,
        WarningCode::HavingInRecursivePath,
        WarningCode::CountFoldSeedCounted,
    ];

    #[test]
    fn warning_codes_have_distinct_strings() {
        let mut seen: Vec<&'static str> = Vec::new();
        for code in ALL {
            let s = code.as_str();
            assert!(
                !s.is_empty(),
                "{code:?} has an empty code string; Python callers match on it"
            );
            assert!(
                !seen.contains(&s),
                "two WarningCode variants both render as {s:?} — a copy-pasted \
                 string would make them indistinguishable from Python, which is \
                 the one failure the exhaustive match in `as_str` cannot catch"
            );
            seen.push(s);
        }
    }
}
