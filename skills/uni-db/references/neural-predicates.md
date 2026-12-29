# Locy Neural Predicates Reference

Agent-targeted reference for `CREATE MODEL` / `FEATURES` / `CALIBRATE` / `VALIDATE` / `NeuralProvenance` in Locy. For prose and use-case context see `website/docs/locy/advanced/neural-predicates.md`.

## 1. When to Use

Use neural predicates when:

- A learned scoring function needs to **participate in the same rule** that walks the graph (no separate orchestration layer).
- The scored output should **compose through MNOR/MPROD/ALONG/FOLD** with other rule output.
- You need **calibrated probabilities** plus an **explainable trace** of which classifier produced which derivation.

Don't use them when:

- Scoring is fully external and the rule only reads a precomputed property — plain Cypher + MNOR is enough.
- You just want vector retrieval — use `uni.search` / `similar_to` directly without `CREATE MODEL`.

## 2. CREATE MODEL Syntax

```text
[@independent]
CREATE MODEL model_name AS
  INPUT (binding [: Label]) [, (binding [: Label])]*
  [FEATURES feature_expr (, feature_expr)*]
  [FEATURES (subject, column) FROM source_rule]
  OUTPUT output_type result_name
  USING xervo('provider_alias' [, embedder = 'embed_alias'])
  [CALIBRATION method]
  [VERSION 'string']
```

`@independent` suppresses the `SharedNeuralInputArgument` / `SharedNeuralFeatureValue` warnings when every model involved carries it. Any other `@identifier` annotation is a parse error. Several `INPUT` bindings are comma-separated, each in its own parentheses: `INPUT (s:Supplier), (p:Part)`; the call site then passes one argument per binding, in order.

`output_type` ∈ `PROB | SCORE` (`LABEL` / `VECTOR` parse but are a compile error, `ModelOutputTypeUnsupported`: a classifier returns one number per row). `method` ∈ `platt_scaling | isotonic_regression | temperature_scaling | beta_calibration | conformal | conformal(alpha) | none` (`dirichlet` is a compile error: multi-class).

- **`CALIBRATION <method>` is enforced, not applied.** It asserts the classifier registered under the model's name carries a fitted calibrator of that method (same alpha for `conformal(alpha)`). Before any rule runs, every model a rule invokes that declares a method other than `none` is checked; otherwise evaluation fails with `ModelCalibrationNotRegistered` (Python `UniModelCalibrationNotRegisteredError`, a `UniQueryError`, attributes `model` / `declared` / `registered`). Fit with `CALIBRATE`, then register the wrapped classifier (section 7). `CALIBRATION none` or omitted = raw outputs; both raise an `UncalibratedNeuralPredicate` compile warning (the explicit `none` keeps the choice visible).
- **`VERSION 'string'`** surfaces as `model_version` on EXPLAIN's `NeuralProvenance`.

**Important** — the **classifier-registry key is `model_name`** (the `CREATE MODEL <name>`), NOT the `USING xervo('alias')` string. The xervo alias is a provider hint surfaced to EXPLAIN; registry lookup happens by model name.

## 3. Invocation Syntax

```text
CREATE RULE risky AS
  MATCH (a:Asset)
  YIELD KEY a, model_name(a.score) AS risk
```

The invocation:

- can appear in **YIELD**, **ALONG**, or inside **MNOR(...)/MPROD(...)**.
- evaluates each argument **at the call site**; the value at index `i` lands in the per-row feature dict under the model's `INPUT` binding name at index `i`.

So `model_name(a.score)` produces feature dict `{"a": <value of a.score>}` per row.

## 4. Feature Sources

| Source | Syntax in FEATURES | Example |
|---|---|---|
| Property | bare property access | `s.country`, `e.weight` |
| Embedding similarity | `similar_to(left, right)` | `similar_to(s.profile, $watchlist)` |
| Semantic match (sugar) | `semantic_match(prop, 'text')` | `semantic_match(s.bio, 'sanctions')` |
| Path-context | `FEATURES (subject, col) FROM rule` | `FEATURES (s, path_risk) FROM upstream` |
| Graph-structural | one of 10 built-ins | see table below |

### Graph-Structural Functions

| Function | Returns |
|---|---|
| `degree_centrality(n)` | Float64 |
| `pagerank_score(n)` | Float64 |
| `closeness_centrality(n)` | Float64 |
| `betweenness_centrality(n)` | Float64 |
| `eigenvector_centrality(n)` | Float64 |
| `harmonic_centrality(n)` | Float64 |
| `katz_centrality(n)` | Float64 |
| `avg_neighbor(n, 'prop')` | Float64 (mean of `prop` over n's neighbors) |
| `max_neighbor(n, 'prop')` | Float64 |
| `sum_neighbor(n, 'prop')` | Float64 |

Computed against the live graph at invocation time.

## 5. Registering a Classifier (Python)

<!-- doc-run: setup
import uni_db

db = uni_db.Uni.temporary()
session = db.session()
with session.tx() as tx:
    for i in range(40):
        tx.execute("CREATE (:Asset {score: $s, failed: $f})", {"s": i / 40, "f": i % 5 > 0 if i > 20 else i % 5 == 0})
    tx.commit()
-->
```python
from typing import Any

import uni_db

model = """
    CREATE MODEL model_name AS
      INPUT (a:Asset)
      FEATURES a.score
      OUTPUT PROB risk
      USING xervo('classify/risk')
"""
program = model + """
    CREATE RULE risky AS
      MATCH (a:Asset)
      YIELD KEY a, model_name(a.score) AS risk
"""

def my_scorer(inputs: list[dict[str, Any]]) -> list[float]:
    # inputs[i] is the feature dict for row i, keyed by the INPUT binding name.
    return [min(1.0, max(0.0, row["a"])) for row in inputs]

# Class form:
config = uni_db.LocyConfig()
config.register_classifier("model_name", my_scorer)
result = session.locy_with(program).with_config(config).run()

# Dict form:
registry = {"classifier_registry": {"model_name": my_scorer}}
result = session.locy_with(program).with_config(registry).run()

# With a fitted calibrator (from a CALIBRATE result's "calibrator"); required when
# the model declares CALIBRATION <method>:
fitted = session.locy_with(
    model + "CALIBRATE model_name ON MATCH (a:Asset) TARGET a.failed METHOD platt_scaling"
).with_config(registry).run()
fit = fitted.command_results[0]
config.register_classifier("model_name", my_scorer, calibrator=fit["calibrator"])
# Dict form: {"classifier_registry": {"model_name": (my_scorer, fit["calibrator"])}}
calibrated = session.locy_with(program).with_config(config).run()
```

Callable contract:

- Receives `list[dict[str, Any]]`. Dict keys are the model's `INPUT` binding names.
- Returns `list[float]` of the **same length** as inputs, values in `[0, 1]`.
- Any exception, length mismatch, NaN, or out-of-range value raises a Locy runtime error at the first invocation.

## 6. Registering a Classifier (Rust)

These types live in the `uni-locy` crate (not re-exported from `uni_db`), so add `uni-locy` as a dependency. `uni_db::locy::LocyConfig` is the same type as `uni_locy::LocyConfig`.

```rust
use std::sync::Arc;
use uni_locy::{LocyConfig, MockClassifier, NeuralClassifier};

let mut config = LocyConfig::default();
let c: Arc<dyn NeuralClassifier> = Arc::new(
    MockClassifier::new("model_name", |inp| 0.7)
);
config.classifier_registry.insert("model_name".to_string(), c);
```

Or implement `NeuralClassifier` directly (the trait has `Debug` as a supertrait, and `classify` is an `async_trait` method):

```rust
use uni_locy::{ClassifierResult, ClassifyInput, NeuralClassifier};

#[derive(Debug)]
struct MyClassifier;

#[async_trait::async_trait]
impl NeuralClassifier for MyClassifier {
    fn name(&self) -> &str { "model_name" }
    async fn classify(&self, inputs: &[ClassifyInput]) -> ClassifierResult<Vec<f64>> {
        // ...
    }
}
```

## 7. CALIBRATE

```text
CALIBRATE model_name ON MATCH pattern [WHERE expr] TARGET expr METHOD method [HOLDOUT fraction]
```

```text
CALIBRATE scorer ON MATCH (s:Sample) TARGET s.label METHOD platt_scaling HOLDOUT 0.25
```

`method` takes the same names as `CALIBRATION` in `CREATE MODEL` (`dirichlet` is a compile error). `HOLDOUT` is the fraction held out (default 0.2).

`CALIBRATE` fits and reports; it does **not** change later outputs. To serve calibrated probabilities, register the classifier wrapped with the returned calibrator for the next evaluation: Python `config.register_classifier(name, fn, calibrator=fit["calibrator"])`; Rust `CalibratedClassifier::new(name, base, result.calibrator)` inserted into `classifier_registry`. Over an already-wrapped classifier, CALIBRATE fits on the base classifier's raw outputs (`raw_brier` / `raw_ece` describe those). Run the fitting program without a `CALIBRATION <method>` declaration (or with `CALIBRATION none`): a declared method requires the calibrator to be registered already.

The classifier receives the same inputs as at a call site: the model's `FEATURES` expressions supply its `INPUT` values by position, so `INPUT (s) FEATURES s.score` passes `{"s": <s.score>}`, exactly as `scorer(s.score)` does in a rule. A model without `FEATURES` passes the `INPUT` variables themselves (a node arrives as its vid, as `scorer(s)` passes it). A FEATURES count that differs from the INPUT count is a compile error (`CalibrateFeatureArity`), and a feature that is null on every collected row is a runtime error. `TARGET` reads booleans, numbers (non-zero is positive) and strings (`'false'`, `'0'` and the empty string are negative).

Produces `CommandResult::Calibrate(CalibrationResult)` in Rust. In Python the entry in `result.command_results` is a plain `dict` with `"type": "calibrate"`, the keys below, and `"calibrator"` (the fitted calibrator object):

| Field | Type | Notes |
|---|---|---|
| `model_name` | str | |
| `method` | str | Debug name of the fitted method: `Platt`, `Isotonic`, `Temperature`, `Beta`, `Conformal`, ... |
| `n_samples` | int | Samples collected (training + holdout) |
| `holdout_size` | int | Number of samples held out |
| `raw_brier` | float | Pre-calibration Brier |
| `calibrated_brier` | float | Post-calibration Brier |
| `raw_ece` | float | Pre-calibration ECE |
| `calibrated_ece` | float | Post-calibration ECE |
| `confidence_band_quantile` | Optional[float] | If conformal calibration fitted |

## 8. VALIDATE

```text
VALIDATE rule_name ON MATCH pattern [WHERE expr] TARGET expr METRICS metric (, metric)*
```

```text
VALIDATE risk ON MATCH (s:Item) TARGET s.label METRICS brier_score, debiased_ece, auc
```

Produces `CommandResult::Validate(ValidationResult)` in Rust. In Python the entry in `result.command_results` is a plain `dict` with `"type": "validate"` and the keys below:

| Field | Type |
|---|---|
| `rule_name` | str |
| `prob_column` | str |
| `n_samples` | int |
| `metrics` | dict[str, float] |

Supported metrics: `brier_score`, `log_loss`, `ece`, `debiased_ece`, `accuracy`, `auc`. In Python `metrics` is keyed by the metric's Rust name (`BrierScore`, `LogLoss`, `Ece`, `DebiasedEce`, `Accuracy`, `Auc`).

## 9. EXPLAIN with NeuralProvenance

```text
EXPLAIN RULE rule_name [WHERE filter]
```

Derivation nodes that crossed a classifier carry a `NeuralProvenance` record:

| Field | Notes |
|---|---|
| `model_name` | |
| `model_version` | From `VERSION 'string'`; `None` if not set |
| `raw_probability` | The base classifier's output, before any calibrator |
| `calibrated_probability` | Post-calibration; `None` if no calibrator other than identity |
| `confidence_band` | Optional `ConfidenceBand { lower, upper, source }` |

`ConfidenceBand.source` is a `ConfidenceSource`: `Conformal { alpha }`, `EnsembleVariance { n_estimators }` or `Credal { lower_prior, upper_prior }`. In Python each derivation dict has a `neural_calls` list of dicts with these keys (`model_version` included); `confidence_band` is `None` or `{"lower", "upper", "source": "conformal" | "ensemble_variance" | "credal", "source_params": {...}}`.

## 10. Semiring Choice

| Semiring | MNOR | MPROD | When to use |
|---|---|---|---|
| `AddMultProb` (default) | noisy-OR `1 − ∏(1 − pᵢ)` | product `∏ pᵢ` | Probabilities; independence assumed. |
| `MaxMinProb` (Viterbi) | `max(pᵢ)` | `min(pᵢ)` | Fuzzy truth, not probabilities. Emits `FuzzyNotProbabilistic` warning if rule also declares `PROB`. |
| `TopKProofs(k)` | DNF inclusion-exclusion over top-k proofs | as above | Shared base facts where independence is wrong. |
| `BddExact` | exact, over a decision diagram of the shared evidence | exact | As above, when every proof has to count; the same as `exact_probability`. |

Set via `LocyConfig.semiring`.

## 11. Warnings

| Code | When |
|---|---|
| `FuzzyNotProbabilistic` (runtime) | `MaxMinProb` + rule emits `PROB` |
| `SharedNeuralInputArgument` (compile) | Two model invocations in one rule share an input variable (`model_a(s)`, `model_b(s)`); suppressed by `@independent` |
| `SharedNeuralFeatureValue` (compile) | Two model invocations share an equivalent feature expression (`model_a(s.tier)`, `model_b(s.tier)`); suppressed by `@independent` |
| `SharedRetrievalContext` (compile) | Multiple `similar_to`/`semantic_match` features share a query embedding |
| `CrossGroupCorrelationNotExact` | MNOR/MPROD composing across shared base facts in different key_groups |
| `TopKPruningCrossedDependency` | `TopKProofs(k)` pruning lost a proof sharing a base fact with a kept proof |

## 12. Errors

| Error | When |
|---|---|
| `neural classifier '<name>' not registered; add it to LocyConfig::classifier_registry` | First invocation; the name was missing |
| `ArityMismatch { expected, actual }` | Classifier returned a wrong-length list |
| `DomainViolation { value }` | NaN, < 0.0, or > 1.0 |
| `Provider("...")` | Python exception (or other provider error). Includes formatted exception text |
| `NeuralPreviewDisabled` | `CREATE MODEL` in program with `neural_predicates_preview = false` |

## 13. LocyConfig Fields

| Field | Default | Notes |
|---|---|---|
| `classifier_registry` | `{}` | `{model_name: Arc<dyn NeuralClassifier>}` |
| `classifier_cache` | `None` | Shared `ModelInvocationCache` across queries |
| `classifier_cache_max` | `100_000` | Per-query cache size |
| `classifier_provenance_store` | `None` | Where EXPLAIN finds `NeuralProvenance` records (runtime-managed; not a Python config key) |
| `semiring` | `AddMultProb` | One of three above |
| `top_k_proofs` | `0` | For `TopKProofs(k)` |
| `neural_predicates_preview` | `true` | GA since Phase D |

## 14. Worked Examples

End-to-end notebooks under `website/docs/examples/python/`:

- `locy_predictive_maintenance.ipynb` — calibrated tabular classifier + topology features (AI4I 2020).
- `locy_adverse_drug_reaction.ipynb` — `similar_to` over narratives + audit-grade `NeuralProvenance` (Hetionet).
- `locy_drug_drug_interaction.ipynb` — heterogeneous-graph GNN embeddings + MLP head + ASSUME/ABDUCE (Hetionet).

## 15. TCK Coverage

| Feature file | Covers |
|---|---|
| `crates/uni-locy-tck/tck/features/neural/CreateModel.feature` | `CREATE MODEL` syntax + gating |
| `…/InvokeModel.feature` | Invocation in YIELD position, missing-classifier error |
| `…/AlongInvocation.feature` | Invocation in ALONG position |
| `…/NeuralFollowups.feature` | Property features, missing-property → Null |
| `…/RetrievalFeatures.feature` | `similar_to` / `semantic_match` in FEATURES |
| `…/PathContextFeatures.feature` | `FEATURES (subj, col) FROM rule` |
| `…/GraphStructuralFeatures.feature` | The 10 graph-structural functions |
| `…/SharedNeuralInput.feature` | `SharedNeuralInputArgument` / `SharedNeuralFeatureValue` warnings |
| `…/NoisyOrComposition.feature` | MNOR over neural-classified paths |
| `…/Calibrate.feature` | CALIBRATE command, calibration methods |
| `…/ConformalCalibration.feature` | Conformal predictor + `ConfidenceBand` |
| `…/Validate.feature` | VALIDATE command, all metrics |
| `…/ModelRelationComposition.feature` | A classifier-backed relation consumed through `IS` by other rules |
| `…/IntegratedExample.feature` | Property features + ALONG + MNOR + MPROD end-to-end |
| `…/CandleClassifier.feature` | Safetensors-backed CPU `CandleLinearClassifier` (historical name; no Candle dependency) |
