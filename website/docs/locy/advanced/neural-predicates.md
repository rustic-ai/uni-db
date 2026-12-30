# Neural Predicates (CREATE MODEL / FEATURES / CALIBRATE / VALIDATE)

Locy can invoke a neural classifier inline as part of a rule. You declare the model with `CREATE MODEL`, hand it features pulled from the graph (properties, embedding similarities, prior-rule outputs, graph-structural functions), and Locy dispatches through your classifier batch-by-batch. The classifier's output composes with the rest of the rule's probabilistic, recursive, or path-carried logic. After running, you calibrate the score against held-out labels with `CALIBRATE`, validate the calibration with `VALIDATE`, and trace any derivation back through the classifier invocations with `EXPLAIN`.

This page is the reference for the full surface. For a one-screen capability tour, see [Neural Predicates (features)](../../features/neural-predicates.md). For end-to-end worked examples, see the [Predictive Maintenance](../../examples/python/locy_predictive_maintenance_overview.md), [Adverse Drug Reaction](../../examples/python/locy_adverse_drug_reaction_overview.md), and [Polypharmacy DDI](../../examples/python/locy_drug_drug_interaction_overview.md) notebooks.

## Why Neural Predicates

Most production scoring pipelines split into two layers: a model that scores rows, and a separate orchestration layer that composes scores with business logic. The orchestration layer ends up reimplementing graph traversal, calibration math, joint-probability composition, and audit logging — every team builds it again. Neural predicates put that orchestration inside the same declarative rule that runs the classifier. You write one Locy program; the rule walks the graph, calls the model with graph-aware features, applies the registered calibrator (when the model declares one), composes it through `MNOR`/`MPROD`/`ALONG`, and emits a derivation tree that EXPLAIN can show end-to-end.

## CREATE MODEL Syntax

```text
CREATE MODEL model_name AS
  INPUT (binding [: Label]) (, (binding [: Label]))*
  [FEATURES feature_expr (, feature_expr)*  |  FEATURES (subject, column) FROM source_rule]
  OUTPUT output_type result_name
  USING xervo('provider_alias' [, embedder = 'embed_alias'])
  [CALIBRATION calibration_method]
  [VERSION 'version_string']
```

- **`INPUT (binding [: Label]), ...`** — one or more input bindings, each in its own parentheses. The number of bindings is the model's arity: every call site passes exactly that many arguments. The classifier's input dict is keyed by these binding names. The optional label is a hint.
- **`FEATURES feature_expr (, feature_expr)*`** — one expression per `INPUT` binding, by position. `CALIBRATE` evaluates them to build the classifier's inputs; inside a rule, the call site's arguments supply the inputs instead (see "Feature Sources" below). Alternatively, **`FEATURES (subject, column) FROM source_rule`** pulls a path-context feature from a prior rule's derivation.
- **`OUTPUT output_type result_name`** — `output_type` is `PROB` (a probability in `[0, 1]`: the yield column is flagged `PROB` and joins the probabilistic stack) or `SCORE` (a plain number: no `PROB` flag, no calibration). `result_name` is the column name the rule's `YIELD` will see. The grammar also reads `LABEL` and `VECTOR`, but a classifier returns one number per row, so neither can be honoured: both are a compile error (`ModelOutputTypeUnsupported`).
- **`USING xervo('provider_alias' [, embedder = 'embed_alias'])`** — provider hint. The string is informational at runtime — the classifier-registry lookup happens by the `CREATE MODEL` name, not the alias. The optional `embedder=` selects which Xervo embedder embeds `semantic_match` query literals; defaults to `default`.
- **`CALIBRATION method`** — asserts that the classifier registered under the model's name carries a fitted calibrator of this method (for `conformal(alpha)`, with that `alpha`). A method name has no fitted parameters, so the declaration cannot calibrate by itself: fit a calibrator with `CALIBRATE` and register the classifier wrapped with it (see [Registering a calibrated classifier](#registering-a-calibrated-classifier)). Before any rule runs, every model a rule invokes that declares a method other than `none` is checked; a missing or different calibrator fails the evaluation with `ModelCalibrationNotRegistered`. `CALIBRATION none` states that raw outputs are intended; like an omitted clause it uses the classifier's raw outputs, and `UncalibratedNeuralPredicate` still fires for both so the choice stays visible. `dirichlet` is refused at compile time: it is multi-class, and a Locy classifier returns one probability per row.
- **`VERSION 'string'`** — recorded on every `NeuralProvenance` entry EXPLAIN reports for the model (`model_version`), for audit.
- **`@independent`** (before `CREATE MODEL`) — the only model annotation; it suppresses the shared-input warnings below. Any other `@name` is a parse error.

The model name is the registry key. The `xervo('alias')` string is a provider hint (it also drives the `UncalibratedLLMLogprobs` warning); the runtime registry lookup goes by model name.

## Invoking a Model in a Rule

A `CREATE MODEL` only registers a callable name. Rules invoke it by name with the same arity as `INPUT`:

```text
CREATE RULE at_risk AS
  MATCH (a:Asset)
  YIELD KEY a, failure_likelihood(a.score) AS risk
```

The invocation can appear:

- In `YIELD` position — produces an output column.
- Not in `WHERE`: a model call there is the compile error `WhereModelInvocationNotYetSupported`. Yield the score as a column and filter on it downstream.
- In `ALONG` position — produces a path-carried scalar.
- Inside `MNOR(...)` or `MPROD(...)` — feeds the classifier output through a probabilistic aggregate.

A rule defined inside an `ASSUME ... THEN { }` body invokes the program's models the same way (the body sees the program's `CREATE MODEL` declarations as it sees its rules, and a declared `CALIBRATION` is enforced there too).

At invocation time the runtime:

1. Builds one `ClassifyInput` per matching row, where the input dict is keyed by the model's `INPUT` binding name and the value is the evaluated argument expression at the call site (so `failure_likelihood(a.score)` produces `{"a": <a.score value>}`).
2. Batches all input rows and calls `classifier.classify(&batch).await` once.
3. Wires the returned probability into the rule's `YIELD` (or `ALONG`, or `FOLD`).
4. Records the raw probability, calibrated probability and confidence band per `(model_name, input_hash)`, for `EXPLAIN` to look up later: in `LocyConfig.classifier_provenance_store` when it is set, else in a store of the run. An output served from the memoization cache still reports the classifier's raw probability: the cache keeps it beside the final value.

## Feature Sources

Inside a rule, the classifier's inputs are the call site's arguments. Each argument must have one of these shapes, or compilation fails with `UnsupportedFeatureExpression`:

- a variable (`scorer(s)`; a node arrives as its vid),
- a property of a variable (`scorer(s.tier)`),
- one of the ten graph-structural functions below,
- `similar_to(a, b)` or `semantic_match(a, b)`, where each argument is a variable, a `var.prop`, a literal or a list literal.

Arithmetic (`scorer(s.tier + 1)`), other function calls and parameters are refused at a call site; compute such a value in an earlier rule and pass it as a variable. A model's own `FEATURES` clause is parsed as ordinary expressions, and is what `CALIBRATE` evaluates. The categories below show how each kind reaches the classifier.

### Property features

Read a property off a graph entity. The compiler materialises the property through the standard property-access path, and the value lands in the per-row feature dict.

```text
CREATE MODEL supplier_risk AS
  INPUT (country), (revenue)
  FEATURES s.country, s.revenue
  OUTPUT PROB risk
  USING xervo('classify/supplier-risk')

CREATE RULE risky_supplier AS
  MATCH (s:Supplier)
  YIELD KEY s, supplier_risk(s.country, s.revenue) AS risk
```

The model has two inputs, so every call passes two arguments; the classifier receives `{"country": <s.country>, "revenue": <s.revenue>}` per row. A call with a different number of arguments is the compile error `ModelArityMismatch`. The `FEATURES` list must also have one expression per input: `CALIBRATE` refuses a model whose `FEATURES` and `INPUT` lengths differ.

### Embedding similarity — `similar_to` and `semantic_match`

`similar_to(left, right)` evaluates to a cosine-similarity score in `[-1, 1]`. At a model call site each side is a property holding a vector, a variable, or a literal vector; a `$parameter` is refused there (in a plain rule expression outside a model call, `similar_to` accepts parameters as usual).

```text
CREATE MODEL anomalous AS
  INPUT (sim)
  FEATURES similar_to(s.profile_embedding, w.centroid)
  OUTPUT PROB risk
  USING xervo('classify/anomaly')

CREATE RULE flagged AS
  MATCH (s:Supplier), (w:Watchlist)
  YIELD KEY s, anomalous(similar_to(s.profile_embedding, w.centroid)) AS risk
```

`semantic_match(prop, 'text')` is sugar over `similar_to` for the common case of embedding a literal query string. The literal is embedded at run time, once per evaluation, by the Xervo embedder named in `USING xervo(..., embedder='alias')` (default: `default`); without a configured Xervo runtime the call fails when the rule runs. The resulting score is what the classifier sees.

### Path-context features — `FEATURES (subject, column) FROM source_rule`

Pulls a column from a prior rule's derivation, keyed by `subject`. Lets a downstream model use an upstream rule's per-entity output as a feature without round-tripping through a property.

```text
CREATE RULE supply_path AS
  MATCH (s:Supplier)
  YIELD KEY s, 0.42 AS path_risk

CREATE MODEL risk_model AS
  INPUT (s)
  FEATURES (s, path_risk) FROM supply_path
  OUTPUT PROB risk
  USING xervo('classify/risk_model')

CREATE RULE risky AS
  MATCH (s:Supplier)
  YIELD KEY s, risk_model(s) AS risk
```

The compiler ensures the model's stratum follows `source_rule` so the source facts are fully materialised before invocation; the runtime joins each candidate row against the source rule's derived facts via a pre-built `subject → value` lookup.

### Graph-structural features

Ten built-in functions wrap the underlying graph algorithm library so a model call can take topology as an argument, for example `failure_likelihood(degree_centrality(a))`. The subject `n` must be a node variable:

| Function | Returns |
|---|---|
| `degree_centrality(n)` | Float64 |
| `pagerank_score(n)` | Float64 |
| `closeness_centrality(n)` | Float64 |
| `betweenness_centrality(n)` | Float64 |
| `eigenvector_centrality(n)` | Float64 |
| `harmonic_centrality(n)` | Float64 |
| `katz_centrality(n)` | Float64 |
| `avg_neighbor(n, 'REL_TYPE', 'prop' [, direction])` | Float64 — mean of `prop` over `n`'s one-hop neighbors through `REL_TYPE` edges |
| `max_neighbor(n, 'REL_TYPE', 'prop' [, direction])` | Float64 — max of `prop` over those neighbors |
| `sum_neighbor(n, 'REL_TYPE', 'prop' [, direction])` | Float64 — sum of `prop` over those neighbors |

The neighbor aggregates take three or four arguments: the node variable, then string literals for the relationship type, the property, and optionally the direction, `'OUTGOING'` (the default), `'INCOMING'` or `'BOTH'`. For example, `avg_neighbor(s, 'TRUSTS', 'score')` averages `score` over the nodes `s` trusts. Any other argument count is `UnsupportedFeatureExpression`.

These let a classifier consume topology without a separate feature pipeline. They are computed against the live graph at invocation time, so the model picks up structural updates immediately.

## Registering a Classifier

A `CREATE MODEL` declaration registers the **name** with the compiler, but the runtime needs an implementation to dispatch to. You register a classifier under the same name on `LocyConfig` before running the program.

=== "Python"
    ```python
    from typing import Any

    import uni_db

    db = uni_db.Uni.temporary()
    session = db.session()
    with session.tx() as tx:
        tx.execute("""
        UNWIND range(1, 40) AS i
        CREATE (:Asset {name: 'asset-' + i, score: i / 40.0, actually_failed: i % 4 = 0 OR i > 25})
        """)
        tx.commit()

    program = """
    CREATE MODEL failure_likelihood AS
      INPUT (score)
      FEATURES a.score
      OUTPUT PROB risk
      USING xervo('classify/failure-likelihood')

    CREATE RULE at_risk AS
      MATCH (a:Asset)
      YIELD KEY a, failure_likelihood(a.score) AS risk

    QUERY at_risk RETURN a.name AS name, risk ORDER BY risk DESC LIMIT 3
    """

    def my_scorer(inputs: list[dict[str, Any]]) -> list[float]:
        return [row["score"] ** 2 for row in inputs]

    config = uni_db.LocyConfig()
    config.register_classifier("failure_likelihood", my_scorer)
    # or, dict form via with_config:
    # session.locy_with(...).with_config({"classifier_registry": {"failure_likelihood": my_scorer}}).run()

    result = session.locy_with(program).with_config(config).run()
    print(result.rows())
    ```

=== "Rust"
    ```rust
    use std::sync::Arc;
    use uni_locy::{LocyConfig, MockClassifier};

    let mut config = LocyConfig::default();
    let classifier = MockClassifier::constant("failure_likelihood", 0.7);
    config.classifier_registry.insert("failure_likelihood".to_string(), Arc::new(classifier));

    let result = session.locy_with(program).with_config(config).run().await?;
    ```

The Python callable must accept `list[dict[str, Any]]` and return `list[float]` of the same length, with values in `[0, 1]`. Out-of-range, NaN, length-mismatched, or exception-raising callables surface as a runtime error at the first invocation (see "Errors" below). The Rust trait is `uni_locy::NeuralClassifier`; any type implementing it works.

Without a registered classifier, the program fails at the first invocation with `neural classifier '<name>' not registered; add it to LocyConfig::classifier_registry`.

### Built-in Rust linear classifier

`uni_locy::CandleLinearClassifier::load(name, feature_order, path)` loads a
CPU logistic-regression model from a safetensors file. The file contains F32
`weight` values in feature order and one F32 `bias` value. The historical class
name remains available for compatibility; this classifier no longer requires
Candle or a model-provider feature. It retains f32 inference and returns f64
probabilities through `NeuralClassifier`. Optional embedding providers remain
controlled by their existing features.

## CALIBRATE

Calibration rescales a classifier's raw outputs so they line up with empirical frequencies. Useful when raw scores are over-confident in the tails (typical of boosted trees and many softmax heads).

```text
CALIBRATE failure_likelihood
  ON MATCH (a:Asset)
  TARGET a.actually_failed
  METHOD platt_scaling
  HOLDOUT 0.2
```

`CALIBRATE <model> ON MATCH <pattern> [WHERE ...] TARGET <expr> METHOD <method> [HOLDOUT fraction]` — the MATCH pattern collects the rows the model is invoked over, `TARGET` is the ground-truth label expression, `METHOD` picks the calibrator, and the optional `HOLDOUT` (default `0.2`, strictly between 0 and 1) is the fraction of rows held out for scoring: the first `ceil(n × fraction)` rows in MATCH order are held out, and the calibrator is fitted on the rest.

Built-in methods:

| Method | Parameters | When to use |
|---|---|---|
| `platt_scaling` | 2 (slope, intercept) | Binary classifiers; robust default for most tabular and neural binary heads. |
| `isotonic_regression` | Non-parametric | Non-monotonic miscalibration. Requires more held-out data than Platt. |
| `temperature_scaling` | 1 (temperature) | Multi-class softmax models trained with cross-entropy. |
| `beta_calibration` | 3 | Binary heads when Platt produces a misshapen calibration curve. |
| `conformal` / `conformal(alpha)` | Split-conformal | Distribution-free confidence bands; bare `conformal` defaults to `alpha = 0.1`. |

`METHOD dirichlet` is a compile error: the statement fits binary calibrators on one probability per row. For multi-class calibration use the Rust library API `uni_locy::calibration::DirichletFitter` directly.

The `CALIBRATE` command runs its own `MATCH ... [WHERE ...]` as a query, calls the classifier once over all the returned rows, fits the calibrator, and returns a calibrate command result (in Python, a dict with `type: 'calibrate'`):

The classifier is called once over every collected row. When the registered classifier already carries a calibrator, `CALIBRATE` fits on the base classifier's raw outputs (and `raw_brier` / `raw_ece` describe those), never on calibrated ones.

The classifier is called with one dict per row, keyed by the model's `INPUT` binding names, with the same values a rule's call site passes: the model's `FEATURES` expressions supply the `INPUT` values by position. With `INPUT (a) FEATURES a.score` and `ON MATCH (a:Asset)`, a Python classifier receives `{'a': <a.score>}` rows, exactly what `failure_likelihood(a.score)` gives it inside a rule, so the calibrator is fitted on the scores the rules produce. A model without `FEATURES` passes the `INPUT` variable itself; a node arrives as its vid there and at a call site alike. A `FEATURES` list whose length differs from the `INPUT` list is a compile error, and a feature that is null on every collected row is a runtime error. `TARGET` reads booleans, numbers (non-zero is positive) and strings (`'false'`, `'0'` and the empty string are negative). A row whose `TARGET` is null has no label and is left out; it is an error when that leaves no row, and when a `TARGET` is anything else, such as NaN or a list. A raw classifier output that is NaN or outside `[0, 1]` is an error too.

| Field | Meaning |
|---|---|
| `model_name` | The `CREATE MODEL` name |
| `method` | The calibration method used |
| `n_samples` | Labelled rows collected and classified (training plus holdout) |
| `n_unlabelled` | Rows left out because their `TARGET` is null |
| `holdout_size` | Number of held-out rows (an integer count) the four scores below are computed on |
| `raw_brier` | Brier score of the raw outputs on the holdout |
| `calibrated_brier` | Brier score on the holdout after calibration |
| `raw_ece` | Expected Calibration Error of the raw outputs on the holdout |
| `calibrated_ece` | Expected Calibration Error on the holdout after calibration |
| `confidence_band_quantile` | If a conformal predictor was fit alongside, the quantile |

`CALIBRATE` fits and reports; it does not change what later rules emit on its own. The registry is part of the evaluation's configuration, so a later evaluation emits calibrated probabilities once you register the classifier wrapped with the returned calibrator. The raw output remains available in `NeuralProvenance` for audit.

### Registering a calibrated classifier

=== "Python"

    <!-- doc-check: skip reason="the programs are joined from two pieces" -->
    ```python
    model = """
    CREATE MODEL failure_likelihood AS
      INPUT (score)
      FEATURES a.score
      OUTPUT PROB risk
      USING xervo('classify/failure-likelihood')
    """

    # 1. Fit: run CALIBRATE with the bare classifier (declare no CALIBRATION,
    #    or CALIBRATION none, in this program).
    calibrate_program = model + """
    CALIBRATE failure_likelihood
      ON MATCH (a:Asset)
      TARGET a.actually_failed
      METHOD platt_scaling
    """
    config = uni_db.LocyConfig()
    config.register_classifier("failure_likelihood", my_scorer)
    result = session.locy_with(calibrate_program).with_config(config).run()
    fit = next(c for c in result.command_results
               if isinstance(c, dict) and c.get("type") == "calibrate")

    # 2. Serve: register the classifier wrapped with the fitted calibrator,
    #    and declare its method so that a run without it fails.
    calibrated_program = model + """
      CALIBRATION platt_scaling

    CREATE RULE at_risk AS
      MATCH (a:Asset)
      YIELD KEY a, failure_likelihood(a.score) AS risk

    QUERY at_risk RETURN a.name AS name, risk ORDER BY risk DESC LIMIT 3
    """
    config = uni_db.LocyConfig()
    config.register_classifier("failure_likelihood", my_scorer, calibrator=fit["calibrator"])
    # The dict form takes the same pair:
    #   with_config({"classifier_registry": {"failure_likelihood": (my_scorer, fit["calibrator"])}})
    result = session.locy_with(calibrated_program).with_config(config).run()
    print(result.rows())
    ```

=== "Rust"

    ```rust
    let wrapped = CalibratedClassifier::new(
        "failure_likelihood",
        Arc::clone(&base_classifier),
        Arc::clone(&calibration_result.calibrator),
    );
    config.classifier_registry.insert("failure_likelihood".into(), Arc::new(wrapped));
    ```

A model that declares `CALIBRATION platt_scaling` then evaluates; its `PROB` column, the `MNOR` / `MPROD` inputs and EXPLAIN's `calibrated_probability` carry the calibrated value, and `raw_probability` the base classifier's.

## VALIDATE

`VALIDATE` scores a rule's predictions against ground-truth labels without modifying the classifier. It names the **rule** (here `at_risk`, from [Invoking a Model in a Rule](#invoking-a-model-in-a-rule)), not the model:

```text
VALIDATE at_risk
  ON MATCH (a:Asset)
  TARGET a.actually_failed
  METRICS brier_score, ece
```

`VALIDATE <rule> ON MATCH <pattern> [WHERE ...] TARGET <expr> METRICS <metric_list>` — the rule's `PROB` output is joined against the `TARGET` ground-truth expression over the MATCH rows, and the requested metrics are computed on the resulting `(prediction, label)` pairs. `TARGET` is read as in `CALIBRATE`: a row where it is null is left out. A `PROB` value that is NaN or outside `[0, 1]` is an error.

Returns a validate command result (in Python, a dict with `type: 'validate'`):

| Field | Meaning |
|---|---|
| `rule_name` | The rule whose `PROB` column is being validated |
| `prob_column` | The column name |
| `n_samples` | Number of label-prediction pairs scored |
| `n_unlabelled` | Joined rows left out because their `TARGET` is null |
| `metrics` | Dict mapping metric to value, keyed `BrierScore`, `LogLoss`, `Ece`, `DebiasedEce`, `Accuracy`, `Auc` |

Supported metrics: `brier_score`, `log_loss`, `ece`, `debiased_ece`, `accuracy`, `auc`. Multi-metric validation in one call.

ECE is more informative than `auc` for safety-critical applications: `auc` measures ranking quality only; ECE measures whether the probabilities themselves are honest. Prefer `debiased_ece` in the small-sample regime — equal-width-binned `ece` is biased there.

## EXPLAIN with NeuralProvenance

`EXPLAIN RULE rule_name [WHERE filter]` returns a derivation tree where every node carries the rule + clause + bound variables that produced it. A node whose clause invoked a classifier lists one `NeuralProvenance` record per invocation in `neural_calls` (empty for purely symbolic derivations):

| Field | Meaning |
|---|---|
| `model_name` | Which model produced this score |
| `model_version` | The `VERSION 'string'` from `CREATE MODEL`, or `None` if not set |
| `raw_probability` | The base classifier's output, before any calibrator |
| `calibrated_probability` | The probability after the classifier's calibrator, or `None` when the classifier carries none |
| `confidence_band` | A `ConfidenceBand`, or `None` when the calibrator emits no band (conformal calibrators do) |

A `ConfidenceBand` has three fields:

| Field | Meaning |
|---|---|
| `lower`, `upper` | The interval bounds, within `[0, 1]` |
| `source` | A `ConfidenceSource` naming what produced the band: `Conformal { alpha }` (split-conformal; `alpha` is the miscoverage rate, so `0.1` means 90% coverage), `EnsembleVariance { n_estimators }` (spread across an ensemble's estimators) or `Credal { lower_prior, upper_prior }` (an imprecise-probability interval) |

In Python each record is a dict with the same five keys; `confidence_band` is `None` or a dict with `lower`, `upper`, `source` (`'conformal'`, `'ensemble_variance'` or `'credal'`) and `source_params` (for example `{'alpha': 0.1}`).

The record does not carry the feature values or the xervo alias. EXPLAIN reads each record from the provenance store that the evaluation filled; every run has one (the caller's `classifier_provenance_store`, or one the run creates), and every row the evaluation scored is recorded in it. EXPLAIN never calls the classifier again: a missing record is an internal error, not a silently incomplete explanation.

## Semiring Choice

The semiring controls how probabilities compose through `MNOR`, `MPROD`, and shared-proof scenarios:

- **`AddMultProb` (default)** — independence-mode noisy-OR for `MNOR` and product for `MPROD`. Byte-identical to the pre-neural Locy. Use unless you have a reason to opt out.
- **`MaxMinProb` (Viterbi / fuzzy-truth)** — `MNOR` becomes max, `MPROD` becomes min. Useful when probabilities aren't actually probabilities (e.g. fuzzy-set memberships) and you want monotone composition without the independence assumption. Emits a `FuzzyNotProbabilistic` warning on any rule that also declares `PROB`, since you opted out of probability semantics.
- **`BddExact`** — computes each `MNOR`/`MPROD` group exactly, by weighted model counting over the whole group, instead of under the independence assumption. It is the same as `exact_probability = true`, and a group with more than `max_bdd_variables` variables falls back to the independence value with a `BddLimitExceeded` warning. See [Shared-Proof Detection and Exact Mode](probabilistic-logic.md#shared-proof-detection-and-exact-mode).
- **`TopKProofs { k }`** — evaluates each `MNOR` fact over its `k` most probable rows (proofs), exactly: each proof is its own event AND the facts it references, so proofs sharing an edge count it once. With `k` at least a fact's number of rows the value is the possible-worlds probability. Pick this when shared proofs are a real concern and you want to bound the work per fact.

Set via `LocyConfig.semiring` (Rust: `SemiringKind::AddMultProb`, `SemiringKind::MaxMinProb`, `SemiringKind::BddExact`, `SemiringKind::TopKProofs { k: 8 }`). From Python pass `"add_mult_prob"`, `"max_min_prob"` or `"bdd_exact"` as a string, or the dict `{"top_k_proofs": 8}`: `with_config({"semiring": {"top_k_proofs": 8}})`.

## Warnings

Locy distinguishes two warning channels. **Compile-time warnings** (`WarningCode`) are raised when the program is compiled and surface in `compile_warnings`. **Runtime warnings** (`RuntimeWarningCode`) surface at evaluation time in `result.warnings`. Both are informational; the program continues regardless.

### Runtime warnings (`result.warnings`)

| Code | When it fires | What it means |
|---|---|---|
| `FuzzyNotProbabilistic` | `MaxMinProb` semiring is active and a rule emits `PROB` | You're using fuzzy-truth math on a column declared as a probability. Pick one. (Unsuppressible.) |
| `SharedProbabilisticDependency` | Two or more proof paths inside one `MNOR`/`MPROD` group reuse shared evidence | The independence assumption is violated; the aggregate over-/under-states joint probability. |
| `BddLimitExceeded` | Exact mode was on but the group exceeded `max_bdd_variables` | The BDD fell back to the independence-mode result. |
| `CrossGroupCorrelationNotExact` | `MNOR`/`MPROD` composes rule outputs sharing base facts across KEY groups | Each group is exact internally, but cross-group correlation is still approximate, under `TopKProofs(k)` too. |
| `TopKPruningCrossedDependency` | `TopKProofs(k)` pruning dropped a proof that shared a base fact with a kept proof | The kept set is an approximation; bump `k` for exactness. |

### Compile-time warnings (`compile_warnings`)

| Code | When it fires | What it means |
|---|---|---|
| `SharedNeuralInputArgument` | Two or more model invocations in the same rule share the same INPUT variable argument | Their outputs may be correlated; downstream `MNOR` will under-estimate joint risk. Marking the models `@independent` suppresses. |
| `SharedNeuralFeatureValue` | Two or more model invocations in the same rule share an equivalent feature value expression | Same correlation concern even when binding variables differ. `@independent` suppresses. |
| `SharedRetrievalContext` | Multiple `similar_to`/`semantic_match` features in the same rule share the same query embedding | The features are not independent of each other; the rule's joint composition over them may be biased. `@independent` suppresses. |
| `UncalibratedNeuralPredicate` | A rule invokes a PROB model that declares no `CALIBRATION`, or `CALIBRATION none` | The uncalibrated probability flows into the probabilistic stack, compounding miscalibration. Fit a calibrator with `CALIBRATE`, register the classifier wrapped with it and declare `CALIBRATION <method>` (enforced at evaluation start). `CALIBRATION none` records that raw outputs are intended; the warning still fires so the choice stays visible. |
| `UncalibratedLLMLogprobs` | A `CREATE MODEL` without `CALIBRATION` (or with `CALIBRATION none`) whose `xervo_alias` looks like an LLM provider | Raw LLM logprobs are not calibrated probabilities. Fit with `CALIBRATE`, register the wrapped classifier and declare the method. |
| `ProbabilityDomainViolation` | An `MNOR` or `MPROD` in a recursive rule takes a non-literal argument | A static hint that the argument may fall outside `[0, 1]`; no value is inspected. At run time an out-of-range input is clamped (or rejected under `strict_probability_domain`). |
| `FoldInRecursivePath` | A clause has a recursive IS-ref and a FOLD aggregate but no ALONG | The rule rolls up per KEY, composing level by level. Use `ALONG` if you meant per-path accumulation. |
| `EceBinningBias` | `VALIDATE METRICS ece` was requested | Equal-width-binning ECE is biased in the small-sample regime; prefer `debiased_ece`. |

## Errors

| Error | When it fires |
|---|---|
| `neural classifier 'X' not registered; add it to LocyConfig::classifier_registry` | The rule invoked a model that has no registered classifier. The lookup key is the `CREATE MODEL` name. |
| `ArityMismatch { expected, actual }` | The classifier returned a different number of probabilities than inputs in the batch. |
| `DomainViolation { value: v }` | A returned probability was NaN, negative, or greater than 1.0. |
| `Provider(...)` | The classifier callable raised an exception. The wrapped Python exception text is included. |
| `ModelArityMismatch` | Compile time: a call passes a different number of arguments than the model has `INPUT` bindings. |
| `UnsupportedFeatureExpression` | Compile time: a call-site argument is not one of the accepted shapes (see "Feature Sources"), or a graph-structural function has the wrong arguments. |
| `WhereModelInvocationNotYetSupported` | Compile time: a model is invoked in a `WHERE` clause. Yield it as a column instead. |
| `ModelCalibrationNotRegistered` | A model a rule invokes declares `CALIBRATION <method>` (not `none`), and the classifier registered under its name carries no calibrator, a calibrator of another method, or (for `conformal(alpha)`) another alpha, or no classifier is registered. Raised before any rule runs. Python: `UniModelCalibrationNotRegisteredError` (a `UniQueryError`) with `model`, `declared`, `registered`. |
| `ModelCalibrationUnsupported` / `CalibrateMethodUnsupported` | `CALIBRATION dirichlet` / `METHOD dirichlet` (compile time). |
| `ModelOutputTypeUnsupported` | `OUTPUT LABEL` or `OUTPUT VECTOR` (compile time). |
| `NeuralPreviewDisabled` | `CREATE MODEL` appeared in a program but `LocyConfig.neural_predicates_preview = false`. Defaults to `true` since GA; setting `false` re-imposes the original compile-time rejection. |

## Configuration Summary

Fields on `LocyConfig` that govern neural predicates:

| Field | Default | Effect |
|---|---|---|
| `classifier_registry` | `{}` | Map from `CREATE MODEL` name to `Arc<dyn NeuralClassifier>`. Populate before running. |
| `classifier_cache` | `None` | Shared memoization cache across queries. `None` builds a fresh cache per query. Entries are keyed by model, calibrator fingerprint and input, so re-registering a model with another calibrator never serves a stale value. |
| `classifier_cache_max` | `100_000` | Max entries in the per-query cache before eviction. |
| `classifier_provenance_store` | `None` | Where the record of each invocation is kept for EXPLAIN. With `None`, the run keeps them in a store of its own; pass one to read the records after the run. EXPLAIN never calls the classifier again. |
| `semiring` | `AddMultProb` | Active semiring; see "Semiring Choice" above. |
| `top_k_proofs` | `0` | Keep at most this many recorded derivations per fact for `EXPLAIN RULE` provenance, the most probable first (`0` keeps all). Independent of the `TopKProofs { k }` semiring, which carries its own `k`. |
| `neural_predicates_preview` | `true` | Compile-time toggle for `CREATE MODEL` acceptance. |

## Related

- [Neural Predicates (capability tour)](../../features/neural-predicates.md) — one-screen overview.
- [Probabilistic Logic](probabilistic-logic.md) — MNOR / MPROD / PROB / shared-proof detection, the prob-only baseline neural predicates compose on top of.
- [Graph Algorithms](../../features/graph-algorithms.md) — the algorithms exposed via `degree_centrality`, `pagerank_score`, and the rest of the graph-structural `FEATURES` functions.
- [Predictive Maintenance notebook](../../examples/python/locy_predictive_maintenance_overview.md), [ADR notebook](../../examples/python/locy_adverse_drug_reaction_overview.md), [DDI notebook](../../examples/python/locy_drug_drug_interaction_overview.md) — three end-to-end worked examples.
