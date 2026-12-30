# Neural Predicates

Locy can invoke neural classifiers inline as part of a rule body. Declare a model with `CREATE MODEL`, hand it features pulled from the graph (properties, embedding similarities, prior-rule outputs, graph-structural functions), and Locy will dispatch through your classifier batch-by-batch — composing the output with the rest of the rule's probabilistic, recursive, or path-carried logic.

## What It Provides

- **`CREATE MODEL`** statement that registers a model alias inside a Locy program. Models declare their `INPUT` bindings, one `FEATURES` expression for each of them, their `OUTPUT` type (e.g. `PROB risk`), and the provider hint (`USING xervo('alias')`).
- **Four feature sources** that can be mixed inside one `CREATE MODEL` (see [Several Features](#several-features)):
    - **Property features** — `s.country`, `e.weight`: a property of a bound variable.
    - **Embedding similarity** — `similar_to(s.profile, other.profile)` and `semantic_match(s.profile, 'query text')`.
    - **Path-context features** — `FEATURES (subject, column) FROM source_rule` pulls a column from a prior rule's derivation, keyed by `subject`.
    - **Graph-structural features** — `degree_centrality(n)`, `pagerank_score(n)`, `closeness_centrality(n)`, `betweenness_centrality(n)`, `eigenvector_centrality(n)`, `harmonic_centrality(n)`, `katz_centrality(n)`, and the one-hop neighbor aggregates `avg_neighbor(n, 'REL_TYPE', 'prop' [, direction])`, `max_neighbor(...)`, `sum_neighbor(...)`, where `direction` is `'OUTGOING'` (the default), `'INCOMING'` or `'BOTH'`.
- **`CALIBRATE model ON MATCH pattern TARGET expr METHOD method [HOLDOUT fraction]`** — fit a calibrator (`platt_scaling`, `isotonic_regression`, `temperature_scaling`, `beta_calibration`, `conformal`) against ground-truth labels. `HOLDOUT` is the fraction of rows held out for scoring (default `0.2`). Returns `CalibrationResult` with `raw_brier` / `raw_ece` / `calibrated_brier` / `calibrated_ece` so you can show the calibration delta, `holdout_size`, the number of samples held out, and the fitted `calibrator`. Register the classifier with that calibrator (`register_classifier(name, fn, calibrator=...)`) to serve calibrated probabilities in a later evaluation; a model that declares `CALIBRATION <method>` requires it.
- **`VALIDATE rule ON MATCH pattern TARGET expr METRICS metric, ...`** — score a rule's predictions against ground-truth labels (`brier_score`, `log_loss`, `ece`, `debiased_ece`, `accuracy`, `auc`). Returns `ValidationResult` with per-metric values.
- **`EXPLAIN` with neural provenance** — every derivation that crossed a classifier carries a `NeuralProvenance` record with `model_name`, `model_version`, `raw_probability`, `calibrated_probability` and `confidence_band`; a band carries `lower`, `upper` and a `ConfidenceSource` (`Conformal`, `EnsembleVariance` or `Credal`) naming what produced it.
- **Four semirings** — `AddMultProb` (the default; noisy-OR / product), `MaxMinProb` (Viterbi-style fuzzy truth), `BddExact` (exact weighted model counting over each group), `TopKProofs(k)` (each fact's `k` most probable proofs, evaluated exactly). Pick per-call via `LocyConfig`.

## Minimal Example

A model that scores assets for failure likelihood, invoked inside a rule:

=== "Python"
    ```python
    import uni_db

    db = uni_db.Uni.temporary()
    (db.schema()
        .label("Asset").property("score", "float").property("failed", "float")
        .apply())

    session = db.session()
    tx = session.tx()
    # score is the model's input; failed (0.0 or 1.0) is the observed outcome,
    # used by CALIBRATE and VALIDATE below.
    tx.execute("""
        UNWIND [[0.1, 0.0], [0.2, 0.0], [0.3, 0.0], [0.4, 1.0], [0.5, 0.0],
                [0.6, 1.0], [0.7, 1.0], [0.8, 0.0], [0.9, 1.0], [0.95, 1.0]] AS r
        CREATE (:Asset {score: r[0], failed: r[1]})
    """)
    tx.commit()

    def failure_likelihood(rows):
        # rows is a list[dict[str, Any]] keyed by the INPUT binding name.
        # Under CALIBRATE the value is the model's FEATURES expression
        # (a.score), as it is at the rule's call site; a missing score is None.
        return [min(1.0, max(0.0, r["a"] or 0.0)) for r in rows]

    config = uni_db.LocyConfig()
    config.register_classifier("failure_likelihood", failure_likelihood)

    program = """
    CREATE MODEL failure_likelihood AS
      INPUT (a)
      FEATURES a.score
      OUTPUT PROB risk
      USING xervo('classify/failure-likelihood-v1')

    CREATE RULE at_risk AS
      MATCH (a:Asset)
      YIELD KEY a, failure_likelihood(a.score) AS risk
    """

    result = session.locy_with(program).with_config(config).run()
    for row in result.derived.get("at_risk", []):
        print(row)
    ```

=== "Rust"
    ```rust
    // `uni_locy` is the crate `uni-locy`: add it at the version of `uni-db`.
    use std::sync::Arc;
    use uni_db::Uni;
    use uni_locy::{LocyConfig, MockClassifier};

    let db = Uni::temporary().build().await?;
    db.schema()
        .label("Asset")
        .property("score", uni_db::DataType::Float64)
        .property("failed", uni_db::DataType::Float64)
        .apply().await?;
    let session = db.session();
    let tx = session.tx().await?;
    // score is the model's input; failed (0.0 or 1.0) is the observed outcome,
    // used by CALIBRATE and VALIDATE below.
    tx.execute(
        "UNWIND [[0.1, 0.0], [0.2, 0.0], [0.3, 0.0], [0.4, 1.0], [0.5, 0.0],
                 [0.6, 1.0], [0.7, 1.0], [0.8, 0.0], [0.9, 1.0], [0.95, 1.0]] AS r
         CREATE (:Asset {score: r[0], failed: r[1]})",
    ).await?;
    tx.commit().await?;

    // Any NeuralClassifier impl works — MockClassifier here for brevity.
    let classifier = MockClassifier::new("failure_likelihood", |inp| {
        match inp.features.get("a") {
            Some(uni_locy::FeatureValue::Float(v)) => v.clamp(0.0, 1.0),
            _ => 0.0,
        }
    });

    let mut config = LocyConfig::default();
    config.classifier_registry.insert(
        "failure_likelihood".to_string(),
        Arc::new(classifier),
    );

    let program = r#"
    CREATE MODEL failure_likelihood AS
      INPUT (a)
      FEATURES a.score
      OUTPUT PROB risk
      USING xervo('classify/failure-likelihood-v1')

    CREATE RULE at_risk AS
      MATCH (a:Asset)
      YIELD KEY a, failure_likelihood(a.score) AS risk
    "#;
    let result = session.locy_with(program).with_config(config).run().await?;
    println!("{:?}", result.derived_rule("at_risk").await?);
    ```

Two things worth knowing up front:

1. **The classifier-registry key is the `CREATE MODEL <name>`** (here, `failure_likelihood`), not the `USING xervo('classify/foo')` provider hint. The xervo alias is informational; lookup happens by model name.
2. **The feature dict your callable receives is keyed by the INPUT binding** (here, `a`); the value is the evaluated argument expression at the call site (here, `a.score`).

## Calibrate, Validate, Explain

After registering and running a model, calibrate it against ground-truth labels, validate the rule's predictions, and inspect the audit trail. Append the commands to the program; `a.failed` is the observed outcome (0.0 or 1.0) the example above stores:

```text
CALIBRATE failure_likelihood ON MATCH (a:Asset) TARGET a.failed METHOD platt_scaling HOLDOUT 0.2
VALIDATE  at_risk ON MATCH (a:Asset) TARGET a.failed METRICS brier_score, ece
EXPLAIN RULE at_risk
```

`CALIBRATE` names the model, `VALIDATE` and `EXPLAIN RULE` name the rule. In Python the results are in `result.command_results`.

`CalibrationResult` returns the metrics of the held-out rows before and after calibration. Compare them before you use the calibrator: with the ten rows above, two of them held out, it makes them worse (the Brier score goes from about 0.025 to 0.037). `EXPLAIN` traces every derivation back through the classifier invocations, surfacing raw + calibrated probabilities and a confidence band per call — the artifact regulators ask for when a learned score drove a decision.

## Several Features

A model with several features has one `INPUT` binding per `FEATURES` expression, in the same order, each in parentheses of its own. A call passes one argument per binding. Inside a rule the call's arguments supply the values; `FEATURES` is what `CALIBRATE` evaluates, so write the same expressions in both places.

This continues the Python example at the top of the page:

```python
# The graph functions see relationships of declared types only.
db.schema().edge_type("FEEDS", ["Asset"], ["Asset"]).apply()

with session.tx() as tx:
    tx.execute("MATCH (a:Asset) WHERE a.score > 0.5 CREATE (a)-[:FEEDS]->(:Asset {score: 0.1, failed: 0.0})")
    tx.commit()

def failure_from_two(rows):
    # One key per INPUT binding: {"score": ..., "deg": ...}
    return [min(1.0, 0.8 * r["score"] + 0.1 * r["deg"]) for r in rows]

config = uni_db.LocyConfig()
config.register_classifier("failure_from_two", failure_from_two)

result = session.locy_with("""
CREATE MODEL failure_from_two AS
  INPUT (score), (deg)
  FEATURES a.score, degree_centrality(a)
  OUTPUT PROB risk
  USING xervo('classify/failure-likelihood-v2')

CREATE RULE at_risk AS
  MATCH (a:Asset)
  YIELD KEY a, failure_from_two(a.score, degree_centrality(a)) AS risk
""").with_config(config).run()
for row in result.derived["at_risk"]:
    print(row["a"].properties["score"], row["risk"])
```

## Worked Examples

Three end-to-end notebooks show the same machinery driving different problem shapes:

- **[Predictive Maintenance](../examples/python/locy_predictive_maintenance_overview.md)** — a calibrated tabular classifier scoring industrial equipment, composed through `MNOR` per asset and `MPROD` across line dependencies. Smallest dataset (AI4I 2020), broadest audience.
- **[Adverse Drug Reaction Signal Detection](../examples/python/locy_adverse_drug_reaction_overview.md)** — `similar_to` over reported narrative text plus graph-structural features against Hetionet's biomedical graph, with audit-grade `NeuralProvenance` traces.
- **[Polypharmacy Drug-Drug Interaction Risk](../examples/python/locy_drug_drug_interaction_overview.md)** — heterogeneous graph + offline GNN-derived drug embeddings + an MLP head at query time, composed across pairwise predictions into joint regimen safety, with `ASSUME` for substitution and `ABDUCE` for minimum-change recommendations.

## Use Cases

- Calibrated risk scoring on assets, accounts, or entities where the score needs to compose with other graph-derived signals before driving a decision.
- Pharmacovigilance, fraud detection, content moderation, predictive maintenance — anywhere "score a row" and "reason over a graph" both matter.
- Clinical decision support and other regulated domains where the audit trail behind a probability must be reproducible.
- RAG-style pipelines that need a calibrated relevance head over graph-structured context.

## When To Use

Use neural predicates when you want a learned scoring function to participate in the same declarative rule that walks the graph, applies probabilistic semantics, and produces an explainable derivation. If your scoring is fully external and the rule just consumes a precomputed property, plain Cypher + `MNOR`/`MPROD` is enough; if the model is meant to score *as part of the rule body*, with full provenance through `EXPLAIN`, this is the path.

For the full reference — every `FEATURES` source, every calibration method, every warning code, and the choice of semiring — see [Locy: Neural Predicates](../locy/advanced/neural-predicates.md).
