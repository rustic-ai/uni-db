# Locy Use Cases

## 1. Compliance and Control Inference

Model control chains and remediation paths using recursive rules and abductive suggestions.

Notebook:
- Python: [Compliance Remediation](../examples/python/locy_compliance_remediation.ipynb)
- Rust: [Compliance Remediation](../examples/rust/locy_compliance_remediation.ipynb)

## 2. RBAC / Policy Reasoning

Use prioritized rules to model allow/deny cascades with explainable outcomes.

A higher `PRIORITY` replaces a lower one for the same user, so the exception stands beside the
default:

```locy
CREATE RULE restricted_group AS
MATCH (g:Group) WHERE g.classification = 'restricted'
YIELD KEY g

CREATE RULE access PRIORITY 0 AS
MATCH (u:User)-[:MEMBER_OF]->(g:Group {name: 'public'})
YIELD KEY u, 'allow' AS decision

CREATE RULE access PRIORITY 50 AS
MATCH (u:User)-[:MEMBER_OF]->(g:Group)
WHERE g IS restricted_group
YIELD KEY u, 'deny' AS decision

CREATE RULE access PRIORITY 100 AS
MATCH (u:User)-[:HAS_ROLE]->(r:Role {name: 'admin'})
YIELD KEY u, 'allow' AS decision

QUERY access RETURN u.name AS user, decision
```

A member of `public` is allowed; one who is also in a restricted group is denied; an admin is
allowed in either case.

Notebook:
- Python: [RBAC Priority](../examples/python/locy_rbac_priority.ipynb)
- Rust: [RBAC Priority](../examples/rust/locy_rbac_priority.ipynb)

## 3. Infrastructure Blast Radius

Combine recursive reachability with `ASSUME` to evaluate outage scenarios before changes.

```locy
CREATE RULE reachable AS
MATCH (a:Server)-[:CONNECTS_TO]->(b:Server)
YIELD KEY a, KEY b

CREATE RULE reachable AS
MATCH (a:Server)-[:CONNECTS_TO]->(mid:Server)
WHERE mid IS reachable TO b
YIELD KEY a, KEY b

// Does the application still reach the database without the gateway's link?
ASSUME {
  MATCH (a:Server {name: 'Gateway'})-[r:CONNECTS_TO]->(b:Server {name: 'DB'})
  DELETE r
} THEN {
  QUERY reachable WHERE a.name = 'WebApp' AND b.name = 'DB' RETURN b.name AS target
}

// Which single link disconnects them?
ABDUCE NOT reachable WHERE a.name = 'WebApp' AND b.name = 'DB'
```

Notebook:
- Python: [Infrastructure Blast Radius](../examples/python/locy_infrastructure_blast_radius.ipynb)
- Rust: [Infrastructure Blast Radius](../examples/rust/locy_infrastructure_blast_radius.ipynb)

## 4. Supply Chain Provenance

Track multi-hop lineage and derive trusted routes with `ALONG` + `BEST BY`.

Notebook:
- Python: [Supply Chain Provenance](../examples/python/locy_supply_chain_provenance.ipynb)
- Rust: [Supply Chain Provenance](../examples/rust/locy_supply_chain_provenance.ipynb)

## 5. Fraud and Risk Propagation

Express propagation and exception logic with stratified negation and monotonic aggregation.

Notebook:
- Python: [Fraud Risk Propagation](../examples/python/locy_fraud_risk_propagation.ipynb)
- Rust: [Fraud Risk Propagation](../examples/rust/locy_fraud_risk_propagation.ipynb)

## 6. Semiconductor Yield Excursion Triage

Model excursion-driven failure triage in semiconductor manufacturing using real SECOM-derived data and full advanced Locy flow.

Notebook:
- Python: [Semiconductor Yield Excursion Triage](../examples/python/locy_semiconductor_yield_excursion.ipynb)

Data:
- Data bundle: [SECOM-derived notebook data](../examples/data/locy_semiconductor_yield_excursion/README.md)

## 7. Pharma Batch Genealogy Decisioning (Flagship #2)

Use recursive path reasoning and action selection to model batch-risk propagation and choose interventions by risk-first optimization.

Notebook:
- Python: [Pharma Batch Genealogy](../examples/python/locy_pharma_batch_genealogy.ipynb)

Data bundle:
- [Pharma notebook data](../examples/data/locy_pharma_batch_genealogy/README.md)

## 8. Cyber Exposure-to-Remediation Decision Twin (Flagship #3)

Integrate hybrid evidence retrieval, columnar risk analytics, and Locy remediation reasoning in one flow for high-impact cyber prioritization.

Notebook:
- Python: [Cyber Exposure-to-Remediation Twin](../examples/python/locy_cyber_exposure_twin.ipynb)

Data bundle:
- [Cyber flagship notebook data](../examples/data/locy_cyber_exposure_twin/README.md)

## 9. Knowledge-Augmented Incident Triage

Route support incidents to the best resolver by combining service-dependency graph traversal with semantic matching against runbooks and expertise profiles. Pure vector search finds similar runbooks but doesn't know which team owns them or which service is affected. Pure graph queries traverse service→team→runbook paths but can't score semantic relevance. Locy + `similar_to` does both: walk the dependency graph and score each candidate by how well their expertise matches the incident.

The rule compares a vector with a text, so `Runbook.embedding` needs a vector index with an embedding configuration, whose model turns the text into a vector; without one the program fails with `Cannot auto-embed text query`. See [Vector Search](../guides/vector-search.md#similar_to-expression-function). To compare two stored vectors, no model is needed.

```locy
// Find the best-matching runbook reachable through the affected service's dependency graph
CREATE RULE best_resolver AS
MATCH (incident:Incident)-[:AFFECTS]->(svc:Service)-[:DEPENDS_ON*]->(dep:Service)
      <-[:OWNS]-(team:Team)-[:HAS_RUNBOOK]->(rb:Runbook)
WHERE similar_to(rb.embedding, incident.description) > 0.5
ALONG match_score = similar_to(rb.embedding, incident.description)
BEST BY match_score DESC
YIELD KEY incident, KEY team, KEY rb, match_score

QUERY best_resolver WHERE incident.id = $incident_id
RETURN team.name, rb.title, match_score
```

This pattern applies wherever routing decisions need both structural constraints (org hierarchy, dependency chains, escalation paths) and semantic relevance (matching descriptions, expertise, or domain knowledge).

See [Vector Search guide](../guides/vector-search.md#similar_to-expression-function) for `similar_to` details.

## 10. Probabilistic Risk Scoring

Combine independent quality signals with MNOR (noisy-OR failure aggregation) and MPROD (joint reliability) for vendor evaluation in supply chains.

Notebook:
- Python: [Probabilistic Risk Scoring](../examples/python/locy_probabilistic_risk_scoring.ipynb)
- Rust: [Probabilistic Risk Scoring](../examples/rust/locy_probabilistic_risk_scoring.ipynb)

The rule of one product builds on that of its suppliers, and `IS NOT` gives the complement:

```locy
CREATE RULE supplier_risk AS
MATCH (s:Supplier)-[:HAS_SIGNAL]->(sig:Signal)
FOLD risk = MNOR(sig.risk)
YIELD KEY s, risk

CREATE RULE product_exposure AS
MATCH (s:Supplier)-[:SUPPLIES]->(p:Product)
WHERE s IS supplier_risk
FOLD exposure = MNOR(risk)
YIELD KEY p, exposure

CREATE RULE safe_product AS
MATCH (p:Product)
WHERE p IS NOT product_exposure
YIELD KEY p, 1.0 AS safety PROB
```

With signals 0.3 and 0.5 for one supplier and 0.2 for the other, the risks are 0.65 and 0.2, the
product's exposure is `1 − 0.35 × 0.8 = 0.72`, and its safety 0.28.

## 11. Materializing Inferred Relationships

Write what a rule found back into the graph, with new nodes where needed:

```locy
CREATE RULE premium AS
MATCH (p:Product)
WHERE p.price > 100
DERIVE (p)-[:BELONGS_TO]->(NEW cat:Category {name: 'Premium', product: p.name})

CREATE RULE suggestion AS
MATCH (a:Person)-[:KNOWS]->(mid:Person)-[:KNOWS]->(b:Person)
WHERE NOT (a)-[:KNOWS]->(b), a <> b
DERIVE (a)-[:SUGGESTED_FRIEND {via: mid.name}]->(b)

DERIVE premium
DERIVE suggestion
```

`NEW` creates one node for each matched row. To link all products to one category, create that
node first and bind it in the rule's `MATCH`. How to apply the writes is described in
[DERIVE](advanced/derive-assume-abduce.md#applying-the-writes-of-a-session-program).

## Pattern Template

For each use case, model:

1. Base graph entities and edges.
2. Inference relations (`CREATE RULE`).
3. Targeted questions (`QUERY`).
4. Explainability (`EXPLAIN RULE`).
5. Optional remediation (`ABDUCE`).
