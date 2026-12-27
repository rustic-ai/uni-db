// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Discriminated union over the three projection sources an algorithm
//! invocation can reference, per proposal §4.10.1.
//!
//! Every algorithm call uses the 2-arg `(graphRef, config)` shape where
//! `graphRef` is a `Map` that [`parse_graph_ref`] decodes into one of the
//! variants below. `Native` materialises immediately from labels + edge
//! types; `Cypher` runs inner queries through `QueryProcedureHost`;
//! `Named` resolves through the per-`Database` `ProjectionStore`.

use serde_json::Value;
use uni_common::options::{OptionError, OptionErrorKind, OptionMap};

/// Every key a `graphRef` map can carry, across the three variants.
pub const GRAPH_REF_KEYS: &[&str] = &[
    "nodeLabels",
    "edgeTypes",
    "weightProperty",
    "includeReverse",
    "nodeQuery",
    "edgeQuery",
    "weightColumn",
    "name",
];

/// Source of a graph projection for an algorithm invocation.
///
/// The dispatcher [`parse_graph_ref`] picks a variant based on which keys
/// the user supplied; conflicting key sets are rejected so the call site
/// cannot mix `nodeLabels` with `nodeQuery`.
#[derive(Debug, Clone, PartialEq)]
pub enum ProjectionInput {
    /// Build a CSR directly from native labels + edge types.
    Native {
        /// Vertex labels to include.
        node_labels: Vec<String>,
        /// Edge types to traverse.
        edge_types: Vec<String>,
        /// Optional edge property to read as scalar weight.
        weight_property: Option<String>,
        /// `includeReverse` as given: build the reverse CSR alongside the
        /// forward one. `None` when absent; the consumer decides (a
        /// `uni.algo.*` call uses the algorithm's own need, `uni.graph.project`
        /// defaults to `true`).
        include_reverse: Option<bool>,
    },
    /// Build a CSR from two inner Cypher queries; the node query must
    /// yield an `id` column, the edge query must yield `source`/`target`
    /// (and optionally the column named by `weight_column`).
    Cypher {
        /// Cypher query producing the node rows.
        node_query: String,
        /// Cypher query producing the edge rows.
        edge_query: String,
        /// Optional name of the column in the edge query carrying the
        /// scalar weight.
        weight_column: Option<String>,
        /// `includeReverse` as given; `None` when absent (see `Native`).
        include_reverse: Option<bool>,
    },
    /// Look up a previously materialised projection from the per-
    /// `Database` `ProjectionStore` (resolved by the host crate;
    /// `uni-algo` itself only holds the named-lookup variant).
    Named {
        /// Name the projection was registered under.
        name: String,
    },
}

/// Error returned by [`parse_graph_ref`] when the input map cannot be
/// decoded as exactly one [`ProjectionInput`] variant.
///
/// `message` is the display text of an
/// [`OptionError`] (it starts with the
/// `InvalidOption:` tag), and that error is the source, so a host that
/// keeps this error as a cause reports `UniError::InvalidArgument`.
#[derive(Debug, Clone)]
pub struct GraphRefParseError {
    /// Human-readable message — flagged through to the caller's
    /// `FnError::new(0x820, ...)` site.
    pub message: String,
    /// The option refusal this error reports, kept as its source so the API
    /// reports `UniError::InvalidArgument` for it.
    option: Option<std::sync::Arc<OptionError>>,
}

impl std::fmt::Display for GraphRefParseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl PartialEq for GraphRefParseError {
    fn eq(&self, other: &Self) -> bool {
        self.message == other.message
    }
}

impl std::error::Error for GraphRefParseError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.option
            .as_deref()
            .map(|e| e as &(dyn std::error::Error + 'static))
    }
}

impl From<OptionError> for GraphRefParseError {
    fn from(e: OptionError) -> Self {
        Self {
            message: e.to_string(),
            option: Some(std::sync::Arc::new(e)),
        }
    }
}

/// Decode a `graphRef` map into one of the [`ProjectionInput`] variants.
///
/// Same as [`parse_graph_ref_in`] with the context `graphRef`.
///
/// # Errors
///
/// As [`parse_graph_ref_in`].
pub fn parse_graph_ref(v: &Value) -> Result<ProjectionInput, GraphRefParseError> {
    parse_graph_ref_in("graphRef", v)
}

/// Decode a `graphRef` map into one of the [`ProjectionInput`] variants,
/// naming `context` (such as `uni.algo.pageRank graphRef`) in every error.
///
/// Selection rules:
/// - Presence of `nodeLabels` or `edgeTypes` → `Native`. `nodeQuery` /
///   `edgeQuery` / `name` must be absent.
/// - Presence of `nodeQuery` or `edgeQuery` → `Cypher`. Both must be
///   supplied. `nodeLabels` / `edgeTypes` / `name` must be absent.
/// - Presence of `name` (with no labels or queries) → `Named`.
/// - Anything else is a parse error.
///
/// Accepted keys per variant; any other key is refused:
/// - `Native`: `nodeLabels`, `edgeTypes`, `weightProperty: String`,
///   `includeReverse: Bool`.
/// - `Cypher`: `nodeQuery`, `edgeQuery`, `weightColumn: String`,
///   `includeReverse: Bool`.
/// - `Named`: `name`.
///
/// A `null` value reads as absent.
///
/// # Errors
///
/// Returns [`GraphRefParseError`] when the input is not a map, when key
/// sets conflict (`nodeLabels` + `nodeQuery` together), when a required
/// `Cypher` query is missing, when a key does not belong to the selected
/// variant, or when the value attached to a key has the wrong shape (e.g.
/// `nodeLabels` not an array of strings).
pub fn parse_graph_ref_in(context: &str, v: &Value) -> Result<ProjectionInput, GraphRefParseError> {
    let refuse = |detail: &str| -> GraphRefParseError {
        OptionError::new(context, None, OptionErrorKind::Invalid, detail).into()
    };
    let map = v
        .as_object()
        .ok_or_else(|| refuse("graphRef must be a Map"))?;

    let variant = select_variant(map).map_err(refuse)?;

    let mut opts = OptionMap::from_json_map(context, map)?;
    let parsed = match variant {
        Variant::Native => {
            opts.set_mode("a Native graphRef");
            let node_labels = opts.take::<Vec<String>>("nodeLabels")?.unwrap_or_default();
            let edge_types = opts.take::<Vec<String>>("edgeTypes")?.unwrap_or_default();
            let weight_property = opts.take::<String>("weightProperty")?;
            let include_reverse = opts.take::<bool>("includeReverse")?;
            ProjectionInput::Native {
                node_labels,
                edge_types,
                weight_property,
                include_reverse,
            }
        }
        Variant::Cypher => {
            opts.set_mode("a Cypher graphRef");
            let node_query = opts.require::<String>("nodeQuery")?;
            let edge_query = opts.require::<String>("edgeQuery")?;
            let weight_column = opts.take::<String>("weightColumn")?;
            let include_reverse = opts.take::<bool>("includeReverse")?;
            ProjectionInput::Cypher {
                node_query,
                edge_query,
                weight_column,
                include_reverse,
            }
        }
        Variant::Named => {
            opts.set_mode("a Named graphRef");
            let name = opts.require::<String>("name")?;
            ProjectionInput::Named { name }
        }
    };
    opts.finish()?;
    Ok(parsed)
}

/// The `graphRef` variant a map's keys select.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Variant {
    Native,
    Cypher,
    Named,
}

/// Pick the variant from which keys are present; the values are read (and
/// every other key refused) by [`parse_graph_ref_in`].
fn select_variant(map: &serde_json::Map<String, Value>) -> Result<Variant, &'static str> {
    let has_native = map.contains_key("nodeLabels") || map.contains_key("edgeTypes");
    let has_cypher = map.contains_key("nodeQuery") || map.contains_key("edgeQuery");
    let has_named = map.contains_key("name");
    match (has_native, has_cypher, has_named) {
        (true, false, false) => Ok(Variant::Native),
        (false, true, false) => Ok(Variant::Cypher),
        (false, false, true) => Ok(Variant::Named),
        (false, false, false) => Err(
            "graphRef must contain one of: nodeLabels/edgeTypes (Native), \
             nodeQuery/edgeQuery (Cypher), or name (Named)",
        ),
        _ => Err(
            "graphRef keys conflict: pick exactly one of Native (nodeLabels/edgeTypes), \
             Cypher (nodeQuery/edgeQuery), or Named (name)",
        ),
    }
}

/// Decode the `graphRef` keys of a map that also carries its owner's other
/// options (a guest algorithm's trailing config object), ignoring keys
/// outside [`GRAPH_REF_KEYS`].
///
/// The owner validates the remaining keys against its own signature; this
/// function must not be used for a map that holds a `graphRef` alone
/// (`uni.algo.*`, `uni.graph.project`), which [`parse_graph_ref_in`] reads
/// strictly.
///
/// # Errors
///
/// As [`parse_graph_ref_in`], for the `graphRef` keys.
pub fn parse_embedded_graph_ref(
    context: &str,
    v: &Value,
) -> Result<ProjectionInput, GraphRefParseError> {
    let filtered = match v.as_object() {
        Some(map) => Value::Object(
            map.iter()
                .filter(|(k, _)| GRAPH_REF_KEYS.contains(&k.as_str()))
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
        ),
        None => v.clone(),
    };
    parse_graph_ref_in(context, &filtered)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn native_minimal() {
        // An absent `includeReverse` is `None`: a `uni.algo.*` call then
        // builds whatever reverse adjacency the algorithm reads, so PageRank /
        // Louvain / WCC don't silently lose in-neighbors.
        let v = json!({ "nodeLabels": ["Person"], "edgeTypes": ["KNOWS"] });
        let got = parse_graph_ref(&v).unwrap();
        assert_eq!(
            got,
            ProjectionInput::Native {
                node_labels: vec!["Person".to_owned()],
                edge_types: vec!["KNOWS".to_owned()],
                weight_property: None,
                include_reverse: None,
            }
        );
    }

    #[test]
    fn native_full() {
        let v = json!({
            "nodeLabels": ["Person"],
            "edgeTypes": ["KNOWS"],
            "weightProperty": "weight",
            "includeReverse": true,
        });
        let got = parse_graph_ref(&v).unwrap();
        match got {
            ProjectionInput::Native {
                weight_property,
                include_reverse,
                ..
            } => {
                assert_eq!(weight_property.as_deref(), Some("weight"));
                assert_eq!(include_reverse, Some(true));
            }
            _ => panic!("expected Native"),
        }
    }

    #[test]
    fn cypher_minimal() {
        let v = json!({
            "nodeQuery": "MATCH (p:Person) RETURN id(p) AS id",
            "edgeQuery": "MATCH (a)-[:KNOWS]->(b) RETURN id(a) AS source, id(b) AS target",
        });
        let got = parse_graph_ref(&v).unwrap();
        match got {
            ProjectionInput::Cypher {
                node_query,
                edge_query,
                weight_column,
                include_reverse,
            } => {
                assert!(node_query.starts_with("MATCH (p:Person)"));
                assert!(edge_query.starts_with("MATCH (a)"));
                assert_eq!(weight_column, None);
                // Absent `includeReverse` stays `None`: the consumer decides.
                assert_eq!(include_reverse, None);
            }
            _ => panic!("expected Cypher"),
        }
    }

    #[test]
    fn named() {
        let v = json!({ "name": "myGraph" });
        assert_eq!(
            parse_graph_ref(&v).unwrap(),
            ProjectionInput::Named {
                name: "myGraph".to_owned()
            }
        );
    }

    #[test]
    fn conflicting_keys_rejected() {
        let v = json!({ "nodeLabels": ["Person"], "name": "g" });
        let err = parse_graph_ref(&v).unwrap_err();
        assert!(err.message.contains("conflict"), "{}", err.message);
    }

    #[test]
    fn missing_cypher_partner_rejected() {
        let v = json!({ "nodeQuery": "RETURN 1 AS id" });
        let err = parse_graph_ref(&v).unwrap_err();
        assert!(err.message.contains("edgeQuery"), "{}", err.message);
    }

    #[test]
    fn empty_map_rejected() {
        let v = json!({});
        let err = parse_graph_ref(&v).unwrap_err();
        assert!(err.message.contains("must contain"), "{}", err.message);
    }

    #[test]
    fn unknown_keys_rejected_per_variant() {
        for (v, key) in [
            (
                json!({ "nodeLabels": ["P"], "relTypes": ["K"] }),
                "relTypes",
            ),
            (
                json!({ "nodeQuery": "q", "edgeQuery": "q", "weightProperty": "w" }),
                "weightProperty",
            ),
            (
                json!({ "name": "g", "includeReverse": true }),
                "includeReverse",
            ),
        ] {
            let err = parse_graph_ref(&v).unwrap_err();
            assert!(
                err.message.starts_with("InvalidOption: graphRef: ")
                    && err.message.contains(&format!("unknown option '{key}'")),
                "{v}: {}",
                err.message
            );
        }
        let err = parse_graph_ref(&json!({ "nodeLabels": ["P"], "relTypes": ["K"] })).unwrap_err();
        assert!(
            err.message
                .contains("accepted for a Native graphRef: nodeLabels, edgeTypes, weightProperty, includeReverse"),
            "{}",
            err.message
        );
    }

    #[test]
    fn mistyped_values_rejected() {
        let err = parse_graph_ref(&json!({ "nodeLabels": "Person" })).unwrap_err();
        assert!(err.message.contains("'nodeLabels'"), "{}", err.message);
        let err =
            parse_graph_ref(&json!({ "nodeLabels": ["P"], "includeReverse": "yes" })).unwrap_err();
        assert!(err.message.contains("'includeReverse'"), "{}", err.message);
    }

    #[test]
    fn embedded_graph_ref_ignores_owner_keys() {
        let v = json!({ "nodeQuery": "q1", "edgeQuery": "q2", "scopes": {}, "iterations": 3 });
        assert!(parse_graph_ref(&v).is_err());
        let got = parse_embedded_graph_ref("guest", &v).unwrap();
        assert!(matches!(got, ProjectionInput::Cypher { .. }), "{got:?}");
    }

    #[test]
    fn non_map_rejected() {
        let v = json!("not a map");
        let err = parse_graph_ref(&v).unwrap_err();
        assert!(err.message.contains("must be a Map"), "{}", err.message);
    }
}
