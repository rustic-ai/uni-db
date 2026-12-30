// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! An algorithm gives its whole answer, or says that a bound cut it.
//!
//! Path and circuit searches are bounded, since a dense graph has more paths
//! than anybody can wait for, and iterative measures stop after a number of
//! rounds. The bound may stay. What it may not do is shorten the answer
//! without a word: the statement then carries a warning that names the option
//! to raise.
//!
//! The expected counts are those of the complete digraph and the ring.

// Rust guideline compliant

use anyhow::Result;
use uni_db::Uni;

use super::pregel_algos::load;

/// Every edge between two different nodes of `0..n`.
fn complete(n: usize) -> Vec<(usize, usize)> {
    (0..n)
        .flat_map(|a| (0..n).filter(move |&b| b != a).map(move |b| (a, b)))
        .collect()
}

fn ring(n: usize) -> Vec<(usize, usize)> {
    (0..n).map(|v| (v, (v + 1) % n)).collect()
}

/// Whether an answer was cut without a word: fewer rows than `want`, and no
/// warning that names `option`. Or the reverse: a whole answer with a warning.
async fn fault(db: &Uni, call: &str, want: usize, option: &str) -> Result<Option<String>> {
    let answer = db.session().query(call).await?;
    let warnings: Vec<String> = answer.warnings().iter().map(ToString::to_string).collect();
    let warned = warnings.iter().any(|w| w.contains(option));
    Ok(
        (warned != (answer.len() < want) || answer.len() > want).then(|| {
            format!(
                "{call}: {} rows of {want}, warnings: {warnings:?}",
                answer.len()
            )
        }),
    )
}

/// From one node of the complete digraph to another there are
/// `(n-2)! / (n-2-i)!` ways through `i` other nodes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn simple_paths_are_all_there_or_the_limit_is_named() -> Result<()> {
    let mut wrong = Vec::new();
    // The first is the control: 1 + 3 + 6 + 6.
    for (n, want) in [(5, 16), (8, 1957)] {
        let (db, ids) = load(n, &complete(n)).await?;
        let call = format!(
            "CALL uni.algo.allSimplePaths({}, {}, ['R'], {}) YIELD path RETURN path",
            ids[0],
            ids[1],
            n - 1
        );
        wrong.extend(fault(&db, &call, want, "limit").await?);
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// The warning survives an aggregate, whose one row shows no cut.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_count_of_cut_paths_warns() -> Result<()> {
    let (db, ids) = load(8, &complete(8)).await?;
    let call = format!(
        "CALL uni.algo.allSimplePaths({}, {}, ['R'], 7) YIELD path RETURN count(*) AS n",
        ids[0], ids[1]
    );
    let answer = db.session().query(&call).await?;
    let count = answer.rows()[0].get::<i64>("n")?;
    let warned = answer
        .warnings()
        .iter()
        .any(|w| w.to_string().contains("limit"));
    assert!(count == 1957 || warned, "{count} of 1957 paths, no warning");
    Ok(())
}

/// The complete digraph on seven nodes has `C(7,k) (k-1)!` circuits of `k`
/// nodes, 2365 in all.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn circuits_are_all_there_or_the_limit_is_named() -> Result<()> {
    let (db, _) = load(7, &complete(7)).await?;
    let call = |more: &str| {
        format!("CALL uni.algo.elementaryCircuits(['N'], ['R']{more}) YIELD cycle RETURN cycle")
    };
    let mut wrong = Vec::new();
    // The second is the control, and the third asks for exactly what there is.
    for more in ["", ", 100000", ", 2365", ", 2364"] {
        wrong.extend(fault(&db, &call(more), 2365, "limit").await?);
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// A ring is one circuit, however long.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_ring_is_found_or_the_length_bound_is_named() -> Result<()> {
    let mut wrong = Vec::new();
    // The first is the control.
    for n in [10, 11, 12] {
        let (db, _) = load(n, &ring(n)).await?;
        let call = "CALL uni.algo.elementaryCircuits(['N'], ['R']) YIELD cycle RETURN cycle";
        let found = fault(&db, call, 1, "maxLength").await?;
        wrong.extend(found.map(|e| format!("ring of {n}: {e}")));
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// An edge from a node to itself is a circuit of one node, as it is a cycle to
/// `hasCycle`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_loop_is_a_circuit() -> Result<()> {
    // Alone, and on a node of a larger circuit.
    for (n, edges, want) in [(1, vec![(0, 0)], 1), (2, vec![(0, 1), (1, 0), (1, 1)], 2)] {
        let (db, _) = load(n, &edges).await?;
        let circuits = db
            .session()
            .query("CALL uni.algo.elementaryCircuits(['N'], ['R']) YIELD cycle RETURN cycle")
            .await?;
        assert_eq!(circuits.len(), want, "{edges:?}");
    }
    Ok(())
}

/// A measure that is still changing when its rounds are used up says so.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_measure_cut_before_it_settles_names_its_rounds() -> Result<()> {
    // Ways round of three and of four nodes: every measure settles on it.
    let edges = [(0, 1), (1, 2), (2, 3), (3, 0), (0, 2)];
    let (db, _) = load(4, &edges).await?;
    let mut wrong = Vec::new();
    for (name, before, enough) in [
        ("pageRank", "0.85, ", Some(1_000)),
        ("eigenvectorCentrality", "", Some(1_000)),
        ("katzCentrality", "0.1, 1.0, ", Some(1_000)),
        ("louvain", "1.0, ", Some(1_000)),
        // Labels may go round for ever, so no number is enough for certain.
        ("labelPropagation", "", None),
    ] {
        for (rounds, cut) in [(Some(1), true), (enough, false)] {
            let Some(rounds) = rounds else { continue };
            let call = format!(
                "CALL uni.algo.{name}(['N'], ['R'], {before}{rounds}) YIELD nodeId RETURN nodeId"
            );
            let answer = db.session().query(&call).await?;
            let warnings: Vec<String> = answer.warnings().iter().map(ToString::to_string).collect();
            if warnings.iter().any(|w| w.contains("maxIterations")) != cut {
                wrong.push(format!("{call}: warnings: {warnings:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// The bounds are options. The complete digraph on four nodes has 6, 8 and 6
/// circuits of two, three and four nodes; on five there are 16 paths between
/// two nodes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_bounds_can_be_chosen() -> Result<()> {
    let (db, _) = load(4, &complete(4)).await?;
    let call = |options: &str| {
        format!(
            "CALL uni.algo.elementaryCircuits({{nodeLabels: ['N'], edgeTypes: ['R']}}, \
             {{{options}}}) YIELD cycle RETURN cycle"
        )
    };
    for (options, want, cut) in [
        ("minLength: 3", 14, None),
        ("minLength: 4", 6, None),
        ("maxLength: 3", 14, Some("maxLength")),
        ("limit: 5", 5, Some("limit")),
    ] {
        let answer = db.session().query(&call(options)).await?;
        assert_eq!(answer.len(), want, "{options}");
        let warnings: Vec<String> = answer.warnings().iter().map(ToString::to_string).collect();
        assert_eq!(warnings.len(), usize::from(cut.is_some()), "{warnings:?}");
        if let Some(option) = cut {
            assert!(warnings[0].contains(option), "{options}: {warnings:?}");
        }
    }
    let refused = db
        .session()
        .query(&call("minLength: 4, maxLength: 3"))
        .await;
    let error = refused.expect_err("no circuit is that short and that long");
    assert!(error.to_string().contains("minLength"), "{error}");

    let (db, ids) = load(5, &complete(5)).await?;
    for (limit, want) in [(7, 7), (16, 16)] {
        let call = format!(
            "CALL uni.algo.allSimplePaths({}, {}, ['R'], 4, null, {limit}) YIELD path RETURN path",
            ids[0], ids[1]
        );
        let answer = db.session().query(&call).await?;
        assert_eq!(answer.len(), want, "limit {limit}");
        assert_eq!(answer.warnings().is_empty(), want == 16, "limit {limit}");
    }
    Ok(())
}
