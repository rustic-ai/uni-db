# SPDX-License-Identifier: Apache-2.0
# Copyright 2024-2026 Dragonscale Team

"""Phase 4b — fork audit workflow (sync API).

Stage a counterfactual in a fork and tag it for audit retention. The tag
pins the versions of the fork's tables, and a tagged fork cannot be dropped:
the audit-time state stays until the tag is removed.

Run with: ``python examples/fork_audit.py``
"""

from __future__ import annotations

import uni_db


def main() -> None:
    db = uni_db.Uni.builder().disable_fork_sweeper(True).build()
    db.schema().label("Loan").property("status", "string").property(
        "amount", "float"
    ).apply()

    primary = db.session()
    tx = primary.tx()
    tx.execute("CREATE (:Loan {status: 'current', amount: 250000.0})")
    tx.execute("CREATE (:Loan {status: 'current', amount: 75000.0})")
    tx.commit()
    db.flush()

    # Stage a stress-test scenario: add a stressed-portfolio loan that
    # only exists on the fork's branch, never on primary.
    scenario = primary.fork("default_stress_q1").build()
    tx = scenario.tx()
    tx.execute("CREATE (:Loan {status: 'default', amount: 250000.0})")
    tx.commit()
    scenario.flush()

    rows = scenario.query(
        "MATCH (l:Loan {status: 'default'}) RETURN count(l) AS defaulted"
    )
    print(f"loans flagged as defaulted in scenario: {rows[0]['defaulted']}")
    primary_rows = primary.query(
        "MATCH (l:Loan {status: 'default'}) RETURN count(l) AS defaulted"
    )
    print(f"loans flagged as defaulted in primary: {primary_rows[0]['defaulted']}")

    # Pin the scenario's branches with a tag: no cleanup removes the tagged
    # versions, so the state can be opened again for a review.
    del scenario
    db.tag_fork("default_stress_q1", "audit-2026-q1")

    print(f"applied tags: {db.list_fork_tags('default_stress_q1')}")

    # While the tag is there, the fork cannot be dropped by mistake.
    try:
        db.drop_fork("default_stress_q1")
    except uni_db.UniForkTaggedError as refused:
        print(f"drop refused: {refused}")
    print(f"forks kept for the audit: {[f.name for f in db.list_forks()]}")

    # The retention period is over: remove the tag, then the fork.
    db.untag_fork("default_stress_q1", "audit-2026-q1")
    db.drop_fork("default_stress_q1")
    print(f"forks after the audit: {[f.name for f in db.list_forks()]}")


if __name__ == "__main__":
    main()
