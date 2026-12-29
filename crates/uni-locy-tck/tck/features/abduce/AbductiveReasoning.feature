Feature: Abductive Reasoning (ABDUCE)

  Tests ABDUCE for finding minimal graph modifications that would
  change a rule's truth value. Uses derivation trees + ASSUME validation.

  Background:
    Given an empty graph

  # ── Parse level ───────────────────────────────────────────────────────

  Scenario: ABDUCE positive syntax parses
    When parsing the following Locy program:
      """
      ABDUCE reachable WHERE a.name = 'Alice'
      """
    Then the program should parse successfully

  Scenario: ABDUCE refuses a RETURN clause at parse time
    # ABDUCE returns the list of candidate modifications, not rows, so a
    # RETURN projection has nothing to act on.
    When parsing the following Locy program:
      """
      ABDUCE reachable WHERE a.name = 'Alice' RETURN b
      """
    Then the program should fail to parse
    And the parse error should mention "ABDUCE does not take a RETURN clause"

  Scenario: ABDUCE NOT syntax parses
    When parsing the following Locy program:
      """
      ABDUCE NOT reachable WHERE a.name = 'Alice'
      """
    Then the program should parse successfully

  # ── Evaluate level ────────────────────────────────────────────────────

  Scenario: ABDUCE NOT finds edge removal candidate
    Given having executed:
      """
      CREATE (a:Node {name: 'A'})-[:EDGE]->(b:Node {name: 'B'})-[:EDGE]->(c:Node {name: 'C'})
      """
    When evaluating the following Locy program:
      """
      CREATE RULE reachable AS MATCH (a:Node)-[:EDGE]->(b:Node) YIELD KEY a, KEY b
      CREATE RULE reachable AS MATCH (a:Node)-[:EDGE]->(mid:Node) WHERE mid IS reachable TO b YIELD KEY a, KEY b
      ABDUCE NOT reachable WHERE a.name = 'A'
      """
    Then evaluation should succeed
    And the command result 0 should be an Abduce with at least 1 modifications

  Scenario: ABDUCE positive finds edge addition candidate
    Given having executed:
      """
      CREATE (:Node {name: 'A'}), (:Node {name: 'C'})
      """
    When evaluating the following Locy program:
      """
      CREATE RULE reachable AS MATCH (a:Node)-[:EDGE]->(b:Node) YIELD KEY a, KEY b
      ABDUCE reachable WHERE a.name = 'A'
      """
    Then evaluation should succeed

  # With a declared schema `weight` is required, so an added relationship is
  # one a plain CREATE could not make without choosing a value.
  Scenario: ABDUCE proposes a relationship whose type has a property
    Given having executed:
      """
      CREATE (:Node {name: 'A'})-[:LINK {weight: 0.5}]->(:Node {name: 'B'})
      """
    When evaluating the following Locy program:
      """
      CREATE RULE linked AS MATCH (a:Node)-[l:LINK]->(b:Node) YIELD KEY a, KEY b, l.weight AS weight
      ABDUCE linked WHERE a.name = 'B'
      """
    Then evaluation should succeed
    And the result at path 0 should be an Abduce with 2 modifications of which 2 validated

  Scenario: ABDUCE does not assume a value for a property it leaves open
    Given having executed:
      """
      CREATE (:Node {name: 'A'})-[:LINK {weight: 0.5}]->(:Node {name: 'B'})
      """
    When evaluating the following Locy program:
      """
      CREATE RULE strong AS MATCH (a:Node)-[l:LINK]->(b:Node) WHERE l.weight > 0.1 YIELD KEY a, KEY b
      ABDUCE strong WHERE a.name = 'B'
      """
    Then evaluation should succeed
    And the result at path 0 should be an Abduce with 2 modifications of which 0 validated
