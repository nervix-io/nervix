@installation_waits
Feature: A node waits for the others to apply a change instead of starting it over
  A change finishes on a node only once every live node applied it. While one node cannot apply it,
  the others have done their part, and starting it over would change nothing. They follow the failing
  node's progress and finish the change as soon as that node applied it.

  # The two waiting nodes start with a retry interval far longer than the scenario, so no timer of
  # theirs can finish the change for them. The failing node keeps the default interval.
  Scenario Outline: The nodes that wait for <failing> to apply a change begin nothing again, and finish the change once <failing> applied it
    Given the production sticky scheduler is configured
    And <first> starts with control-plane-runtime-state-retry-interval = 10m
    And <second> starts with control-plane-runtime-state-retry-interval = 10m
    And a 3 node nervix cluster is started
    And node "node-1" eventually reports leader "node-1"
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA rec ( k STRING );
      CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( k string );
      CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
      CREATE RELAY incoming SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY result SCHEMA rec UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}-installation-waits.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/in';
      CREATE HTTP ENDPOINT INGESTOR source FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING rec_codec
        TO incoming INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE REINGESTOR forward FROM incoming TO result INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      RELOCATE REINGESTOR forward ONTO NODE <failing> IGNORE PREFERENCES;
      CREATE SUBSCRIPTION observed TO result;
      """
    Given every entity swap in domain "{{domain}}" on node "<failing>" fails while replacing reingestor "forward"
    When these Plexus commands begin executing in the background
      """
      ALTER REINGESTOR forward SET DETACHED;
      """
    Then the background Plexus execution fails with "injected entity-level schedule apply failure"
    And node "<failing>" keeps retrying its runtime installation while no other node begins one for "3s"
    When entity swaps in domain "{{domain}}" on node "<failing>" stop failing
    Then within "60s" every node finishes the failed runtime installation reported by node "<failing>"
    When http payload is accepted within "30s" by node "<first>" with host "http-{{test_id}}-installation-waits.example.com" path "/in"
      """
      {"k":"r-1"}
      """
    Then within "30s" the relay subscription receives payloads
      """
      "k":"r-1"
      """

    Examples:
      | failing | first  | second |
      | node-1  | node-2 | node-3 |
      | node-3  | node-1 | node-2 |
