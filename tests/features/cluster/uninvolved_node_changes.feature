Feature: A change in flight is refused only by the nodes it uses

  # The graph of every scenario runs on node-1, or between node-1 and node-2. Nothing of it runs on
  # node-3 but the HTTP listener every node runs, which no change here moves. node-3 therefore
  # decides nothing about the change in flight while it restarts, unless the change has to hold back
  # what that listener writes.
  Background:
    Given runtime replication is configured with replica count 0 and snapshot interval "10m"
    And node-2 starts with node-tags = zone=eu
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When leadership is transferred to node "node-1"
    And these Plexus commands are executed through the client on node "node-1"
      """
      CORDON NODE node-2;
      CORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA transaction ( tenant STRING, transaction_id STRING, amount I64 );
      CREATE WIRE JSON SCHEMA transaction_wire MODE STRICT (
        tenant string,
        transaction_id string,
        amount integer
      );
      CREATE WIRE JSON CODEC transaction_codec
        FROM WIRE SCHEMA transaction_wire
        TO SCHEMA transaction;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY received SCHEMA transaction UNPARAMETRIZED;
      CREATE RELAY inbound SCHEMA transaction PARAMETRIZED BY by_tenant;
      CREATE RELAY deduped SCHEMA transaction PARAMETRIZED BY by_tenant;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/uninvolved';
      CREATE HTTP ENDPOINT INGESTOR ingestor_txns
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING transaction_codec
        TO received INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE REINGESTOR route_by_tenant FROM received
        TO inbound INHERIT ALL PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA dedup_txns_key (transaction_id STRING);
      CREATE DEDUPLICATOR dedup_txns FROM inbound
        DEDUPLICATE ON SCHEMA dedup_txns_key INHERIT transaction_id MAX TIME 10m
        PARAMETRIZED BY by_tenant
        TO deduped INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION deduped_seen TO deduped;
      """
    Then node "node-1" eventually accepts http traffic for host "http-{{test_id}}.example.com" path "/uninvolved"
      """
      {"tenant":"acme","transaction_id":"txn-warmup","amount":1}
      """
    And within "20s" the relay subscription receives a payload
      """
      "transaction_id":"txn-warmup"
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/uninvolved"
      """
      {"tenant":"acme","transaction_id":"txn-1","amount":10}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/uninvolved"
      """
      {"tenant":"beta","transaction_id":"txn-1","amount":20}
      """
    Then within "10s" the relay subscription receives payloads containing all fragments
      """
      {"amount":10,"tenant":"acme","transaction_id":"txn-1"} | key={"tenant":"acme"}
      {"amount":20,"tenant":"beta","transaction_id":"txn-1"} | key={"tenant":"beta"}
      """

  @ownership-state-handoff
  Scenario: A restart and a cordon of an uninvolved node leave a relocation to complete with its state
    Given ownership handoff for domain "{{domain}}" pauses before its schedule commit
    When these Plexus commands begin executing in the background
      """
      RELOCATE DEDUPLICATOR dedup_txns ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the ownership handoff commit pause for domain "{{domain}}" is reached
    When node "node-3" is stopped
    And node "node-3" is started
    Then node "node-1" eventually reports interconnect to "node-3" as "connected"
    And within "60s" node "node-1" eventually describes the current run of node "node-3" as recorded
    When this Plexus command request is executed on the leader node
      """
      CORDON NODE node-3;
      """
    Then the last command request succeeded
    When the ownership handoff commit pause for domain "{{domain}}" is released
    Then within "60s" the background Plexus execution reaches a successful outcome
    And within "30s" node "node-1" eventually reports scheduled "deduplicator" "dedup_txns" owner "node-2"
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/uninvolved"
      """
      {"tenant":"acme","transaction_id":"txn-1","amount":10}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/uninvolved"
      """
      {"tenant":"beta","transaction_id":"txn-1","amount":20}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/uninvolved"
      """
      {"tenant":"beta","transaction_id":"txn-2","amount":21}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/uninvolved"
      """
      {"tenant":"acme","transaction_id":"txn-2","amount":11}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"beta" | "transaction_id":"txn-2"
      "tenant":"acme" | "transaction_id":"txn-2"
      """

  # The reingestor reads the relay the HTTP listener of every node writes to, so every node holds the
  # gate of its move, and a node that restarts no longer does.
  @ownership-state-handoff
  Scenario: A restart of a node that holds a relocation's gate refuses the relocation
    Given ownership handoff for domain "{{domain}}" pauses before its schedule commit
    When these Plexus commands begin executing in the background
      """
      RELOCATE REINGESTOR route_by_tenant ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the ownership handoff commit pause for domain "{{domain}}" is reached
    When node "node-3" is stopped
    And node "node-3" is started
    Then node "node-1" eventually reports interconnect to "node-3" as "connected"
    And within "60s" node "node-1" eventually describes the current run of node "node-3" as recorded
    When the ownership handoff commit pause for domain "{{domain}}" is released
    Then the background Plexus execution fails with "run of node 'node-3' changed: the change counts on it"
    And within "30s" node "node-1" eventually reports scheduled "reingestor" "route_by_tenant" owner "node-1"
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/uninvolved"
      """
      {"tenant":"acme","transaction_id":"txn-1","amount":10}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/uninvolved"
      """
      {"tenant":"beta","transaction_id":"txn-2","amount":21}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/uninvolved"
      """
      {"tenant":"acme","transaction_id":"txn-2","amount":11}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"beta" | "transaction_id":"txn-2"
      "tenant":"acme" | "transaction_id":"txn-2"
      """

  @ownership-state-handoff
  Scenario: A restart of an uninvolved node leaves a drain to move its unit with its state
    When these Plexus commands are executed on the leader node
      """
      RELOCATE DEDUPLICATOR dedup_txns ONTO NODE node-2 IGNORE PREFERENCES;
      CORDON NODE node-3;
      """
    Then within "30s" node "node-1" eventually reports scheduled "deduplicator" "dedup_txns" owner "node-2"
    Given ownership handoff for domain "{{domain}}" pauses before its schedule commit
    When these Plexus commands begin executing in the background
      """
      DRAIN NODE node-2;
      """
    Then the ownership handoff commit pause for domain "{{domain}}" is reached
    When node "node-3" is stopped
    And node "node-3" is started
    Then node "node-1" eventually reports interconnect to "node-3" as "connected"
    And within "60s" node "node-1" eventually describes the current run of node "node-3" as recorded
    When the ownership handoff commit pause for domain "{{domain}}" is released
    Then within "60s" the background Plexus execution reaches a successful outcome
    And within "30s" node "node-1" eventually reports scheduled "deduplicator" "dedup_txns" owner "node-1"
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/uninvolved"
      """
      {"tenant":"acme","transaction_id":"txn-1","amount":10}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/uninvolved"
      """
      {"tenant":"beta","transaction_id":"txn-1","amount":20}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/uninvolved"
      """
      {"tenant":"beta","transaction_id":"txn-2","amount":21}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/uninvolved"
      """
      {"tenant":"acme","transaction_id":"txn-2","amount":11}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"beta" | "transaction_id":"txn-2"
      "tenant":"acme" | "transaction_id":"txn-2"
      """

  @ownership-state-handoff
  Scenario: A restart of an uninvolved node leaves START to publish the move it prepared
    When these Plexus commands are executed on the active session
      """
      STOP;
      CREATE PLACEMENT eu_dedup FOR dedup_txns REQUIRE NODES WHERE tag('zone') = 'eu';
      """
    Then within "10s" node "node-1" eventually reports scheduled "deduplicator" "dedup_txns" with "violates=eu_dedup"
    # A START whose move is refused looks again, which its deferral pause would hold: this START
    # completes without it.
    Given START placement on node "node-1" pauses at its publication boundary
    And START placement on node "node-1" pauses at its deferral boundary
    When these Plexus commands begin executing in the background
      """
      START;
      """
    Then START placement on node "node-1" reaches its publication boundary
    When node "node-3" is stopped
    And node "node-3" is started
    Then node "node-1" eventually reports interconnect to "node-3" as "connected"
    And within "60s" node "node-1" eventually describes the current run of node "node-3" as recorded
    When START placement on node "node-1" leaves its publication boundary
    Then within "60s" the background Plexus execution reaches a successful outcome
    And within "30s" node "node-1" eventually reports scheduled "deduplicator" "dedup_txns" owner "node-2"
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/uninvolved"
      """
      {"tenant":"acme","transaction_id":"txn-1","amount":10}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/uninvolved"
      """
      {"tenant":"beta","transaction_id":"txn-1","amount":20}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/uninvolved"
      """
      {"tenant":"beta","transaction_id":"txn-2","amount":21}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/uninvolved"
      """
      {"tenant":"acme","transaction_id":"txn-2","amount":11}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"beta" | "transaction_id":"txn-2"
      "tenant":"acme" | "transaction_id":"txn-2"
      """

  Scenario: A restart of an uninvolved node leaves an admitted model change to commit
    When these Plexus commands are executed on the leader node
      """
      CORDON NODE node-3;
      """
    Given client "owner" is connected to the leader node
    When client "owner" executes these Plexus commands
      """
      BEGIN;
      CREATE RELAY counted SCHEMA transaction PARAMETRIZED BY by_tenant;
      CREATE JUNCTION forward_txns FROM deduped PARAMETRIZED BY by_tenant
        TO counted INHERIT ALL FLUSH IMMEDIATE;
      """
    Given transaction commit admission on the leader node pauses before execution
    When client "owner" begins executing these Plexus commands in the background
      """
      COMMIT;
      """
    Then the transaction commit admission pause on the leader node is reached
    When node "node-3" is stopped
    And node "node-3" is started
    Then node "node-1" eventually reports interconnect to "node-3" as "connected"
    And within "60s" node "node-1" eventually describes the current run of node "node-3" as recorded
    When the transaction commit admission pause on the leader node is released
    Then within "60s" the background Plexus execution reaches a successful outcome
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION counted_seen TO counted;
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/uninvolved"
      """
      {"tenant":"beta","transaction_id":"txn-2","amount":21}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/uninvolved"
      """
      {"tenant":"acme","transaction_id":"txn-2","amount":11}
      """
    Then within "30s" the relay subscription receives payloads
      """
      {"amount":21,"tenant":"beta","transaction_id":"txn-2"}
      {"amount":11,"tenant":"acme","transaction_id":"txn-2"}
      """

  Scenario: A new record of an uninvolved node leaves a failover to publish what it prepared
    When these Plexus commands are executed on the leader node
      """
      RELOCATE DEDUPLICATOR dedup_txns ONTO NODE node-2 IGNORE PREFERENCES;
      CORDON NODE node-3;
      """
    Then within "30s" node "node-1" eventually reports scheduled "deduplicator" "dedup_txns" owner "node-2"
    # node-3 restarts first and keeps its new record back, so that only the record changes while the
    # failover is in flight and the two remaining nodes keep their quorum.
    When node "node-3" is stopped
    And node "node-3" holds back the announcement of its node record
    And node "node-3" is started
    Then node "node-1" eventually reports interconnect to "node-3" as "connected"
    Given the first forced recovery publication is paused
    When application health probes from node "node-1" to node "node-2" fail
    Then the first forced recovery publication reaches its pause
    When node "node-3" announces its node record again
    Then within "60s" node "node-1" eventually describes the current run of node "node-3" as recorded
    When the first forced recovery publication is released
    Then within "30s" node "node-1" reports no scheduled work on "node-2"
    And 1 forced recovery preparation round reached publication
