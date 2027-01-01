@key_claim_during_move
Feature: A due result leaves once when its key changes partition while its old partition moves
  Under four partitions, beta and zeta lie in partition 1 and move to partition 5 under eight, while
  gamma stays in partition 1. Partition 1 of the processor is moved from node-3 to node-2 and pauses
  after its state is copied. Meanwhile a new record of beta makes partition 5 take beta over from
  the frozen partition 1. Partition 5 must send beta's result once, the copy of partition 1 on
  node-2 must send nothing for beta however late its forget arrives, and an unclaimed moving key
  such as zeta must still wake on node-2 and send its due result once without waiting for a record.

  @key_claim_during_move_window
  Scenario Outline: A window <width> of a key claimed while its old partition moves leaves once, waiting <pause>, on 3 nodes
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA rec ( tenant STRING, v I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( tenant string, v integer );
      CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA rec PARAMETRIZED BY by_tenant;
      CREATE RELAY result SCHEMA rec PARAMETRIZED BY by_tenant;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/records';
      CREATE HTTP ENDPOINT INGESTOR source FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING rec_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR totals FROM incoming
        WIDTH <width> DURATION STEP <width> DURATION PARAMETRIZED BY by_tenant
        TO result SET tenant = FIRST(input.tenant), v = SUM(input.v);
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      RELOCATE WINDOW PROCESSOR totals PARTITION 1 ONTO NODE node-3 IGNORE PREFERENCES;
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/records"
      """
      {"tenant":"beta","v":3}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/records"
      """
      {"tenant":"zeta","v":10}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/records"
      """
      {"tenant":"gamma","v":100}
      """
    And these Plexus commands are executed on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;
      RELOCATE WINDOW PROCESSOR totals PARTITION 5 ONTO NODE node-1 IGNORE PREFERENCES;
      CREATE SUBSCRIPTION observed TO result;
      """
    Given ownership handoff for domain "{{domain}}" pauses after preparation
    When these Plexus commands begin executing in the background
      """
      RELOCATE WINDOW PROCESSOR totals PARTITION 1 ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the ownership handoff preparation pause for domain "{{domain}}" is reached
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/records"
      """
      {"tenant":"beta","v":4}
      """
    And physical time passes for "<pause>"
    And the ownership handoff preparation pause for domain "{{domain}}" is released
    Then the background Plexus execution succeeds
    And within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"beta","v":7
      "tenant":"zeta","v":10
      "tenant":"gamma","v":100
      """
    And the relay subscription does not receive a payload within "20s"

    Examples:
      | width | pause |
      | 25s   | 4s    |
      | 15s   | 17s   |

  # Even when the claimant's forget is held back until after the old partition starts on its new
  # server, the new server checks with the claimant, keeps the claimed branch quiet, and wakes the
  # unclaimed moving branch without waiting for a new record.
  @key_claim_during_move_window
  Scenario: A window key claimed while its old partition moves stays quiet on the new server however late its forget arrives, on 3 nodes
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA rec ( tenant STRING, v I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( tenant string, v integer );
      CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA rec PARAMETRIZED BY by_tenant;
      CREATE RELAY result SCHEMA rec PARAMETRIZED BY by_tenant;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/records';
      CREATE HTTP ENDPOINT INGESTOR source FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING rec_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR remembered FROM incoming
        WIDTH 10s DURATION STEP 10s DURATION PARAMETRIZED BY by_tenant
        TO result SET tenant = FIRST(input.tenant), v = SUM(input.v);
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      RELOCATE WINDOW PROCESSOR remembered PARTITION 1 ONTO NODE node-3 IGNORE PREFERENCES;
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/records"
      """
      {"tenant":"beta","v":3}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/records"
      """
      {"tenant":"zeta","v":10}
      """
    And these Plexus commands are executed on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;
      RELOCATE WINDOW PROCESSOR remembered PARTITION 5 ONTO NODE node-1 IGNORE PREFERENCES;
      CREATE SUBSCRIPTION observed TO result;
      """
    Given the window key claim is paused before install and before forget
    And ownership handoff for domain "{{domain}}" pauses after preparation
    When these Plexus commands begin executing in the background
      """
      RELOCATE WINDOW PROCESSOR remembered PARTITION 1 ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the ownership handoff preparation pause for domain "{{domain}}" is reached
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/records"
      """
      {"tenant":"beta","v":4}
      """
    Then the window key claim reaches the install pause
    When the window key claim's install pause is released
    Then the window key claim reaches the forget pause
    And within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"beta","v":7
      """
    When the ownership handoff preparation pause for domain "{{domain}}" is released
    Then the background Plexus execution succeeds
    And within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"zeta","v":10
      """
    And the relay subscription does not receive a payload within "8s"
    When the window key claim's forget pause is released
    Then the relay subscription does not receive a payload within "5s"

  # Interleaved records of two moving branches (beta and zeta) land on partition 1. Partition 5
  # claims beta while partition 1 is frozen and moving to node-2, and claims zeta after the move.
  # Each guest's period total leaves once.
  @key_claim_during_move_guest @long_running
  Scenario Outline: A WASM guest timeout of a key claimed while its old partition moves leaves once, waiting <pause>, on 3 nodes
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And node "node-1" has WASM processor fixture resource directory "wasm_processor"
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE wasm_summary;
      UPLOAD RESOURCE wasm_summary VERSION '{{wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA purchase ( tenant STRING, amount I64, period_secs I64 );
      CREATE SCHEMA summary ( period_total I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE WIRE JSON SCHEMA purchase_wire MODE STRICT ( tenant string, amount integer, period_secs integer );
      CREATE WIRE JSON CODEC purchase_codec FROM WIRE SCHEMA purchase_wire TO SCHEMA purchase;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY purchases SCHEMA purchase PARAMETRIZED BY by_tenant;
      CREATE RELAY summaries SCHEMA summary PARAMETRIZED BY by_tenant;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/purchases';
      CREATE HTTP ENDPOINT INGESTOR source FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING purchase_codec
        TO purchases INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE WASM PROCESSOR summarizing FROM purchases
        USING RESOURCE wasm_summary VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        PARAMETRIZED BY by_tenant
        TO summaries SET period_total = period_total;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER CLUSTER SET ENTITY_GATE_DEADLINE = 60s;
      RELOCATE RELAY purchases, RELAY summaries ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE WASM PROCESSOR summarizing PARTITION 1 ONTO NODE node-3 IGNORE PREFERENCES;
      CREATE SUBSCRIPTION observed TO summaries;
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/purchases"
      """
      {"tenant":"beta","amount":3,"period_secs":30}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/purchases"
      """
      {"tenant":"zeta","amount":100,"period_secs":30}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/purchases"
      """
      {"tenant":"beta","amount":1,"period_secs":30}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/purchases"
      """
      {"tenant":"zeta","amount":50,"period_secs":30}
      """
    And these Plexus commands are executed on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;
      RELOCATE WASM PROCESSOR summarizing PARTITION 5 ONTO NODE node-1 IGNORE PREFERENCES;
      """
    Given ownership handoff for domain "{{domain}}" pauses after preparation
    When these Plexus commands begin executing in the background
      """
      RELOCATE WASM PROCESSOR summarizing PARTITION 1 ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the ownership handoff preparation pause for domain "{{domain}}" is reached
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/purchases"
      """
      {"tenant":"beta","amount":4,"period_secs":30}
      """
    And physical time passes for "<pause>"
    And the ownership handoff preparation pause for domain "{{domain}}" is released
    Then the background Plexus execution succeeds
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/purchases"
      """
      {"tenant":"beta","amount":0,"period_secs":30}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/purchases"
      """
      {"tenant":"zeta","amount":0,"period_secs":30}
      """
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"beta"} | "period_total":8
      key={"tenant":"zeta"} | "period_total":150
      """
    And the relay subscription does not receive a payload within "8s"

    Examples:
      | pause |
      | 1ms   |
      | 31s   |

  # Interleaved records of two moving branches (beta and zeta) wait in partition 1's reorderer.
  # Partition 5 claims beta while partition 1 is frozen and moving to node-2. Every row of both
  # branches leaves once, whether MAX TIME runs out before or after the move ends.
  @key_claim_during_move_reorderer
  Scenario Outline: A reorderer row whose MAX TIME runs out while its old partition moves and its key is claimed leaves once, waiting <pause>, on 3 nodes
    Given Kafka is running
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And Kafka topic "claim_timers_{{test_id}}" exists with 1 partitions
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA rec ( tenant STRING, v I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE SCHEMA held_order ( v I64 );
      CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( tenant string, v integer );
      CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA rec PARAMETRIZED BY by_tenant;
      CREATE RELAY result SCHEMA rec PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR source FROM broker TOPIC 'claim_timers_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'claim_timers_{{test_id}}' START AT EARLIEST
        MODE ACK PARALLEL MAX 16 BATCH TIMEOUT 100ms ACK TIMEOUT 15m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING rec_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE REORDERER held FROM incoming BY SCHEMA held_order INHERIT v MAX TIME 15s
        PARAMETRIZED BY by_tenant TO result INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      RELOCATE INGESTOR source, RELAY incoming, RELAY result ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE REORDERER held PARTITION 1 ONTO NODE node-3 IGNORE PREFERENCES;
      CREATE SUBSCRIPTION observed TO result;
      """
    When these Kafka messages are rapidly published to topic "claim_timers_{{test_id}}"
      """
      {"tenant":"beta","v":4}
      {"tenant":"zeta","v":200}
      {"tenant":"beta","v":3}
      {"tenant":"zeta","v":100}
      """
    Then within "90s" node "node-3" observability metric "nervix_messages_total" with labels eventually equals 4
      """
      domain="{{domain}}"
      target_kind="REORDERER"
      target="held"
      direction="received"
      relay="incoming"
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;
      RELOCATE REORDERER held PARTITION 5 ONTO NODE node-1 IGNORE PREFERENCES;
      """
    Given ownership handoff for domain "{{domain}}" pauses after preparation
    When these Plexus commands begin executing in the background
      """
      RELOCATE REORDERER held PARTITION 1 ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the ownership handoff preparation pause for domain "{{domain}}" is reached
    When these Kafka messages are rapidly published to topic "claim_timers_{{test_id}}"
      """
      {"tenant":"beta","v":5}
      """
    And physical time passes for "<pause>"
    And the ownership handoff preparation pause for domain "{{domain}}" is released
    Then the background Plexus execution succeeds
    And within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"beta","v":3
      "tenant":"beta","v":4
      "tenant":"beta","v":5
      "tenant":"zeta","v":100
      "tenant":"zeta","v":200
      """
    And the relay subscription does not receive a payload within "8s"
    And within "60s" Kafka consumer group "claim_timers_{{test_id}}" next offset for topic "claim_timers_{{test_id}}" partition 0 is "at least 5"

    Examples:
      | pause |
      | 1ms   |
      | 16s   |
