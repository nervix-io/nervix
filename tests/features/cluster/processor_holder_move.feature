Feature: A processor partition move fetches a branch's state from the holder's new owner

  # Under four partitions beta lies in partition 1, and under eight in partition 5. Holding the
  # window processor's next partition install stops partition 5's claim right after partition 1
  # released beta and before partition 5 fetches its state. Relocating partition 1 onto a third
  # server moves the released checkpoint away from the server partition 5 was about to ask.
  @ownership-state-handoff
  Scenario Outline: A window claim finishes after the holder's partition is relocated with <replica_count> replicas
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA metric ( tenant STRING, value I64 );
      CREATE WIRE JSON SCHEMA metric_wire MODE STRICT ( tenant string, value integer );
      CREATE WIRE JSON CODEC metric_codec FROM WIRE SCHEMA metric_wire TO SCHEMA metric;
      CREATE SCHEMA summary ( tenant STRING, samples I64, first_value I64, last_value I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY metrics SCHEMA metric PARAMETRIZED BY by_tenant;
      CREATE RELAY summaries SCHEMA summary PARAMETRIZED BY by_tenant;
      CREATE VHOST edge holder-move-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT metric_ingress ON edge PATH '/metrics';
      CREATE HTTP ENDPOINT INGESTOR metric_ingestor FROM metric_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING metric_codec
        TO metrics INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR pair_window FROM metrics
        WIDTH 2 MESSAGES
        STEP 1 MESSAGES
        PARAMETRIZED BY by_tenant
        TO summaries
          SET tenant = FIRST(input.tenant), samples = COUNT(input.value),
              first_value = FIRST(input.value), last_value = LAST(input.value);
      CREATE SUBSCRIPTION summaries_seen TO summaries;
      START;
      """
    Then the current leader node is saved as placeholder "leader"
    When these Plexus commands are executed on the leader node
      """
      RELOCATE WINDOW PROCESSOR pair_window PARTITION 1 ONTO NODE node-2 IGNORE PREFERENCES;
      """
    And http payload is posted to node "node-1" with host "holder-move-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"beta","value":11}
      """
    And http payload is posted to node "node-1" with host "holder-move-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"beta","value":12}
      """
    And http payload is posted to node "node-1" with host "holder-move-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"alpha","value":101}
      """
    And http payload is posted to node "node-1" with host "holder-move-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"alpha","value":102}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"beta" | "samples":2 | "first_value":11 | "last_value":12
      "tenant":"alpha" | "samples":2 | "first_value":101 | "last_value":102
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;
      RELOCATE WINDOW PROCESSOR pair_window PARTITION 5 ONTO NODE node-1 IGNORE PREFERENCES;
      CREATE SUBSCRIPTION summaries_after_change TO summaries;
      """
    And the next partition install of window processor "pair_window" is held
    And http payload is posted to node "node-1" with host "holder-move-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"beta","value":71}
      """
    Then within "60s" the partition install of window processor "pair_window" reaches its hold
    When these Plexus commands are executed on the leader node
      """
      RELOCATE WINDOW PROCESSOR pair_window PARTITION 1 ONTO NODE node-3 IGNORE PREFERENCES;
      """
    And the held partition install of window processor "pair_window" is released
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"beta" | "samples":2 | "first_value":12 | "last_value":71
      """
    When http payload is posted to node "node-1" with host "holder-move-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"alpha","value":201}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"alpha" | "samples":2 | "first_value":102 | "last_value":201
      """
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{leader}}" reports no partition transition

    Examples:
      | replica_count |
      | 0             |
      | 1             |
