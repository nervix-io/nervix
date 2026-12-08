@window_copy_recovery
Feature: A window that continues from an older copy reports the rows it lost
  A window confirms each row as it takes the row in, so a branch that continues from a copy older
  than its last confirmed row has lost the rows after that copy. Nothing sends them again, nothing
  counts them twice, and the node that continues the window reports the recovery.

  Scenario: A promoted replica continues from its last copy, reports the recovery and counts no row twice
    Given runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA reading (tenant STRING, value I64);
      CREATE SCHEMA summary (tenant STRING, samples I64, total I64);
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT (tenant string, value integer);
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 30m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE RELAY summaries SCHEMA summary PARAMETRIZED BY by_tenant;
      CREATE VHOST edge copy-recovery-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TO readings INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE WINDOW PROCESSOR copied_window FROM readings
        WIDTH 3 MESSAGES STEP 3 MESSAGES PARAMETRIZED BY by_tenant
        TO summaries SET tenant = FIRST(input.tenant), samples = COUNT(input.value),
          total = SUM(input.value);
      START;
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "window_processor" "copied_window" is saved as placeholder "owner"
    And the first replica for scheduled "window_processor" "copied_window" in the last cluster status is saved as placeholder "replica"
    When http payload is posted to node "{{replica}}" with host "copy-recovery-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","value":10}
      """
    And http payload is posted to node "{{replica}}" with host "copy-recovery-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","value":100}
      """
    Given window processor "copied_window" has complete checkpoints for both branches on replica "{{replica}}" of owner "{{owner}}"
    # From here the replica keeps the copy it holds: the owner's later copies never reach it.
    When runtime state replicas stop following their owners
    And http payload is posted to node "{{replica}}" with host "copy-recovery-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","value":20}
      """
    And http payload is posted to node "{{replica}}" with host "copy-recovery-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","value":200}
      """
    Then within "30s" a client of every node sees window "copied_window" hold 4 rows
    When node "{{owner}}" is stopped
    Then within "90s" node "{{replica}}" eventually reports scheduled "window_processor" "copied_window" owner equals placeholder "replica"
    And node "{{replica}}" observability metric "nervix_window_state_recoveries_total" with labels eventually equals 1
      """
      domain="{{domain}}"
      window="copied_window"
      physical_node_id="{{replica}}"
      """
    And node "{{replica}}" eventually observes a stable leader
    When these Plexus commands are executed on node "{{replica}}"
      """
      CREATE SUBSCRIPTION recovered_summaries TO summaries;
      """
    And http payload is posted to node "{{replica}}" with host "copy-recovery-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","value":30}
      """
    And http payload is posted to node "{{replica}}" with host "copy-recovery-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","value":300}
      """
    And http payload is posted to node "{{replica}}" with host "copy-recovery-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","value":40}
      """
    And http payload is posted to node "{{replica}}" with host "copy-recovery-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","value":400}
      """
    # The rows the window confirmed after the replica's copy, 20 and 200, are lost; none is counted
    # twice.
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "samples":3 | "total":80
      key={"tenant":"beta"} | "samples":3 | "total":800
      """
