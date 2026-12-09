@failed_repartition_relay_restore
Feature: A failed partition change keeps the previous relay open to new records
  A failed replacement leaves the previous partition layout running until the committed layout
  can be installed. The previous HTTP sources must still deliver to that layout after rollback.

  Scenario Outline: An acknowledged and an unacknowledged HTTP source reach the previous relay after a failed repartition on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA reading (tenant STRING, value I64);
      CREATE SCHEMA summary (tenant STRING, total I64);
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT (tenant string, value integer);
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h PARTITIONS 1 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE RELAY summaries SCHEMA summary PARAMETRIZED BY by_tenant;
      CREATE VHOST edge rollback-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ack_ingress ON edge PATH '/ack';
      CREATE HTTP ENDPOINT no_ack_ingress ON edge PATH '/no-ack';
      CREATE HTTP ENDPOINT INGESTOR acked FROM ack_ingress MODE ACK MAX 8 ACK TIMEOUT 30s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING reading_codec
        TO readings INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE HTTP ENDPOINT INGESTOR unacked FROM no_ack_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TO readings INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE WINDOW PROCESSOR totals FROM readings
        WIDTH 2 MESSAGES STEP 2 MESSAGES PARAMETRIZED BY by_tenant
        TO summaries SET tenant = FIRST(input.tenant), total = SUM(input.value);
      START;
      DESCRIBE WINDOW PROCESSOR totals;
      """
    Then the last command output owner is saved as placeholder "window_owner"
    Given client "reader" is connected to node "{{window_owner}}"
    When these Plexus commands are executed on the leader node
      """
      RELOCATE RELAY readings, RELAY summaries ONTO NODE {{window_owner}} IGNORE PREFERENCES;
      CREATE SUBSCRIPTION output TO summaries;
      """
    And http payload is posted to node "{{window_owner}}" with host "rollback-{{test_id}}.example.com" path "/no-ack"
      """
      {"tenant":"acme","value":10}
      """
    And http payload is posted to node "{{window_owner}}" with host "rollback-{{test_id}}.example.com" path "/no-ack"
      """
      {"tenant":"beta","value":20}
      """
    Then within "30s" client "reader" sees window "totals" hold 2 rows
    Given every entity swap in domain "{{domain}}" on node "{{window_owner}}" fails while replacing window_processor "totals"
    And the entity swap in domain "{{domain}}" on node "{{window_owner}}" pauses while replacing window_processor "totals"
    When these Plexus commands begin executing in the background
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 2;
      """
    Then the entity swap in domain "{{domain}}" on node "{{window_owner}}" reaches its replacement pause
    When the entity swap in domain "{{domain}}" on node "{{window_owner}}" is released from its replacement pause
    Then the background Plexus execution fails with "injected entity-level schedule apply failure"
    When runtime installation on node "{{window_owner}}" is paused
    Then node "{{window_owner}}" reaches its runtime installation pause
    And within "30s" node "{{window_owner}}" eventually reports describe ingestor "acked" as "quiesce state: none"
    And within "30s" node "{{window_owner}}" eventually reports describe ingestor "unacked" as "quiesce state: none"
    When endpoint request "after_rollback" is posted on node "{{window_owner}}" host "rollback-{{test_id}}.example.com" path "/ack"
      """
      {"tenant":"acme","value":1}
      """
    Then endpoint request "after_rollback" answers HTTP 200 with "completed" cause "none"
    When http payload is posted to node "{{window_owner}}" with host "rollback-{{test_id}}.example.com" path "/no-ack"
      """
      {"tenant":"beta","value":2}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | payload={"tenant":"acme","total":11}
      key={"tenant":"beta"} | payload={"tenant":"beta","total":22}
      """
    When entity swaps in domain "{{domain}}" on node "{{window_owner}}" stop failing
    And runtime installation on node "{{window_owner}}" is released
    Then within "60s" every node finishes the failed runtime installation reported by node "{{window_owner}}"
    And within "30s" node "{{window_owner}}" eventually reports describe ingestor "acked" as "ready: true"
    When these Plexus commands are executed through the client on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status lists 2 partitions of relay "readings"
    When http payload is posted to node "{{window_owner}}" with host "rollback-{{test_id}}.example.com" path "/no-ack"
      """
      {"tenant":"acme","value":30}
      """
    And http payload is posted to node "{{window_owner}}" with host "rollback-{{test_id}}.example.com" path "/no-ack"
      """
      {"tenant":"beta","value":40}
      """
    And endpoint request "after_retry" is posted on node "{{window_owner}}" host "rollback-{{test_id}}.example.com" path "/ack"
      """
      {"tenant":"acme","value":3}
      """
    Then endpoint request "after_retry" answers HTTP 200 with "completed" cause "none"
    When http payload is posted to node "{{window_owner}}" with host "rollback-{{test_id}}.example.com" path "/no-ack"
      """
      {"tenant":"beta","value":4}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | payload={"tenant":"acme","total":33}
      key={"tenant":"beta"} | payload={"tenant":"beta","total":44}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
