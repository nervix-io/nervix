@required_wait_wakes
Feature: A message REQUIRED WAIT parks is released when the row it waits for arrives

  A processor that reads a relay's materialized state with REQUIRED WAIT keeps a message whose row
  is not there yet, and releases it once the row arrives. On three nodes the relay's unit and the
  processor run on different nodes, so the row arrives on another node than the one that waits.
  Each branch's row releases only that branch's messages.

  Scenario Outline: A parked message is released as its row arrives, branch by branch, on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification (
        tenant STRING,
        user_id I64,
        source STRING
      );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        tenant string,
        user_id integer,
        source string
      );
      CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY tenant_state
        SCHEMA notification
        PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY incoming_notifications SCHEMA notification PARAMETRIZED BY by_tenant;
      CREATE RELAY enriched_notifications SCHEMA notification PARAMETRIZED BY by_tenant;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT state_ingress ON edge PATH '/state';
      CREATE HTTP ENDPOINT ingress ON edge PATH '/ingest';
      CREATE HTTP ENDPOINT INGESTOR state_notifications
        FROM state_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO tenant_state
        INHERIT ALL
        PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR http_notifications
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO incoming_notifications
        INHERIT ALL
        PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE SCHEMA enrich_notifications_key (user_id I64);
      CREATE DEDUPLICATOR enrich_notifications FROM incoming_notifications
        DEDUPLICATE ON SCHEMA enrich_notifications_key INHERIT user_id
        MAX TIME 10m
        PARAMETRIZED BY by_tenant
        USING MATERIALIZED STATE tenant_state REQUIRED WAIT
        TO enriched_notifications
        INHERIT ALL
        SET source = relay_state.tenant_state.source
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION enriched_notifications_subscription TO enriched_notifications;
      START;
      """
    And these Plexus commands are executed on the leader node
      """
      RELOCATE RELAY tenant_state ONTO NODE <state_node> IGNORE PREFERENCES;
      RELOCATE DEDUPLICATOR enrich_notifications ONTO NODE <waiting_node> IGNORE PREFERENCES;
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=relay name=tenant_state owner=<state_node>
      """
    And the last command output contains
      """
      - domain={{domain}} kind=deduplicator name=enrich_notifications owner=<waiting_node>
      """
    Given deduplicator "enrich_notifications" counts the messages it parks on its materialized state
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"acme","user_id":10,"source":"input"}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"beta","user_id":20,"source":"input"}
      """
    Then deduplicator "enrich_notifications" has parked 2 messages on its materialized state
    And deduplicator "enrich_notifications" eventually reads its materialized state no more for "3s"
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/state"
      """
      {"tenant":"beta","user_id":2,"source":"beta-state"}
      """
    Then within "5s" the relay subscription receives a payload
      """
      {"source":"beta-state","tenant":"beta","user_id":20}
      """
    And the last relay subscription payload contains key fragment '{"tenant":"beta"}'
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/state"
      """
      {"tenant":"acme","user_id":1,"source":"acme-state"}
      """
    Then within "5s" the relay subscription receives a payload
      """
      {"source":"acme-state","tenant":"acme","user_id":10}
      """
    And the last relay subscription payload contains key fragment '{"tenant":"acme"}'

    Examples:
      | cluster_size | state_node | waiting_node |
      | 1            | node-1     | node-1       |
      | 3            | node-2     | node-3       |
