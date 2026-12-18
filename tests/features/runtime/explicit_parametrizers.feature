Feature: Explicit parametrizers
  Scenario Outline: Distinct parametrizers cannot be substituted when their key schemas match
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands fail with "parametrizer 'by_output_tenant' does not match relay 'input_notifications' parametrizer 'by_input_tenant'"
      """
      CREATE SCHEMA notification (
        tenant STRING,
        message STRING
      );

      CREATE SCHEMA tenant_branch (
        tenant STRING
      );

      CREATE PARAMETRIZER by_input_tenant
        SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;

      CREATE PARAMETRIZER by_output_tenant
        SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;

      CREATE RELAY input_notifications
        SCHEMA notification
        PARAMETRIZED BY by_input_tenant;

      CREATE RELAY output_notifications
        SCHEMA notification
        PARAMETRIZED BY by_output_tenant;

      CREATE IF NOT EXISTS SCHEMA cross_named_branches_key (message STRING);
      CREATE DEDUPLICATOR cross_named_branches
        FROM input_notifications
        DEDUPLICATE ON SCHEMA cross_named_branches_key INHERIT message
        MAX TIME 5m
        PARAMETRIZED BY by_output_tenant
        TO output_notifications
          INHERIT ALL
          FLUSH IMMEDIATE;
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: LRU eviction of an explicit parametrizer's branches removes the least recently used branch
    Given branch expiration scan interval is configured as "100ms"
    And runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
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
        message STRING
      );

      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        tenant string,
        message string
      );

      CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;

      CREATE SCHEMA tenant_branch ( tenant STRING );

      CREATE PARAMETRIZER by_tenant
        SCHEMA tenant_branch TTL 5m MAX BRANCHES 1 EVICT LRU;

      CREATE RELAY notifications
        SCHEMA notification
        PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;

      CREATE VHOST edge http-{{test_id}}.example.com;

      CREATE HTTP ENDPOINT ingress
        ON edge
        PATH '/ingest';

      CREATE HTTP ENDPOINT INGESTOR http_notifications
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;

      START;
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"acme","message":"first"}
      """
    Then within "5s" node "node-1" eventually reports materialized state for relay "notifications" containing
      """
      {"branch":{"tenant":"acme"},"fields":{"message":"first","tenant":"acme"}}
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"beta","message":"second"}
      """
    Then within "5s" node "node-1" eventually reports materialized state for relay "notifications" containing
      """
      {"branch":{"tenant":"beta"},"fields":{"message":"second","tenant":"beta"}}
      """
    And within "5s" node "node-1" eventually reports describe relay as "not exists"
      """
      DESCRIBE RELAY notifications WHERE (tenant = 'acme');
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |
