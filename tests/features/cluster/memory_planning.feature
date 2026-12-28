@memory_planning
Feature: Nervix plans memory for every part of a graph before it runs
  Before a part has seen a record, Nervix works out the most it can hold: the limits its statement
  declares, times the branches it can serve. COMMIT names every part whose figure does not fit on
  its server, and still succeeds. An operator can also write down what one running copy is expected
  to use, and Nervix then plans with that figure. None of it reserves memory.

  # A route sends at 1 MiB and runs once for each of up to 2,000 tenants, so its rows can take 2,000
  # MiB. The relay it writes keeps one of those batches. The server has 1 GiB of room.
  Scenario Outline: COMMIT warns when the most a part can hold does not fit on <cluster_size> nodes
    Given every node starts with execution-data-memory-bytes = 1GiB
    And the server of node "node-1" has 64GiB of RAM with 40GiB available
    And the server of node "node-2" has 64GiB of RAM with 40GiB available
    And the server of node "node-3" has 64GiB of RAM with 40GiB available
    And the production sticky scheduler is configured
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    And client "operator" is connected to the leader node
    When client "operator" executes these Plexus commands
      """
      BEGIN;
      CREATE SCHEMA notification ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 2000 EVICT LRU;
      CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_tenant;
      CREATE RELAY first_notifications SCHEMA notification PARAMETRIZED BY by_tenant;
      CREATE VHOST edge plan-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/ingest';
      CREATE HTTP ENDPOINT INGESTOR http_notifications
        FROM ingress
        MODE ACK MAX 1 ACK TIMEOUT 30s
        ON QUIESCE REJECT RETRY AFTER 1s
        DECODE USING notification_codec
        TO notifications
          INHERIT ALL
          PARAMETRIZED BY by_tenant
            SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE SCHEMA first_seen_key ( seq I64 );
      CREATE DEDUPLICATOR first_seen
        FROM notifications
        DEDUPLICATE ON SCHEMA first_seen_key INHERIT seq MAX TIME 10m
        PARAMETRIZED BY by_tenant
        TO first_notifications
          INHERIT ALL
          FLUSH EACH 1s MAX BATCH SIZE 1MiB;
      COMMIT;
      """
    Then client "operator" transaction state is "COMMITTED"
    And the last command output contains
      """
      warning: the memory planned for this change does not fit
        server node-1: planned at least 2001MiB, room 1GiB limited by data, short by at least 977MiB
          deduplicator first_seen: at least 2000MiB, the most it can hold
          relay first_notifications: 1MiB, the most it can hold
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
