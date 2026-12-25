Feature: Relay capacity
  Scenario Outline: Relay capacities keep every bit through replication and a full cluster restart
    Given the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification (seq I64);
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED CAPACITY <capacity>;
      """
    And these Plexus commands are executed on node "<reader>"
      """
      SHOW CREATE RELAY notifications;
      """
    Then the last command output contains
      """
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED CAPACITY <capacity>;
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER RELAY notifications SET CAPACITY <altered_capacity>;
      """
    And the cluster is restarted
    And these Plexus commands are executed on node "<reader>"
      """
      SHOW CREATE RELAY notifications;
      """
    Then the last command output contains
      """
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED CAPACITY <altered_capacity>;
      """

    Examples:
      | cluster_size | reader | capacity             | altered_capacity     |
      | 1            | node-1 | 4294967296           | 18446744073709551615 |
      | 3            | node-2 | 4294967296           | 18446744073709551615 |
      | 1            | node-1 | 18446744073709551615 | 4294967296           |
      | 3            | node-2 | 18446744073709551615 | 4294967296           |

  Scenario Outline: Relay CAPACITY is persisted and rendered through SHOW CREATE
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (
        tenant STRING,
        seq I64
      );

      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        tenant string,
        seq integer
      );

      CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;

      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED CAPACITY 3;
      SHOW CREATE RELAY notifications;
      """
    Then the last command output contains
      """
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED CAPACITY 3;
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  Scenario Outline: ALTER RELAY SET CAPACITY updates a parametrized relay and its active branches
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification (
        tenant STRING,
        seq I64
      );

      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        tenant string,
        seq integer
      );

      CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;

      CREATE SCHEMA tenant_branch (
        tenant STRING
      );

      CREATE IF NOT EXISTS PARAMETRIZER by_relay_capacity_source SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;

      CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_relay_capacity_source CAPACITY 2;

      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT relay_capacity_ingress ON edge PATH '/relay-capacity'; CREATE HTTP ENDPOINT INGESTOR relay_capacity_ingestor
        FROM relay_capacity_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TIMESTAMP NOW
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_relay_capacity_source
        SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;

      CREATE SUBSCRIPTION notifications_subscription TO notifications;
      START;
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/relay-capacity"
      """
      {"tenant":"acme","seq":1}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/relay-capacity"
      """
      {"tenant":"beta","seq":1}
      """
    Then within "5s" the relay subscription receives payloads
      """
      "seq":1,"tenant":"acme"
      "seq":1,"tenant":"beta"
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER RELAY notifications SET CAPACITY 5;
      """
    Then the last command output contains
      """
      quiesce level: DYNAMIC
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE RELAY notifications;
      """
    Then the last command output contains
      """
      CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_relay_capacity_source CAPACITY 5;
      """
    And within "5s" node "node-1" eventually reports describe relay as "capacity: 5"
      """
      DESCRIBE RELAY notifications WHERE (tenant = 'acme');
      """
    And within "5s" node "node-1" eventually reports describe relay as "capacity: 5"
      """
      DESCRIBE RELAY notifications WHERE (tenant = 'beta');
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/relay-capacity"
      """
      {"tenant":"acme","seq":2}
      """
    Then within "5s" the relay subscription receives a payload
      """
      "seq":2,"tenant":"acme"
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  @relay_capacity_shrink_preserves_buffered_payloads
  Scenario Outline: Shrinking relay CAPACITY preserves owner-buffered and producer-slot payloads
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And ZeroMQ emission endpoint "{{zeromq_emit_addr}}" is observed
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification (
        seq I64
      );

      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        seq integer
      );

      CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;

      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED CAPACITY 3;

      CREATE ZEROMQ CLIENT zeromq_capacity_shrink
        CONFIG {
          'addr' = '{{zeromq_emit_addr}}',
          'bind' = 'false',
          'max_message_size' = '16777216'
        };

      CREATE VHOST edge http-{{test_id}}-shrink.example.com;
      CREATE HTTP ENDPOINT relay_capacity_shrink_ingress ON edge PATH '/relay-capacity-shrink';

      CREATE HTTP ENDPOINT INGESTOR relay_capacity_shrink_ingestor
        FROM relay_capacity_shrink_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH EACH 1m MAX BATCH SIZE 1B;

      CREATE ZEROMQ PUSH EMITTER zeromq_capacity_shrink_out FROM notifications TO zeromq_capacity_shrink MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING notification_codec
        INHERIT ALL
        FLUSH IMMEDIATE;

      CREATE PLACEMENT relay_capacity_shrink_local
        FROM notifications
        TO zeromq_capacity_shrink_out
        REQUIRE COLOCATION;

      START;
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "relay" "notifications" is saved as placeholder "relay_capacity_owner"
    When emitter "zeromq_capacity_shrink_out" enters stall mode
    And http payload is posted to node "node-1" with host "http-{{test_id}}-shrink.example.com" path "/relay-capacity-shrink"
      """
      {"seq":1}
      """
    Then within "5s" DESCRIBE EMITTER "zeromq_capacity_shrink_out" on the leader node contains
      """
      transient error: fault injector stalled emitter publish
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}-shrink.example.com" path "/relay-capacity-shrink"
      """
      {"seq":2}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}-shrink.example.com" path "/relay-capacity-shrink"
      """
      {"seq":3}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}-shrink.example.com" path "/relay-capacity-shrink"
      """
      {"seq":4}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}-shrink.example.com" path "/relay-capacity-shrink"
      """
      {"seq":5}
      """
    # The emitter holds the first record and the relay's three places hold the next three. The fifth
    # waits for a place with its sender.
    Then node "{{relay_capacity_owner}}" observability metric "nervix_messages_total" with labels eventually equals 4
      """
      target_kind="RELAY"
      target="notifications"
      direction="received"
      relay="notifications"
      """
    And cluster observability metric "nervix_messages_total" with labels stays at most 4 for "1s"
      """
      target_kind="RELAY"
      target="notifications"
      direction="received"
      relay="notifications"
      """
    When these Plexus commands are executed through the client on the leader node
      """
      ALTER RELAY notifications SET CAPACITY 1;
      """
    And emitter "zeromq_capacity_shrink_out" leaves stall mode
    Then within "5s" the observed broker receives payloads
      """
      "seq":1
      "seq":2
      "seq":3
      "seq":4
      "seq":5
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
