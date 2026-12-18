Feature: Branch namespace
  Scenario Outline: Processor filter-map reads the current branch key
    Given MQTT is running
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification_in (
        tenant STRING,
        user_id I64,
        active BOOL,
        amount I64
      );

      CREATE SCHEMA notification_out (
        tenant STRING,
        user_id I64,
        amount I64,
        branch_tenant STRING
      );

      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        tenant string,
        user_id integer,
        active boolean,
        amount integer
      );

      CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification_in;

      CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );

      CREATE IF NOT EXISTS PARAMETRIZER by_mqtt_notifications SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY notifications SCHEMA notification_in PARAMETRIZED BY by_mqtt_notifications;
      CREATE RELAY projected_notifications SCHEMA notification_out PARAMETRIZED BY by_mqtt_notifications;

      CREATE MQTT CLIENT mqtt_main
        CONFIG {
          'addr' = '{{mqtt_addr}}',
          'client_id' = 'nervix-cucumber-branch-namespace-{{test_id}}'
        };
      CREATE MQTT TOPIC INGESTOR mqtt_notifications
        FROM mqtt_main
        TOPIC 'branch_namespace_{{test_id}}'
        SESSION CLEAN QOS 0 MODE NO ACK
        ON QUIESCE DROP DECODE USING notification_codec
        TO notifications
          INHERIT ALL
          PARAMETRIZED BY by_mqtt_notifications
          SET tenant = message.tenant
          FLUSH EACH 100ms MAX BATCH SIZE 1MiB;

      CREATE IF NOT EXISTS SCHEMA project_notifications_key (user_id I64);
      CREATE DEDUPLICATOR project_notifications
        FROM notifications
        DEDUPLICATE ON SCHEMA project_notifications_key INHERIT user_id
        MAX TIME 10m
        PARAMETRIZED BY by_mqtt_notifications
        TO projected_notifications
          INHERIT ALL EXCEPT active
          SET branch_tenant = branch.tenant,
              amount = input.amount + 1
          WHERE output.branch_tenant = input.tenant
            AND branch.tenant = input.tenant
          FLUSH IMMEDIATE;

      CREATE SUBSCRIPTION projected_notifications_subscription TO projected_notifications WHERE tenant = 'acme';
      START;
      """
    When MQTT message is published to topic "branch_namespace_{{test_id}}"
      """
      {"tenant":"acme","user_id":42,"active":true,"amount":7}
      """
    Then the relay subscription receives a payload
      """
      "branch_tenant":"acme"
      """
    And the last relay subscription payload contains
      """
      "tenant":"acme"
      "user_id":42
      "amount":8
      """
    And the last relay subscription payload contains key fragment '{"tenant":"acme"}'

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  Scenario: Correlators require explicit left and right expression scopes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a 1 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA correlation_side (
        id STRING,
        score I64
      );
      CREATE SCHEMA correlation_result (
        id STRING,
        total I64
      );
      CREATE SCHEMA correlation_key (
        id STRING
      );
      CREATE RELAY left_records SCHEMA correlation_side UNPARAMETRIZED;
      CREATE RELAY right_records SCHEMA correlation_side UNPARAMETRIZED;
      CREATE RELAY correlated_records SCHEMA correlation_result UNPARAMETRIZED;
      CREATE CORRELATOR explicit_scopes
        LEFT FROM left_records
        RIGHT FROM right_records
        CORRELATE BY SCHEMA correlation_key LEFT SET id = left.id RIGHT SET id = right.id
        MATCH EARLIEST
        MAX TIME 5s
        ON CORRELATION TIMEOUT DROP, DROP
        UNPARAMETRIZED
        TO correlated_records
          SET id = left.id,
              total = left.score + right.score
          WHERE output.total > 0
          FLUSH IMMEDIATE;
      """
    And these Plexus commands fail with "is unavailable in the left side of a correlator key. Use left or output"
      """
      CREATE CORRELATOR ambiguous_scope
        LEFT FROM left_records
        RIGHT FROM right_records
        CORRELATE BY SCHEMA correlation_key LEFT SET id = id RIGHT SET id = right.id
        MATCH EARLIEST
        MAX TIME 5s
        ON CORRELATION TIMEOUT DROP, DROP
        UNPARAMETRIZED
        TO correlated_records
          SET id = left.id,
              total = left.score + right.score
          FLUSH IMMEDIATE;
      """

  Scenario Outline: Reingestor parametrization reads the current branch key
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
        user_id I64
      );

      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        tenant string,
        user_id integer
      );

      CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;

      CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );

      CREATE IF NOT EXISTS PARAMETRIZER by_http_notifications SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_http_notifications;

      CREATE IF NOT EXISTS PARAMETRIZER by_copy_notifications SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY copied_notifications SCHEMA notification PARAMETRIZED BY by_copy_notifications;

      CREATE VHOST edge http-{{test_id}}.example.com;

      CREATE HTTP ENDPOINT http_notifications_endpoint
        ON edge
        PATH '/ingest'; CREATE HTTP ENDPOINT INGESTOR http_notifications
        FROM http_notifications_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_http_notifications
        SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB; CREATE REINGESTOR copy_notifications FROM notifications
        TO copied_notifications
        INHERIT ALL
        PARAMETRIZED BY by_copy_notifications
        SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;

      CREATE SUBSCRIPTION copied_notifications_subscription TO copied_notifications;
      START;
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"acme","user_id":42}
      """
    Then the relay subscription receives a payload
      """
      "tenant":"acme","user_id":42
      """
    And the last relay subscription payload contains key fragment '{"tenant":"acme"}'

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
