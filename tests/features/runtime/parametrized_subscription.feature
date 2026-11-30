Feature: Parametrized session subscriptions
  Scenario Outline: Session subscriptions mask sensitive branch-key fields
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA incoming_notification (
        tenant STRING SENSITIVE,
        user_id I64
      );

      CREATE SCHEMA public_notification (
        tenant STRING SENSITIVE,
        user_id I64
      );

      CREATE WIRE JSON SCHEMA incoming_notification_wire MODE STRICT (
        tenant string,
        user_id integer
      );

      CREATE WIRE JSON CODEC incoming_notification_codec
        FROM WIRE SCHEMA incoming_notification_wire
        TO SCHEMA incoming_notification;

      CREATE SCHEMA sensitive_tenant_branch (
        tenant STRING SENSITIVE
      );

      CREATE PARAMETRIZER by_sensitive_tenant
        SCHEMA sensitive_tenant_branch TTL 5m;

      CREATE RELAY public_notifications
        SCHEMA public_notification
        PARAMETRIZED BY by_sensitive_tenant;

      CREATE VHOST edge sensitive-branch-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT sensitive_branch_ingress
        ON edge
        PATH '/ingest';

      CREATE HTTP ENDPOINT INGESTOR sensitive_branch_ingestor
        FROM sensitive_branch_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING incoming_notification_codec
        TO public_notifications
          SET tenant = message.tenant,
              user_id = message.user_id
          PARAMETRIZED BY by_sensitive_tenant
          SET tenant = message.tenant
          FLUSH IMMEDIATE
          ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;

      CREATE SUBSCRIPTION public_notifications_subscription TO public_notifications;
      START;
      """
    When http payload is posted to node "node-1" with host "sensitive-branch-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"acme-secret","user_id":42}
      """
    Then within "5s" the relay subscription receives a payload
      """
      "user_id":42
      """
    And the last relay subscription payload masks field "tenant"
    And the last relay subscription payload does not contain "acme-secret"

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  Scenario Outline: Session subscriptions collect records from all parametrized branches
    Given MQTT is running
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification (
        user_id I64,
        tenant STRING
      );
        CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer,
        tenant string
      );
        CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
        CREATE IF NOT EXISTS SCHEMA user_id_tenant_branch ( user_id I64, tenant STRING );
        CREATE IF NOT EXISTS PARAMETRIZER by_mqtt_notifications SCHEMA user_id_tenant_branch TTL 5m;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_mqtt_notifications;
        CREATE MQTT CLIENT mqtt_main
        CONFIG {
          'addr' = '{{mqtt_addr}}',
          'client_id' = 'nervix-cucumber-parametrized-subscription-{{test_id}}'
        };
        CREATE MQTT TOPIC INGESTOR mqtt_notifications
        FROM mqtt_main
        TOPIC 'notifications_{{test_id}}'
        SESSION CLEAN QOS 0 MODE NO ACK
        ON QUIESCE DROP DECODE USING notification_codec
        TO notifications
          INHERIT ALL
          PARAMETRIZED BY by_mqtt_notifications
          SET user_id = message.user_id,
              tenant = message.tenant
          FLUSH EACH 100ms MAX BATCH SIZE 1MiB
          ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
        CREATE SUBSCRIPTION notifications_subscription TO notifications;
        START;
      """
    When MQTT message is published to topic "notifications_{{test_id}}"
      """
      {"user_id":42,"tenant":"acme"}
      """
    And MQTT message is published to topic "notifications_{{test_id}}"
      """
      {"user_id":7,"tenant":"beta"}
      """
    Then within "5s" the relay subscription receives payloads
      """
      "tenant":"acme","user_id":42
      "tenant":"beta","user_id":7
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  Scenario Outline: Session subscriptions filter collected parametrized records without transforming them
    Given MQTT is running
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification (
        user_id I64,
        tenant STRING,
        active BOOL,
        raw STRING,
        normalized STRING OPTIONAL
      );
        CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer,
        tenant string,
        active boolean,
        raw string,
        normalized string OPTIONAL
      );
        CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
        CREATE IF NOT EXISTS SCHEMA user_id_tenant_branch ( user_id I64, tenant STRING );
        CREATE IF NOT EXISTS PARAMETRIZER by_mqtt_notifications SCHEMA user_id_tenant_branch TTL 5m;
        CREATE RELAY notifications
        SCHEMA notification
        PARAMETRIZED BY by_mqtt_notifications
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
        CREATE MQTT CLIENT mqtt_main
        CONFIG {
          'addr' = '{{mqtt_addr}}',
          'client_id' = 'nervix-cucumber-parametrized-subscription-filter-map-{{test_id}}'
        };
        CREATE MQTT TOPIC INGESTOR mqtt_notifications
        FROM mqtt_main
        TOPIC 'notifications_{{test_id}}'
        SESSION CLEAN QOS 0 MODE NO ACK
        ON QUIESCE DROP DECODE USING notification_codec
        TO notifications
          INHERIT ALL
          PARAMETRIZED BY by_mqtt_notifications
          SET user_id = message.user_id,
              tenant = message.tenant
          FLUSH EACH 100ms MAX BATCH SIZE 1MiB
          ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      """
    When these Plexus commands fail with "targets namespace 'branch'"
      """
      CREATE SUBSCRIPTION branch_scope_subscription TO notifications
      WHERE branch.tenant = 'acme';
      """
    When these Plexus commands fail with "targets namespace 'relay_state.notifications'"
      """
      CREATE SUBSCRIPTION materialized_scope_subscription TO notifications
      WHERE relay_state.notifications.tenant = 'acme';
      """
    When these Plexus commands fail with "targets namespace 'output'"
      """
      CREATE SUBSCRIPTION output_scope_subscription TO notifications
      WHERE output.tenant = 'acme';
      """
    When these Plexus commands fail
      """
      CREATE SUBSCRIPTION construction_subscription TO notifications
      SET normalized = lower(input.raw);
      """
    When these Plexus commands fail
      """
      CREATE SUBSCRIPTION side_effect_subscription TO notifications
      WHERE input.active
      INVOKE write_header('tenant', input.tenant);
      """
    When these Plexus commands are executed
      """
      CREATE SUBSCRIPTION notifications_subscription TO notifications
      WHERE tenant = 'acme' AND message.active AND input.user_id = 42;
      START;
      """
    When MQTT message is published to topic "notifications_{{test_id}}"
      """
      {"user_id":42,"tenant":"acme","active":true,"raw":"  HELLO  "}
      """
    And MQTT message is published to topic "notifications_{{test_id}}"
      """
      {"user_id":7,"tenant":"beta","active":true,"raw":"ignored"}
      """
    And MQTT message is published to topic "notifications_{{test_id}}"
      """
      {"user_id":8,"tenant":"acme","active":false,"raw":"ignored"}
      """
    Then the relay subscription receives a payload
      """
      "active":true,"raw":"  HELLO  ","tenant":"acme","user_id":42
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |
