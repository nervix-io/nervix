Feature: Parametrized branch inheritance
  Scenario Outline: Downstream deduplicators preserve the ingestor branch key
    Given MQTT is running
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
        CREATE IF NOT EXISTS SCHEMA tenant_user_id_branch ( tenant STRING, user_id I64 );
        CREATE IF NOT EXISTS PARAMETRIZER by_mqtt_notifications SCHEMA tenant_user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_mqtt_notifications;
        CREATE RELAY projected_notifications SCHEMA notification PARAMETRIZED BY by_mqtt_notifications;
        CREATE MQTT CLIENT mqtt_main
        CONFIG {
          'addr' = '{{mqtt_addr}}',
          'client_id' = 'nervix-cucumber-parametrized-processor-{{test_id}}'
        };
        CREATE MQTT TOPIC INGESTOR mqtt_notifications
        FROM mqtt_main TOPIC 'notifications_{{test_id}}' SESSION CLEAN QOS 0 MODE NO ACK
        ON QUIESCE DROP DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_mqtt_notifications
        SET tenant = message.tenant, user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE IF NOT EXISTS SCHEMA passthrough_key (user_id I64);
        CREATE DEDUPLICATOR passthrough FROM notifications
        DEDUPLICATE ON SCHEMA passthrough_key INHERIT user_id
        MAX TIME 10m
        PARAMETRIZED BY by_mqtt_notifications
        TO projected_notifications
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE SUBSCRIPTION projected_notifications_subscription TO projected_notifications;
        START;
      """
    And MQTT message is published to topic "notifications_{{test_id}}"
      """
      {"tenant":"acme","user_id":42}
      """
    Then the relay subscription receives a payload
      """
      "tenant":"acme","user_id":42
      """
    And the last relay subscription payload contains key fragment '{"tenant":"acme","user_id":42}'

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |
