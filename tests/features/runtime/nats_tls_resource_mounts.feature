Feature: NATS TLS resource mounts
  Scenario Outline: NATS ingestors and emitters use native TLS with a mounted resource directory
    Given NATS TLS is running
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And node "node-1" has dev TLS resource directory "dev_tls"
    When these Plexus commands are executed
      """
      CREATE RESOURCE nats_tls_identity;
      """
    And these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE nats_tls_identity VERSION "{{dev_tls}}";
      """
    And these Plexus commands are executed
      """
      CREATE SCHEMA notification (
        user_id I64
      );
        CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer
      );
        CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
        CREATE IF NOT EXISTS SCHEMA user_id_branch ( user_id I64 );
        CREATE IF NOT EXISTS PARAMETRIZER by_nats_notifications SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_nats_notifications;
        CREATE RELAY delivered SCHEMA notification PARAMETRIZED BY by_nats_notifications;
        CREATE NATS CLIENT nats_tls
        MOUNT nats_tls_identity VERSION 1
        CONFIG {
          'addr' = '{{nats_tls_addr}}',
          'max_message_size' = 1048576,
          'tls_ca_file' = '{{nats_tls_identity}}/ca.pem'
        };
        CREATE NATS SUBJECT INGESTOR nats_notifications
        FROM nats_tls SUBJECT 'notifications_{{test_id}}' QUEUE GROUP 'nats_tls_notifications_group_{{test_id}}' INSTANCES 1 MODE NO ACK
        ON QUIESCE DROP DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_nats_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON GENERAL ERROR LOG;
        CREATE NATS SUBJECT EMITTER forwarded FROM notifications
        TO nats_tls SUBJECT 'tls_forwarded_{{test_id}}' MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 1s
        ON LOST IN FLIGHT RESEND ENCODE USING notification_codec INHERIT ALL FLUSH IMMEDIATE ON GENERAL ERROR LOG;
        CREATE NATS SUBJECT INGESTOR returning
        FROM nats_tls SUBJECT 'tls_forwarded_{{test_id}}' QUEUE GROUP 'tls_return_{{test_id}}' INSTANCES 1 MODE NO ACK
        ON QUIESCE DROP DECODE USING notification_codec
        TO delivered INHERIT ALL PARAMETRIZED BY by_nats_notifications SET user_id = message.user_id
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
        CREATE SUBSCRIPTION notifications_subscription TO delivered;
        START;
      """
    Then within "10s" repeatedly publishing NATS TLS message to subject "notifications_{{test_id}}" yields a relay subscription payload
      """
      {"user_id":42}
      """
    And the last relay subscription payload contains '{"user_id":42}'

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
