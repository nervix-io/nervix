Feature: Redis TLS resource mounts
  Scenario Outline: Redis ingestor consumes over native TLS with a mounted resource directory
    Given Redis is running
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And node "node-1" has dev TLS resource directory "dev_tls"
    When these Plexus commands are executed
      """
      CREATE RESOURCE dev_tls;
      """
    And these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE dev_tls VERSION "{{dev_tls}}";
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
        CREATE IF NOT EXISTS PARAMETRIZER by_redis_notifications SCHEMA user_id_branch TTL 5m;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_redis_notifications;
        CREATE REDIS CLIENT redis_tls
        POOL SIZE MIN 1 MAX 4
        MOUNT dev_tls VERSION 1
        CONFIG {
          'addr' = '{{redis_tls_addr}}',
          'tls_ca_file' = '{{dev_tls}}/ca.pem',
          'subscription_buffer_messages' = '1024',
          'idle_timeout_ms' = '30000'
        };
        CREATE REDIS PUBSUB INGESTOR redis_notifications
        FROM redis_tls CHANNEL 'notifications_{{test_id}}' MODE NO ACK
        ON QUIESCE DROP DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_redis_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
        CREATE SUBSCRIPTION notifications_subscription TO notifications;
        START;
      """
    Then within "10s" repeatedly publishing Redis message to channel "notifications_{{test_id}}" yields a relay subscription payload
      """
      {"user_id":42}
      """
    And the last relay subscription payload contains key fragment '{"user_id":42}'

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  Scenario Outline: Both Redis directions read the client's mounted TLS files over <scheme>
    Given Redis is running
    And the Redis TLS listener is addressed with scheme "<scheme>" as placeholder "secure_addr"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And node "node-1" has dev TLS resource directory "dev_tls"
    And Redis channel "tls_out_{{test_id}}" is observed
    When these Plexus commands are executed
      """
      CREATE RESOURCE dev_tls;
      """
    And these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE dev_tls VERSION "{{dev_tls}}";
      """
    And these Plexus commands are executed
      """
      CREATE SCHEMA notification (user_id I64);
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (user_id integer);
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE REDIS CLIENT redis_tls POOL SIZE MIN 0 MAX 1 MOUNT dev_tls VERSION 1 CONFIG {
        'addr' = '{{secure_addr}}',
        'tls_ca_file' = '{{dev_tls}}/ca.pem',
        'subscription_buffer_messages' = '1024',
        'idle_timeout_ms' = '30000'
      };
      CREATE REDIS PUBSUB INGESTOR redis_in
        FROM redis_tls CHANNEL 'tls_in_{{test_id}}' MODE NO ACK
        ON QUIESCE DROP DECODE USING notification_codec
        TO notifications INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE REDIS PUBSUB EMITTER redis_out FROM notifications
        TO redis_tls CHANNEL 'tls_out_{{test_id}}'
        MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 1s ENCODE USING notification_codec
        INHERIT ALL FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      START;
      """
    Then Redis channel "tls_in_{{test_id}}" eventually has 1 subscribers
    When Redis message is published to channel "tls_in_{{test_id}}"
      """
      {"user_id":42}
      """
    Then the observed broker receives a payload
      """
      {"user_id":42}
      """

    Examples:
      | scheme  | cluster_size |
      | rediss  | 1            |
      | rediss  | 3            |
      | valkeys | 1            |
      | valkeys | 3            |
