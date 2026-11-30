Feature: Sensitive data
  Scenario Outline: Sensitive relay fields are masked in session subscription output
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (
        user_id I64,
        secret STRING SENSITIVE,
        action STRING
      );

      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer,
        secret string,
        action string
      );

      CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;

      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;

      CREATE VHOST edge http-{{test_id}}.example.com;

      CREATE HTTP ENDPOINT sensitive_notifications_endpoint
        ON edge
        PATH '/sensitive';

      CREATE HTTP ENDPOINT INGESTOR sensitive_notifications
        FROM sensitive_notifications_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;

      CREATE SUBSCRIPTION notifications_subscription TO notifications;
      START;
      """
    When http payload is posted to host "http-{{test_id}}.example.com" path "/sensitive"
      """
      {"user_id":42,"secret":"top-secret","action":"OPEN"}
      """
    Then the relay subscription receives a payload
      """
      "user_id":42
      """
    And the last relay subscription payload masks field "secret"
    And the last relay subscription payload contains
      """
      "user_id":42
      "action":"OPEN"
      """
    And the last relay subscription payload does not contain "top-secret"

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  Scenario Outline: leak_sensitive allows explicitly downgrading sensitive data
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (
        user_id I64,
        secret STRING SENSITIVE,
        action STRING
      );

      CREATE SCHEMA public_notification (
        user_id I64,
        secret STRING,
        action STRING
      );

      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer,
        secret string,
        action string
      );

      CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;

      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE RELAY public_notifications SCHEMA public_notification UNPARAMETRIZED;

      CREATE VHOST edge http-{{test_id}}.example.com;

      CREATE HTTP ENDPOINT sensitive_notifications_endpoint
        ON edge
        PATH '/sensitive';

      CREATE HTTP ENDPOINT INGESTOR sensitive_notifications
        FROM sensitive_notifications_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;

      CREATE DEDUPLICATOR reveal_notifications FROM notifications
        DEDUPLICATE ON input.user_id
        MAX TIME 10m
        UNPARAMETRIZED
        TO public_notifications
        INHERIT user_id, action
        SET secret = leak_sensitive(input.secret)
        FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG;

      CREATE SUBSCRIPTION public_notifications_subscription TO public_notifications;
      START;
      """
    When http payload is posted to host "http-{{test_id}}.example.com" path "/sensitive"
      """
      {"user_id":42,"secret":"top-secret","action":"OPEN"}
      """
    Then the relay subscription receives a payload
      """
      "secret":"top-secret"
      """
    And the last relay subscription payload contains
      """
      "user_id":42
      "action":"OPEN"
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  Scenario Outline: Sensitive data cannot flow into non-sensitive fields implicitly
    Given a <cluster_size> node nervix cluster is started
    When these Plexus commands fail with "would store sensitive data in a non-sensitive output field"
      """
      CREATE UNPACED DOMAIN {{domain}};

      CREATE SCHEMA notification (
        user_id I64,
        secret STRING SENSITIVE
      );

      CREATE SCHEMA public_notification (
        user_id I64,
        secret STRING
      );

      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE RELAY public_notifications SCHEMA public_notification UNPARAMETRIZED;

      CREATE DEDUPLICATOR leak_notifications FROM notifications
        DEDUPLICATE ON input.user_id
        MAX TIME 10m
        UNPARAMETRIZED
        TO public_notifications
        INHERIT ALL
        FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG;
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @emitter_batch_sensitivity
  Scenario Outline: Sensitive external emission requires explicit leakage
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And ZeroMQ emission endpoint "{{zeromq_emit_addr}}" is observed
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (
        user_id I64,
        secret STRING SENSITIVE,
        action STRING
      );

      CREATE SCHEMA emitted_notification (
        user_id I64,
        secret STRING,
        action STRING
      );

      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer,
        secret string,
        action string
      );

      CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;

      CREATE WIRE JSON CODEC emitted_notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA emitted_notification;

      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;

      CREATE VHOST edge http-{{test_id}}.example.com;

      CREATE HTTP ENDPOINT sensitive_notifications_endpoint
        ON edge
        PATH '/sensitive';

      CREATE HTTP ENDPOINT INGESTOR sensitive_notifications
        FROM sensitive_notifications_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;

      CREATE ZEROMQ CLIENT zeromq_main
        CONFIG {
          'addr' = '{{zeromq_emit_addr}}',
          'bind' = 'false'
        };
      """
    When these Plexus commands fail with "leak_sensitive"
      """
      CREATE ZEROMQ PUSH EMITTER sensitive_notifications_out
        FROM notifications
        TO zeromq_main MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING emitted_notification_codec
        INHERIT user_id, action
        SET secret = input.secret
        <batch_clause>
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      """
    And these Plexus commands are executed
      """
      CREATE ZEROMQ PUSH EMITTER sensitive_notifications_out
        FROM notifications
        TO zeromq_main MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING emitted_notification_codec
        INHERIT user_id, action
        SET secret = leak_sensitive(input.secret)
        <batch_clause>
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      START;
      """
    When http payload is posted to host "http-{{test_id}}.example.com" path "/sensitive"
      """
      {"user_id":42,"secret":"top-secret","action":"OPEN"}
      """
    Then the observed broker receives a payload
      """
      <expected_payload>
      """

    Examples:
      | cluster_size | replica_count | batch_clause                       | expected_payload                                       |
      | 1            | 0             |                                    | {"action":"OPEN","secret":"top-secret","user_id":42}   |
      | 3            | 0             |                                    | {"action":"OPEN","secret":"top-secret","user_id":42}   |
      | 1            | 0             | BATCH MAX MESSAGES 2 MAX SIZE 1KiB | [{"action":"OPEN","secret":"top-secret","user_id":42}] |
      | 3            | 0             | BATCH MAX MESSAGES 2 MAX SIZE 1KiB | [{"action":"OPEN","secret":"top-secret","user_id":42}] |
