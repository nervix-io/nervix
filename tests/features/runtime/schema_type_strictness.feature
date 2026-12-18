Feature: Schema type strictness
  Scenario Outline: Parametrization values must exactly match branch schema field types
    Given a <cluster_size> node nervix cluster is started
    When these Plexus commands fail with "parametrization compile failed"
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA notification ( tenant STRING );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( tenant string );
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE SCHEMA tenant_branch ( tenant U32 );
      CREATE IF NOT EXISTS PARAMETRIZER by_kafka_notifications SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_kafka_notifications;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '127.0.0.1:9092' };
      CREATE KAFKA TOPIC INGESTOR kafka_notifications
        FROM kafka_main TOPIC 'notifications' OFFSET BY CONSUMER GROUP 'strict_types' START AT LATEST MODE NO ACK
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_kafka_notifications
        SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      """
    Then the last command error contains
      """
      SET field 'tenant' has expression type Utf8, expected declared output type UInt32
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: JSON codecs require explicit RFC3339 encoding for string datetime wire fields
    Given a <cluster_size> node nervix cluster is started
    When these Plexus commands fail with "json field 'created_at' needs ENCODE created_at AS RFC3339 for its DATETIME value"
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA orders ( created_at DATETIME );
      CREATE WIRE JSON SCHEMA orders_wire MODE STRICT ( created_at string );
      CREATE WIRE JSON CODEC orders_codec FROM WIRE SCHEMA orders_wire TO SCHEMA orders;
      """
    When these Plexus commands are executed
      """
      CREATE WIRE JSON SCHEMA orders_wire_encoded MODE STRICT ( created_at string );
      CREATE WIRE JSON CODEC orders_codec_encoded
        FROM WIRE SCHEMA orders_wire_encoded
        TO SCHEMA orders
        ENCODE created_at AS RFC3339;
      """
    When these Plexus commands fail with "json field 'created_at' type mismatch"
      """
      CREATE WIRE JSON SCHEMA orders_wire_invalid MODE STRICT ( created_at number );
      CREATE WIRE JSON CODEC orders_codec_invalid
        FROM WIRE SCHEMA orders_wire_invalid
        TO SCHEMA orders
        ENCODE created_at AS RFC3339;
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Route-local projections validate explicit output targets
    Given a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA inbound_event (
        id STRING,
        legacy STRING
      );
      CREATE SCHEMA projected_event (
        id STRING
      );
      CREATE RELAY inbound_events SCHEMA inbound_event UNPARAMETRIZED;
      CREATE RELAY unknown_set_events SCHEMA projected_event UNPARAMETRIZED;
      CREATE RELAY valid_projected_events SCHEMA projected_event UNPARAMETRIZED;
      """
    When these Plexus commands fail with "SET targets unknown output field 'extra'"
      """
      CREATE IF NOT EXISTS SCHEMA unknown_set_projection_key (id STRING);
      CREATE DEDUPLICATOR unknown_set_projection
        FROM inbound_events
        DEDUPLICATE ON SCHEMA unknown_set_projection_key INHERIT id
        MAX TIME 10m
        UNPARAMETRIZED
        TO unknown_set_events
          SET extra = "x"
          FLUSH IMMEDIATE;
      """
    When these Plexus commands are executed
      """
      CREATE IF NOT EXISTS SCHEMA valid_projection_key (id STRING);
      CREATE DEDUPLICATOR valid_projection
        FROM inbound_events
        DEDUPLICATE ON SCHEMA valid_projection_key INHERIT id
        MAX TIME 10m
        UNPARAMETRIZED
        TO valid_projected_events
          SET id = input.id
          FLUSH IMMEDIATE;
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: NULL assignment requires a declared optional output field
    Given a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA nullable_inbound_event (
        id STRING,
        legacy STRING
      );
      CREATE SCHEMA nullable_projected_event (
        id STRING,
        memo STRING OPTIONAL
      );
      CREATE SCHEMA required_projected_event (
        id STRING,
        memo STRING
      );
      CREATE RELAY nullable_inbound_events SCHEMA nullable_inbound_event UNPARAMETRIZED;
      CREATE RELAY nullable_projected_events SCHEMA nullable_projected_event UNPARAMETRIZED;
      CREATE RELAY required_projected_events SCHEMA required_projected_event UNPARAMETRIZED;
      """
    When these Plexus commands fail with "SET field 'memo' may be null but the output field is required"
      """
      CREATE IF NOT EXISTS SCHEMA null_required_projection_key (id STRING);
      CREATE DEDUPLICATOR null_required_projection
        FROM nullable_inbound_events
        DEDUPLICATE ON SCHEMA null_required_projection_key INHERIT id
        MAX TIME 10m
        UNPARAMETRIZED
        TO required_projected_events
          SET id = input.id,
              memo = NULL
          FLUSH IMMEDIATE;
      """
    When these Plexus commands are executed
      """
      CREATE IF NOT EXISTS SCHEMA null_optional_projection_key (id STRING);
      CREATE DEDUPLICATOR null_optional_projection
        FROM nullable_inbound_events
        DEDUPLICATE ON SCHEMA null_optional_projection_key INHERIT id
        MAX TIME 10m
        UNPARAMETRIZED
        TO nullable_projected_events
          SET id = input.id,
              memo = NULL
          FLUSH IMMEDIATE;
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
