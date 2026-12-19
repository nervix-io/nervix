Feature: MQTT ingestion
  Scenario Outline: MQTT ingestor delivers JSON payloads to a subscribed relay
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
        user_id I64
      );
        CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer
      );
        CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
        CREATE IF NOT EXISTS SCHEMA user_id_branch ( user_id I64 );
        CREATE IF NOT EXISTS PARAMETRIZER by_mqtt_notifications SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_mqtt_notifications;
        CREATE MQTT CLIENT mqtt_main
        CONFIG {
          'addr' = '{{mqtt_addr}}',
          'client_id' = 'nervix-cucumber-ingestor-{{test_id}}'
        };
        CREATE MQTT TOPIC INGESTOR mqtt_notifications
        FROM mqtt_main TOPIC 'notifications_{{test_id}}' SESSION CLEAN QOS 0 MODE NO ACK
        ON QUIESCE DROP DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_mqtt_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE SUBSCRIPTION notifications_subscription TO notifications;
        START;
      """
    Then within "10s" DESCRIBE INGESTOR "mqtt_notifications" on the leader node contains
      """
      status: running
      """
    When MQTT message is published to topic "notifications_{{test_id}}"
      """
      {"user_id":42}
      """
    Then the relay subscription receives a payload
      """
      "user_id":42
      """
    And the last relay subscription payload contains key fragment '{"user_id":42}'

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  Scenario Outline: MQTT ingestor reports transient source failures and recovers
    Given MQTT is running
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When ingestor "mqtt_notifications" enters fault mode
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
        CREATE IF NOT EXISTS PARAMETRIZER by_mqtt_notifications SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_mqtt_notifications;
        CREATE MQTT CLIENT mqtt_main
        CONFIG {
          'addr' = '{{mqtt_addr}}',
          'client_id' = 'nervix-cucumber-ingestor-reconnect-{{test_id}}'
        };
        CREATE MQTT TOPIC INGESTOR mqtt_notifications
        FROM mqtt_main TOPIC 'notifications_reconnect_{{test_id}}' SESSION CLEAN QOS 0 MODE NO ACK
        ON QUIESCE DROP DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_mqtt_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE SUBSCRIPTION notifications_subscription TO notifications;
        START;
      """
    Then within "5s" DESCRIBE INGESTOR "mqtt_notifications" on the leader node contains
      """
      transient error: ingestor fault injector failed intake
      reconnect backoff: 250ms
      """
    When ingestor "mqtt_notifications" leaves fault mode
    And MQTT message is published to topic "notifications_reconnect_{{test_id}}"
      """
      {"user_id":43}
      """
    Then the relay subscription receives a payload
      """
      "user_id":43
      """
    And within "10s" DESCRIBE INGESTOR "mqtt_notifications" on the leader node contains
      """
      transient error: -
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  Scenario Outline: MQTT NO ACK at QoS 1 delivers QoS 1 payloads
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
        user_id I64
      );
        CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer
      );
        CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
        CREATE IF NOT EXISTS SCHEMA user_id_branch ( user_id I64 );
        CREATE IF NOT EXISTS PARAMETRIZER by_mqtt_notifications SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_mqtt_notifications;
        CREATE MQTT CLIENT mqtt_main
        CONFIG {
          'addr' = '{{mqtt_addr}}',
          'client_id' = 'nervix-cucumber-ingestor-noack-parallel-{{test_id}}'
        };
        CREATE MQTT TOPIC INGESTOR mqtt_notifications
        FROM mqtt_main TOPIC 'notifications_noack_parallel_{{test_id}}' SESSION CLEAN QOS 1 MODE NO ACK
        ON QUIESCE DROP DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_mqtt_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE SUBSCRIPTION notifications_subscription TO notifications;
        START;
      """
    Then within "10s" DESCRIBE INGESTOR "mqtt_notifications" on the leader node contains
      """
      status: running
      """
    When MQTT QoS 1 message is published to topic "notifications_noack_parallel_{{test_id}}"
      """
      {"user_id":44}
      """
    Then the relay subscription receives a payload
      """
      "user_id":44
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  # One ingestor for each legal pairing: NO ACK in either session at QoS 0, 1 or 2, and both
  # acknowledged modes in the persistent session at QoS 1 or 2. Each topic receives one publish at
  # its ingestor's quality of service, so a QoS 2 subscription completes the PUBREC, PUBREL and
  # PUBCOMP exchange with the broker before its record reaches the relay.
  @mqtt_subscription_pairings
  Scenario Outline: Every legal pairing of an MQTT ingestor's session, quality of service and mode delivers what its topic receives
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
        user_id I64
      );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer
      );
      CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE MQTT CLIENT mqtt_main CONFIG { 'addr' = '{{mqtt_addr}}' };
      CREATE MQTT TOPIC INGESTOR clean_qos0_no_ack
        FROM mqtt_main TOPIC 'pairing_clean_qos0_no_ack_{{test_id}}' SESSION CLEAN QOS 0 MODE NO ACK
        ON QUIESCE DROP DECODE USING notification_codec
        TO notifications INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE MQTT TOPIC INGESTOR clean_qos1_no_ack
        FROM mqtt_main TOPIC 'pairing_clean_qos1_no_ack_{{test_id}}' SESSION CLEAN QOS 1 MODE NO ACK
        ON QUIESCE DROP DECODE USING notification_codec
        TO notifications INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE MQTT TOPIC INGESTOR clean_qos2_no_ack
        FROM mqtt_main TOPIC 'pairing_clean_qos2_no_ack_{{test_id}}' SESSION CLEAN QOS 2 MODE NO ACK
        ON QUIESCE DROP DECODE USING notification_codec
        TO notifications INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE MQTT TOPIC INGESTOR kept_qos0_no_ack
        FROM mqtt_main TOPIC 'pairing_kept_qos0_no_ack_{{test_id}}' SESSION PERSISTENT QOS 0 MODE NO ACK
        ON QUIESCE DROP DECODE USING notification_codec
        TO notifications INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE MQTT TOPIC INGESTOR kept_qos1_no_ack
        FROM mqtt_main TOPIC 'pairing_kept_qos1_no_ack_{{test_id}}' SESSION PERSISTENT QOS 1 MODE NO ACK
        ON QUIESCE DROP DECODE USING notification_codec
        TO notifications INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE MQTT TOPIC INGESTOR kept_qos2_no_ack
        FROM mqtt_main TOPIC 'pairing_kept_qos2_no_ack_{{test_id}}' SESSION PERSISTENT QOS 2 MODE NO ACK
        ON QUIESCE DROP DECODE USING notification_codec
        TO notifications INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE MQTT TOPIC INGESTOR kept_qos1_ack_sequential
        FROM mqtt_main TOPIC 'pairing_kept_qos1_ack_sequential_{{test_id}}' SESSION PERSISTENT QOS 1 MODE ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 100ms MAX 200ms
        ON QUIESCE DROP DECODE USING notification_codec
        TO notifications INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE MQTT TOPIC INGESTOR kept_qos1_ack_parallel
        FROM mqtt_main TOPIC 'pairing_kept_qos1_ack_parallel_{{test_id}}' SESSION PERSISTENT QOS 1 MODE ACK PARALLEL MAX 4 BATCH TIMEOUT 100ms ACK TIMEOUT 5s RETRY POLICY BACKOFF 100ms MAX 200ms
        ON QUIESCE DROP DECODE USING notification_codec
        TO notifications INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE MQTT TOPIC INGESTOR kept_qos2_ack_sequential
        FROM mqtt_main TOPIC 'pairing_kept_qos2_ack_sequential_{{test_id}}' SESSION PERSISTENT QOS 2 MODE ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 100ms MAX 200ms
        ON QUIESCE DROP DECODE USING notification_codec
        TO notifications INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE MQTT TOPIC INGESTOR kept_qos2_ack_parallel
        FROM mqtt_main TOPIC 'pairing_kept_qos2_ack_parallel_{{test_id}}' SESSION PERSISTENT QOS 2 MODE ACK PARALLEL MAX 4 BATCH TIMEOUT 100ms ACK TIMEOUT 5s RETRY POLICY BACKOFF 100ms MAX 200ms
        ON QUIESCE DROP DECODE USING notification_codec
        TO notifications INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION notifications_subscription TO notifications;
      START;
      """
    When MQTT message is published to topic "pairing_clean_qos0_no_ack_{{test_id}}"
      """
      {"user_id":201}
      """
    When MQTT QoS 1 message is published to topic "pairing_clean_qos1_no_ack_{{test_id}}"
      """
      {"user_id":202}
      """
    When MQTT QoS 2 message is published to topic "pairing_clean_qos2_no_ack_{{test_id}}"
      """
      {"user_id":203}
      """
    When MQTT message is published to topic "pairing_kept_qos0_no_ack_{{test_id}}"
      """
      {"user_id":204}
      """
    When MQTT QoS 1 message is published to topic "pairing_kept_qos1_no_ack_{{test_id}}"
      """
      {"user_id":205}
      """
    When MQTT QoS 2 message is published to topic "pairing_kept_qos2_no_ack_{{test_id}}"
      """
      {"user_id":206}
      """
    When MQTT QoS 1 message is published to topic "pairing_kept_qos1_ack_sequential_{{test_id}}"
      """
      {"user_id":207}
      """
    When MQTT QoS 1 message is published to topic "pairing_kept_qos1_ack_parallel_{{test_id}}"
      """
      {"user_id":208}
      """
    When MQTT QoS 2 message is published to topic "pairing_kept_qos2_ack_sequential_{{test_id}}"
      """
      {"user_id":209}
      """
    When MQTT QoS 2 message is published to topic "pairing_kept_qos2_ack_parallel_{{test_id}}"
      """
      {"user_id":210}
      """
    Then within "60s" the relay subscription receives payloads
      """
      "user_id":201
      "user_id":202
      "user_id":203
      "user_id":204
      "user_id":205
      "user_id":206
      "user_id":207
      "user_id":208
      "user_id":209
      "user_id":210
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  Scenario Outline: MQTT instances report fixed client id conflicts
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
        user_id I64
      );
        CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer
      );
        CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
        CREATE IF NOT EXISTS SCHEMA user_id_branch ( user_id I64 );
        CREATE IF NOT EXISTS PARAMETRIZER by_mqtt_notifications SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_mqtt_notifications;
        CREATE MQTT CLIENT mqtt_main
        CONFIG {
          'addr' = '{{mqtt_addr}}',
          'client_id' = 'nervix-cucumber-ingestor-fixed-{{test_id}}'
        };
        CREATE MQTT TOPIC INGESTOR mqtt_notifications
        FROM mqtt_main TOPIC 'notifications_client_conflict_{{test_id}}' INSTANCES 2 SESSION PERSISTENT QOS 1 MODE ACK PARALLEL MAX 2 BATCH TIMEOUT 100ms ACK TIMEOUT 2s RETRY POLICY BACKOFF 100ms MAX 200ms
        ON QUIESCE DROP DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_mqtt_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        START;
      """
    Then within "10s" DESCRIBE INGESTOR "mqtt_notifications" on the leader node contains
      """
      transient error: MQTT client_id 'nervix-cucumber-ingestor-fixed-{{test_id}}' is shared by 2 instances; use {{instance}} in client_id for multi-instance MQTT ingestors
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  Scenario Outline: MQTT instances use the non-duplicating subscription model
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
        user_id I64
      );
        CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer
      );
        CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
        CREATE IF NOT EXISTS SCHEMA user_id_branch ( user_id I64 );
        CREATE IF NOT EXISTS PARAMETRIZER by_mqtt_notifications SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_mqtt_notifications;
        CREATE MQTT CLIENT mqtt_main
        CONFIG {
          'addr' = '{{mqtt_addr}}',
          'client_id' = 'nervix-cucumber-ingestor-template-{{test_id}}-{{instance}}'
        };
        CREATE MQTT TOPIC INGESTOR mqtt_notifications
        FROM mqtt_main TOPIC 'notifications_client_template_{{test_id}}' INSTANCES 2 SESSION PERSISTENT QOS 1 MODE ACK PARALLEL MAX 2 BATCH TIMEOUT 100ms ACK TIMEOUT 2s RETRY POLICY BACKOFF 100ms MAX 200ms
        ON QUIESCE DROP DECODE USING notification_codec
        FILTER WHERE payload.bytes > (CAST::< U64 >(0))
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_mqtt_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE SUBSCRIPTION notifications_subscription TO notifications;
        START;
      """
    Then within "10s" DESCRIBE INGESTOR "mqtt_notifications" on the leader node contains
      """
      status: running
      """
    When 4 JSON messages with user id 47 are rapidly published to "MQTT_QOS1" input "notifications_client_template_{{test_id}}"
    Then within "10s" the relay subscription receives payloads
      """
      "user_id":47
      "user_id":47
      "user_id":47
      "user_id":47
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  Scenario Outline: MQTT ingestor ACK timeout is validated at CREATE
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};

      CREATE SCHEMA notification (
        user_id I64
      );

      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer
      );

      CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;

      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;

      CREATE MQTT CLIENT mqtt_main
        CONFIG {
          'addr' = 'mqtt://127.0.0.1:1883'
        };
      """
    When these Plexus statements fail with "invalid ACK TIMEOUT duration 'oops'"
      """
      CREATE MQTT TOPIC INGESTOR mqtt_notifications
        FROM mqtt_main TOPIC 'notifications_{{test_id}}' INSTANCES 1 SESSION PERSISTENT QOS 1 MODE ACK SEQUENTIAL ACK TIMEOUT oops RETRY POLICY BACKOFF 100ms MAX 200ms
        ON QUIESCE DROP DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      """
    Then the last command error contains
      """
      model preflight
      """
    And the last command error contains
      """
      ingestor 'mqtt_notifications'
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  Scenario Outline: MQTT ACK SEQUENTIAL retries while an attached emitter is faulted
    Given MQTT is running
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And MQTT topic "notifications_ack_out_{{test_id}}" is observed
    When these Plexus commands are executed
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
        CREATE IF NOT EXISTS PARAMETRIZER by_mqtt_notifications SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_mqtt_notifications;
        CREATE MQTT CLIENT mqtt_ingress
        CONFIG {
          'addr' = '{{mqtt_addr}}',
          'client_id' = 'nervix-cucumber-ingestor-ack-seq-in-{{test_id}}'
        };
        CREATE MQTT CLIENT mqtt_out
        CONFIG {
          'addr' = '{{mqtt_addr}}',
          'client_id' = 'nervix-cucumber-ingestor-ack-seq-out-{{test_id}}'
        };
        CREATE MQTT TOPIC INGESTOR mqtt_notifications
        FROM mqtt_ingress TOPIC 'notifications_ack_seq_{{test_id}}' SESSION PERSISTENT QOS <qos> MODE ACK SEQUENTIAL ACK TIMEOUT 500ms RETRY POLICY BACKOFF 100ms MAX 200ms
        ON QUIESCE DROP DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_mqtt_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE MQTT TOPIC EMITTER mqtt_forward FROM notifications TO mqtt_out TOPIC 'notifications_ack_out_{{test_id}}' QOS 0 MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING notification_codec
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE SUBSCRIPTION notifications_subscription TO notifications;
        START;
      """
    Then within "10s" DESCRIBE INGESTOR "mqtt_notifications" on the leader node contains
      """
      status: running
      """
    When emitter "mqtt_forward" enters fault mode
    And MQTT QoS <qos> message is published to topic "notifications_ack_seq_{{test_id}}"
      """
      {"user_id":45}
      """
    Then the relay subscription receives a payload
      """
      "user_id":45
      """
    And within "2s" the relay subscription receives payloads
      """
      "user_id":45
      """
    When emitter "mqtt_forward" leaves fault mode
    Then the observed broker receives a payload
      """
      {"user_id":45}
      """

    Examples:
      | cluster_size | replica_count | qos |
      | 1            | 0             | 1   |
      | 3            | 1             | 1   |
      | 1            | 0             | 2   |
      | 3            | 1             | 2   |

  # The ingestor's client connects to the broker listener that holds it to a 10-second keep-alive
  # and closes a connection that sends nothing for 15 seconds. The stalled emitter holds the
  # publish's acknowledgement for two of those keep-alive intervals.
  @mqtt_keepalive_during_acknowledgement
  Scenario Outline: An MQTT ACK SEQUENTIAL ingestor keeps its session while a stalled emitter holds its acknowledgement for two keep-alive intervals
    Given MQTT is running
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And MQTT topic "keepalive_ack_out_{{test_id}}" is observed
    When these Plexus statements are executed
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
        CREATE IF NOT EXISTS PARAMETRIZER by_mqtt_notifications SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_mqtt_notifications;
        CREATE MQTT CLIENT mqtt_ingress
        CONFIG {
          'addr' = '{{mqtt_short_keepalive_addr}}',
          'client_id' = 'nervix-cucumber-ingestor-keepalive-in-{{test_id}}'
        };
        CREATE MQTT CLIENT mqtt_out
        CONFIG {
          'addr' = '{{mqtt_addr}}',
          'client_id' = 'nervix-cucumber-ingestor-keepalive-out-{{test_id}}'
        };
        CREATE MQTT TOPIC INGESTOR mqtt_notifications
        FROM mqtt_ingress TOPIC 'keepalive_ack_{{test_id}}' SESSION PERSISTENT QOS 1 MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 200ms
        ON QUIESCE DROP DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_mqtt_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE MQTT TOPIC EMITTER mqtt_forward FROM notifications TO mqtt_out TOPIC 'keepalive_ack_out_{{test_id}}' QOS 0 MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 1s ENCODE USING notification_codec
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE SUBSCRIPTION notifications_subscription TO notifications;
        START;
      """
    Then within "10s" DESCRIBE INGESTOR "mqtt_notifications" on the leader node contains
      """
      ready: true
      """
    When emitter "mqtt_forward" enters stall mode
    And MQTT QoS 1 message is published to topic "keepalive_ack_{{test_id}}"
      """
      {"user_id":61}
      """
    Then the relay subscription receives a payload
      """
      "user_id":61
      """
    When physical time passes for "20s"
    And emitter "mqtt_forward" leaves stall mode
    Then within "30s" the observed broker receives exactly 1 messages
    And the last observed broker payload contains
      """
      "user_id":61
      """
    # A connection the broker had closed would make it deliver the publish again once the
    # ingestor reconnected, because it never received the acknowledgement.
    And the observed broker does not receive a payload within "10s"
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  # The ingestor's client connects to the broker listener that holds it to a 10-second keep-alive
  # and closes a connection that sends nothing for 15 seconds. The stalled emitter holds the
  # publish's acknowledgement for two of those keep-alive intervals.
  # Reserve for the 128-publish burst, acknowledgement drain and replicated three-node
  # case. The shared quarter-pool cap still lets other scenarios make progress.
  @mqtt_keepalive_during_acknowledgement @slots_8
  Scenario Outline: An MQTT ACK SEQUENTIAL ingestor delivers the waiting QoS 0 burst without reconnecting
    Given MQTT is running
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And MQTT topic "waiting_ack_out_{{test_id}}" is observed
    When these Plexus statements are executed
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
        CREATE IF NOT EXISTS PARAMETRIZER by_mqtt_notifications SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_mqtt_notifications;
        CREATE MQTT CLIENT mqtt_ingress
        CONFIG {
          'addr' = '{{mqtt_short_keepalive_addr}}',
          'client_id' = 'nervix-cucumber-ingestor-waiting-in-{{test_id}}'
        };
        CREATE MQTT CLIENT mqtt_out
        CONFIG {
          'addr' = '{{mqtt_addr}}',
          'client_id' = 'nervix-cucumber-ingestor-waiting-out-{{test_id}}'
        };
        CREATE MQTT TOPIC INGESTOR mqtt_notifications
        FROM mqtt_ingress TOPIC 'waiting_ack_{{test_id}}' SESSION PERSISTENT QOS 1 MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 200ms
        ON QUIESCE DROP DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_mqtt_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE MQTT TOPIC EMITTER mqtt_forward FROM notifications TO mqtt_out TOPIC 'waiting_ack_out_{{test_id}}' QOS 0 MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 1s ENCODE USING notification_codec
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE SUBSCRIPTION notifications_subscription TO notifications WHERE user_id = 61 OR user_id = 63;
        START;
      """
    Then within "10s" DESCRIBE INGESTOR "mqtt_notifications" on the leader node contains
      """
      ready: true
      """
    When emitter "mqtt_forward" enters stall mode
    And MQTT QoS 1 message is published to topic "waiting_ack_{{test_id}}"
      """
      {"user_id":61}
      """
    Then the relay subscription receives a payload
      """
      "user_id":61
      """
    When 128 JSON messages with user id 62 are rapidly published to "MQTT" input "waiting_ack_{{test_id}}"
    When MQTT QoS 1 message is published to topic "waiting_ack_{{test_id}}"
      """
      {"user_id":63}
      """
    And physical time passes for "20s"
    Then within "5s" the MQTT broker reports client "nervix-cucumber-ingestor-waiting-in-{{test_id}}" connected with a keep-alive of 10 seconds
    When emitter "mqtt_forward" leaves stall mode
    # ACK SEQUENTIAL lets one message at a time await its acknowledgement, and the ingestor's route
    # and the emitter each hold it for their FLUSH EACH 100ms. The 130 messages therefore leave at
    # least 200 ms apart, about 26 seconds on an idle host, and the window leaves room for a
    # loaded one.
    Then within "120s" the observed broker receives exactly 130 messages
    And the last observed broker payload contains
      """
      "user_id":63
      """
    # A connection the broker had closed would make it deliver the publish again once the
    # ingestor reconnected, because it never received the acknowledgement.
    And the observed broker does not receive a payload within "10s"
    Then the relay subscription receives a payload
      """
      "user_id":63
      """
    And the relay subscription does not receive a payload within "1s"
    And within "10s" DESCRIBE INGESTOR "mqtt_notifications" on the leader node contains
      """
      nervix_ingestor_transport_redeliveries_total: 0
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  @mqtt_keepalive_while_input_waits @slots_8
  Scenario Outline: An MQTT NO ACK ingestor keeps its connection during a blocked dispatch
    Given MQTT is running
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And MQTT topic "keepalive_noack_out_{{test_id}}" is observed at the quality of service it is published with
    When these Plexus statements are executed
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
        CREATE IF NOT EXISTS PARAMETRIZER by_mqtt_notifications SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_mqtt_notifications;
        CREATE MQTT CLIENT mqtt_ingress
        CONFIG {
          'addr' = '{{mqtt_short_keepalive_addr}}',
          'client_id' = 'nervix-cucumber-ingestor-keepalive-noack-in-{{test_id}}'
        };
        CREATE MQTT CLIENT mqtt_out
        CONFIG {
          'addr' = '{{mqtt_addr}}',
          'client_id' = 'nervix-cucumber-ingestor-keepalive-noack-out-{{test_id}}'
        };
        CREATE MQTT TOPIC INGESTOR mqtt_notifications
        FROM mqtt_ingress TOPIC 'keepalive_noack_{{test_id}}' SESSION PERSISTENT QOS 1 MODE NO ACK
        ON QUIESCE DROP DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_mqtt_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE MQTT TOPIC EMITTER mqtt_forward FROM notifications TO mqtt_out TOPIC 'keepalive_noack_out_{{test_id}}' QOS 1 MODE ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 250ms MAX 1s ENCODE USING notification_codec
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE SUBSCRIPTION notifications_subscription TO notifications WHERE user_id = 61 OR user_id = 63;
        START;
      """
    Then within "10s" DESCRIBE INGESTOR "mqtt_notifications" on the leader node contains
      """
      ready: true
      """
    Given ingestor "mqtt_notifications" pauses inside dispatch
    When MQTT QoS 1 message is published to topic "keepalive_noack_{{test_id}}"
      """
      {"user_id":61}
      """
    Then ingestor "mqtt_notifications" reaches the dispatch pause
    When 128 JSON messages with user id 62 are rapidly published to "MQTT" input "keepalive_noack_{{test_id}}"
    When MQTT QoS 1 message is published to topic "keepalive_noack_{{test_id}}"
      """
      {"user_id":63}
      """
    And physical time passes for "20s"
    Then within "5s" the MQTT broker reports client "nervix-cucumber-ingestor-keepalive-noack-in-{{test_id}}" connected with a keep-alive of 10 seconds
    When ingestor "mqtt_notifications" leaves the dispatch pause
    Then cluster observability metric "nervix_ingestor_read_payloads_total" with labels eventually totals 130
      """
      domain="{{domain}}"
      ingestor="mqtt_notifications"
      """
    And within "10s" the relay subscription receives payloads
      """
      "user_id":61
      "user_id":63
      """
    # Confirmed output keeps the count independent of best-effort delivery to the observer.
    And within "30s" the observed broker receives exactly 130 messages
    And within "10s" DESCRIBE INGESTOR "mqtt_notifications" on the leader node contains
      """
      nervix_ingestor_transport_redeliveries_total: 0
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  # The listener lets the broker hold up to the client's own Receive Maximum of publishes in flight,
  # so one batch takes all 2,000 publishes and its acknowledgement requests a PUBACK for each. A
  # failed acknowledgement would drop the connection and count the batch's positions as transport
  # redeliveries.
  @mqtt_parallel_acknowledgement_of_a_wide_batch
  Scenario Outline: An MQTT ACK PARALLEL MAX 2000 ingestor acknowledges a batch of 2,000 publishes without blocking, and reads on
    Given MQTT is running
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus statements are executed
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
        CREATE IF NOT EXISTS PARAMETRIZER by_mqtt_notifications SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_mqtt_notifications;
        CREATE MQTT CLIENT mqtt_ingress
        CONFIG {
          'addr' = '{{mqtt_short_keepalive_addr}}',
          'client_id' = 'nervix-cucumber-ingestor-parallel-in-{{test_id}}'
        };
        CREATE MQTT TOPIC INGESTOR mqtt_notifications
        FROM mqtt_ingress TOPIC 'parallel_ack_{{test_id}}' SESSION PERSISTENT QOS 1 MODE ACK PARALLEL MAX 2000 BATCH TIMEOUT 10s ACK TIMEOUT 1m RETRY POLICY BACKOFF 100ms MAX 200ms
        ON QUIESCE DROP DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_mqtt_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        START;
      """
    Then within "10s" DESCRIBE INGESTOR "mqtt_notifications" on the leader node contains
      """
      ready: true
      """
    When 2000 JSON messages with user id 71 are rapidly published to "MQTT_QOS1" input "parallel_ack_{{test_id}}"
    Then within "60s" DESCRIBE DOMAIN section "input_output" metric "messages_total" "sent" relay "notifications" across physical nodes totals 2000
    When MQTT QoS 1 message is published to topic "parallel_ack_{{test_id}}"
      """
      {"user_id":72}
      """
    Then within "60s" DESCRIBE DOMAIN section "input_output" metric "messages_total" "sent" relay "notifications" across physical nodes totals 2001
    And within "10s" DESCRIBE INGESTOR "mqtt_notifications" on the leader node contains
      """
      nervix_ingestor_transport_redeliveries_total: 0
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  Scenario: MQTT ACK PARALLEL instances continue after a node is drained
    Given MQTT is running
    And runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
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
        CREATE IF NOT EXISTS PARAMETRIZER by_mqtt_notifications SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_mqtt_notifications;
        CREATE MQTT CLIENT mqtt_main
        CONFIG {
          'addr' = '{{mqtt_addr}}',
          'client_id' = 'nervix-cucumber-ingestor-ack-parallel-{{test_id}}-{{instance}}'
        };
        CREATE MQTT TOPIC INGESTOR mqtt_notifications
        FROM mqtt_main TOPIC 'notifications_ack_parallel_{{test_id}}' INSTANCES 2 SESSION PERSISTENT QOS 1 MODE ACK PARALLEL MAX 2 BATCH TIMEOUT 100ms ACK TIMEOUT 2s RETRY POLICY BACKOFF 100ms MAX 200ms
        ON QUIESCE DROP DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_mqtt_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE SUBSCRIPTION notifications_subscription TO notifications;
        START;
      """
    Then within "10s" DESCRIBE INGESTOR "mqtt_notifications" on the leader node contains
      """
      ready: true
      """
    When these Plexus commands are executed
      """
        DRAIN NODE node-1;
        SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "ingestor" "mqtt_notifications" is saved as placeholder "mqtt_owner"
    And within "10s" DESCRIBE INGESTOR "mqtt_notifications" on the leader node contains
      """
      ready: true
      """
    When 4 JSON messages with user id 46 are rapidly published to "MQTT_QOS1" input "notifications_ack_parallel_{{test_id}}"
    Then within "10s" the relay subscription receives payloads
      """
      "user_id":46
      "user_id":46
      "user_id":46
      "user_id":46
      """
    And the relay subscription does not receive a payload within "1s"

  @mqtt_quiesce_buffer_acknowledgement
  Scenario Outline: MQTT publishes a buffering quiesce retains are acknowledged and replayed on release
    Given MQTT is running
    And entity gate deadline is configured as "30s"
    And runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the entity gate for domain "{{domain}}" pauses after engagement
    When these Plexus commands are executed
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
        CREATE WIRE JSON CODEC notification_codec_v2
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
        CREATE IF NOT EXISTS SCHEMA user_id_branch ( user_id I64 );
        CREATE IF NOT EXISTS PARAMETRIZER by_mqtt_notifications SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_mqtt_notifications;
        CREATE MQTT CLIENT mqtt_main
        CONFIG {
          'addr' = '{{mqtt_addr}}',
          'client_id' = 'nervix-cucumber-ingestor-buffer-<mode_tag>-{{test_id}}'
        };
        CREATE MQTT TOPIC INGESTOR mqtt_notifications
        FROM mqtt_main TOPIC 'notifications_buffer_<mode_tag>_{{test_id}}' <mode>
        ON QUIESCE BUFFER MAX SIZE 1MiB ON OVERFLOW DROP OLDEST DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_mqtt_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE SUBSCRIPTION notifications_subscription TO notifications;
        START;
      """
    Then within "10s" DESCRIBE INGESTOR "mqtt_notifications" on the leader node contains
      """
      ready: true
      """
    When MQTT QoS 1 message is published to topic "notifications_buffer_<mode_tag>_{{test_id}}"
      """
      {"user_id":51}
      """
    Then the relay subscription receives a payload
      """
      "user_id":51
      """
    When these Plexus commands begin executing in the background
      """
      ALTER MQTT TOPIC INGESTOR mqtt_notifications SET DECODE USING notification_codec_v2;
      """
    Then the entity gate pause for domain "{{domain}}" is reached
    And within "5s" DESCRIBE INGESTOR "mqtt_notifications" on the leader node contains
      """
      quiesce state: entity hold
      """
    When MQTT QoS 1 message is published to topic "notifications_buffer_<mode_tag>_{{test_id}}"
      """
      {"user_id":52}
      """
    And MQTT QoS 1 message is published to topic "notifications_buffer_<mode_tag>_{{test_id}}"
      """
      {"user_id":53}
      """
    Then within "5s" DESCRIBE INGESTOR "mqtt_notifications" on the leader node contains
      """
      nervix_ingestor_quiesce_buffered_records: 2
      """
    When the entity gate pause for domain "{{domain}}" is released
    Then the background Plexus execution succeeds
    And within "10s" the relay subscription receives payloads
      """
      "user_id":52
      "user_id":53
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size | replica_count | mode_tag | mode                                                                                             |
      | 1            | 0             | noack    | SESSION CLEAN QOS 0 MODE NO ACK                                                                  |
      | 3            | 1             | noack    | SESSION CLEAN QOS 0 MODE NO ACK                                                                  |
      | 1            | 0             | ack      | SESSION PERSISTENT QOS 1 MODE ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 100ms MAX 200ms |
      | 3            | 1             | ack      | SESSION PERSISTENT QOS 1 MODE ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 100ms MAX 200ms |

  @mqtt_parallel_gather_at_quiesce @deloxide_stress
  Scenario Outline: MQTT ACK PARALLEL publishes a quiesce change meets half gathered reach the relay without waiting for the batch timeout
    Given MQTT is running
    And entity gate deadline is configured as "30s"
    And runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the entity gate for domain "{{domain}}" pauses after engagement
    When these Plexus commands are executed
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
      CREATE WIRE JSON CODEC notification_codec_v2
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE MQTT CLIENT mqtt_main
        CONFIG {
          'addr' = '{{mqtt_addr}}',
          'client_id' = 'nervix-cucumber-ingestor-gather-{{test_id}}'
        };
      CREATE MQTT TOPIC INGESTOR mqtt_gather
        FROM mqtt_main TOPIC 'gather_{{test_id}}' SESSION PERSISTENT QOS 1 MODE ACK PARALLEL MAX 8 BATCH TIMEOUT 10m ACK TIMEOUT 5s RETRY POLICY BACKOFF 100ms MAX 200ms
        ON QUIESCE BUFFER MAX SIZE 1MiB ON OVERFLOW DROP OLDEST DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION notifications_subscription TO notifications;
      START;
      """
    Then within "10s" DESCRIBE INGESTOR "mqtt_gather" on the leader node contains
      """
      ready: true
      """
    # Each batch holds up to eight publishes and waits up to ten minutes for the rest, so every read
    # below is still gathering when the hold engages or ends.
    When MQTT QoS 1 message is published to topic "gather_{{test_id}}"
      """
      {"user_id":1}
      """
    And MQTT QoS 1 message is published to topic "gather_{{test_id}}"
      """
      {"user_id":2}
      """
    And these Plexus commands begin executing in the background
      """
      ALTER MQTT TOPIC INGESTOR mqtt_gather SET DECODE USING notification_codec_v2;
      """
    Then the entity gate pause for domain "{{domain}}" is reached
    And within "5s" DESCRIBE INGESTOR "mqtt_gather" on the leader node contains
      """
      quiesce state: entity hold
      """
    When MQTT QoS 1 message is published to topic "gather_{{test_id}}"
      """
      {"user_id":3}
      """
    And MQTT QoS 1 message is published to topic "gather_{{test_id}}"
      """
      {"user_id":4}
      """
    And the entity gate pause for domain "{{domain}}" is released
    # The alteration restarts the source under its hold. The broker delivers a publish again to the
    # replacement when no PUBACK for it reached the broker before the stopping ingestor's connection
    # closed: delivery is at least once, and every publish arrives.
    Then within "30s" the relay subscription receives payloads
      """
      "user_id":1
      "user_id":2
      "user_id":3
      "user_id":4
      """
    And the background Plexus execution succeeds

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  @decode_rejection
  Scenario Outline: MQTT NO ACK drops a payload its codec refuses with its record and delivers the next one
    Given MQTT is running
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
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
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE MQTT CLIENT mqtt_main
        CONFIG {
          'addr' = '{{mqtt_addr}}',
          'client_id' = 'nervix-cucumber-ingestor-poison-{{test_id}}'
        };
      CREATE MQTT TOPIC INGESTOR mqtt_poison
        FROM mqtt_main TOPIC 'poison_{{test_id}}' SESSION CLEAN QOS 1 MODE NO ACK
        ON QUIESCE DROP DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION notifications_subscription TO notifications;
      START;
      """
    Then within "10s" DESCRIBE INGESTOR "mqtt_poison" on the leader node contains
      """
      ready: true
      """
    When these MQTT messages are rapidly published to topic "poison_{{test_id}}"
      """
      {"user_id":"one"}
      {"user_id":2}
      """
    Then within "30s" the relay subscription receives a payload
      """
      "user_id":2
      """
    And within "30s" the active session observes a server error containing
      """
      ingestor 'mqtt_poison' message error in domain '{{domain}}': decode rejection
      """
    And the last server error contains
      """
      codec 'notification_codec' refused the payload: codec 'notification_codec' failed to parse field 'user_id'
      """
    And the last server error reports the class "codec" of the ingestor "mqtt_poison"
    And within "30s" DESCRIBE INGESTOR "mqtt_poison" on the leader node contains
      """
      nervix_ingestor_decode_rejections_total: 1
      """
    And cluster observability metric "nervix_message_errors_total" with labels eventually totals 1 across the nodes that count it
      """
      domain="{{domain}}"
      node_kind="ingestor"
      node="mqtt_poison"
      class="codec"
      operation="decode"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # Oversized publishes exceed both the connection's receive window and the broker's in-flight
  # limit. Each one is consumed as an oversized payload, so the persistent session still delivers
  # the ordinary publish behind them.
  @mqtt_ingest_packet_bound
  Scenario Outline: An MQTT ingestor keeps consuming after oversized publishes exceed its session window
    Given MQTT is running
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus statements are executed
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
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE MQTT CLIENT mqtt_main
        CONFIG {
          'addr' = '{{mqtt_addr}}',
          'client_id' = 'nervix-cucumber-ingestor-bounded-{{test_id}}'
        };
      CREATE MQTT TOPIC INGESTOR mqtt_bounded
        FROM mqtt_main TOPIC 'bounded_{{test_id}}' SESSION PERSISTENT QOS 1
          MODE ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 100ms MAX 200ms
        ON QUIESCE DROP DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION notifications_subscription TO notifications;
      START;
      """
    Then within "10s" DESCRIBE INGESTOR "mqtt_bounded" on the leader node contains
      """
      ready: true
      """
    When 80 MQTT QoS 1 messages of 20480 bytes are published to topic "bounded_{{test_id}}"
    And MQTT QoS 1 message is published to topic "bounded_{{test_id}}"
      """
      {"user_id":7}
      """
    Then within "30s" the relay subscription receives a payload
      """
      "user_id":7
      """
    And within "30s" DESCRIBE INGESTOR "mqtt_bounded" on the leader node contains
      """
      nervix_ingestor_oversized_payloads_total: 80
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @mqtt_subscription_downgrade
  Scenario Outline: An MQTT ingestor refuses a broker grant below its declared QoS
    Given MQTT is running
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (user_id I64);
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (user_id integer);
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE MQTT CLIENT mqtt_capped CONFIG { 'addr' = '{{mqtt_qos<granted>_addr}}' };
      CREATE MQTT TOPIC INGESTOR mqtt_downgraded
        FROM mqtt_capped TOPIC 'downgraded_{{test_id}}' SESSION PERSISTENT QOS <requested> MODE <mode>
        ON QUIESCE <quiesce> DECODE USING notification_codec
        TO notifications INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION notifications_subscription TO notifications;
      START;
      """
    Then within "30s" DESCRIBE INGESTOR "mqtt_downgraded" on the leader node contains
      """
      the MQTT broker granted QOS <granted> below requested QOS <requested>
      """
    When MQTT QoS 2 message is published directly to broker topic "downgraded_{{test_id}}"
      """
      {"user_id":42}
      """
    Then the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size | requested | granted | mode                                                                                       | quiesce |
      | 1            | 1         | 0       | ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 100ms MAX 200ms                         | SUSPEND |
      | 3            | 1         | 0       | ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 100ms MAX 200ms                         | SUSPEND |
      | 1            | 2         | 0       | ACK PARALLEL MAX 2 BATCH TIMEOUT 100ms ACK TIMEOUT 5s RETRY POLICY BACKOFF 100ms MAX 200ms | SUSPEND |
      | 3            | 2         | 0       | ACK PARALLEL MAX 2 BATCH TIMEOUT 100ms ACK TIMEOUT 5s RETRY POLICY BACKOFF 100ms MAX 200ms | SUSPEND |
      | 1            | 2         | 1       | ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 100ms MAX 200ms                         | SUSPEND |
      | 3            | 2         | 1       | ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 100ms MAX 200ms                         | SUSPEND |
      | 1            | 1         | 0       | NO ACK                                                                                     | DROP    |
      | 3            | 1         | 0       | NO ACK                                                                                     | DROP    |
