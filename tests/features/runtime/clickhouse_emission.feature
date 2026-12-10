Feature: ClickHouse emission
  Scenario Outline: ClickHouse stores binary lists, non-finite floats, large integers and timestamps exactly
    Given ClickHouse is running
    And a <cluster_size> node nervix cluster is started
    And ClickHouse table "binary_values_{{test_id}}" exists with columns "sample UInt64, chunks Array(String), ratio Float64, sampled_at DateTime64(3, 'UTC'), bytes_hex String ALIAS arrayStringConcat(arrayMap(x -> lower(hex(x)), chunks), ':'), millis Int64 ALIAS toUnixTimestamp64Milli(sampled_at)"
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA reading (sample STRING, chunks <chunk_type>, ratio STRING, sampled_at DATETIME);
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT (
        sample string, chunks array, ratio string, sampled_at string
      );
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading
        ENCODE chunks AS BASE64, sampled_at AS RFC3339;
      CREATE RELAY readings SCHEMA reading UNPARAMETRIZED;
      CREATE VHOST edge binary-values-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT intake ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_source FROM intake MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TO readings INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE CLICKHOUSE CLIENT db CONFIG {
        'addr' = '{{clickhouse_addr}}', 'user' = 'default', 'password' = 'nervix', 'timeout_ms' = '5000'
      };
      CREATE CLICKHOUSE TABLE EMITTER readings_out FROM readings TO db TABLE 'binary_values_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ON LOST IN FLIGHT RESEND
        VALUES {
          "sample" = input.sample AS U64, "chunks" = input.chunks,
          "ratio" = input.ratio AS F64, "sampled_at" = input.sampled_at
        }
        BATCH MAX MESSAGES 10 MAX SIZE 1MiB FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    When http payload is posted to host "binary-values-{{test_id}}.example.com" path "/readings"
      """
      {"sample":"18446744073709551615","chunks":["AP8=","3q2+7w=="],"ratio":"NaN","sampled_at":"2000-01-01T00:00:00.123Z"}
      """
    And http payload is posted to host "binary-values-{{test_id}}.example.com" path "/readings"
      """
      {"sample":"9223372036854775808","chunks":["gAA=","YQ=="],"ratio":"inf","sampled_at":"2000-01-01T00:00:00.456Z"}
      """
    And http payload is posted to host "binary-values-{{test_id}}.example.com" path "/readings"
      """
      {"sample":"7","chunks":["/w==",""],"ratio":"-inf","sampled_at":"1999-12-31T23:59:59.999Z"}
      """
    Then the ClickHouse table "binary_values_{{test_id}}" eventually holds exactly these rows of "sample, bytes_hex, ratio, millis"
      """
      18446744073709551615 | 00ff:deadbeef | nan | 946684800123
      9223372036854775808 | 8000:61 | inf | 946684800456
      7 | ff: | -inf | 946684799999
      """

    Examples:
      | cluster_size | chunk_type |
      | 1            | VEC<BYTES> |
      | 3            | VEC<BYTES> |

  Scenario Outline: ClickHouse writes after the server closes idle connections
    Given MQTT is running
    And ClickHouse is running
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And ClickHouse table "idle_ch_{{test_id}}" exists
    When these Plexus commands are executed
      """
      CREATE SCHEMA event (user_id I64, action STRING);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (user_id integer, action string);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE MQTT CLIENT ingress CONFIG {
        'addr' = '{{mqtt_addr}}', 'client_id' = 'clickhouse-idle-{{test_id}}'
      };
      CREATE MQTT TOPIC INGESTOR incoming FROM ingress TOPIC 'clickhouse_idle_{{test_id}}'
        SESSION CLEAN QOS 0 MODE NO ACK ON QUIESCE DROP DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE CLICKHOUSE CLIENT outgoing CONFIG {
        'addr' = '{{clickhouse_addr}}', 'user' = 'default', 'password' = 'nervix',
        'timeout_ms' = '5000', 'tcp_keepalive_ms' = '30000', 'pool_idle_timeout_ms' = '100'
      };
      CREATE CLICKHOUSE TABLE EMITTER to_ch FROM events TO outgoing TABLE 'idle_ch_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ON LOST IN FLIGHT RESEND
        VALUES { 'clickhouse_user_id' = input.user_id, 'clickhouse_action' = input.action,
          'clickhouse_now' = 'connection-policy' }
        BATCH MAX MESSAGES 10 MAX SIZE 1MiB FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    And MQTT message is published to topic "clickhouse_idle_{{test_id}}"
      """
      {"user_id":41,"action":"first"}
      """
    Then the ClickHouse table eventually contains a row
      """
      {"clickhouse_user_id":41,"clickhouse_action":"first"}
      """
    When the ClickHouse server's idle connection timeout has elapsed
    And MQTT message is published to topic "clickhouse_idle_{{test_id}}"
      """
      {"user_id":42,"action":"after-idle"}
      """
    Then the ClickHouse table eventually contains a row
      """
      {"clickhouse_user_id":42,"clickhouse_action":"after-idle"}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @domain_execution_time
  Scenario Outline: ClickHouse emitter inserts mapped rows from a relay
    Given MQTT is running
    And ClickHouse is running
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE PACED DOMAIN {{domain}} WITH PERIOD 100ms SKEW 100ms;
      """
    And ClickHouse table "notifications_out_{{test_id}}" exists
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (
        user_id I64,
        action STRING
      );
        CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer,
        action string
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
          'client_id' = 'nervix-cucumber-ingress-{{test_id}}'
        };
        CREATE MQTT TOPIC INGESTOR mqtt_notifications
        FROM mqtt_ingress TOPIC 'notifications_in_{{test_id}}' SESSION CLEAN QOS 0 MODE NO ACK
        ON QUIESCE DROP DECODE USING notification_codec
        TIMESTAMP NOW
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_mqtt_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON GENERAL ERROR LOG;
        CREATE CLICKHOUSE CLIENT clickhouse_client
        CONFIG {
          'addr' = '{{clickhouse_addr}}',
          'user' = 'default',
          'password' = 'nervix',
          'timeout_ms' = '5000'
        };
        CREATE CLICKHOUSE TABLE EMITTER to_ch FROM notifications TO clickhouse_client TABLE 'notifications_out_{{test_id}}' MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s ON LOST IN FLIGHT RESEND VALUES { "clickhouse_user_id" = input.user_id, "clickhouse_now" = NOW() AS STRING, "clickhouse_action" = CASE WHEN NOW() < ('2001-01-01T00:00:00Z' AS DATETIME) THEN LOWER(input.action) ELSE 'physical-time' END } BATCH MAX MESSAGES 500 MAX SIZE 1MiB
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON GENERAL ERROR LOG;
        START AT '2000-01-01T00:00:00Z' TIME RATE 1.0;
      """
    And emitter "to_ch" enters stall mode
    And MQTT message is published to topic "notifications_in_{{test_id}}"
      """
      {"user_id":42,"action":"OPEN"}
      """
    Then within "5s" DESCRIBE EMITTER "to_ch" on the leader node contains
      """
      transient error: fault injector stalled emitter publish
      """
    And the last command output contains
      """
      reconnect backoff:
      """
    And emitter "to_ch" leaves fault mode
    Then the ClickHouse table eventually contains a row
      """
      {"clickhouse_user_id":42,"clickhouse_action":"open"}
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  @database_emitter_modes @max_batch
  Scenario Outline: ClickHouse BATCH MAX MESSAGES splits one oversized flush into multiple inserts
    Given MQTT is running
    And ClickHouse is running
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And ClickHouse MergeTree table "batch_ch_{{test_id}}" with merges stopped exists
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
      CREATE MQTT CLIENT mqtt_ingress
      CONFIG {
        'addr' = '{{mqtt_addr}}',
        'client_id' = 'nervix-cucumber-clickhouse-batch-{{test_id}}'
      };
      CREATE MQTT TOPIC INGESTOR mqtt_notifications
      FROM mqtt_ingress TOPIC 'clickhouse_batch_in_{{test_id}}' SESSION CLEAN QOS 0 MODE NO ACK
      ON QUIESCE DROP DECODE USING notification_codec
      TO notifications
      INHERIT ALL
      UNPARAMETRIZED
      FLUSH EACH 100ms MAX BATCH SIZE 1MiB
      ON GENERAL ERROR LOG;
      CREATE CLICKHOUSE CLIENT clickhouse_client
      CONFIG {
        'addr' = '{{clickhouse_addr}}',
        'user' = 'default',
        'password' = 'nervix',
        'timeout_ms' = '5000'
      };
      CREATE CLICKHOUSE TABLE EMITTER to_ch
      FROM notifications
      TO clickhouse_client TABLE 'batch_ch_{{test_id}}'
      MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ON LOST IN FLIGHT RESEND VALUES { "clickhouse_user_id" = input.user_id } BATCH MAX MESSAGES 2 MAX SIZE 1MiB
      FLUSH EACH 2s MAX BATCH SIZE 1MiB
      ON GENERAL ERROR LOG;
      START;
      """
    When 5 JSON messages with user id 42 are rapidly published to "MQTT" input "clickhouse_batch_in_{{test_id}}"
    Then the ClickHouse table eventually contains 5 rows in at least 3 parts

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
