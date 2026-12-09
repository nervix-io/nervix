Feature: Postgres emission
  @postgres_native_arrays
  Scenario Outline: Postgres stores native byte and float arrays and rejects only values it cannot hold
    Given Postgres is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And Postgres table "native_arrays_{{test_id}}" exists with columns "tenant text, id text, chunks bytea[], ratios double precision[], count bigint, stamps timestamptz[], bytes_hex text GENERATED ALWAYS AS (encode(chunks[1], 'hex') || ':' || encode(chunks[2], 'hex')) STORED"
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA reading (
        tenant STRING, id STRING, chunks <chunk_type>, ratio STRING,
        count STRING, stamps <stamp_type>
      );
      CREATE SCHEMA refusal (tenant STRING, id STRING, error_message STRING);
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT (
        tenant string, id string, chunks array, ratio string, count string, stamps array
      );
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading
        ENCODE chunks AS BASE64, stamps AS RFC3339;
      CREATE SCHEMA tenant_branch (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 32 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE RELAY refusals SCHEMA refusal PARAMETRIZED BY by_tenant;
      CREATE VHOST edge native-arrays-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT intake ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_source FROM intake MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TO readings INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE POSTGRES CLIENT postgres_client POOL SIZE MIN 1 MAX 4 CONFIG { 'addr' = '{{postgres_addr}}' };
      CREATE POSTGRES TABLE EMITTER to_pg FROM readings TO postgres_client TABLE 'native_arrays_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        VALUES {
          "tenant" = input.tenant, "id" = input.id, "chunks" = input.chunks,
          "ratios" = [input.ratio AS F64], "count" = input.count AS U64, "stamps" = input.stamps
        }
        BATCH MAX MESSAGES 10 MAX SIZE 1MiB FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON VALIDATION ERROR SEND TO refusals
          SET tenant = input.tenant, id = input.id, error_message = error.message
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION errors TO refusals;
      START;
      """
    When http payload is posted to host "native-arrays-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"alpha","id":"nan","chunks":["AP8=","3q2+7w=="],"ratio":"NaN","count":"9223372036854775807","stamps":[["2000-01-01T00:00:00.000001Z"],["1999-12-31T23:59:59.999999Z"]]}
      """
    And http payload is posted to host "native-arrays-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","id":"overflow","chunks":["AP8=","3q2+7w=="],"ratio":"1","count":"9223372036854775808","stamps":[["2000-01-01T00:00:00Z"]]}
      """
    And http payload is posted to host "native-arrays-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"alpha","id":"fine","chunks":["AP8=","3q2+7w=="],"ratio":"1","count":"1","stamps":[["2000-01-01T00:00:00.000000001Z"]]}
      """
    And http payload is posted to host "native-arrays-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","id":"infinity","chunks":["gAA=","YQ=="],"ratio":"inf","count":"7","stamps":[["2000-01-01T00:00:00Z"]]}
      """
    And http payload is posted to host "native-arrays-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"alpha","id":"finite","chunks":["YQ==",""],"ratio":"1.5","count":"5","stamps":[["2000-01-01T00:00:00Z"]]}
      """
    And http payload is posted to host "native-arrays-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","id":"uneven","chunks":["YQ==",""],"ratio":"2","count":"5","stamps":[["2000-01-01T00:00:00Z"],["2000-01-01T00:00:00Z","2000-01-02T00:00:00Z"]]}
      """
    Then the Postgres table "native_arrays_{{test_id}}" eventually holds exactly these rows of "tenant, id, bytes_hex, ratios, count, stamps"
      """
      alpha | nan | 00ff:deadbeef | {NaN} | 9223372036854775807 | {{"2000-01-01 00:00:00.000001+00"},{"1999-12-31 23:59:59.999999+00"}}
      alpha | finite | 61: | {1.5} | 5 | {{"2000-01-01 00:00:00+00"}}
      beta | infinity | 8000:61 | {Infinity} | 7 | {{"2000-01-01 00:00:00+00"}}
      """
    And within "20s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"beta"} | "id":"overflow" | "error_message":"POSTGRES VALUES key 'count' holds a U64 above the signed 64-bit maximum, which the store does not hold"
      key={"tenant":"alpha"} | "id":"fine" | "error_message":"POSTGRES VALUES key 'stamps' holds a DATETIME finer than whole microseconds, which the store does not hold"
      key={"tenant":"beta"} | "id":"uneven" | "error_message":"POSTGRES TABLE VALUES column 'stamps': Postgres arrays require equally long sublists at each level"
      """

    Examples:
      | cluster_size | chunk_type | stamp_type         |
      | 1            | VEC<BYTES> | VEC<VEC<DATETIME>> |
      | 3            | VEC<BYTES> | VEC<VEC<DATETIME>> |

  @postgres_native_arrays
  Scenario Outline: A Postgres list mapping starts writing after its column becomes an array
    Given Postgres is running
    And a <cluster_size> node nervix cluster is started
    And Postgres table "list_destination_{{test_id}}" exists with columns "seq bigint, items text"
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (seq I64);
      CREATE SCHEMA refusal (seq I64, detail STRING);
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE RELAY refusals SCHEMA refusal UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR events_in FROM SCHEMA event MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s
        RETRY POLICY BACKOFF 100ms MAX 1s ON QUIESCE SUSPEND TIMESTAMP NOW
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE POSTGRES CLIENT db POOL SIZE MIN 1 MAX 4 CONFIG { 'addr' = '{{postgres_addr}}' };
      CREATE POSTGRES TABLE EMITTER list_sink FROM events TO db TABLE 'list_destination_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        VALUES { "seq" = input.seq, "items" = [input.seq, 10] }
        BATCH MAX MESSAGES 10 MAX SIZE 1MiB FLUSH IMMEDIATE
        ON VALIDATION ERROR SEND TO refusals SET seq = input.seq, detail = error.message
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION errors TO refusals;
      START;
      """
    And client "publisher" is connected to the leader node
    When client "publisher" opens producer "events" on ingestor "events_in" expecting fields "seq I64"
    And producer "events" submits batch "wrong column" with rows
      | seq |
      | 1   |
    Then within "20s" the relay subscription receives exactly one payload for each fragment set
      """
      "seq":1 | "detail":"POSTGRES TABLE VALUES column 'items' requires a Postgres array column"
      """
    And the Postgres table eventually contains exactly 0 rows
    When Postgres changes column "items" of the table to type "bigint[]"
    And producer "events" submits batch "array column" with rows
      | seq |
      | 2   |
    Then batch "array column" completes
    And the Postgres table "list_destination_{{test_id}}" eventually holds exactly these rows of "seq, items"
      """
      2 | {2,10}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @domain_execution_time
  Scenario Outline: Postgres emitter inserts mapped rows from a relay
    Given MQTT is running
    And Postgres is running
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE PACED DOMAIN {{domain}} WITH PERIOD 100ms SKEW 100ms;
      """
    And Postgres table "Notifications_pg_out_{{test_id}}" exists in schema "Sales_{{test_id}}"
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
          'client_id' = 'nervix-cucumber-postgres-{{test_id}}'
        };
        CREATE MQTT TOPIC INGESTOR mqtt_notifications
        FROM mqtt_ingress TOPIC 'postgres_notifications_in_{{test_id}}' SESSION CLEAN QOS 0 MODE NO ACK
        ON QUIESCE DROP DECODE USING notification_codec
        TIMESTAMP NOW
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_mqtt_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON GENERAL ERROR LOG;
        CREATE POSTGRES CLIENT postgres_client
        POOL SIZE MIN 2 MAX 8
        CONFIG {
          'addr' = '{{postgres_addr}}'
        };
        CREATE POSTGRES TABLE EMITTER to_pg FROM notifications TO postgres_client TABLE 'Sales_{{test_id}}.Notifications_pg_out_{{test_id}}' MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s VALUES { "postgres_user_id" = input.user_id, "postgres_now" = NOW() AS STRING, "postgres_action" = CASE WHEN NOW() < ('2001-01-01T00:00:00Z' AS DATETIME) THEN LOWER(input.action) ELSE 'physical-time' END } BATCH MAX MESSAGES 2 MAX SIZE 1MiB
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON GENERAL ERROR LOG;
        CREATE SUBSCRIPTION notifications_subscription TO notifications;
        START AT '2000-01-01T00:00:00Z' TIME RATE 1.0;
      """
    And emitter "to_pg" enters stall mode
    Then within "10s" repeatedly publishing MQTT message to topic "postgres_notifications_in_{{test_id}}" yields a relay subscription payload
      """
      {"user_id":42,"action":"OPEN"}
      """
    And within "5s" DESCRIBE EMITTER "to_pg" on the leader node contains
      """
      transient error: fault injector stalled emitter publish
      """
    And the last command output contains
      """
      reconnect backoff:
      """
    And emitter "to_pg" leaves fault mode
    And the Postgres table eventually contains a row
      """
      {"postgres_user_id":42,"postgres_action":"open"}
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  Scenario Outline: Postgres emitter handles insert conflicts with <conflict_action>
    Given MQTT is running
    And Postgres is running
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Postgres table "notifications_pg_conflict_{{test_id}}" with primary key exists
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
          'client_id' = 'nervix-cucumber-postgres-conflict-{{test_id}}'
        };
        CREATE MQTT TOPIC INGESTOR mqtt_notifications
        FROM mqtt_ingress TOPIC 'postgres_conflict_notifications_in_{{test_id}}' SESSION CLEAN QOS 0 MODE NO ACK
        ON QUIESCE DROP DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_mqtt_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON GENERAL ERROR LOG;
        CREATE POSTGRES CLIENT postgres_client
        POOL SIZE MIN 2 MAX 8
        CONFIG {
          'addr' = '{{postgres_addr}}'
        };
        CREATE POSTGRES TABLE EMITTER to_pg FROM notifications TO postgres_client TABLE 'notifications_pg_conflict_{{test_id}}' MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s VALUES { "postgres_user_id" = input.user_id, "postgres_now" = NOW() AS STRING, "postgres_action" = LOWER(input.action) } ON CONFLICT <conflict_target> <conflict_action> BATCH MAX MESSAGES 2 MAX SIZE 1MiB
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON GENERAL ERROR LOG;
        CREATE SUBSCRIPTION notifications_subscription TO notifications;
        START;
      """
    Then within "10s" repeatedly publishing MQTT message to topic "postgres_conflict_notifications_in_{{test_id}}" yields a relay subscription payload
      """
      {"user_id":42,"action":"OPEN"}
      """
    And within "10s" repeatedly publishing MQTT message to topic "postgres_conflict_notifications_in_{{test_id}}" yields a relay subscription payload
      """
      {"user_id":42,"action":"CLOSE"}
      """
    And the Postgres table eventually contains a row
      """
      {"postgres_user_id":42,"postgres_action":"<expected_action>"}
      """

    Examples:
      | cluster_size | replica_count | conflict_target      | conflict_action | expected_action |
      | 1            | 0             | ("postgres_user_id") | DO UPDATE       | close           |
      | 3            | 0             | ("postgres_user_id") | DO UPDATE       | close           |
      | 3            | 1             | ("postgres_user_id") | DO UPDATE       | close           |
      | 1            | 0             | ("postgres_user_id") | DO NOTHING      | open            |
      | 3            | 0             | ("postgres_user_id") | DO NOTHING      | open            |
      | 3            | 1             | ("postgres_user_id") | DO NOTHING      | open            |
      | 1            | 0             |                      | DO NOTHING      | open            |
      | 3            | 0             |                      | DO NOTHING      | open            |

  @database_emitter_modes @poison_isolation
  Scenario Outline: Postgres poison isolation delivers healthy rows and routes only the rejected record
    Given MQTT is running
    And Postgres is running
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Postgres table "poison_pg_{{test_id}}" rejecting poison actions exists
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (
        user_id I64,
        action STRING
      );
      CREATE SCHEMA emitter_error (
        error_class STRING,
        error_node STRING,
        error_node_kind STRING,
        external_code STRING OPTIONAL,
        error_message STRING,
        source_user_id I64,
        source_action STRING
      );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer,
        action string
      );
      CREATE WIRE JSON CODEC notification_codec
      FROM WIRE SCHEMA notification_wire
      TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE RELAY emitter_errors SCHEMA emitter_error UNPARAMETRIZED;
      CREATE MQTT CLIENT mqtt_ingress
      CONFIG {
        'addr' = '{{mqtt_addr}}',
        'client_id' = 'nervix-cucumber-postgres-poison-{{test_id}}'
      };
      CREATE MQTT TOPIC INGESTOR mqtt_notifications
      FROM mqtt_ingress TOPIC 'postgres_poison_in_{{test_id}}' SESSION CLEAN QOS 0 MODE NO ACK
      ON QUIESCE DROP DECODE USING notification_codec
      TO notifications
      INHERIT ALL
      UNPARAMETRIZED
      FLUSH EACH 100ms MAX BATCH SIZE 1MiB
      ON GENERAL ERROR LOG;
      CREATE POSTGRES CLIENT postgres_client
      POOL SIZE MIN 2 MAX 8
      CONFIG {
        'addr' = '{{postgres_addr}}'
      };
      CREATE POSTGRES TABLE EMITTER to_pg
      FROM notifications
      TO postgres_client TABLE 'poison_pg_{{test_id}}'
      MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s VALUES {
        "postgres_user_id" = input.user_id,
        "postgres_now" = NOW() AS STRING,
        "postgres_action" = LOWER(input.action)
      } BATCH MAX MESSAGES 10 MAX SIZE 1MiB
      FLUSH EACH 2s MAX BATCH SIZE 1MiB
      ON ANY ERROR SEND TO emitter_errors
      SET error_class = error.class,
          error_node = error.node,
          error_node_kind = error.node_kind,
          external_code = error.external_code,
          error_message = error.message,
          source_user_id = input.user_id,
          source_action = input.action
      ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION emitter_errors_subscription TO emitter_errors;
      START;
      """
    When these MQTT messages are rapidly published to topic "postgres_poison_in_{{test_id}}"
      """
      {"user_id":1,"action":"HEALTHY_A"}
      {"user_id":2,"action":"POISON"}
      {"user_id":3,"action":"HEALTHY_B"}
      """
    Then within "10s" the relay subscription receives exactly one payload for each fragment set
      """
      "error_class":"refused" | "error_node":"to_pg" | "error_node_kind":"emitter" | "external_code":"23514" | "error_message":"POSTGRES rejected record with SQLSTATE 23514" | "source_user_id":2 | "source_action":"POISON"
      """
    And the relay subscription does not receive a payload within "1s"
    And the Postgres table eventually holds exactly these rows
      """
      {"postgres_user_id":1,"postgres_action":"healthy_a"}
      {"postgres_user_id":3,"postgres_action":"healthy_b"}
      """
    And cluster observability metric "nervix_message_errors_total" with labels eventually totals 1 across the nodes that count it
      """
      domain="{{domain}}"
      node_kind="emitter"
      node="to_pg"
      class="refused"
      operation="publish"
      """
    # A write carrying only the poison row is refused as a whole, which already names its row.
    When these MQTT messages are rapidly published to topic "postgres_poison_in_{{test_id}}"
      """
      {"user_id":4,"action":"POISON"}
      """
    Then within "10s" the relay subscription receives exactly one payload for each fragment set
      """
      "error_class":"refused" | "error_node":"to_pg" | "error_node_kind":"emitter" | "external_code":"23514" | "error_message":"POSTGRES rejected record with SQLSTATE 23514" | "source_user_id":4 | "source_action":"POISON"
      """
    And the relay subscription does not receive a payload within "1s"
    And the Postgres table eventually holds exactly these rows
      """
      {"postgres_user_id":1,"postgres_action":"healthy_a"}
      {"postgres_user_id":3,"postgres_action":"healthy_b"}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # Every user of a named client on one node borrows from the same pool, so this scenario is
  # one-node by construction: the pool of one connection is what the three emitters share.
  # The first writer holds the only connection behind a table lock while the poison write queues
  # for it, then a second blocked writer queues behind the poison write. Once the first lock is
  # released, the poison write must finish on the connection it receives, isolating the rejected
  # row there, before the second writer can take that connection and block on its own lock.
  @database_emitter_modes @poison_isolation_shared_pool
  Scenario: A Postgres write isolates its rejected row on the connection it borrowed while others queue for the pool
    Given Postgres is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a 1 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Postgres table "first_held_{{test_id}}" exists
    And Postgres table "second_held_{{test_id}}" exists
    And Postgres table "poison_pg_{{test_id}}" rejecting poison actions exists
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification ( user_id I64, action STRING );
      CREATE SCHEMA emitter_error (
        error_code STRING,
        error_message STRING,
        source_user_id I64,
        source_action STRING
      );
      CREATE JAQ JSON CODEC notification_codec TO SCHEMA notification
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE RELAY first_notifications SCHEMA notification UNPARAMETRIZED;
      CREATE RELAY second_notifications SCHEMA notification UNPARAMETRIZED;
      CREATE RELAY emitter_errors SCHEMA emitter_error UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT poison_ingress ON edge PATH '/poison';
      CREATE HTTP ENDPOINT first_ingress ON edge PATH '/first';
      CREATE HTTP ENDPOINT second_ingress ON edge PATH '/second';
      CREATE HTTP ENDPOINT INGESTOR http_poison
        FROM poison_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO notifications INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE HTTP ENDPOINT INGESTOR http_first
        FROM first_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO first_notifications INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE HTTP ENDPOINT INGESTOR http_second
        FROM second_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO second_notifications INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE POSTGRES CLIENT postgres_shared
        POOL SIZE MIN 1 MAX 1
        CONFIG {
          'addr' = '{{postgres_addr}}'
        };
      CREATE POSTGRES TABLE EMITTER to_pg FROM notifications
        TO postgres_shared TABLE 'poison_pg_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s VALUES { "postgres_user_id" = input.user_id, "postgres_now" = NOW() AS STRING, "postgres_action" = LOWER(input.action) } BATCH MAX MESSAGES 10 MAX SIZE 1MiB
        FLUSH IMMEDIATE
        ON ANY ERROR SEND TO emitter_errors
        SET error_code = error.class,
            error_message = error.message,
            source_user_id = input.user_id,
            source_action = input.action
        ON GENERAL ERROR LOG;
      CREATE POSTGRES TABLE EMITTER first_writer FROM first_notifications
        TO postgres_shared TABLE 'first_held_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s VALUES { "postgres_user_id" = input.user_id, "postgres_now" = NOW() AS STRING, "postgres_action" = LOWER(input.action) } BATCH MAX MESSAGES 10 MAX SIZE 1MiB
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE POSTGRES TABLE EMITTER second_writer FROM second_notifications
        TO postgres_shared TABLE 'second_held_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s VALUES { "postgres_user_id" = input.user_id, "postgres_now" = NOW() AS STRING, "postgres_action" = LOWER(input.action) } BATCH MAX MESSAGES 10 MAX SIZE 1MiB
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION emitter_errors_subscription TO emitter_errors;
      START;
      """
    Then node "node-1" eventually accepts http traffic for host "http-{{test_id}}.example.com" path "/first"
      """
      [{"user_id":9,"action":"WARMUP"}]
      """
    And the Postgres table "first_held_{{test_id}}" eventually holds exactly these rows
      """
      {"postgres_user_id":9,"postgres_action":"warmup"}
      """
    Given Postgres table "first_held_{{test_id}}" is locked against inserts
    And Postgres table "second_held_{{test_id}}" is locked against inserts
    When http payload is posted to host "http-{{test_id}}.example.com" path "/first"
      """
      [{"user_id":10,"action":"FIRST"}]
      """
    Then Postgres eventually reports an insert into table "first_held_{{test_id}}" waiting for its lock
    When http payload is posted to host "http-{{test_id}}.example.com" path "/poison"
      """
      [{"user_id":1,"action":"HEALTHY_A"},{"user_id":2,"action":"POISON"},{"user_id":3,"action":"HEALTHY_B"}]
      """
    Then within "30s" DESCRIBE EMITTER "to_pg" on the leader node contains
      """
      waiting for a connection from client 'postgres_shared'
      """
    When http payload is posted to host "http-{{test_id}}.example.com" path "/second"
      """
      [{"user_id":20,"action":"SECOND"}]
      """
    Then within "30s" DESCRIBE EMITTER "second_writer" on the leader node contains
      """
      waiting for a connection from client 'postgres_shared'
      """
    When the lock on Postgres table "first_held_{{test_id}}" is released
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "error_code":"refused" | "error_message":"POSTGRES rejected record with SQLSTATE 23514" | "source_user_id":2 | "source_action":"POISON"
      """
    And the Postgres table "poison_pg_{{test_id}}" eventually holds exactly these rows
      """
      {"postgres_user_id":1,"postgres_action":"healthy_a"}
      {"postgres_user_id":3,"postgres_action":"healthy_b"}
      """
    And the Postgres table "first_held_{{test_id}}" eventually holds exactly these rows
      """
      {"postgres_user_id":9,"postgres_action":"warmup"}
      {"postgres_user_id":10,"postgres_action":"first"}
      """
    When the lock on Postgres table "second_held_{{test_id}}" is released
    Then the Postgres table "second_held_{{test_id}}" eventually holds exactly these rows
      """
      {"postgres_user_id":20,"postgres_action":"second"}
      """
    And the relay subscription does not receive a payload within "1s"

  @database_emitter_modes @values_error_isolation
  Scenario Outline: Postgres VALUES errors reject only the affected record
    Given MQTT is running
    And Postgres is running
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Postgres table "values_error_pg_{{test_id}}" exists
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (
        user_id I64,
        denominator I64,
        action STRING
      );
      CREATE SCHEMA emitter_error (
        error_code STRING,
        error_operation STRING,
        source_user_id I64
      );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer,
        denominator integer,
        action string
      );
      CREATE WIRE JSON CODEC notification_codec
      FROM WIRE SCHEMA notification_wire
      TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE RELAY emitter_errors SCHEMA emitter_error UNPARAMETRIZED;
      CREATE MQTT CLIENT mqtt_ingress
      CONFIG {
        'addr' = '{{mqtt_addr}}',
        'client_id' = 'nervix-cucumber-postgres-values-error-{{test_id}}'
      };
      CREATE MQTT TOPIC INGESTOR mqtt_notifications
      FROM mqtt_ingress TOPIC 'postgres_values_error_in_{{test_id}}' SESSION CLEAN QOS 0 MODE NO ACK
      ON QUIESCE DROP DECODE USING notification_codec
      TO notifications
      INHERIT ALL
      UNPARAMETRIZED
      FLUSH EACH 100ms MAX BATCH SIZE 1MiB
      ON GENERAL ERROR LOG;
      CREATE POSTGRES CLIENT postgres_client
      POOL SIZE MIN 2 MAX 8
      CONFIG {
        'addr' = '{{postgres_addr}}'
      };
      CREATE POSTGRES TABLE EMITTER to_pg
      FROM notifications
      TO postgres_client TABLE 'values_error_pg_{{test_id}}'
      MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s VALUES {
        "postgres_user_id" = input.user_id / input.denominator,
        "postgres_now" = NOW() AS STRING,
        "postgres_action" = LOWER(input.action)
      } BATCH MAX MESSAGES 10 MAX SIZE 1MiB
      FLUSH EACH 2s MAX BATCH SIZE 1MiB
      ON ANY ERROR SEND TO emitter_errors
      SET error_code = error.class,
          error_operation = error.operation,
          source_user_id = input.user_id
      ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION emitter_errors_subscription TO emitter_errors;
      START;
      """
    When these MQTT messages are rapidly published to topic "postgres_values_error_in_{{test_id}}"
      """
      {"user_id":10,"denominator":2,"action":"HEALTHY_A"}
      {"user_id":11,"denominator":0,"action":"POISON"}
      {"user_id":12,"denominator":3,"action":"HEALTHY_B"}
      """
    Then within "10s" the relay subscription receives a payload
      """
      "error_code":"evaluation","error_operation":"values","source_user_id":11
      """
    And the relay subscription does not receive a payload within "1s"
    And the Postgres table eventually contains a row
      """
      {"postgres_user_id":5,"postgres_action":"healthy_a"}
      """
    And the Postgres table eventually contains a row
      """
      {"postgres_user_id":4,"postgres_action":"healthy_b"}
      """
    And the Postgres table eventually contains exactly 2 rows

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @database_emitter_modes @max_batch @postgres_max_batch
  Scenario Outline: Postgres BATCH MAX MESSAGES splits one oversized flush into multiple inserts
    Given MQTT is running
    And Postgres is running
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Postgres table "batch_pg_{{test_id}}" recording insert statement sizes exists
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification ( user_id I64 );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC notification_codec
      FROM WIRE SCHEMA notification_wire
      TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE MQTT CLIENT mqtt_ingress CONFIG {
        'addr' = '{{mqtt_addr}}',
        'client_id' = 'nervix-cucumber-postgres-batch-{{test_id}}'
      };
      CREATE MQTT TOPIC INGESTOR mqtt_notifications
      FROM mqtt_ingress TOPIC 'postgres_batch_in_{{test_id}}' SESSION CLEAN QOS 0 MODE NO ACK
      ON QUIESCE DROP DECODE USING notification_codec
      TO notifications
      INHERIT ALL
      UNPARAMETRIZED
      FLUSH EACH 100ms MAX BATCH SIZE 1MiB
      ON GENERAL ERROR LOG;
      CREATE POSTGRES CLIENT postgres_client POOL SIZE MIN 2 MAX 8 CONFIG {
        'addr' = '{{postgres_addr}}'
      };
      CREATE POSTGRES TABLE EMITTER to_pg
      FROM notifications
      TO postgres_client TABLE 'batch_pg_{{test_id}}'
      MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s VALUES { "postgres_user_id" = input.user_id } BATCH MAX MESSAGES 2 MAX SIZE 1MiB
      FLUSH EACH 2s MAX BATCH SIZE 1MiB
      ON GENERAL ERROR LOG;
      START;
      """
    When 5 JSON messages with user id 42 are rapidly published to "MQTT" input "postgres_batch_in_{{test_id}}"
    Then the Postgres table eventually contains 5 rows across at least 3 inserts of at most 2 rows

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
