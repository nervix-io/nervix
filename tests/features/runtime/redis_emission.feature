Feature: Redis emission
  @retained_task_handles
  Scenario Outline: Redis emitter publishes JSON payloads from a relay
    Given Redis is running
    And MQTT is running
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Redis channel "<channel>_{{test_id}}" is observed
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
          'client_id' = 'nervix-cucumber-ingress-{{test_id}}'
        };
        CREATE MQTT TOPIC INGESTOR mqtt_notifications
        FROM mqtt_ingress TOPIC 'notifications_in_{{test_id}}' SESSION CLEAN QOS 0 MODE NO ACK
        ON QUIESCE DROP DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_mqtt_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON GENERAL ERROR LOG;
        CREATE REDIS CLIENT redis_main
        POOL SIZE MIN 1 MAX 4
        CONFIG {
          'addr' = '{{redis_addr}}'
        };
        CREATE REDIS PUBSUB EMITTER redis_notifications FROM notifications TO redis_main CHANNEL '<channel>_{{test_id}}' MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING notification_codec
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON GENERAL ERROR LOG;
        START;
      """
    And emitter "redis_notifications" enters stall mode
    And MQTT message is published to topic "notifications_in_{{test_id}}"
      """
      {"user_id":42}
      """
    Then within "5s" DESCRIBE EMITTER "redis_notifications" on the leader node contains
      """
      transient error: fault injector stalled emitter publish
      """
    And the last command output contains
      """
      reconnect backoff:
      """
    And emitter "redis_notifications" leaves fault mode
    Then the observed broker receives a payload
      """
      {"user_id":42}
      """

    Examples:
      | cluster_size | replica_count | channel           |
      | 1            | 0             | notifications_out |
      | 3            | 0             | notifications_out |
      | 3            | 1             | notifications_out |
      | 1            | 0             | Orders:EU/*       |
      | 3            | 0             | Orders:EU/*       |

  @redis_publish_refusal @redis_outcome
  Scenario Outline: A Redis emitter without channel permission reports misconfiguration and keeps the server's error prefix if it gives up
    Given Redis is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And a Redis user that may publish to no channel connects at placeholder "refused_redis_addr"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64 );
      CREATE SCHEMA failed_event (
        seq I64,
        error_code STRING,
        operation STRING,
        external_code STRING OPTIONAL
      );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( seq integer );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE RELAY failed_events SCHEMA failed_event UNPARAMETRIZED;
      CREATE VHOST edge redis-refusal-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT events_endpoint ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR http_events
        FROM events_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING ingest_codec
        TO events
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE REDIS CLIENT redis_main POOL SIZE MIN 0 MAX 1 CONFIG {
        'addr' = '{{refused_redis_addr}}'
      };
      CREATE REDIS PUBSUB EMITTER refused FROM events
        TO redis_main CHANNEL 'refused_{{test_id}}'
          MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 500ms GIVE UP AFTER 2s
          ENCODE USING event_codec
        INHERIT ALL
        FLUSH IMMEDIATE
        ON ANY ERROR SEND TO failed_events
          SET seq = input.seq,
              error_code = error.class,
              operation = error.operation,
              external_code = error.external_code
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION failed_events_subscription TO failed_events;
      START;
      """
    And http payload is posted to host "redis-refusal-{{test_id}}.example.com" path "/events"
      """
      [{"seq":1}]
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "seq":1 | "error_code":"unavailable" | "operation":"publish" | "external_code":"NOPERM"
      """
    And within "30s" DESCRIBE EMITTER "refused" on the leader node contains
      """
      owner:
      """
    And the last command output owner is saved as placeholder "redis_emitter_owner"
    And node "{{redis_emitter_owner}}" observability metric "nervix_emitter_publish_attempts_total" with labels eventually reaches at least 1
      """
      emitter="refused"
      connector="REDIS"
      entity="PUBSUB"
      operation="publish"
      outcome="misconfigured"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @redis_outcome
  Scenario Outline: A Redis emitter with a pool minimum of <pool_min> reports a refused login as misconfigured
    Given Redis is running
    And a Redis login with the wrong password is saved as placeholder "wrong_redis_addr"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( seq integer );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge redis-login-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT events_endpoint ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR http_events
        FROM events_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING ingest_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE REDIS CLIENT redis_main POOL SIZE MIN <pool_min> MAX 1 CONFIG {
        'addr' = '{{wrong_redis_addr}}',
        'connect_timeout_ms' = '1000'
      };
      CREATE REDIS PUBSUB EMITTER refused FROM events
        TO redis_main CHANNEL 'login_{{test_id}}'
          MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 2s ENCODE USING event_codec
        INHERIT ALL FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      START;
      """
    And http payload is posted to host "redis-login-{{test_id}}.example.com" path "/events"
      """
      [{"seq":1}]
      """
    Then within "20s" DESCRIBE EMITTER "refused" on the leader node contains
      """
      misconfigured: "WRONGPASS": invalid username-password pair or user is disabled.
      """
    And the last command output contains
      """
      reconnect backoff: 2s
      """

    Examples:
      | cluster_size | pool_min |
      | 1            | 0        |
      | 3            | 0        |
      | 1            | 1        |
      | 3            | 1        |

  @redis_outcome
  Scenario Outline: Nervix routes a row over the Redis bulk limit to the error relay and publishes the next row
    Given Redis with a one-MiB bulk limit is running
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Redis channel "bulk_{{test_id}}" is observed on Redis with a one-MiB bulk limit
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64, note STRING );
      CREATE SCHEMA failed_event ( seq I64, error_code STRING, external_code STRING OPTIONAL );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( seq integer, note string );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE RELAY failed_events SCHEMA failed_event UNPARAMETRIZED;
      CREATE VHOST edge redis-bulk-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT events_endpoint ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR http_events
        FROM events_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 8MiB RESPOND IMMEDIATE DECODE USING ingest_codec
        TO events INHERIT ALL
        SET note = CASE WHEN message.seq = 1 THEN repeat('x', 1048576) ELSE message.note END
        UNPARAMETRIZED FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE REDIS CLIENT redis_main POOL SIZE MIN 0 MAX 1 CONFIG {
        'addr' = '{{redis_small_bulk_limit_addr}}'
      };
      CREATE REDIS PUBSUB EMITTER published FROM events
        TO redis_main CHANNEL 'bulk_{{test_id}}'
          MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 2s ENCODE USING event_codec
        INHERIT ALL FLUSH IMMEDIATE
        ON ANY ERROR SEND TO failed_events
          SET seq = input.seq, error_code = error.class, external_code = error.external_code
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION failed_events_subscription TO failed_events;
      START;
      """
    And http payload is posted to host "redis-bulk-{{test_id}}.example.com" path "/events"
      """
      [{"seq":1,"note":""},{"seq":2,"note":"small"}]
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "seq":1 | "error_code":"destination_limit" | "external_code":"ERR"
      """
    And the observed broker receives a payload
      """
      {"seq":2,"note":"small"}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @redis_outcome @redis_refused_connection
  Scenario Outline: A Redis emitter with a pool minimum of <pool_min> refused for its <refusal> stays misconfigured and opens few connections
    Given a Redis client refused for its "<refusal>" connects at placeholder "refused_redis_addr"
    And a stallable endpoint "counted_redis_addr" stands in front of "refused_redis_addr"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64 );
      CREATE SCHEMA failed_event (
        seq I64,
        error_code STRING,
        external_code STRING OPTIONAL
      );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( seq integer );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE RELAY failed_events SCHEMA failed_event UNPARAMETRIZED;
      CREATE VHOST edge redis-connect-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT events_endpoint ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR http_events
        FROM events_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING ingest_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE REDIS CLIENT redis_main POOL SIZE MIN <pool_min> MAX 2 CONFIG {
        'addr' = '{{counted_redis_addr}}',
        'connect_timeout_ms' = '1000'
      };
      CREATE REDIS PUBSUB EMITTER refused FROM events
        TO redis_main CHANNEL 'connect_{{test_id}}'
          MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 500ms GIVE UP AFTER 6s
          ENCODE USING event_codec
        INHERIT ALL FLUSH IMMEDIATE
        ON ANY ERROR SEND TO failed_events
          SET seq = input.seq,
              error_code = error.class,
              external_code = error.external_code
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION failed_events_subscription TO failed_events;
      START;
      """
    And http payload is posted to host "redis-connect-{{test_id}}.example.com" path "/events"
      """
      [{"seq":1}]
      """
    Then within "20s" DESCRIBE EMITTER "refused" on the leader node contains
      """
      misconfigured: <failure>
      """
    And the last command output contains
      """
      reconnect backoff: 500ms
      """
    And within "30s" the relay subscription receives payloads containing all fragments
      """
      "seq":1 | "error_code":"unavailable" | "external_code":"<external_code>"
      """
    And cluster observability metric "nervix_emitter_publish_attempts_total" with labels eventually totals 0
      """
      emitter="refused"
      connector="REDIS"
      entity="PUBSUB"
      operation="publish"
      outcome="transient"
      """
    And the stallable endpoint "counted_redis_addr" accepts no connection beyond 100 within "1s"

    Examples:
      | refusal           | pool_min | cluster_size | external_code | failure                            |
      | missing password  | 0        | 1            | NOAUTH        | "NOAUTH": Authentication required. |
      | missing password  | 0        | 3            | NOAUTH        | "NOAUTH": Authentication required. |
      | missing password  | 1        | 1            | NOAUTH        | "NOAUTH": Authentication required. |
      | missing password  | 1        | 3            | NOAUTH        | "NOAUTH": Authentication required. |
      | PING permission   | 0        | 1            | NOPERM        | NoPerm: User                       |
      | PING permission   | 0        | 3            | NOPERM        | NoPerm: User                       |
      | PING permission   | 1        | 1            | NOPERM        | NoPerm: User                       |
      | SELECT permission | 0        | 1            | NOPERM        | NoPerm: User                       |
      | SELECT permission | 0        | 3            | NOPERM        | NoPerm: User                       |
      | SELECT permission | 1        | 1            | NOPERM        | NoPerm: User                       |
      | needless password | 0        | 1            | ERR           | ResponseError: AUTH                |
      | needless password | 0        | 3            | ERR           | ResponseError: AUTH                |
      | needless password | 1        | 1            | ERR           | ResponseError: AUTH                |
