Feature: Ingestor metrics

  Scenario Outline: DESCRIBE INGESTOR and Prometheus report ingestor output metrics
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
        CREATE IF NOT EXISTS SCHEMA user_id_branch ( user_id I64 );
        CREATE IF NOT EXISTS PARAMETRIZER by_ingestor_metrics_source SCHEMA user_id_branch TTL 5m;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_ingestor_metrics_source;
        CREATE VHOST edge http-{{test_id}}.example.com;
        CREATE HTTP ENDPOINT ingestor_metrics_ingress ON edge PATH '/ingestor-metrics';
        CREATE HTTP ENDPOINT INGESTOR ingestor_metrics_ingestor
        FROM ingestor_metrics_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_ingestor_metrics_source
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
        CREATE SUBSCRIPTION notifications_subscription TO notifications;
        START;
      """
    And http payload is posted to host "http-{{test_id}}.example.com" path "/ingestor-metrics"
      """
      {"user_id":42}
      """
    And http payload is posted to host "http-{{test_id}}.example.com" path "/ingestor-metrics"
      """
      {"user_id":43}
      """
    Then within "5s" the relay subscription receives payloads
      """
      {"user_id":42}
      {"user_id":43}
      """
    When leadership is transferred to node "<leader>"
    And these Plexus commands are executed on node "node-1"
      """
      DESCRIBE INGESTOR ingestor_metrics_ingestor;
      """
    Then the last command output contains
      """
      ingestor: ingestor_metrics_ingestor
      """
    And the last command output contains
      """
      metrics:
      """
    And the last command output contains
      """
      incoming_edges:
      """
    And the last command output contains
      """
      outgoing_edges:
      """
    And the last command output contains
      """
      messages_total received relay=- physical_node=node-1 total=2
      """
    And the last command output contains
      """
      bytes_total received relay=- physical_node=node-1
      """
    And the last command output does not contain
      """
      batches_total received relay=-
      """
    And the last command output contains
      """
      messages_total sent relay=notifications physical_node=node-1 total=2
      """
    And the last command output contains
      """
      batches_total sent relay=notifications physical_node=node-1 total=2
      """
    And the last command output metric "messages_total" "sent" relay "notifications" physical node "node-1" has values
      """
      total=2
      """
    And the last command output metric "batches_total" "sent" relay "notifications" physical node "node-1" has values
      """
      total=2
      """
    And the last command output metric "messages_per_batch" "sent" relay "notifications" physical node "node-1" has values
      """
      p90_1m=1.0
      """
    When these Plexus commands are executed
      """
      DESCRIBE RELAY notifications;
      """
    Then the last command output contains
      """
      relay: notifications
      """
    And the last command output contains
      """
      relay_buffers:
      """
    And the last command output does not contain
      """
      messages_total received relay=notifications
      """
    And the last command output does not contain
      """
      messages_per_batch received relay=notifications
      """
    And node "node-1" observability path "/metrics" eventually responds with 200 and contains 'target_kind="INGESTOR"'
    And node "node-1" observability path "/metrics" eventually responds with 200 and contains 'target="ingestor_metrics_ingestor"'
    And node "node-1" observability path "/metrics" eventually responds with 200 and contains "nervix_messages_per_batch_bucket"
    And node "node-1" observability path "/metrics" eventually responds with 200 and contains 'le="65536"'
    And node "node-1" observability metric "nervix_messages_total" with labels eventually equals 2
      """
      target_kind="INGESTOR"
      target="ingestor_metrics_ingestor"
      direction="sent"
      relay="notifications"
      """
    And node "node-1" observability metric "nervix_messages_per_batch_count" with labels eventually equals 2
      """
      target_kind="INGESTOR"
      target="ingestor_metrics_ingestor"
      direction="sent"
      relay="notifications"
      """

    Examples:
      | cluster_size | leader |
      | 1            | node-1 |
      | 3            | node-1 |
      | 3            | node-2 |

  @ingestor_payload_size
  Scenario Outline: Ingestor MAX BATCH SIZE counts Arrow payload bytes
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
      CREATE VHOST edge payload-size-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT payload_size_ingress ON edge PATH '/payload-size';
      CREATE HTTP ENDPOINT INGESTOR payload_size_ingestor
        FROM payload_size_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH EACH 3s MAX BATCH SIZE 64B
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION notifications_subscription TO notifications;
      START;
      """
    # The route's flush bounds its hold from above only: a node that applies a newer runtime
    # revision during the hold, as every node does after a failover, flushes the route early.
    And the runtime revision each node applied is recorded
    And http payload is posted to node "node-1" with host "payload-size-{{test_id}}.example.com" path "/payload-size"
      """
      {"user_id":42}
      """
    Then the relay subscription receives a payload no sooner than "3s" after it was published, unless a node applied a newer runtime revision
      """
      "user_id":42
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: DESCRIBE INGESTOR reports a size-triggered batch for rapid <branch_strategy> <entity_kind> input
    Given Redis is running
    And MQTT is running
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    # Ten required I64 values occupy 80B, so the size boundary closes this batch after the tenth
    # message without depending on how quickly the broker delivers the burst.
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
        CREATE IF NOT EXISTS PARAMETRIZER by_ingestor_metrics_source SCHEMA user_id_branch TTL 5m;
        CREATE RELAY notifications SCHEMA notification <relay_parametrization>;
        CREATE MQTT CLIENT mqtt_main
        CONFIG {
          'addr' = '{{mqtt_addr}}',
          'client_id' = 'nervix-cucumber-ingestor-metrics-{{test_id}}'
        };
        CREATE REDIS CLIENT redis_main
        POOL SIZE MIN 1 MAX 4
        CONFIG {
          'addr' = '{{redis_addr}}',
          'subscription_buffer_messages' = '1024',
          'idle_timeout_ms' = '30000'
        };
        CREATE <source_head> INGESTOR ingestor_metrics_ingestor
        FROM <source_clause>
        ON QUIESCE DROP
        DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        <output_parametrization>
        FLUSH EACH 1h MAX BATCH SIZE 80B
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
        START;
      """
    Then within "5s" node "node-1" eventually reports describe ingestor "ingestor_metrics_ingestor" as "status: running"
    When 10 JSON messages with user id 42 are rapidly published to "<entity_kind>" input "<input>"
    Then within "10s" node "node-1" eventually reports describe ingestor "ingestor_metrics_ingestor" as "messages_total sent relay=notifications <metric_labels> total=10"
    And the last command output metric "messages_total" "sent" relay "notifications" <metric_scope> has numeric values
      """
      total=10
      """
    And the last command output metric "batches_total" "sent" relay "notifications" <metric_scope> has numeric values
      """
      total=1
      """
    And the last command output metric "messages_per_batch" "sent" relay "notifications" <metric_scope> has numeric values
      """
      p50_1m>=9
      p50_1m<=10
      p90_1m>=9
      p90_1m<=10
      p99_1m>=9
      p99_1m<=10
      p50_15m>=9
      p50_15m<=10
      p90_15m>=9
      p90_15m<=10
      p99_15m>=9
      p99_15m<=10
      """
    And node "node-1" observability metric "nervix_messages_per_batch_count" with labels eventually equals 1
      """
      target_kind="INGESTOR"
      target="ingestor_metrics_ingestor"
      direction="sent"
      relay="notifications"
      """
    And node "node-1" observability metric "nervix_messages_per_batch_sum" with labels eventually equals 10
      """
      target_kind="INGESTOR"
      target="ingestor_metrics_ingestor"
      direction="sent"
      relay="notifications"
      """

    Examples:
      | cluster_size | branch_strategy | relay_parametrization                      | output_parametrization                                                   | entity_kind | source_head  | source_clause                                                               | input                     | metric_labels                   | metric_scope                    |
      | 1            | parametrized    | PARAMETRIZED BY by_ingestor_metrics_source | PARAMETRIZED BY by_ingestor_metrics_source SET user_id = message.user_id | REDIS       | REDIS PUBSUB | redis_main CHANNEL 'notifications_{{test_id}}' MODE NO ACK                  | notifications_{{test_id}} | physical_node=node-1            | on any physical node            |
      | 1            | unparametrized  | UNPARAMETRIZED                             | UNPARAMETRIZED                                                           | REDIS       | REDIS PUBSUB | redis_main CHANNEL 'notifications_{{test_id}}' MODE NO ACK                  | notifications_{{test_id}} | physical_node=node-1            | on any physical node            |
      | 1            | parametrized    | PARAMETRIZED BY by_ingestor_metrics_source | PARAMETRIZED BY by_ingestor_metrics_source SET user_id = message.user_id | MQTT        | MQTT TOPIC   | mqtt_main TOPIC 'notifications_{{test_id}}' SESSION CLEAN QOS 0 MODE NO ACK | notifications_{{test_id}} | instance=0 physical_node=node-1 | instance 0 on any physical node |
      | 1            | unparametrized  | UNPARAMETRIZED                             | UNPARAMETRIZED                                                           | MQTT        | MQTT TOPIC   | mqtt_main TOPIC 'notifications_{{test_id}}' SESSION CLEAN QOS 0 MODE NO ACK | notifications_{{test_id}} | instance=0 physical_node=node-1 | instance 0 on any physical node |

  Scenario Outline: FLUSH IMMEDIATE preserves batching during a rapid input burst
    Given MQTT is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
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
        CREATE IF NOT EXISTS PARAMETRIZER by_immediate_source SCHEMA user_id_branch TTL 5m;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_immediate_source;
        CREATE MQTT CLIENT mqtt_main
        CONFIG {
          'addr' = '{{mqtt_addr}}',
          'client_id' = 'nervix-cucumber-immediate-flush-{{test_id}}'
        };
        CREATE MQTT TOPIC INGESTOR immediate_ingestor
        FROM mqtt_main TOPIC 'immediate_notifications_{{test_id}}' SESSION CLEAN QOS 0 MODE NO ACK
        ON QUIESCE DROP DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_immediate_source
        SET user_id = message.user_id
        FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
        START;
      """
    Then within "5s" node "node-1" eventually reports describe ingestor "immediate_ingestor" as "status: running"
    And the last command output owner is saved as placeholder "immediate_source_owner"
    When 100 JSON messages with user id 42 are rapidly published to "MQTT" input "immediate_notifications_{{test_id}}"
    Then within "10s" node "node-1" eventually reports describe ingestor "immediate_ingestor" as "messages_total sent relay=notifications instance=0 physical_node={{immediate_source_owner}} total=100"
    And the last command output metric "batches_total" "sent" relay "notifications" instance 0 on any physical node has numeric values
      """
      total<100
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: DESCRIBE INGESTOR restores metrics for a running domain after process restart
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
        CREATE IF NOT EXISTS SCHEMA user_id_branch ( user_id I64 );
        CREATE IF NOT EXISTS PARAMETRIZER by_ingestor_metrics_source SCHEMA user_id_branch TTL 5m;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_ingestor_metrics_source;
        CREATE VHOST edge http-{{test_id}}-ingestor-restart.example.com;
        CREATE HTTP ENDPOINT ingestor_metrics_restart_ingress ON edge PATH '/ingestor-metrics-restart';
        CREATE HTTP ENDPOINT INGESTOR ingestor_metrics_ingestor
        FROM ingestor_metrics_restart_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_ingestor_metrics_source
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
        START;
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}-ingestor-restart.example.com" path "/ingestor-metrics-restart"
      """
      {"user_id":42}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}-ingestor-restart.example.com" path "/ingestor-metrics-restart"
      """
      {"user_id":43}
      """
    Then within "5s" node "node-1" eventually reports describe ingestor "ingestor_metrics_ingestor" as "messages_total sent relay=notifications physical_node=node-1 total=2"
    When the cluster is restarted
    Then within "10s" node "node-1" eventually reports describe ingestor "ingestor_metrics_ingestor" as "messages_total sent relay=notifications physical_node=node-1 total=2"
    And the last command output metric "batches_total" "sent" relay "notifications" physical node "node-1" has values
      """
      total=2
      """
    When these Plexus commands fail with "already running"
      """
      START;
      """
    And these Plexus commands are executed through the client on node "node-1"
      """
      DESCRIBE INGESTOR ingestor_metrics_ingestor;
      """
    Then the last command output metric "messages_total" "sent" relay "notifications" physical node "node-1" has values
      """
      total=2
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario: DESCRIBE INGESTOR from a non-owner node reports owner metrics after restart
    Given Redis is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on node "node-1"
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
        CREATE IF NOT EXISTS PARAMETRIZER by_remote_owner_metrics_source SCHEMA user_id_branch TTL 5m;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_remote_owner_metrics_source;
        CREATE REDIS CLIENT redis_main
        POOL SIZE MIN 1 MAX 4
        CONFIG {
          'addr' = '{{redis_addr}}',
          'subscription_buffer_messages' = '1024',
          'idle_timeout_ms' = '30000'
        };
        CREATE REDIS PUBSUB INGESTOR remote_owner_metrics_ingestor
        FROM redis_main CHANNEL 'remote_owner_notifications_{{test_id}}' MODE NO ACK
        ON QUIESCE DROP DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_remote_owner_metrics_source
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
        START;
        DRAIN NODE node-1;
        SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "ingestor" "remote_owner_metrics_ingestor" is saved as placeholder "ingestor_owner"
    And within "10s" node "node-1" eventually reports describe ingestor "remote_owner_metrics_ingestor" as "owner: {{ingestor_owner}}"
    And Redis channel "remote_owner_notifications_{{test_id}}" eventually has 1 subscribers
    When 2 JSON messages with user id 42 are rapidly published to "REDIS" input "remote_owner_notifications_{{test_id}}"
    Then within "10s" node "node-1" eventually reports describe ingestor "remote_owner_metrics_ingestor" as "messages_total sent relay=notifications physical_node={{ingestor_owner}} total=2"
    When the cluster is restarted
    Then within "10s" node "node-1" eventually reports describe ingestor "remote_owner_metrics_ingestor" as "messages_total sent relay=notifications physical_node={{ingestor_owner}} total=2"

  Scenario Outline: DESCRIBE INGESTOR counts every message a JAQ codec unfolds from one payload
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
      CREATE JAQ JSON CODEC notification_batch_codec
        TO SCHEMA notification
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT unfolded_metrics_ingress ON edge PATH '/unfolded-metrics';
      CREATE HTTP ENDPOINT INGESTOR unfolded_metrics_ingestor
        FROM unfolded_metrics_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_batch_codec
        TO notifications
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION notifications_subscription TO notifications;
      START;
      """
    And http payload is posted to host "http-{{test_id}}.example.com" path "/unfolded-metrics"
      """
      [{"user_id":42},{"user_id":43},{"user_id":44}]
      """
    Then within "5s" the relay subscription receives payloads
      """
      {"user_id":42}
      {"user_id":43}
      {"user_id":44}
      """
    And within "10s" node "node-1" eventually reports describe ingestor "unfolded_metrics_ingestor" as "messages_total received relay=- physical_node=node-1 total=3"
    And within "10s" node "node-1" eventually reports describe ingestor "unfolded_metrics_ingestor" as "messages_total sent relay=notifications physical_node=node-1 total=3"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
