Feature: Multi-source DAG routing
  Scenario Outline: Multiple ingestors flow through dedicated and shared branches
    Given Kafka is running
    And RabbitMQ is running
    And Redis is running
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And RabbitMQ queue "dag_rabbit_{{test_id}}" exists
    And Redis channel "dag_out_{{test_id}}" is observed
    And Kafka topic "dag_kafka_{{test_id}}" exists with 1 partitions
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (
        user_id I64,
        source STRING
      );
        CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer,
        source string
      );
        CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
        CREATE IF NOT EXISTS SCHEMA user_id_branch ( user_id I64 );
        CREATE IF NOT EXISTS PARAMETRIZER by_kafka_notifications SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY kafka_ingress SCHEMA notification PARAMETRIZED BY by_kafka_notifications;
        CREATE IF NOT EXISTS PARAMETRIZER by_rabbit_notifications SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY rabbit_ingress SCHEMA notification PARAMETRIZED BY by_rabbit_notifications;
        CREATE RELAY kafka_projected SCHEMA notification PARAMETRIZED BY by_kafka_notifications;
        CREATE RELAY rabbit_projected SCHEMA notification PARAMETRIZED BY by_kafka_notifications;
        CREATE RELAY shared_dispatch SCHEMA notification PARAMETRIZED BY by_kafka_notifications;
        CREATE KAFKA CLIENT kafka_main
        CONFIG {
          'bootstrap.servers' = '{{kafka_addr}}'
        };
        CREATE RABBITMQ CLIENT rabbit_main
        CONFIG {
          'addr' = '{{rabbitmq_addr}}'
        } INGESTOR { 'max_message_size' = 1048576 };
        CREATE REDIS CLIENT redis_main
        POOL SIZE MIN 1 MAX 4
        CONFIG {
          'addr' = '{{redis_addr}}'
        };
        CREATE KAFKA TOPIC INGESTOR kafka_notifications
        FROM kafka_main TOPIC 'dag_kafka_{{test_id}}' OFFSET BY CONSUMER GROUP 'dag_cucumber_{{test_id}}' START AT EARLIEST MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO kafka_ingress
        INHERIT ALL
        PARAMETRIZED BY by_kafka_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE RABBITMQ QUEUE INGESTOR rabbit_notifications
        FROM rabbit_main QUEUE 'dag_rabbit_{{test_id}}' MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO rabbit_ingress
        INHERIT ALL
        PARAMETRIZED BY by_rabbit_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE IF NOT EXISTS SCHEMA kafka_branch_key (user_id I64);
        CREATE DEDUPLICATOR kafka_branch FROM kafka_ingress
        DEDUPLICATE ON SCHEMA kafka_branch_key INHERIT user_id
        MAX TIME 10m
        PARAMETRIZED BY by_kafka_notifications
        TO kafka_projected
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE REINGESTOR rabbit_branch FROM rabbit_ingress
        TO rabbit_projected
        INHERIT ALL
        PARAMETRIZED BY by_kafka_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE IF NOT EXISTS SCHEMA kafka_shared_key (user_id I64);
        CREATE DEDUPLICATOR kafka_shared FROM kafka_projected
        DEDUPLICATE ON SCHEMA kafka_shared_key INHERIT user_id
        MAX TIME 10m
        PARAMETRIZED BY by_kafka_notifications
        TO shared_dispatch
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE IF NOT EXISTS SCHEMA rabbit_shared_key (user_id I64);
        CREATE DEDUPLICATOR rabbit_shared FROM rabbit_projected
        DEDUPLICATE ON SCHEMA rabbit_shared_key INHERIT user_id
        MAX TIME 10m
        PARAMETRIZED BY by_kafka_notifications
        TO shared_dispatch
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE REDIS PUBSUB EMITTER kafka_out FROM kafka_projected TO redis_main CHANNEL 'dag_out_{{test_id}}' MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING notification_codec
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE REDIS PUBSUB EMITTER rabbit_out FROM rabbit_projected TO redis_main CHANNEL 'dag_out_{{test_id}}' MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING notification_codec
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE REDIS PUBSUB EMITTER shared_out FROM shared_dispatch TO redis_main CHANNEL 'dag_out_{{test_id}}' MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING notification_codec
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE SUBSCRIPTION kafka_projected_subscription TO kafka_projected;
        CREATE SUBSCRIPTION rabbit_projected_subscription TO rabbit_projected;
        CREATE SUBSCRIPTION shared_dispatch_subscription TO shared_dispatch;
        START;
      """
    When Kafka message is published to topic "dag_kafka_{{test_id}}"
      """
      {"user_id":11,"source":"kafka"}
      """
    And RabbitMQ message is published to queue "dag_rabbit_{{test_id}}"
      """
      {"user_id":22,"source":"rabbit"}
      """
    Then within "5s" the relay subscription receives payloads
      """
      "source":"kafka"
      "source":"kafka"
      "source":"rabbit"
      "source":"rabbit"
      """
    And within "5s" the observed broker receives payloads
      """
      "source":"kafka"
      "source":"kafka"
      "source":"rabbit"
      "source":"rabbit"
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |
