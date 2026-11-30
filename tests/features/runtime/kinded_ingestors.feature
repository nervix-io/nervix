Feature: Ingestors name their connector and entity in the statement head

  @kinded_ingestor_show_create
  Scenario Outline: SHOW CREATE INGESTOR renders the kinded head of every connector and entity
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}-kinded-ingestors.example.com;
      CREATE HTTP ENDPOINT http_ingress ON edge PATH '/events';
      CREATE WEBSOCKETS ENDPOINT ws_ingress ON edge PATH '/stream';
      CREATE HTTP CLIENT http_main CONFIG {
        'endpoint' = 'http://127.0.0.1:9/events',
        'timeout_ms' = 5000
      };
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '127.0.0.1:9092' };
      CREATE PULSAR CLIENT pulsar_main CONFIG { 'addr' = 'pulsar://127.0.0.1:6650' };
      CREATE RABBITMQ CLIENT rabbit_main CONFIG { 'addr' = 'amqp://127.0.0.1:5672' };
      CREATE REDIS CLIENT redis_main POOL SIZE MIN 1 MAX 4 CONFIG { 'addr' = 'redis://127.0.0.1:6379', 'subscription_buffer_messages' = '1024', 'idle_timeout_ms' = '30000' };
      CREATE MQTT CLIENT mqtt_main CONFIG { 'addr' = 'mqtt://127.0.0.1:1883' };
      CREATE NATS CLIENT nats_main CONFIG { 'addr' = 'nats://127.0.0.1:4222' };
      CREATE PROMETHEUS CLIENT prom_main CONFIG { 'addr' = 'http://127.0.0.1:9090', 'timeout_ms' = 5000 };
      CREATE ZEROMQ CLIENT zmq_main CONFIG { 'addr' = 'tcp://127.0.0.1:5555', 'bind' = 'false' };
      CREATE SQS CLIENT sqs_main CONFIG { 'endpoint' = 'http://127.0.0.1:9324', 'region' = 'us-east-1', 'access_key_id' = 'scenario-key', 'secret_access_key' = 'scenario-secret' };
      CREATE WEBSOCKETS CLIENT ws_main CONFIG { 'endpoint' = 'ws://127.0.0.1:9/stream' };
      CREATE SYSLOG CLIENT syslog_main CONFIG { 'protocol' = 'udp', 'addr' = '127.0.0.1:5514' };
      CREATE HTTP REQUEST INGESTOR http_request_ingestor
        FROM http_main METHOD 'GET' EVERY 1s MODE NO ACK ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE HTTP ENDPOINT INGESTOR http_endpoint_ingestor
        FROM http_ingress MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE WEBSOCKETS ENDPOINT INGESTOR ws_endpoint_ingestor
        FROM ws_ingress MODE NO ACK ON QUIESCE REJECT RETRY AFTER 5s DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE WEBSOCKETS CONNECTION INGESTOR ws_connection_ingestor
        FROM ws_main MODE NO ACK ON QUIESCE DROP DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE KAFKA TOPIC INGESTOR kafka_ingestor
        FROM kafka_main TOPIC 'Orders' OFFSET BY CONSUMER GROUP 'Readers' START AT LATEST
        MODE NO ACK ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE PULSAR TOPIC INGESTOR pulsar_ingestor
        FROM pulsar_main TOPIC 'persistent://public/default/Orders' SUBSCRIPTION 'Readers' OWNED BY INGESTOR START AT EARLIEST TYPE SHARED
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE RABBITMQ QUEUE INGESTOR rabbitmq_ingestor
        FROM rabbit_main QUEUE 'Orders'
        MODE ACK SEQUENTIAL ACK TIMEOUT 20s RETRY POLICY BACKOFF 1s MAX 30s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE REDIS PUBSUB INGESTOR redis_ingestor
        FROM redis_main CHANNEL 'Orders' MODE NO ACK ON QUIESCE DROP DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE MQTT TOPIC INGESTOR mqtt_ingestor
        FROM mqtt_main TOPIC 'devices/+/Orders' SESSION PERSISTENT QOS 1
        MODE ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 100ms MAX 2s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE NATS SUBJECT INGESTOR nats_ingestor
        FROM nats_main SUBJECT 'orders.*' QUEUE GROUP 'Readers' INSTANCES 1
        MODE NO ACK ON QUIESCE DROP DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE SQS QUEUE INGESTOR sqs_ingestor
        FROM sqs_main QUEUE 'Orders.fifo'
        MODE ACK SEQUENTIAL ACK TIMEOUT 45s RETRY POLICY BACKOFF 2s MAX 1m
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE ZEROMQ PULL INGESTOR zeromq_ingestor
        FROM zmq_main MODE NO ACK ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE SYSLOG LISTENER INGESTOR syslog_ingestor
        FROM syslog_main MODE NO ACK ON QUIESCE DROP DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE PROMETHEUS QUERY INGESTOR prometheus_ingestor
        FROM prom_main QUERY 'up' EVERY 15s MODE NO ACK ON QUIESCE SUSPEND
        DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE CLIENT PRODUCER INGESTOR client_ingestor
        FROM SCHEMA event MODE ACK PARALLEL MAX 64 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE INGESTOR http_request_ingestor;
      """
    Then the last command output contains
      """
      CREATE HTTP REQUEST INGESTOR http_request_ingestor
        FROM http_main METHOD 'GET' EVERY 1s MODE NO ACK ON QUIESCE SUSPEND
        DECODE USING event_codec
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE INGESTOR http_endpoint_ingestor;
      """
    Then the last command output contains
      """
      CREATE HTTP ENDPOINT INGESTOR http_endpoint_ingestor
        FROM http_ingress MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE
        DECODE USING event_codec
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE INGESTOR ws_endpoint_ingestor;
      """
    Then the last command output contains
      """
      CREATE WEBSOCKETS ENDPOINT INGESTOR ws_endpoint_ingestor
        FROM ws_ingress MODE NO ACK ON QUIESCE REJECT RETRY AFTER 5s
        DECODE USING event_codec
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE INGESTOR ws_connection_ingestor;
      """
    Then the last command output contains
      """
      CREATE WEBSOCKETS CONNECTION INGESTOR ws_connection_ingestor
        FROM ws_main MODE NO ACK ON QUIESCE DROP
        DECODE USING event_codec
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE INGESTOR kafka_ingestor;
      """
    Then the last command output contains
      """
      CREATE KAFKA TOPIC INGESTOR kafka_ingestor
        FROM kafka_main TOPIC 'Orders' OFFSET BY CONSUMER GROUP 'Readers' START AT LATEST MODE NO ACK ON QUIESCE SUSPEND
        DECODE USING event_codec
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE INGESTOR pulsar_ingestor;
      """
    Then the last command output contains
      """
      CREATE PULSAR TOPIC INGESTOR pulsar_ingestor
        FROM pulsar_main TOPIC 'persistent://public/default/Orders' SUBSCRIPTION 'Readers' OWNED BY INGESTOR START AT EARLIEST TYPE SHARED MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s ON QUIESCE SUSPEND
        DECODE USING event_codec
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE INGESTOR rabbitmq_ingestor;
      """
    Then the last command output contains
      """
      CREATE RABBITMQ QUEUE INGESTOR rabbitmq_ingestor
        FROM rabbit_main QUEUE 'Orders' MODE ACK SEQUENTIAL ACK TIMEOUT 20s RETRY POLICY BACKOFF 1s MAX 30s ON QUIESCE SUSPEND
        DECODE USING event_codec
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE INGESTOR redis_ingestor;
      """
    Then the last command output contains
      """
      CREATE REDIS PUBSUB INGESTOR redis_ingestor
        FROM redis_main CHANNEL 'Orders' MODE NO ACK ON QUIESCE DROP
        DECODE USING event_codec
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE INGESTOR mqtt_ingestor;
      """
    Then the last command output contains
      """
      CREATE MQTT TOPIC INGESTOR mqtt_ingestor
        FROM mqtt_main TOPIC 'devices/+/Orders' SESSION PERSISTENT QOS 1 MODE ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 100ms MAX 2s ON QUIESCE SUSPEND
        DECODE USING event_codec
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE INGESTOR nats_ingestor;
      """
    Then the last command output contains
      """
      CREATE NATS SUBJECT INGESTOR nats_ingestor
        FROM nats_main SUBJECT 'orders.*' QUEUE GROUP 'Readers' INSTANCES 1 MODE NO ACK ON QUIESCE DROP
        DECODE USING event_codec
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE INGESTOR sqs_ingestor;
      """
    Then the last command output contains
      """
      CREATE SQS QUEUE INGESTOR sqs_ingestor
        FROM sqs_main QUEUE 'Orders.fifo' MODE ACK SEQUENTIAL ACK TIMEOUT 45s RETRY POLICY BACKOFF 2s MAX 1m ON QUIESCE SUSPEND
        DECODE USING event_codec
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE INGESTOR zeromq_ingestor;
      """
    Then the last command output contains
      """
      CREATE ZEROMQ PULL INGESTOR zeromq_ingestor
        FROM zmq_main MODE NO ACK ON QUIESCE SUSPEND
        DECODE USING event_codec
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE INGESTOR syslog_ingestor;
      """
    Then the last command output contains
      """
      CREATE SYSLOG LISTENER INGESTOR syslog_ingestor
        FROM syslog_main MODE NO ACK ON QUIESCE DROP
        DECODE USING event_codec
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE INGESTOR prometheus_ingestor;
      """
    Then the last command output contains
      """
      CREATE PROMETHEUS QUERY INGESTOR prometheus_ingestor
        FROM prom_main QUERY 'up' EVERY 15s MODE NO ACK ON QUIESCE SUSPEND
        DECODE USING event_codec
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE INGESTOR client_ingestor;
      """
    Then the last command output contains
      """
      CREATE CLIENT PRODUCER INGESTOR client_ingestor
        FROM SCHEMA event MODE ACK PARALLEL MAX 64 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s ON QUIESCE SUSPEND
        TIMESTAMP NOW
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @kinded_ingestor_describe
  Scenario Outline: DESCRIBE INGESTOR and SHOW INGESTORS name the connector and entity an ingestor reads
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '127.0.0.1:9092' };
      CREATE KAFKA TOPIC INGESTOR kafka_ingestor
        FROM kafka_main TOPIC 'Orders' OFFSET BY CONSUMER GROUP 'Readers' START AT LATEST
        MODE NO ACK ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE CLIENT PRODUCER INGESTOR client_ingestor
        FROM SCHEMA event MODE ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 1s MAX 2s
        ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      DESCRIBE INGESTOR kafka_ingestor;
      """
    Then the last command output contains
      """
      from: KAFKA TOPIC kafka_main TOPIC 'Orders'
      options: OFFSET BY CONSUMER GROUP 'Readers' START AT LATEST INSTANCES 1
      mode: NO ACK
      quiesce: SUSPEND
      """
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE INGESTOR client_ingestor;
      """
    Then the last command output contains
      """
      from: CLIENT PRODUCER SCHEMA event
      options: none
      mode: ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 1s MAX 2s
      quiesce: SUSPEND
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW INGESTORS;
      """
    Then the last command output contains
      """
      kafka_ingestor from=KAFKA TOPIC codec=event_codec
      """
    And the last command output contains
      """
      client_ingestor from=CLIENT PRODUCER schema=event
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @kinded_ingestor_alter_kind
  Scenario Outline: ALTER INGESTOR applies only under the head of the stored connector and entity
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}-kinded-alter.example.com;
      CREATE HTTP ENDPOINT ingress_a ON edge PATH '/a';
      CREATE HTTP ENDPOINT ingress_b ON edge PATH '/b';
      CREATE HTTP ENDPOINT INGESTOR web_ingestor
        FROM ingress_a MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      """
    When these Plexus commands fail with "the stored ingestor reads HTTP ENDPOINT, so ALTER KAFKA TOPIC INGESTOR cannot alter it"
      """
      ALTER KAFKA TOPIC INGESTOR web_ingestor SET GENERAL ERROR IGNORE;
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER HTTP ENDPOINT INGESTOR web_ingestor
        SET FROM ingress_b MODE NO ACK ON QUIESCE REJECT RETRY AFTER 3s,
        SET GENERAL ERROR IGNORE;
      SHOW CREATE INGESTOR web_ingestor;
      """
    Then the last command output contains
      """
      CREATE HTTP ENDPOINT INGESTOR web_ingestor
        FROM ingress_b MODE NO ACK ON QUIESCE REJECT RETRY AFTER 3s
      """
    And the last command output contains
      """
        ON GENERAL ERROR IGNORE;
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @kinded_ingestor_reference_kind
  Scenario Outline: An ingestor refuses an endpoint or a client the connector and entity of its head cannot read
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}-kinded-references.example.com;
      CREATE HTTP ENDPOINT http_ingress ON edge PATH '/events';
      CREATE WEBSOCKETS ENDPOINT ws_ingress ON edge PATH '/stream';
      CREATE REDIS CLIENT redis_main POOL SIZE MIN 1 MAX 4 CONFIG { 'addr' = 'redis://127.0.0.1:6379', 'subscription_buffer_messages' = '1024', 'idle_timeout_ms' = '30000' };
      """
    When these Plexus commands fail with "HTTP ENDPOINT ingestor 'web_ingestor' in domain '{{domain}}' requires a HTTP ENDPOINT, but endpoint 'ws_ingress' is WEBSOCKETS ENDPOINT"
      """
      CREATE HTTP ENDPOINT INGESTOR web_ingestor
        FROM ws_ingress MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      """
    When these Plexus commands fail with "WEBSOCKETS ENDPOINT ingestor 'stream_ingestor' in domain '{{domain}}' requires a WEBSOCKETS ENDPOINT, but endpoint 'http_ingress' is HTTP ENDPOINT"
      """
      CREATE WEBSOCKETS ENDPOINT INGESTOR stream_ingestor
        FROM http_ingress MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      """
    When these Plexus commands fail with "KAFKA TOPIC ingestor 'kafka_ingestor' in domain '{{domain}}' requires a KAFKA client, but client 'redis_main' is a REDIS client"
      """
      CREATE KAFKA TOPIC INGESTOR kafka_ingestor
        FROM redis_main TOPIC 'orders' OFFSET BY DOMAIN
        MODE NO ACK ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @kinded_ingestor_completion
  Scenario Outline: Completion offers the kinded heads and then only references of that kind
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE VHOST edge http-{{test_id}}-kinded-completion.example.com;
      CREATE HTTP ENDPOINT http_ingress ON edge PATH '/events';
      CREATE WEBSOCKETS ENDPOINT ws_ingress ON edge PATH '/stream';
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '127.0.0.1:9092' };
      CREATE REDIS CLIENT redis_main POOL SIZE MIN 1 MAX 4 CONFIG { 'addr' = 'redis://127.0.0.1:6379', 'subscription_buffer_messages' = '1024', 'idle_timeout_ms' = '30000' };
      """
    Then the current leader node is saved as placeholder "leader"
    When the CLI suggests for "CREATE |" on node "{{leader}}"
    Then the CLI output contains "KAFKA TOPIC INGESTOR"
    And the CLI output contains "HTTP ENDPOINT INGESTOR"
    And the CLI output contains "CLIENT PRODUCER INGESTOR"
    When the CLI suggests for "CREATE KAFKA TOPIC INGESTOR orders_in FROM |" on node "{{leader}}"
    Then the CLI output contains "kafka_main"
    And the CLI output does not contain "redis_main"
    When the CLI suggests for "CREATE HTTP ENDPOINT INGESTOR web_in FROM |" on node "{{leader}}"
    Then the CLI output contains "http_ingress"
    And the CLI output does not contain "ws_ingress"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @kinded_ingestor_case_preserving_topic
  Scenario Outline: A Kafka topic ingestor consumes the topic exactly as its name is written
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "Orders_{{test_id}}" exists with 1 partitions
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_main CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR orders_ingestor
        FROM kafka_main TOPIC 'Orders_{{test_id}}' OFFSET BY CONSUMER GROUP 'Readers_{{test_id}}' START AT EARLIEST
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION events_subscription TO events;
      START;
      """
    When Kafka message is published to topic "Orders_{{test_id}}"
      """
      {"seq":7}
      """
    Then the relay subscription receives a payload
      """
      "seq":7
      """
    And Kafka consumer group "Readers_{{test_id}}" eventually has 1 consumers

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
