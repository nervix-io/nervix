Feature: TLS files a client names and a node cannot read
  A client's configuration names its certificate files by path. When a node cannot read one of them,
  the ingestors and emitters that use the client show which file it is and why.

  # CREATE CLIENT opens each file a configuration names, so the file is removed after the clients
  # exist, as when a certificate never reached the server that runs an entity. Every entity fails
  # before it connects, so nothing has to listen at the addresses here. The RabbitMQ emitter
  # describes its own failure, step by step. The others show the file and the reason alone.
  Scenario Outline: An ingestor and an emitter show which TLS file they cannot read and why
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And node "node-1" has resource directory "trust" containing
      """
      {"ca.pem":"no entity reads this certificate authority before it is removed\n"}
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE MQTT CLIENT mqtt_main CONFIG {
        'addr' = 'mqtts://127.0.0.1:1', 'tls_ca_file' = '{{trust}}/ca.pem'
      };
      CREATE HTTP CLIENT http_main CONFIG {
        'endpoint' = 'https://127.0.0.1:1', 'timeout_ms' = 5000, 'tls_ca_file' = '{{trust}}/ca.pem'
      };
      CREATE REDIS CLIENT redis_main POOL SIZE MIN 0 MAX 1 CONFIG {
        'addr' = 'rediss://127.0.0.1:1', 'tls_ca_file' = '{{trust}}/ca.pem'
      };
      CREATE RABBITMQ CLIENT rabbitmq_main CONFIG {
        'addr' = 'amqps://127.0.0.1:1', 'tls_ca_file' = '{{trust}}/ca.pem'
      };
      """
    And the files of resource directory "trust" are removed
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event (event_id I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (event_id integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE MQTT TOPIC INGESTOR mqtt_in
        FROM mqtt_main TOPIC 'events_in_{{test_id}}' SESSION CLEAN QOS 0 MODE NO ACK
        ON QUIESCE DROP DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE MQTT TOPIC EMITTER mqtt_out FROM events
        TO mqtt_main TOPIC 'events_out_{{test_id}}' QOS 0
          MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING event_codec
        INHERIT ALL FLUSH IMMEDIATE;
      CREATE HTTP REQUEST EMITTER http_out FROM events
        TO http_main METHOD 'POST' PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING event_codec
        INHERIT ALL FLUSH IMMEDIATE;
      CREATE REDIS PUBSUB EMITTER redis_out FROM events
        TO redis_main CHANNEL 'events_{{test_id}}'
          MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING event_codec
        INHERIT ALL FLUSH IMMEDIATE;
      CREATE RABBITMQ QUEUE EMITTER rabbitmq_out FROM events
        TO rabbitmq_main QUEUE 'events_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 100ms MAX 1s
          ENCODE USING event_codec
        INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    Then within "30s" DESCRIBE INGESTOR "mqtt_in" on the leader node contains
      """
      failed to read TLS CA certificate '{{trust}}/ca.pem': No such file or directory (os error 2)
      """
    And within "30s" DESCRIBE EMITTER "mqtt_out" on the leader node contains
      """
      failed to read TLS CA certificate '{{trust}}/ca.pem': No such file or directory (os error 2)
      """
    And within "30s" DESCRIBE EMITTER "http_out" on the leader node contains
      """
      failed to read TLS CA certificate '{{trust}}/ca.pem': No such file or directory (os error 2)
      """
    And within "30s" DESCRIBE EMITTER "redis_out" on the leader node contains
      """
      failed to read TLS CA certificate '{{trust}}/ca.pem': No such file or directory (os error 2)
      """
    And within "30s" DESCRIBE EMITTER "rabbitmq_out" on the leader node contains
      """
      failed to read TLS CA certificate '{{trust}}/ca.pem': No such file or directory (os error 2)
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
