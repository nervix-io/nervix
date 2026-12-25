Feature: CBOR wire schemas use CBOR values
  A declared CBOR byte string crosses an HTTP ingestor and a broker emitter as bytes. Its
  neighbouring fields retain their CBOR integer, float and text representations.

  @cbor_wire_schema
  Scenario Outline: A CBOR byte string crosses the graph without a text interchange
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "cbor_wire_{{test_id}}" exists with 1 partitions
    And Kafka topic "cbor_wire_{{test_id}}" is observed
    When these Plexus commands are executed
      """
      CREATE SCHEMA event (uid U64, temperature F64, occurred_at DATETIME, body BYTES);
      CREATE WIRE CBOR SCHEMA event_wire MODE STRICT (
        uid integer, temperature float, occurred_at text, body bytes
      );
      CREATE WIRE CBOR CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event
        ENCODE occurred_at AS RFC3339;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge cbor-wire-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT events_endpoint ON edge PATH '/ingest';
      CREATE HTTP ENDPOINT INGESTOR http_events
        FROM events_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC EMITTER kafka_events FROM events
        TO kafka_main TOPIC 'cbor_wire_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 50ms MAX 1s
          ENCODE USING event_codec
        INHERIT ALL FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION events_subscription TO events;
      START;
      """
    When http CBOR payload with byte string field "body" is posted to host "cbor-wire-{{test_id}}.example.com" path "/ingest"
      """
      {"uid":7,"temperature":1.25,"occurred_at":"2024-02-29T12:34:56Z","body":"AP8="}
      """
    Then within "10s" the relay subscription receives a payload
      """
      {"body":"AP8=","occurred_at":"2024-02-29T12:34:56+00:00","temperature":1.25,"uid":7}
      """
    And within "30s" the observed broker receives one CBOR event with byte string "AP8="
    When http CBOR payload with NaN float field "temperature" is posted to host "cbor-wire-{{test_id}}.example.com" path "/ingest"
      """
      {"uid":7,"temperature":1.25,"occurred_at":"2024-02-29T12:34:56Z","body":"AP8="}
      """
    Then within "30s" the observed broker receives one CBOR event with NaN float
    When http CBOR payload with invalid "tagged item" at field "body" is posted to host "cbor-wire-{{test_id}}.example.com" path "/ingest"
      """
      {"uid":7,"temperature":1.25,"occurred_at":"2024-02-29T12:34:56Z","body":"AP8="}
      """
    Then within "10s" the active session observes a server error containing
      """
      codec 'event_codec' failed to parse field 'body': CBOR tag is not a schemaful value
      """
    When http CBOR payload with invalid "non-text map key" at field "body" is posted to host "cbor-wire-{{test_id}}.example.com" path "/ingest"
      """
      {"uid":7,"temperature":1.25,"occurred_at":"2024-02-29T12:34:56Z","body":"AP8="}
      """
    Then within "10s" the active session observes a server error containing
      """
      codec 'event_codec' failed to parse field 'body': CBOR map key must be text
      """
    When http CBOR payload with invalid "repeated key" at field "body" is posted to host "cbor-wire-{{test_id}}.example.com" path "/ingest"
      """
      {"uid":7,"temperature":1.25,"occurred_at":"2024-02-29T12:34:56Z","body":"AP8="}
      """
    Then within "10s" the active session observes a server error containing
      """
      codec 'event_codec' failed to parse field 'body': CBOR map has duplicate key 'body'
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @cbor_wire_schema
  Scenario Outline: A CBOR price and its float readings survive a round trip on <cluster_size> nodes
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "cbor_payments_{{test_id}}" exists with 1 partitions
    And Kafka topic "cbor_payments_{{test_id}}" is observed
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA payment (
        price DECIMAL< 10, 2 >, reading F32, temperature F64, history VEC< F32 >, adjustments VEC< F64 >
      );
      CREATE WIRE CBOR SCHEMA payment_wire MODE STRICT (
        price decimal, reading float, temperature float, history array, adjustments array
      );
      CREATE WIRE CBOR CODEC payment_codec FROM WIRE SCHEMA payment_wire TO SCHEMA payment;
      CREATE RELAY payments SCHEMA payment UNPARAMETRIZED;
      CREATE RELAY returned_payments SCHEMA payment UNPARAMETRIZED;
      CREATE VHOST edge cbor-payments-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT payment_input ON edge PATH '/payment';
      CREATE HTTP ENDPOINT INGESTOR payment_source FROM payment_input MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING payment_codec
        TO payments INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC EMITTER payment_output FROM payments TO kafka_main TOPIC 'cbor_payments_{{test_id}}'
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 50ms MAX 1s
        ENCODE USING payment_codec INHERIT ALL FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC INGESTOR payment_return FROM kafka_main TOPIC 'cbor_payments_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'cbor_returns_{{test_id}}' START AT EARLIEST
        MODE NO ACK ON QUIESCE SUSPEND DECODE USING payment_codec
        TO returned_payments INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION payment_subscription TO returned_payments;
      START;
      """
    # The independent CBOR reader accepts both definite- and indefinite-length maps.
    # The temperature and the last adjustment need all 64 bits of the float.
    When hex-encoded "CBOR" bytes are posted to host "cbor-payments-{{test_id}}.example.com" path "/payment"
      """
      a5657072696365c482211907cf6772656164696e67f93d006b74656d7065726174757265
      fb3ff000000000000167686973746f727982f9c100f942806b61646a7573746d656e747382f93000fb3ff0000000000001
      """
    Then within "30s" the observed broker receives one CBOR value matching these bytes
      """
      a5657072696365c482211907cf6772656164696e67f93d006b74656d7065726174757265
      fb3ff000000000000167686973746f727982f9c100f942806b61646a7573746d656e747382f93000fb3ff0000000000001
      """
    And within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "price":19.99 | "reading":1.25 | "temperature":1.0000000000000002 | "history":[-2.5,3.25] | "adjustments":[0.125,1.0000000000000002]
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
