@emitter_end_acknowledgements
Feature: An emitter that ends answers only the messages it has not answered
  Every holder of a message answers its share of the message's acknowledgement once. When an
  emitter's task ends while it holds a batch it has delivered in part, it fails the messages it has
  not delivered, and a message it already delivered keeps that answer: the message's own answer
  waits for its other holders.

  # A NATS STREAM emitter and an HTTP REQUEST emitter both read the relay an acknowledged endpoint
  # ingestor writes, and the ingestor's route collects two requests into one batch. The NATS emitter
  # publishes through an endpoint the scenario controls, which announces the client's own 64 KiB
  # receive limit as the server's max_payload, so the client accepts the server, and which forwards
  # its first publish and then stops reading: JetStream confirms the first record, the second gets
  # no answer within ACK TIMEOUT, and the emitter keeps the batch to send the second record again.
  # The HTTP receiver holds the HTTP emitter's requests. The endpoint then sends the NATS client a
  # message larger than its receive limit, which stops the NATS emitter with the batch. The second
  # request fails with it, while the first, which the NATS emitter delivered, waits for the HTTP
  # emitter and succeeds once that emitter delivers it. Everything runs on one node, so both
  # emitters hold shares of the same acknowledgement.
  Scenario Outline: An emitter its client stopped fails only the messages it had not delivered on <cluster_size> nodes
    Given NATS is running
    And a NATS endpoint the scenario controls is configured
    And HTTP receiver "holder" is running
    And HTTP receiver "holder" answers unscripted requests with "hold response until released"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And NATS JetStream stream "ended_{{test_id}}" exists for subject "ended_out_{{test_id}}"
    And client "observer" is connected to the leader node
    When the controlled NATS endpoint forwards with an advertised maximum of 65536 bytes
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( id STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( id string );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge ended-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT intake ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR source FROM intake MODE ACK MAX 2 ACK TIMEOUT 2m
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH EACH 10s MAX BATCH SIZE 1MiB;
      CREATE NATS CLIENT stopping_client CONFIG {
        'addr' = '{{nats_controlled_addr}}', 'max_message_size' = 65536
      };
      CREATE NATS STREAM EMITTER published FROM events
        TO stopping_client STREAM 'ended_{{test_id}}' SUBJECT 'ended_out_{{test_id}}'
          MODE ACK PARALLEL MAX 2 ACK TIMEOUT 2s RETRY POLICY BACKOFF 100ms MAX 1s
          ENCODE USING event_codec
        INHERIT ALL FLUSH IMMEDIATE;
      CREATE HTTP CLIENT holder_api CONFIG {
        'endpoint' = '{{http_receiver.holder}}', 'timeout_ms' = 120000
      };
      CREATE HTTP REQUEST EMITTER copied FROM events
        TO holder_api
          METHOD 'POST' PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
          WITHOUT BODY
        FLUSH IMMEDIATE;
      CREATE PLACEMENT on_node_one DOMAIN WIDE REQUIRE NODES WHERE node.name = 'node-1';
      START;
      """
    Then within "30s" DESCRIBE EMITTER "published" on the leader node contains
      """
      status: OK
      """
    And within "30s" DESCRIBE EMITTER "copied" on the leader node contains
      """
      status: OK
      """
    When the controlled NATS endpoint holds what each client sends after 1 publishes
    And endpoint request "delivered" is posted on node "node-1" host "ended-{{test_id}}.example.com" path "/events"
      """
      {"id":"delivered"}
      """
    # The route's batch is open and holds the first request, so the second joins it behind it.
    Then endpoint request "delivered" has not answered within "2s"
    When endpoint request "unconfirmed" is posted on node "node-1" host "ended-{{test_id}}.example.com" path "/events"
      """
      {"id":"unconfirmed"}
      """
    Then NATS JetStream stream "ended_{{test_id}}" eventually contains a payload on subject "ended_out_{{test_id}}"
      """
      {"id":"delivered"}
      """
    And within "60s" DESCRIBE EMITTER "published" on the leader node contains
      """
      didn't receive ack in time
      """
    And HTTP receiver "holder" eventually receives at least 1 request
    When the controlled NATS endpoint sends each connected client a message of 131072 bytes
    Then within "30s" client "observer" receives a runtime error containing "configured maximum is 65536 bytes"
    When HTTP receiver "holder" releases its held responses with "respond 200"
    Then endpoint request "delivered" answers HTTP 200
    And endpoint request "unconfirmed" answers HTTP 503

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
