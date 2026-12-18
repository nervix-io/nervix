Feature: NATS emission
  Scenario Outline: The Nervix client receive limit stops a NATS emitter during its handshake
    Given NATS is running
    And runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And client "observer" is connected to the leader node
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE NATS CLIENT intake_client
        CONFIG { 'addr' = '{{nats_addr}}', 'max_message_size' = 1048576 };
      CREATE NATS CLIENT emitter_client
        CONFIG { 'addr' = '{{nats_addr}}', 'max_message_size' = 64 };
      CREATE NATS SUBJECT INGESTOR intake
        FROM intake_client SUBJECT 'emitter_receive_limit_{{test_id}}'
        QUEUE GROUP 'reader_{{test_id}}' INSTANCES 1 MODE NO ACK
        ON QUIESCE DROP DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE NATS SUBJECT EMITTER output FROM events
        TO emitter_client SUBJECT 'emitter_limit_out_{{test_id}}'
        MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 1s ON LOST IN FLIGHT RESEND
        ENCODE USING event_codec INHERIT ALL FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION events_subscription TO events;
      START;
      """
    Then within "20s" repeatedly publishing NATS message to subject "emitter_receive_limit_{{test_id}}" yields a relay subscription payload
      """
      {"seq":1}
      """
    And within "20s" client "observer" receives a runtime error containing "configured maximum is 64 bytes"
    When these Plexus commands are executed on the leader node
      """
      STOP;
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  # A NATS client receives at most its own max_message_size. A server whose greeting announces a
  # larger max_payload, as one whose limit was raised, is refused as soon as it greets the client,
  # before the client logs in, and the emitter using the client stops at once with a client error
  # naming both sizes. It opens no further connection and publishes nothing.
  @nats_receive_limit
  Scenario Outline: A NATS emitter stops with a client error when its server announces a larger max_payload than its client allows at connect
    Given NATS is running
    And a NATS endpoint the scenario controls is configured
    And runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And client "observer" is connected to the leader node
    And NATS subject "announced_connect_out_{{test_id}}" is observed
    When the controlled NATS endpoint forwards with an advertised maximum of 8192 bytes
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge announced-connect-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT events_endpoint ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR http_events
        FROM events_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE NATS CLIENT emitter_client
        CONFIG { 'addr' = '{{nats_controlled_addr}}', 'max_message_size' = 1024 };
      CREATE NATS SUBJECT EMITTER output FROM events
        TO emitter_client SUBJECT 'announced_connect_out_{{test_id}}'
        MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 1s ON LOST IN FLIGHT RESEND
        ENCODE USING event_codec INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    Then within "20s" client "observer" receives a runtime error containing "announced a maximum message size of 8192 bytes, configured maximum is 1024 bytes"
    And the controlled NATS endpoint accepts no further connection within "5s"
    When http payload is posted to host "announced-connect-{{test_id}}.example.com" path "/events"
      """
      {"seq":1}
      """
    Then the observed broker does not receive a payload within "3s"
    When these Plexus commands are executed on the leader node
      """
      STOP;
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  # The first server announces exactly the client's max_message_size, which the client accepts.
  # When the server comes back announcing more, as after a restart with a larger limit, the
  # client's reconnection is refused as soon as the server greets it, and the emitter stops at once
  # with a client error naming both sizes. It opens no further connection and publishes nothing
  # more.
  @nats_receive_limit
  Scenario Outline: A NATS emitter stops with a client error when its server announces a larger max_payload than its client allows on reconnect
    Given NATS is running
    And a NATS endpoint the scenario controls is configured
    And runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And client "observer" is connected to the leader node
    And NATS subject "announced_reconnect_out_{{test_id}}" is observed
    When the controlled NATS endpoint forwards with an advertised maximum of 1024 bytes
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge announced-reconnect-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT events_endpoint ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR http_events
        FROM events_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE NATS CLIENT emitter_client
        CONFIG { 'addr' = '{{nats_controlled_addr}}', 'max_message_size' = 1024 };
      CREATE NATS SUBJECT EMITTER output FROM events
        TO emitter_client SUBJECT 'announced_reconnect_out_{{test_id}}'
        MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 1s ON LOST IN FLIGHT RESEND
        ENCODE USING event_codec INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    Then within "20s" DESCRIBE EMITTER "output" on the leader node contains
      """
      status: OK
      """
    When http payload is posted to host "announced-reconnect-{{test_id}}.example.com" path "/events"
      """
      {"seq":1}
      """
    Then the observed broker receives a payload
      """
      {"seq":1}
      """
    When the controlled NATS endpoint goes down
    Then the controlled NATS endpoint refuses a client that reconnects
    When the controlled NATS endpoint forwards with an advertised maximum of 8192 bytes
    Then within "20s" client "observer" receives a runtime error containing "announced a maximum message size of 8192 bytes, configured maximum is 1024 bytes"
    And the controlled NATS endpoint accepts no further connection within "5s"
    When http payload is posted to host "announced-reconnect-{{test_id}}.example.com" path "/events"
      """
      {"seq":2}
      """
    Then the observed broker does not receive a payload within "3s"
    When these Plexus commands are executed on the leader node
      """
      STOP;
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  # A server can announce a new max_payload on an open connection, in an updated INFO. One that
  # announces exactly the client's max_message_size changes nothing. One that announces more is
  # refused at once: the emitter using the client stops with a client error naming both sizes,
  # opens no further connection and publishes nothing more.
  @nats_receive_limit
  Scenario Outline: A NATS emitter stops with a client error when its server announces a larger max_payload than its client allows in an updated INFO
    Given NATS is running
    And a NATS endpoint the scenario controls is configured
    And runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And client "observer" is connected to the leader node
    And NATS subject "announced_info_out_{{test_id}}" is observed
    When the controlled NATS endpoint forwards with an advertised maximum of 512 bytes
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge announced-info-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT events_endpoint ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR http_events
        FROM events_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE NATS CLIENT emitter_client
        CONFIG { 'addr' = '{{nats_controlled_addr}}', 'max_message_size' = 1024 };
      CREATE NATS SUBJECT EMITTER output FROM events
        TO emitter_client SUBJECT 'announced_info_out_{{test_id}}'
        MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 1s ON LOST IN FLIGHT RESEND
        ENCODE USING event_codec INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    Then within "20s" DESCRIBE EMITTER "output" on the leader node contains
      """
      status: OK
      """
    When http payload is posted to host "announced-info-{{test_id}}.example.com" path "/events"
      """
      {"seq":1}
      """
    Then the observed broker receives a payload
      """
      {"seq":1}
      """
    When the controlled NATS endpoint sends each connected client an updated INFO announcing a maximum of 1024 bytes
    And http payload is posted to host "announced-info-{{test_id}}.example.com" path "/events"
      """
      {"seq":2}
      """
    Then the observed broker receives a payload
      """
      {"seq":2}
      """
    When the controlled NATS endpoint sends each connected client an updated INFO announcing a maximum of 8192 bytes
    Then within "20s" client "observer" receives a runtime error containing "announced a maximum message size of 8192 bytes, configured maximum is 1024 bytes"
    And the controlled NATS endpoint accepts no further connection within "5s"
    When http payload is posted to host "announced-info-{{test_id}}.example.com" path "/events"
      """
      {"seq":3}
      """
    Then the observed broker does not receive a payload within "3s"
    When these Plexus commands are executed on the leader node
      """
      STOP;
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  @nats_stream_pub_ack @nats_stream_message_id
  Scenario Outline: A NATS STREAM emitter confirms publication and the stream deduplicates a repeated message ID
    Given Kafka is running
    And NATS is running
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "stream_in_{{test_id}}" exists with 1 partitions
    And NATS JetStream stream "orders_{{test_id}}" exists for subject "orders_out_{{test_id}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification ( id STRING, user_id I64 );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( id string, user_id integer );
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_ingress CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR kafka_notifications
        FROM kafka_ingress TOPIC 'stream_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'stream_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE NATS CLIENT nats_main CONFIG { 'addr' = '{{nats_addr}}', 'max_message_size' = 1048576 };
      CREATE NATS STREAM EMITTER stream_output FROM notifications
        TO nats_main STREAM 'orders_{{test_id}}' SUBJECT 'orders_out_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 100ms MAX 1s
          ENCODE USING notification_codec MESSAGE ID input.id
        INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    Then Kafka consumer group "stream_group_{{test_id}}" eventually has 1 consumers
    When Kafka message is published to topic "stream_in_{{test_id}}"
      """
      {"id":"same-order","user_id":42}
      """
    Then NATS JetStream stream "orders_{{test_id}}" eventually contains a payload on subject "orders_out_{{test_id}}"
      """
      {"id":"same-order","user_id":42}
      """
    And within "10s" Kafka consumer group "stream_group_{{test_id}}" next offset for topic "stream_in_{{test_id}}" partition 0 is "at least 1"
    When Kafka message is published to topic "stream_in_{{test_id}}"
      """
      {"id":"same-order","user_id":43}
      """
    Then within "10s" Kafka consumer group "stream_group_{{test_id}}" next offset for topic "stream_in_{{test_id}}" partition 0 is "at least 2"
    And NATS JetStream stream "orders_{{test_id}}" holds exactly 1 messages
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE EMITTER stream_output;
      """
    Then the last command output contains
      """
      STREAM 'orders_{{test_id}}' SUBJECT 'orders_out_{{test_id}}'
      """
    And the last command output contains
      """
      MODE ACK SEQUENTIAL
      """
    And the last command output contains
      """
      MESSAGE ID input.id
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # The emitter's stream and subject are the same for every message, so a subject its stream does
  # not capture holds every message: no stream answers the publish. The emitter keeps what it holds,
  # shows the server's answer as misconfigured, looks its stream up again before each attempt, and
  # delivers once an operator makes its stream capture the subject.
  @nats_stream_expected_stream
  Scenario Outline: A NATS STREAM emitter holds what it publishes while its stream does not capture its subject and delivers it once the stream does
    Given Kafka is running
    And NATS is running
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "outside_in_{{test_id}}" exists with 1 partitions
    And NATS JetStream stream "captured_{{test_id}}" exists for subject "inside_{{test_id}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification ( id STRING );
      CREATE SCHEMA rejection ( error_code STRING );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( id string );
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE RELAY rejections SCHEMA rejection UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_ingress CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR kafka_notifications
        FROM kafka_ingress TOPIC 'outside_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'outside_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE NATS CLIENT nats_main CONFIG { 'addr' = '{{nats_addr}}', 'max_message_size' = 1048576 };
      CREATE NATS STREAM EMITTER stream_output FROM notifications
        TO nats_main STREAM 'captured_{{test_id}}' SUBJECT 'outside_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 100ms MAX 1s
          ENCODE USING notification_codec
        INHERIT ALL FLUSH IMMEDIATE
        ON ANY ERROR SEND TO rejections SET error_code = error.class;
      CREATE SUBSCRIPTION rejections_output TO rejections;
      START;
      """
    Then Kafka consumer group "outside_group_{{test_id}}" eventually has 1 consumers
    When Kafka message is published to topic "outside_in_{{test_id}}"
      """
      {"id":"outside"}
      """
    # No stream answers a subject none captures, so no JetStream error code names the refusal.
    Then within "30s" DESCRIBE EMITTER "stream_output" on the leader node contains
      """
      misconfigured: NATS stream 'captured_{{test_id}}' does not take what is published to subject 'outside_{{test_id}}': no stream found for given subject
      """
    And the last command output reports a reconnect backoff from "100ms" through "1s"
    And the relay subscription does not receive a payload within "2s"
    And within "2s" Kafka consumer group "outside_group_{{test_id}}" next offset for topic "outside_in_{{test_id}}" partition 0 is "below 1"
    When NATS JetStream stream "captured_{{test_id}}" is changed to capture subject "outside_{{test_id}}" too
    Then NATS JetStream stream "captured_{{test_id}}" eventually contains a payload on subject "outside_{{test_id}}"
      """
      {"id":"outside"}
      """
    And within "10s" Kafka consumer group "outside_group_{{test_id}}" next offset for topic "outside_in_{{test_id}}" partition 0 is "at least 1"
    And within "30s" DESCRIBE EMITTER "stream_output" on the leader node contains
      """
      misconfigured: -
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # Another stream than the emitter's captures the subject, so JetStream refuses every message with
  # error code 10060, "expected stream does not match". The emitter keeps each one and shows the
  # refusal as misconfigured, and once GIVE UP AFTER passes it gives the message up with the
  # server's code.
  @nats_stream_expected_stream
  Scenario Outline: A NATS STREAM emitter holds what another stream captures and gives it up with the server's JetStream error code
    Given NATS is running
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And NATS JetStream stream "named_{{test_id}}" exists for subject "named_in_{{test_id}}"
    And NATS JetStream stream "other_{{test_id}}" exists for subject "other_in_{{test_id}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification ( id STRING );
      CREATE SCHEMA rejection (
        id STRING, error_code STRING, operation STRING, external_code STRING OPTIONAL
      );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( id string );
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA notification
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE RELAY rejections SCHEMA rejection UNPARAMETRIZED;
      CREATE VHOST edge nats-mismatch-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT notifications_endpoint ON edge PATH '/notifications';
      CREATE HTTP ENDPOINT INGESTOR http_notifications
        FROM notifications_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING ingest_codec
        TO notifications INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE NATS CLIENT nats_main CONFIG { 'addr' = '{{nats_addr}}', 'max_message_size' = 1048576 };
      CREATE NATS STREAM EMITTER stream_output FROM notifications
        TO nats_main STREAM 'named_{{test_id}}' SUBJECT 'other_in_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 100ms MAX 1s GIVE UP AFTER 3s
          ENCODE USING notification_codec
        INHERIT ALL FLUSH IMMEDIATE
        ON ANY ERROR SEND TO rejections
          SET id = input.id, error_code = error.class, operation = error.operation,
              external_code = error.external_code;
      CREATE SUBSCRIPTION rejections_output TO rejections;
      START;
      """
    And http payload is posted to host "nats-mismatch-{{test_id}}.example.com" path "/notifications"
      """
      [{"id":"mismatched"}]
      """
    Then within "30s" DESCRIBE EMITTER "stream_output" on the leader node contains
      """
      misconfigured: NATS stream 'named_{{test_id}}' does not take what is published to subject 'other_in_{{test_id}}'
      """
    And the last command output contains
      """
      error code 10060
      """
    And within "30s" the relay subscription receives payloads containing all fragments
      """
      "id":"mismatched" | "error_code":"unavailable" | "operation":"publish" | "external_code":"10060"
      """
    And NATS JetStream stream "other_{{test_id}}" holds exactly 0 messages
    And NATS JetStream stream "named_{{test_id}}" holds exactly 0 messages

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A stream can take smaller messages than its server's max_payload. JetStream refuses a larger one
  # with error code 10054, which rejects that message alone as larger than its destination takes,
  # and the emitter publishes the rest.
  @nats_stream_message_maximum
  Scenario Outline: A NATS STREAM emitter rejects a message larger than its stream takes with the server's JetStream error code
    Given NATS is running
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And NATS JetStream stream "bounded_{{test_id}}" exists for subject "bounded_in_{{test_id}}" and takes messages of at most 256 bytes
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification ( id STRING, copies I64 );
      CREATE SCHEMA rejection (
        id STRING, error_code STRING, operation STRING, external_code STRING OPTIONAL
      );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( id string, copies integer );
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA notification
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE RELAY rejections SCHEMA rejection UNPARAMETRIZED;
      CREATE VHOST edge nats-bounded-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT notifications_endpoint ON edge PATH '/notifications';
      CREATE HTTP ENDPOINT INGESTOR http_notifications
        FROM notifications_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING ingest_codec
        TO notifications INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE NATS CLIENT nats_main CONFIG { 'addr' = '{{nats_addr}}', 'max_message_size' = 1048576 };
      CREATE NATS STREAM EMITTER stream_output FROM notifications
        TO nats_main STREAM 'bounded_{{test_id}}' SUBJECT 'bounded_in_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 100ms MAX 1s
          ENCODE USING notification_codec
        INHERIT ALL EXCEPT id
        SET id = repeat(input.id, input.copies)
        FLUSH IMMEDIATE
        ON ANY ERROR SEND TO rejections
          SET id = input.id, error_code = error.class, operation = error.operation,
              external_code = error.external_code;
      CREATE SUBSCRIPTION rejections_output TO rejections;
      START;
      """
    # The second message grows to 600 bytes, which the server's max_payload takes and the stream
    # does not.
    And http payload is posted to host "nats-bounded-{{test_id}}.example.com" path "/notifications"
      """
      [{"id":"small","copies":1},{"id":"large-","copies":100}]
      """
    Then within "10s" the relay subscription receives payloads containing all fragments
      """
      "id":"large-" | "error_code":"destination_limit" | "operation":"publish" | "external_code":"10054"
      """
    And NATS JetStream stream "bounded_{{test_id}}" eventually contains a payload on subject "bounded_in_{{test_id}}"
      """
      {"id":"small","copies":1}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @nats_stream_lost_pub_ack @deloxide_stress @deloxide_stress_restore
  Scenario Outline: A NATS STREAM emitter retries a lost PubAck with the same message ID
    Given Kafka is running
    And NATS is running
    And a NATS endpoint the scenario controls is configured
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "lost_ack_in_{{test_id}}" exists with 1 partitions
    And NATS JetStream stream "lost_ack_{{test_id}}" exists for subject "lost_ack_out_{{test_id}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification ( id STRING, user_id I64 );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( id string, user_id integer );
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_ingress CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR kafka_notifications
        FROM kafka_ingress TOPIC 'lost_ack_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'lost_ack_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE NATS CLIENT nats_main CONFIG { 'addr' = '{{nats_controlled_addr}}', 'max_message_size' = 1048576 };
      CREATE NATS STREAM EMITTER stream_output FROM notifications
        TO nats_main STREAM 'lost_ack_{{test_id}}' SUBJECT 'lost_ack_out_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 1s RETRY POLICY BACKOFF 100ms MAX 1s
          ENCODE USING notification_codec MESSAGE ID input.id
        INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    Then Kafka consumer group "lost_ack_group_{{test_id}}" eventually has 1 consumers
    When the controlled NATS endpoint drops replies after its next publish
    And Kafka message is published to topic "lost_ack_in_{{test_id}}"
      """
      {"id":"kept-id","user_id":42}
      """
    Then NATS JetStream stream "lost_ack_{{test_id}}" eventually contains a payload on subject "lost_ack_out_{{test_id}}"
      """
      {"id":"kept-id","user_id":42}
      """
    And within "10s" the controlled NATS endpoint discards a server reply
    When the controlled NATS endpoint forwards everything
    Then within "15s" the controlled NATS endpoint forwards at least 2 publishes
    And within "15s" Kafka consumer group "lost_ack_group_{{test_id}}" next offset for topic "lost_ack_in_{{test_id}}" partition 0 is "at least 1"
    And NATS JetStream stream "lost_ack_{{test_id}}" holds exactly 1 messages

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @slots_8 @nats_core_connection_loss @deloxide_stress
  # Padding belongs to the external write under test. Relay hops carry the same 12000 sequence
  # records, and the emitter constructs their 1000-byte padding before its client sees them.
  Scenario Outline: A core NATS write retries every record through connection loss
    Given NATS is running
    And a NATS endpoint the scenario controls is configured
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And NATS subject "core_loss_out_{{test_id}}" is observed
    Given the leader node is configured with these Plexus statements
      """
      CREATE SCHEMA core_loss_input ( sequence I64 );
      CREATE SCHEMA core_loss_event ( sequence I64, padding STRING );
      CREATE WIRE JSON SCHEMA core_loss_wire MODE STRICT ( sequence integer, padding string );
      CREATE JAQ JSON CODEC core_loss_input_codec TO SCHEMA core_loss_input
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE WIRE JSON CODEC core_loss_codec FROM WIRE SCHEMA core_loss_wire TO SCHEMA core_loss_event;
      CREATE RELAY core_loss_events SCHEMA core_loss_input UNPARAMETRIZED;
      CREATE NATS CLIENT core_loss_in CONFIG { 'addr' = '{{nats_addr}}', 'max_message_size' = 1048576 };
      CREATE NATS SUBJECT INGESTOR core_loss_ingestor
        FROM core_loss_in SUBJECT 'core_loss_in_{{test_id}}'
        QUEUE GROUP 'core_loss_group_{{test_id}}' INSTANCES 1 MODE NO ACK
        ON QUIESCE DROP DECODE USING core_loss_input_codec
        TO core_loss_events
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE;
      CREATE NATS CLIENT core_loss_out CONFIG {
        'addr' = '{{nats_controlled_addr}}', 'max_message_size' = 1048576,
        'timeout_ms' = '60000'
      };
      CREATE NATS SUBJECT EMITTER core_loss_output FROM core_loss_events
        TO core_loss_out SUBJECT 'core_loss_out_{{test_id}}'
          MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 1s ON LOST IN FLIGHT RESEND
          ENCODE USING core_loss_codec
        INHERIT ALL
        SET padding = repeat('x', 1000)
        FLUSH IMMEDIATE;
      START;
      """
    Then within "30s" DESCRIBE INGESTOR "core_loss_ingestor" on the leader node contains
      """
      ready: true
      """
    When the controlled NATS endpoint holds what each client sends after 0 publishes
    And a NATS message carrying records 1 to 12000 by field "sequence" is published to subject "core_loss_in_{{test_id}}"
    Then within "60s" the controlled NATS endpoint has stopped reading a publish
    When the controlled NATS connection is lost during publication
    Then within "180s" the observed broker receives every record from 1 to 12000 by field "sequence", with 1000 padding bytes

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @slots_8 @nats_core_connection_loss @nats_core_stop_connection_loss @deloxide_stress
  Scenario Outline: Nervix reports a core NATS connection change during STOP
    Given NATS is running
    And a NATS endpoint the scenario controls is configured
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And NATS subject "core_loss_out_{{test_id}}" is observed
    Given the leader node is configured with these Plexus statements
      """
      CREATE SCHEMA core_loss_input ( sequence I64 );
      CREATE SCHEMA core_loss_event ( sequence I64, padding STRING );
      CREATE WIRE JSON SCHEMA core_loss_wire MODE STRICT ( sequence integer, padding string );
      CREATE JAQ JSON CODEC core_loss_input_codec TO SCHEMA core_loss_input
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE WIRE JSON CODEC core_loss_codec FROM WIRE SCHEMA core_loss_wire TO SCHEMA core_loss_event;
      CREATE RELAY core_loss_events SCHEMA core_loss_event UNPARAMETRIZED;
      CREATE NATS CLIENT core_loss_in CONFIG { 'addr' = '{{nats_addr}}', 'max_message_size' = 1048576 };
      CREATE NATS SUBJECT INGESTOR core_loss_ingestor
        FROM core_loss_in SUBJECT 'core_loss_in_{{test_id}}'
        QUEUE GROUP 'core_loss_group_{{test_id}}' INSTANCES 1 MODE NO ACK
        ON QUIESCE DROP DECODE USING core_loss_input_codec
        TO core_loss_events
          INHERIT ALL
          SET padding = repeat('x', 1000)
          UNPARAMETRIZED
          FLUSH IMMEDIATE;
      CREATE NATS CLIENT core_loss_out CONFIG {
        'addr' = '{{nats_controlled_addr}}', 'max_message_size' = 1048576,
        'timeout_ms' = '60000'
      };
      CREATE NATS SUBJECT EMITTER core_loss_output FROM core_loss_events
        TO core_loss_out SUBJECT 'core_loss_out_{{test_id}}'
          MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 1s
          ON LOST IN FLIGHT RESEND ENCODE USING core_loss_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    Then within "30s" DESCRIBE INGESTOR "core_loss_ingestor" on the leader node contains
      """
      ready: true
      """
    When the controlled NATS endpoint holds what each client sends after 0 publishes
    And a NATS message carrying records 1 to 12000 by field "sequence" is published to subject "core_loss_in_{{test_id}}"
    Then within "60s" the controlled NATS endpoint has stopped reading a publish
    When the controlled NATS connection is lost during STOP
    Then within "30s" the active session observes a server error containing
      """
      connection changed before
      """
    And the last server error contains
      """
      pending records were flushed
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @slots_8
  Scenario Outline: NATS SUBJECT emitter drains a wide columnar batch in order without duplicates
    Given NATS is running
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And NATS subject "columnar_out_{{test_id}}" is observed
    When these Plexus commands are executed
      """
      CREATE SCHEMA columnar_event (
        sequence I64,
        tenant STRING,
        secret STRING SENSITIVE,
        metric_01 I64,
        metric_02 I64,
        metric_03 I64,
        metric_04 I64,
        metric_05 I64,
        metric_06 I64,
        metric_07 I64,
        metric_08 I64,
        metric_09 I64
      );

      CREATE WIRE JSON SCHEMA columnar_event_wire MODE STRICT (
        sequence integer,
        tenant string,
        secret string,
        metric_01 integer,
        metric_02 integer,
        metric_03 integer,
        metric_04 integer,
        metric_05 integer,
        metric_06 integer,
        metric_07 integer,
        metric_08 integer,
        metric_09 integer
      );

      CREATE WIRE JSON CODEC columnar_event_codec
        FROM WIRE SCHEMA columnar_event_wire
        TO SCHEMA columnar_event;

      CREATE SCHEMA tenant_branch (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY columnar_events SCHEMA columnar_event PARAMETRIZED BY by_tenant CAPACITY 64;

      CREATE NATS CLIENT nats_main
        CONFIG {
          'addr' = '{{nats_addr}}', 'max_message_size' = 1048576
        };

      CREATE NATS SUBJECT INGESTOR columnar_events_in
        FROM nats_main SUBJECT 'columnar_in_{{test_id}}'
        QUEUE GROUP 'columnar_in_group_{{test_id}}' INSTANCES 1 MODE NO ACK
        ON QUIESCE DROP DECODE USING columnar_event_codec
        TO columnar_events
        INHERIT ALL
        PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH EACH 2s MAX BATCH SIZE 16MiB;

      CREATE NATS SUBJECT EMITTER columnar_events_out
        FROM columnar_events
        ATTACHED
        TO nats_main SUBJECT 'columnar_out_{{test_id}}'
          MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s
          ON LOST IN FLIGHT RESEND ENCODE USING columnar_event_codec
        INHERIT ALL EXCEPT secret
        SET secret = leak_sensitive(input.secret)
        INVOKE write_header("route", "primary"),
               write_header("route", "columnar")
        FLUSH IMMEDIATE;
      START;
      """
    # Exercise both remote hops in the three-node example, before any record is published.
    And these Plexus commands are executed
      """
      RELOCATE INGESTOR columnar_events_in ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY columnar_events ONTO NODE <relay_node> IGNORE PREFERENCES;
      RELOCATE EMITTER columnar_events_out ONTO NODE node-1 IGNORE PREFERENCES;
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=ingestor name=columnar_events_in unit=instance:0 owner=node-1
      """
    And the last command output contains
      """
      - domain={{domain}} kind=relay name=columnar_events owner=<relay_node>
      """
    And the last command output contains
      """
      - domain={{domain}} kind=emitter name=columnar_events_out owner=node-1
      """
    Then the last cluster status owner for scheduled "ingestor" "columnar_events_in" is saved as placeholder "columnar_ingestor_owner"
    When emitter "columnar_events_out" enters stall mode
    And <message_count> sequential NATS messages are published to subject "columnar_in_{{test_id}}"
      """
      {"sequence":{{sequence}},"tenant":"acme","secret":"visible-by-explicit-leak","metric_01":1,"metric_02":2,"metric_03":3,"metric_04":4,"metric_05":5,"metric_06":6,"metric_07":7,"metric_08":8,"metric_09":9}
      """
    Then node "{{columnar_ingestor_owner}}" observability metric "nervix_messages_total" with labels eventually equals <message_count>
      """
      target_kind="INGESTOR"
      target="columnar_events_in"
      direction="sent"
      relay="columnar_events"
      """
    When emitter "columnar_events_out" leaves stall mode
    # The independent sequence observation drains the complete burst while the runner polls
    # other scenarios, retaining the original deadline and every sequence/header assertion.
    Then within "90s" the observed broker receives <message_count> messages in sequence by field "sequence" with headers
      """
      route=primary
      route=columnar
      """

    Examples:
      | cluster_size | relay_node | message_count |
      | 1            | node-1     | 32768         |
      | 3            | node-2     | 32768         |

  Scenario Outline: NATS SUBJECT emitter publishes JSON payloads from a relay
    Given MQTT is running
    And NATS is running
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And NATS subject "notifications_out_{{test_id}}" is observed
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
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE NATS CLIENT nats_main
        CONFIG {
          'addr' = '{{nats_addr}}', 'max_message_size' = 1048576
        };
        CREATE NATS SUBJECT EMITTER nats_notifications FROM notifications TO nats_main SUBJECT 'notifications_out_{{test_id}}' MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ON LOST IN FLIGHT RESEND ENCODE USING notification_codec
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        START;
      """
    And emitter "nats_notifications" enters stall mode
    And MQTT message is published to topic "notifications_in_{{test_id}}"
      """
      {"user_id":42}
      """
    Then within "10s" DESCRIBE EMITTER "nats_notifications" on the leader node contains
      """
      transient error: fault injector stalled emitter publish
      """
    And the last command output contains
      """
      reconnect backoff:
      """
    And emitter "nats_notifications" leaves fault mode
    Then the observed broker receives a payload
      """
      {"user_id":42}
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  Scenario Outline: NATS SUBJECT emitter honors its flush deadline during sustained input collection
    # The message count stays below Core NATS's bounded subscription queue. The emitter's input
    # and output size limits are deliberately above this narrow batch's Arrow footprint, so
    # their independent timers must make progress.
    Given NATS is running
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And NATS subject "narrow_out_{{test_id}}" is observed
    When these Plexus commands are executed
      """
      CREATE SCHEMA narrow_event (
        sequence I64,
        tenant STRING,
        service STRING
      );

      CREATE WIRE JSON SCHEMA narrow_event_wire MODE LOOSE (
        sequence integer,
        tenant string,
        service string
      );

      CREATE WIRE JSON CODEC narrow_event_codec
        FROM WIRE SCHEMA narrow_event_wire
        TO SCHEMA narrow_event;

      CREATE RELAY narrow_events SCHEMA narrow_event UNPARAMETRIZED CAPACITY 64;

      CREATE NATS CLIENT nats_main
        CONFIG {
          'addr' = '{{nats_addr}}', 'max_message_size' = 1048576
        };

      CREATE NATS SUBJECT INGESTOR narrow_events_in
        FROM nats_main SUBJECT 'narrow_in_{{test_id}}'
        QUEUE GROUP 'narrow_in_group_{{test_id}}' INSTANCES 1 MODE NO ACK
        ON QUIESCE DROP DECODE USING narrow_event_codec
        TO narrow_events
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH EACH 1s MAX BATCH SIZE 64MiB;

      CREATE NATS SUBJECT EMITTER narrow_events_out
        FROM narrow_events
        COLLECT FOR 1ms MAX BATCH SIZE 64MiB
        ATTACHED
        TO nats_main SUBJECT 'narrow_out_{{test_id}}'
          MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s
          ON LOST IN FLIGHT RESEND ENCODE USING narrow_event_codec
        INHERIT ALL
        INVOKE write_header("route", "narrow")
        FLUSH EACH 100ms MAX BATCH SIZE 64MiB;
      START;
      """
    And these Plexus commands are executed
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "emitter" "narrow_events_out" is saved as placeholder "narrow_emitter_owner"
    When <message_count> sequential NATS messages are published to subject "narrow_in_{{test_id}}"
      """
      {"sequence":{{sequence}},"tenant":"acme","service":"checkout","dropped_by_loose":"x","also_dropped":1}
      """
    # Assert on the emitter's own counter first. If this passes but the broker assertion
    # below fails, the loss is downstream of Nervix (NATS or the observer); if it fails,
    # the emitter itself never published the messages.
    Then within "90s" node "{{narrow_emitter_owner}}" observability metric "nervix_messages_total" with labels eventually equals <message_count>
      """
      target_kind="EMITTER"
      target="narrow_events_out"
      direction="sent"
      relay="narrow_events"
      """
    # Verify every sequence and header on the observation's runtime task, so a loaded scenario
    # runner cannot spend the delivery budget between polls of an already buffered message.
    Then within "90s" the observed broker receives <message_count> messages in sequence by field "sequence" with headers
      """
      route=narrow
      """

    Examples:
      | cluster_size | message_count |
      | 1            | 32768         |
      | 3            | 32768         |

  @nats_jetstream_missing_stream
  Scenario Outline: NATS STREAM emitter waits for its named stream before publishing
    Given Kafka is running
    And NATS is running
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "jetstream_in_{{test_id}}" exists with 1 partitions
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification ( user_id I64 );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
      CREATE SCHEMA user_id_branch ( user_id I64 );
      CREATE PARAMETRIZER by_kafka_notifications SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_kafka_notifications;
      CREATE KAFKA CLIENT kafka_ingress CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR kafka_notifications
        FROM kafka_ingress TOPIC 'jetstream_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'jetstream_boundary_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s
            RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications
          INHERIT ALL
          PARAMETRIZED BY by_kafka_notifications
          SET user_id = message.user_id
          FLUSH IMMEDIATE;
      CREATE NATS CLIENT nats_main CONFIG { 'addr' = '{{nats_addr}}', 'max_message_size' = 1048576 };
      CREATE NATS STREAM EMITTER nats_jetstream FROM notifications
        TO nats_main STREAM 'notifications_{{test_id}}' SUBJECT 'jetstream_out_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 1s
            RETRY POLICY BACKOFF 100ms MAX 500ms
          ENCODE USING notification_codec
        INHERIT ALL
        <batch>
        FLUSH IMMEDIATE;
      START;
      """
    Then Kafka consumer group "jetstream_boundary_group_{{test_id}}" eventually has 1 consumers
    When Kafka message is published to topic "jetstream_in_{{test_id}}"
      """
      {"user_id":42}
      """
    Then within "2s" Kafka consumer group "jetstream_boundary_group_{{test_id}}" next offset for topic "jetstream_in_{{test_id}}" partition 0 is "below 1"
    And within "10s" DESCRIBE EMITTER "nats_jetstream" on the leader node contains
      """
      misconfigured: NATS stream 'notifications_{{test_id}}' does not exist
      """
    And the last command output contains
      """
      reconnect backoff: 500ms
      """
    When NATS JetStream stream "notifications_{{test_id}}" is provisioned for subject "jetstream_out_{{test_id}}"
    Then NATS JetStream stream "notifications_{{test_id}}" eventually contains a payload on subject "jetstream_out_{{test_id}}"
      """
      <payload>
      """
    And within "5s" Kafka consumer group "jetstream_boundary_group_{{test_id}}" next offset for topic "jetstream_in_{{test_id}}" partition 0 is "at least 1"

    # A batch payload is one stream message, so its PubAck is the completion point.
    Examples:
      | cluster_size | batch                              | payload          |
      | 1            |                                    | {"user_id":42}   |
      | 3            |                                    | {"user_id":42}   |
      | 1            | BATCH MAX MESSAGES 2 MAX SIZE 1KiB | [{"user_id":42}] |
      | 3            | BATCH MAX MESSAGES 2 MAX SIZE 1KiB | [{"user_id":42}] |

  # One NATS message carries every record, which the ingest codec splits into one batch, so the
  # emitter hands all of them to JetStream in one publish. The emitter publishes through an endpoint
  # the scenario controls, which forwards its first 16 publishes and then stops reading from it, as
  # a server that stopped reading would. JetStream answers those 16, while the records behind them
  # back up in the client until it cannot take another one within ACK TIMEOUT. The confirmation
  # window settles the 16 answers JetStream already gave before the publish fails, so the retry
  # after the endpoint forwards again never sends those records a second time. A record the client
  # had taken without an answer reaches the stream again, as at-least-once delivery allows.
  @nats_jetstream_confirmation_window
  # Keep artificial backpressure padding at the emitter, after the cross-node relay hops.
  Scenario Outline: A NATS JetStream emitter never resends the records JetStream confirmed before its client stopped taking records
    Given NATS is running
    And a NATS endpoint the scenario controls is configured
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And NATS JetStream stream "window_{{test_id}}" exists for subject "window_out_{{test_id}}"
    When these Plexus statements are executed on the leader node
      """
      CREATE SCHEMA window_input ( sequence I64 );
      CREATE SCHEMA window_record ( sequence I64, padding STRING );
      CREATE WIRE JSON SCHEMA window_record_wire MODE STRICT ( sequence integer, padding string );
      CREATE JAQ JSON CODEC window_input_codec TO SCHEMA window_input
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE WIRE JSON CODEC window_record_codec
        FROM WIRE SCHEMA window_record_wire
        TO SCHEMA window_record;
      CREATE RELAY window_records SCHEMA window_input UNPARAMETRIZED;
      CREATE NATS CLIENT nats_in CONFIG { 'addr' = '{{nats_addr}}', 'max_message_size' = 1048576 };
      CREATE NATS SUBJECT INGESTOR window_in
        FROM nats_in SUBJECT 'window_in_{{test_id}}' QUEUE GROUP 'window_in_group_{{test_id}}' INSTANCES 1 MODE NO ACK
        ON QUIESCE DROP DECODE USING window_input_codec
        TO window_records
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE;
      CREATE NATS CLIENT nats_out CONFIG { 'addr' = '{{nats_controlled_addr}}', 'max_message_size' = 1048576 };
      CREATE NATS STREAM EMITTER window_out FROM window_records
        TO nats_out STREAM 'window_{{test_id}}' SUBJECT 'window_out_{{test_id}}'
          MODE ACK PARALLEL MAX 16384 ACK TIMEOUT 3s
            RETRY POLICY BACKOFF 100ms MAX 1s
          ENCODE USING window_record_codec
        INHERIT ALL
        SET padding = repeat('x', 1000)
        FLUSH IMMEDIATE;
      START;
      """
    Then within "30s" DESCRIBE INGESTOR "window_in" on the leader node contains
      """
      ready: true
      """
    When the controlled NATS endpoint holds what each client sends after 16 publishes
    And a NATS message carrying records 1 to 12000 by field "sequence" is published to subject "window_in_{{test_id}}"
    Then within "60s" DESCRIBE EMITTER "window_out" on the leader node contains
      """
      timed out: didn't receive ack in time
      """
    When the controlled NATS endpoint forwards everything
    Then within "180s" NATS JetStream stream "window_{{test_id}}" holds every record from 1 to 12000 by field "sequence", and records 1 to 16 exactly once, with 1000 padding bytes

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A core NATS write delivers its records once the client flushed them to its socket. The emitter
  # publishes through an endpoint the scenario controls, which goes down, so the client holds the
  # three records one write hands it and the write runs out of the client's timeout_ms with its
  # records unresolved. Every retry first waits for the client to flush what it holds and hands it
  # nothing more, so the client holds one copy of each record. STOP ends the emitter either by
  # draining it, whose retry waits for the client to send what it holds and then sends its own copy
  # of each record, or by finishing it, which flushes what the client holds. Either way STOP returns
  # only once the endpoint forwards again, and every held record reaches the subscriber, a retried
  # one possibly twice.
  @nats_finish_at_stop @emitter_finish_at_stop @deloxide_stress @emitter_outcomes
  Scenario Outline: STOP sends the records a core NATS write left with its client
    Given NATS is running
    And a NATS endpoint the scenario controls is configured
    And schema change drain timeout is configured as "60s"
    And entity gate deadline is configured as "60s"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And NATS subject "held_out_{{test_id}}" is observed
    When these Plexus statements are executed on the leader node
      """
      CREATE SCHEMA held_event ( sequence I64 );
      CREATE WIRE JSON SCHEMA held_event_wire MODE STRICT ( sequence integer );
      CREATE JAQ JSON CODEC held_events_codec TO SCHEMA held_event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE WIRE JSON CODEC held_event_codec FROM WIRE SCHEMA held_event_wire TO SCHEMA held_event;
      CREATE RELAY held_events SCHEMA held_event UNPARAMETRIZED;
      CREATE VHOST edge held-nats-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT held_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR held_ingestor
        FROM held_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING held_events_codec
        TIMESTAMP NOW
        TO held_events
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE;
      CREATE NATS CLIENT held_nats CONFIG {
        'addr' = '{{nats_controlled_addr}}', 'max_message_size' = 1048576,
        'timeout_ms' = '1000'
      };
      CREATE NATS SUBJECT EMITTER held_output FROM held_events
        TO held_nats SUBJECT 'held_out_{{test_id}}'
          MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 1s
        ON LOST IN FLIGHT RESEND ENCODE USING held_event_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    And http payload is posted to node "node-1" with host "held-nats-{{test_id}}.example.com" path "/events"
      """
      [{"sequence":0}]
      """
    Then the observed broker receives a payload
      """
      {"sequence":0}
      """
    When the controlled NATS endpoint goes down
    Then the controlled NATS endpoint refuses a client that reconnects
    When http payload is posted to node "node-1" with host "held-nats-{{test_id}}.example.com" path "/events"
      """
      [{"sequence":1},{"sequence":2},{"sequence":3}]
      """
    Then within "30s" DESCRIBE EMITTER "held_output" on the leader node contains
      """
      did not finish within timeout_ms 1s
      """
    And the last command output owner is saved as placeholder "finish_owner"
    When STOP runs while the controlled NATS endpoint forwards everything after "2s"
    Then STOP completed after the controlled NATS endpoint forwarded everything
    And within "30s" the observed broker receives payloads
      """
      {"sequence":1}
      {"sequence":2}
      {"sequence":3}
      """

    And node "{{finish_owner}}" records one completed transport finish for emitter "held_output"
    And node "{{finish_owner}}" observability metric "nervix_emitter_transient_failure" with labels eventually equals 0
      """
      emitter="held_output"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
