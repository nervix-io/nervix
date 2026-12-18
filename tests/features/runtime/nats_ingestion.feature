Feature: NATS ingestion
  # A NATS client receives at most its own max_message_size, the whole protocol frame of one
  # message. A server announcing a max_payload up to that size is accepted at every connection, as
  # here after a reconnect to a server announcing less than the client's 1024 bytes, or exactly
  # 1024. Because max_payload counts a message's headers and payload but not its protocol line, a
  # frame above the client's limit can still arrive, and it stops the ingestor using the client
  # with a client error.
  @nats_receive_limit
  Scenario Outline: The Nervix client receive limit stops a NATS ingestor on a frame above it after a reconnect to a server announcing <server_max> bytes
    Given NATS is running
    And a NATS endpoint the scenario controls is configured
    And runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And client "observer" is connected to the leader node
    When the controlled NATS endpoint forwards with an advertised maximum of 512 bytes
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE NATS CLIENT receive_client
        CONFIG { 'addr' = '{{nats_controlled_addr}}', 'max_message_size' = 1024 };
      CREATE NATS SUBJECT INGESTOR intake
        FROM receive_client SUBJECT 'receive_limit_{{test_id}}'
        QUEUE GROUP 'reader_{{test_id}}' INSTANCES 1 MODE NO ACK
        ON QUIESCE DROP DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION events_subscription TO events;
      START;
      """
    Then within "20s" DESCRIBE INGESTOR "intake" on the leader node contains
      """
      ready: true
      """
    When NATS message is published to subject "receive_limit_{{test_id}}"
      """
      {"seq":1}
      """
    Then within "20s" the relay subscription receives payloads
      """
      "seq":1
      """
    When the controlled NATS endpoint goes down
    Then the controlled NATS endpoint refuses a client that reconnects
    When the controlled NATS endpoint forwards with an advertised maximum of <server_max> bytes
    Then within "20s" DESCRIBE INGESTOR "intake" on the leader node contains
      """
      ready: true
      """
    When NATS message is published to subject "receive_limit_{{test_id}}"
      """
      {"seq":2}
      """
    Then within "20s" the relay subscription receives payloads
      """
      "seq":2
      """
    When a NATS message carrying records 1 to 150 by field "seq" is published to subject "receive_limit_{{test_id}}"
    Then within "20s" client "observer" receives a runtime error containing "configured maximum is 1024 bytes"
    When NATS message is published to subject "receive_limit_{{test_id}}"
      """
      {"seq":151}
      """
    Then the relay subscription does not receive a payload containing fragments within "3s"
      """
      "seq":151
      """
    When these Plexus commands are executed on the leader node
      """
      STOP;
      """

    Examples:
      | cluster_size | replica_count | server_max |
      | 1            | 0             | 512        |
      | 3            | 1             | 512        |
      | 1            | 0             | 1024       |
      | 3            | 1             | 1024       |

  # A server whose greeting announces a larger max_payload than the client's max_message_size, as
  # one whose limit was raised, is refused as soon as it greets the client, before the client logs
  # in. The ingestor using the client stops at once with a client error naming both sizes. It
  # opens no further connection and reads nothing.
  @nats_receive_limit
  Scenario Outline: A NATS ingestor stops with a client error when its server announces a larger max_payload than its client allows at connect
    Given NATS is running
    And a NATS endpoint the scenario controls is configured
    And runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And client "observer" is connected to the leader node
    When the controlled NATS endpoint forwards with an advertised maximum of 8192 bytes
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE NATS CLIENT receive_client
        CONFIG { 'addr' = '{{nats_controlled_addr}}', 'max_message_size' = 1024 };
      CREATE NATS SUBJECT INGESTOR intake
        FROM receive_client SUBJECT 'announced_connect_{{test_id}}'
        QUEUE GROUP 'reader_{{test_id}}' INSTANCES 1 MODE NO ACK
        ON QUIESCE DROP DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION events_subscription TO events;
      START;
      """
    Then within "20s" client "observer" receives a runtime error containing "announced a maximum message size of 8192 bytes, configured maximum is 1024 bytes"
    And the controlled NATS endpoint accepts no further connection within "5s"
    When NATS message is published to subject "announced_connect_{{test_id}}"
      """
      {"seq":1}
      """
    Then the relay subscription does not receive a payload containing fragments within "3s"
      """
      "seq":1
      """
    When these Plexus commands are executed on the leader node
      """
      STOP;
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  # A server that comes back announcing a larger max_payload than the client's max_message_size, as
  # after a restart with a larger limit, is refused as soon as it greets the reconnecting client.
  # The first server announced exactly the client's limit, which the client accepted. The ingestor
  # stops at once with a client error naming both sizes, opens no further connection and reads
  # nothing more.
  @nats_receive_limit
  Scenario Outline: A NATS ingestor stops with a client error when its server announces a larger max_payload than its client allows on reconnect
    Given NATS is running
    And a NATS endpoint the scenario controls is configured
    And runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And client "observer" is connected to the leader node
    When the controlled NATS endpoint forwards with an advertised maximum of 1024 bytes
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE NATS CLIENT receive_client
        CONFIG { 'addr' = '{{nats_controlled_addr}}', 'max_message_size' = 1024 };
      CREATE NATS SUBJECT INGESTOR intake
        FROM receive_client SUBJECT 'announced_reconnect_{{test_id}}'
        QUEUE GROUP 'reader_{{test_id}}' INSTANCES 1 MODE NO ACK
        ON QUIESCE DROP DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION events_subscription TO events;
      START;
      """
    Then within "20s" DESCRIBE INGESTOR "intake" on the leader node contains
      """
      ready: true
      """
    When NATS message is published to subject "announced_reconnect_{{test_id}}"
      """
      {"seq":1}
      """
    Then within "20s" the relay subscription receives payloads
      """
      "seq":1
      """
    When the controlled NATS endpoint goes down
    Then the controlled NATS endpoint refuses a client that reconnects
    When the controlled NATS endpoint forwards with an advertised maximum of 8192 bytes
    Then within "20s" client "observer" receives a runtime error containing "announced a maximum message size of 8192 bytes, configured maximum is 1024 bytes"
    And the controlled NATS endpoint accepts no further connection within "5s"
    When NATS message is published to subject "announced_reconnect_{{test_id}}"
      """
      {"seq":2}
      """
    Then the relay subscription does not receive a payload containing fragments within "3s"
      """
      "seq":2
      """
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
  # refused at once: the ingestor using the client stops with a client error naming both sizes,
  # opens no further connection and reads nothing more.
  @nats_receive_limit
  Scenario Outline: A NATS ingestor stops with a client error when its server announces a larger max_payload than its client allows in an updated INFO
    Given NATS is running
    And a NATS endpoint the scenario controls is configured
    And runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And client "observer" is connected to the leader node
    When the controlled NATS endpoint forwards with an advertised maximum of 512 bytes
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE NATS CLIENT receive_client
        CONFIG { 'addr' = '{{nats_controlled_addr}}', 'max_message_size' = 1024 };
      CREATE NATS SUBJECT INGESTOR intake
        FROM receive_client SUBJECT 'announced_info_{{test_id}}'
        QUEUE GROUP 'reader_{{test_id}}' INSTANCES 1 MODE NO ACK
        ON QUIESCE DROP DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION events_subscription TO events;
      START;
      """
    Then within "20s" DESCRIBE INGESTOR "intake" on the leader node contains
      """
      ready: true
      """
    When NATS message is published to subject "announced_info_{{test_id}}"
      """
      {"seq":1}
      """
    Then within "20s" the relay subscription receives payloads
      """
      "seq":1
      """
    When the controlled NATS endpoint sends each connected client an updated INFO announcing a maximum of 1024 bytes
    And NATS message is published to subject "announced_info_{{test_id}}"
      """
      {"seq":2}
      """
    Then within "20s" the relay subscription receives payloads
      """
      "seq":2
      """
    When the controlled NATS endpoint sends each connected client an updated INFO announcing a maximum of 8192 bytes
    Then within "20s" client "observer" receives a runtime error containing "announced a maximum message size of 8192 bytes, configured maximum is 1024 bytes"
    And the controlled NATS endpoint accepts no further connection within "5s"
    When NATS message is published to subject "announced_info_{{test_id}}"
      """
      {"seq":3}
      """
    Then the relay subscription does not receive a payload containing fragments within "3s"
      """
      "seq":3
      """
    When these Plexus commands are executed on the leader node
      """
      STOP;
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  Scenario Outline: NATS ingestor delivers JSON payloads to a subscribed relay
    Given NATS is running
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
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
        CREATE IF NOT EXISTS PARAMETRIZER by_nats_notifications SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_nats_notifications;
        CREATE NATS CLIENT nats_main
        CONFIG {
          'addr' = '{{nats_addr}}', 'max_message_size' = 1048576
        };
        CREATE NATS SUBJECT INGESTOR nats_notifications
        FROM nats_main SUBJECT '<subscribe_subject>' QUEUE GROUP 'nats_notifications_group_{{test_id}}' INSTANCES <instances> MODE NO ACK
        ON QUIESCE DROP DECODE USING notification_codec
        FILTER WHERE payload.bytes > (CAST::< U64 >(0))
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_nats_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE SUBSCRIPTION notifications_subscription TO notifications;
        START;
      """
    And NATS message is published to subject "<publish_subject>"
      """
      {"user_id":42}
      """
    And NATS message is published to subject "<publish_subject>"
      """
      {"user_id":43}
      """
    Then within "10s" the relay subscription receives payloads
      """
      "user_id":42
      "user_id":43
      """

    Examples:
      | cluster_size | instances | replica_count | subscribe_subject           | publish_subject                      |
      | 1            | 1         | 0             | notifications_{{test_id}}   | notifications_{{test_id}}            |
      | 1            | 2         | 0             | notifications_{{test_id}}   | notifications_{{test_id}}            |
      | 3            | 2         | 1             | notifications_{{test_id}}   | notifications_{{test_id}}            |
      | 1            | 1         | 0             | notifications_{{test_id}}.* | notifications_{{test_id}}.created    |
      | 3            | 2         | 1             | notifications_{{test_id}}.> | notifications_{{test_id}}.created.eu |

  Scenario Outline: NATS ingestor reports transient source failures and recovers
    Given NATS is running
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When ingestor "nats_notifications" enters fault mode
    And these Plexus commands are executed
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
        CREATE IF NOT EXISTS PARAMETRIZER by_nats_notifications SCHEMA user_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_nats_notifications;
        CREATE NATS CLIENT nats_main
        CONFIG {
          'addr' = '{{nats_addr}}', 'max_message_size' = 1048576
        };
        CREATE NATS SUBJECT INGESTOR nats_notifications
        FROM nats_main SUBJECT 'notifications_reconnect_{{test_id}}' QUEUE GROUP 'nats_notifications_reconnect_group_{{test_id}}' INSTANCES 1 MODE NO ACK
        ON QUIESCE DROP DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_nats_notifications
        SET user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE SUBSCRIPTION notifications_subscription TO notifications;
        START;
      """
    Then within "5s" DESCRIBE INGESTOR "nats_notifications" on the leader node contains
      """
      transient error: ingestor fault injector failed intake
      """
    When ingestor "nats_notifications" leaves fault mode
    Then within "10s" repeatedly publishing NATS message to subject "notifications_reconnect_{{test_id}}" yields a relay subscription payload
      """
      {"user_id":43}
      """
    And the last relay subscription payload contains key fragment '{"user_id":43}'
    And within "5s" DESCRIBE INGESTOR "nats_notifications" on the leader node contains
      """
      transient error: -
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  # The ingestor reads through an endpoint the scenario controls, so the NATS server can go down for
  # this ingestor alone while the other scenarios keep sharing it. A lost connection ends the
  # subscription and the host reopens it on its reconnect cadence: DESCRIBE INGESTOR shows the failed
  # reconnects and a growing delay. A successful subscription makes the ingestor ready; the previous
  # failure and backoff remain until the next accepted batch proves progress.
  @nats_ingestor_lost_connection
  Scenario Outline: NATS ingestor reports a lost server connection and reconnects on its reconnect cadence
    Given NATS is running
    And a NATS endpoint the scenario controls is configured
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus statements are executed on the leader node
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
      CREATE NATS CLIENT nats_main
        CONFIG {
          'addr' = '{{nats_controlled_addr}}', 'max_message_size' = 1048576
        };
      CREATE NATS SUBJECT INGESTOR nats_notifications
        FROM nats_main SUBJECT 'notifications_lost_{{test_id}}' QUEUE GROUP 'nats_notifications_lost_group_{{test_id}}' INSTANCES 1 MODE NO ACK
        ON QUIESCE DROP DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE SUBSCRIPTION notifications_subscription TO notifications;
      START;
      """
    Then within "30s" DESCRIBE INGESTOR "nats_notifications" on the leader node contains
      """
      ready: true
      """
    When NATS message is published to subject "notifications_lost_{{test_id}}"
      """
      {"user_id":41}
      """
    Then within "30s" the relay subscription receives payloads
      """
      "user_id":41
      """
    When the controlled NATS endpoint goes down
    Then within "30s" DESCRIBE INGESTOR "nats_notifications" on the leader node contains
      """
      transient error: expected INFO, got nothing
      """
    # The wait only grows while the endpoint stays down, so an observer that misses one of its values
    # still sees that it passed eight seconds.
    And within "60s" DESCRIBE INGESTOR "nats_notifications" on the leader node reports a reconnect backoff of at least "8s"
    When the controlled NATS endpoint forwards everything
    Then within "30s" DESCRIBE INGESTOR "nats_notifications" on the leader node contains
      """
      ready: true
      """
    And within "30s" DESCRIBE INGESTOR "nats_notifications" on the leader node contains
      """
      transient error: expected INFO, got nothing
      """
    When NATS message is published to subject "notifications_lost_{{test_id}}"
      """
      {"user_id":43}
      """
    Then within "30s" the relay subscription receives payloads
      """
      "user_id":43
      """
    And within "30s" DESCRIBE INGESTOR "nats_notifications" on the leader node contains
      """
      transient error: -
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  # A NATS STREAM ingestor reads a durable pull consumer an operator provisions; Nervix creates
  # neither the stream nor the consumer. Each delivery is acknowledged on the stream once its record
  # is delivered, so the consumer's acknowledgement floor reaches every stored message, including one
  # stored before the ingestor existed, and the consumer holds nothing more.
  @nats_stream_ingestion
  Scenario Outline: NATS STREAM ingestor delivers and acknowledges what its durable consumer holds under <delivery>
    Given NATS is running
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And NATS JetStream stream "orders_{{test_id}}" exists for subject "orders_{{test_id}}"
    And NATS JetStream durable pull consumer "nervix_{{test_id}}" exists on stream "orders_{{test_id}}"
    And NATS JetStream message is published to subject "orders_{{test_id}}"
      """
      {"user_id":41}
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (user_id I64);
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (user_id integer);
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE NATS CLIENT nats_main CONFIG {
        'addr' = '{{nats_addr}}', 'max_message_size' = 1048576
      } INGESTOR { 'max_pull_bytes' = 1048576 };
      CREATE NATS STREAM INGESTOR nats_orders
        FROM nats_main STREAM 'orders_{{test_id}}' CONSUMER 'nervix_{{test_id}}'
          MODE <mode>
        ON QUIESCE SUSPEND DECODE USING notification_codec
        FILTER WHERE payload.bytes > (CAST::< U64 >(0))
        TO notifications
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION notifications_subscription TO notifications;
      START;
      """
    And NATS JetStream message is published to subject "orders_{{test_id}}"
      """
      {"user_id":42}
      """
    Then within "30s" the relay subscription receives payloads
      """
      "user_id":41
      "user_id":42
      """
    And within "30s" NATS JetStream consumer "nervix_{{test_id}}" of stream "orders_{{test_id}}" acknowledges through stream sequence 2 with nothing pending
    When these Plexus commands are executed
      """
      DESCRIBE INGESTOR nats_orders;
      """
    Then the last command output contains
      """
      from: NATS STREAM nats_main STREAM 'orders_{{test_id}}'
      options: CONSUMER 'nervix_{{test_id}}'
      mode: <mode>
      quiesce: SUSPEND
      """
    When these Plexus commands are executed
      """
      SHOW CREATE INGESTOR nats_orders;
      """
    Then the last command output contains
      """
      STREAM 'orders_{{test_id}}' CONSUMER 'nervix_{{test_id}}' MODE <mode>
      """

    Examples:
      | cluster_size | replica_count | delivery       | mode                                                                                    |
      | 1            | 0             | ACK SEQUENTIAL | ACK SEQUENTIAL ACK TIMEOUT 10s RETRY POLICY BACKOFF 100ms MAX 1s                        |
      | 1            | 0             | ACK PARALLEL   | ACK PARALLEL MAX 4 BATCH TIMEOUT 50ms ACK TIMEOUT 10s RETRY POLICY BACKOFF 100ms MAX 1s |
      | 3            | 1             | ACK SEQUENTIAL | ACK SEQUENTIAL ACK TIMEOUT 10s RETRY POLICY BACKOFF 100ms MAX 1s                        |
      | 3            | 1             | ACK PARALLEL   | ACK PARALLEL MAX 4 BATCH TIMEOUT 50ms ACK TIMEOUT 10s RETRY POLICY BACKOFF 100ms MAX 1s |

  @nats_stream_ingestion
  Scenario Outline: A NATS STREAM ingestor skips one oversized message and reads the next one
    Given NATS is running
    And a NATS endpoint the scenario controls is configured
    And runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And client "observer" is connected to the leader node
    And NATS JetStream stream "sized_{{test_id}}" exists for subject "sized_{{test_id}}"
    And NATS JetStream durable pull consumer "nervix_{{test_id}}" exists on stream "sized_{{test_id}}" with a request limit of 256 bytes
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event (name STRING);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (name string);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE NATS CLIENT nats_main CONFIG { 'addr' = '{{nats_controlled_addr}}', 'max_message_size' = 1048576 }
        INGESTOR { 'max_pull_bytes' = '256' };
      CREATE NATS STREAM INGESTOR intake
        FROM nats_main STREAM 'sized_{{test_id}}' CONSUMER 'nervix_{{test_id}}' MODE <mode>
          RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION events_subscription TO events;
      START;
      """
    Then within "30s" NATS JetStream consumer "nervix_{{test_id}}" of stream "sized_{{test_id}}" has a waiting pull request
    # Allow the one-message check through, then hold its terminal acknowledgement. The body has
    # reached the driver's read path while the ingestor still has the rejection in flight.
    When the controlled NATS endpoint holds what each client sends after 1 publishes
    And NATS JetStream message is published to subject "sized_{{test_id}}"
      """
      {"name":"abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyz"}
      """
    Then within "30s" the controlled NATS endpoint has stopped reading a publish
    And every node eventually reports held memory "ingest" between 0 and 0 bytes
    When the controlled NATS endpoint forwards everything
    And NATS JetStream message is published to subject "sized_{{test_id}}"
      """
      {"name":"next"}
      """
    Then within "30s" client "observer" receives a runtime error containing "NATS JetStream message at stream sequence 1"
    And within "30s" the relay subscription receives payloads in order
      """
      "name":"next"
      """
    And within "30s" NATS JetStream consumer "nervix_{{test_id}}" of stream "sized_{{test_id}}" delivers each of its 2 messages once and acknowledges them all
    And within "30s" DESCRIBE INGESTOR "intake" on the leader node contains
      """
      nervix_ingestor_oversized_payloads_total: 1
      """

    Examples:
      | cluster_size | replica_count | mode                                                  |
      | 1            | 0             | ACK SEQUENTIAL ACK TIMEOUT 10s                        |
      | 1            | 0             | ACK PARALLEL MAX 4 BATCH TIMEOUT 50ms ACK TIMEOUT 10s |
      | 3            | 1             | ACK SEQUENTIAL ACK TIMEOUT 10s                        |
      | 3            | 1             | ACK PARALLEL MAX 4 BATCH TIMEOUT 50ms ACK TIMEOUT 10s |

  Scenario Outline: A NATS STREAM ingestor reports when the consumer allows fewer bytes per pull
    Given NATS is running
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And NATS JetStream stream "limited_{{test_id}}" exists for subject "limited_{{test_id}}"
    And NATS JetStream durable pull consumer "nervix_{{test_id}}" exists on stream "limited_{{test_id}}" with a request limit of 128 bytes
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event (name STRING);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (name string);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE NATS CLIENT nats_main CONFIG { 'addr' = '{{nats_addr}}', 'max_message_size' = 1048576 }
        INGESTOR { 'max_pull_bytes' = 256 };
      CREATE NATS STREAM INGESTOR intake
        FROM nats_main STREAM 'limited_{{test_id}}' CONSUMER 'nervix_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 10s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      START;
      """
    Then within "30s" DESCRIBE INGESTOR "intake" on the leader node contains
      """
      allows 128 bytes per pull, below max_pull_bytes 256
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # One pull of a NATS STREAM ingestor asks for its whole ACK PARALLEL window, and the inbox the pull
  # delivers to holds every delivery that pull may bring. A window above the 65,536 messages the
  # NATS driver's subscriptions hold by default loses no delivery, so the consumer delivers each
  # stored message once and the ingestor acknowledges them all.
  @nats_stream_ingestion @slots_4
  Scenario Outline: A NATS STREAM pull for more deliveries than the driver's default subscription holds delivers each message once
    Given NATS is running
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And NATS JetStream stream "bulk_{{test_id}}" exists for subject "bulk_{{test_id}}"
    And NATS JetStream durable pull consumer "nervix_{{test_id}}" exists on stream "bulk_{{test_id}}" and lets 100000 deliveries await acknowledgement for "10m" each
    And 100000 NATS JetStream messages are published to subject "bulk_{{test_id}}"
      """
      {"user_id":41}
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (user_id I64);
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (user_id integer);
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE NATS CLIENT nats_main CONFIG {
        'addr' = '{{nats_addr}}', 'max_message_size' = 1048576
      } INGESTOR { 'max_pull_bytes' = 33554432 };
      CREATE NATS STREAM INGESTOR nats_bulk
        FROM nats_main STREAM 'bulk_{{test_id}}' CONSUMER 'nervix_{{test_id}}'
          MODE ACK PARALLEL MAX 100000 BATCH TIMEOUT 50ms ACK TIMEOUT 10m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE;
      START;
      """
    Then within "900s" NATS JetStream consumer "nervix_{{test_id}}" of stream "bulk_{{test_id}}" delivers each of its 100000 messages once and acknowledges them all

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  # A delivery whose record cannot be emitted is rejected once its ACK TIMEOUT passes. The ingestor
  # negatively acknowledges it on the stream, so the consumer delivers it again when the ingestor
  # reads on its RETRY POLICY, and the consumer acknowledges it once the emitter recovers.
  @nats_stream_ingestion
  Scenario Outline: NATS STREAM ingestor negatively acknowledges a rejected delivery so its consumer delivers it again
    Given NATS is running
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And NATS JetStream stream "redelivered_{{test_id}}" exists for subject "redelivered_{{test_id}}"
    And NATS JetStream durable pull consumer "nervix_{{test_id}}" exists on stream "redelivered_{{test_id}}"
    And NATS subject "redelivered_out_{{test_id}}" is observed
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (user_id I64);
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (user_id integer);
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE NATS CLIENT nats_main CONFIG {
        'addr' = '{{nats_addr}}', 'max_message_size' = 1048576
      } INGESTOR { 'max_pull_bytes' = 1048576 };
      CREATE NATS STREAM INGESTOR nats_orders
        FROM nats_main STREAM 'redelivered_{{test_id}}' CONSUMER 'nervix_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 500ms RETRY POLICY BACKOFF 100ms MAX 200ms
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE;
      CREATE NATS SUBJECT EMITTER nats_forward FROM notifications
        TO nats_main SUBJECT 'redelivered_out_{{test_id}}'
          MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s
        ON LOST IN FLIGHT RESEND ENCODE USING notification_codec
          INHERIT ALL
          FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION notifications_subscription TO notifications;
      START;
      """
    When emitter "nats_forward" enters fault mode
    And NATS JetStream message is published to subject "redelivered_{{test_id}}"
      """
      {"user_id":44}
      """
    Then the relay subscription receives a payload
      """
      "user_id":44
      """
    And within "10s" the relay subscription receives payloads
      """
      "user_id":44
      """
    When emitter "nats_forward" leaves fault mode
    Then the observed broker receives a payload
      """
      {"user_id":44}
      """
    And within "30s" NATS JetStream consumer "nervix_{{test_id}}" of stream "redelivered_{{test_id}}" acknowledges through stream sequence 1 with nothing pending

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  # Nervix creates no stream: an ingestor whose stream an operator has not provisioned reports the
  # stream by name as misconfigured. Retries start at BACKOFF and grow up to MAX while the stream
  # is missing.
  @nats_stream_ingestion
  Scenario Outline: A NATS STREAM ingestor whose stream does not exist reports the stream by name
    Given NATS is running
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (user_id I64);
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (user_id integer);
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE NATS CLIENT nats_main CONFIG {
        'addr' = '{{nats_addr}}', 'max_message_size' = 1048576
      } INGESTOR { 'max_pull_bytes' = 1048576 };
      CREATE NATS STREAM INGESTOR nats_orders
        FROM nats_main STREAM 'absent_{{test_id}}' CONSUMER 'nervix_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 10s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE;
      START;
      """
    Then within "30s" DESCRIBE INGESTOR "nats_orders" on the leader node contains
      """
      misconfigured: NATS stream 'absent_{{test_id}}' does not exist
      """
    And the last command output reports a reconnect backoff from "100ms" through "1s"
    And NATS JetStream holds no stream "absent_{{test_id}}"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # Nervix creates no consumer either: an ingestor whose consumer an operator has not provisioned on
  # an existing stream reports the consumer by name as misconfigured.
  @nats_stream_ingestion
  Scenario Outline: A NATS STREAM ingestor whose consumer does not exist reports the consumer by name
    Given NATS is running
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And NATS JetStream stream "unconsumed_{{test_id}}" exists for subject "unconsumed_{{test_id}}"
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (user_id I64);
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (user_id integer);
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE NATS CLIENT nats_main CONFIG {
        'addr' = '{{nats_addr}}', 'max_message_size' = 1048576
      } INGESTOR { 'max_pull_bytes' = 1048576 };
      CREATE NATS STREAM INGESTOR nats_orders
        FROM nats_main STREAM 'unconsumed_{{test_id}}' CONSUMER 'missing_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 10s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE;
      START;
      """
    Then within "30s" DESCRIBE INGESTOR "nats_orders" on the leader node contains
      """
      misconfigured: NATS consumer 'missing_{{test_id}}' does not exist
      """
    And NATS JetStream stream "unconsumed_{{test_id}}" holds no consumer "missing_{{test_id}}"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # While a change to its domain holds its ingestor suspended, the consumer delivers nothing: what
  # is published meanwhile stays in the stream, pending for the consumer, and the ingestor delivers
  # and acknowledges it once it resumes.
  @nats_stream_ingestion @nats_stream_suspend @deloxide_stress
  Scenario Outline: A suspended NATS STREAM ingestor leaves what is published in its stream and delivers it once it resumes
    Given NATS is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And entity gate deadline is configured as "120s"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And NATS JetStream stream "suspended_{{test_id}}" exists for subject "suspended_{{test_id}}"
    And NATS JetStream durable pull consumer "nervix_{{test_id}}" exists on stream "suspended_{{test_id}}"
    And the entity gate for domain "{{domain}}" pauses after engagement
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (user_id I64);
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (user_id integer);
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE WIRE JSON CODEC notification_codec_v2 FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE NATS CLIENT nats_main CONFIG {
        'addr' = '{{nats_addr}}', 'max_message_size' = 1048576
      } INGESTOR { 'max_pull_bytes' = 1048576 };
      CREATE NATS STREAM INGESTOR nats_orders
        FROM nats_main STREAM 'suspended_{{test_id}}' CONSUMER 'nervix_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 10s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION notifications_subscription TO notifications;
      START;
      """
    And NATS JetStream message is published to subject "suspended_{{test_id}}"
      """
      {"user_id":1}
      """
    Then within "30s" the relay subscription receives payloads
      """
      "user_id":1
      """
    And within "30s" NATS JetStream consumer "nervix_{{test_id}}" of stream "suspended_{{test_id}}" acknowledges through stream sequence 1 with nothing pending
    When these Plexus commands begin executing in the background
      """
      ALTER NATS STREAM INGESTOR nats_orders SET DECODE USING notification_codec_v2;
      """
    Then the entity gate pause for domain "{{domain}}" is reached
    When NATS JetStream message is published to subject "suspended_{{test_id}}"
      """
      {"user_id":2}
      """
    And NATS JetStream message is published to subject "suspended_{{test_id}}"
      """
      {"user_id":3}
      """
    Then within "10s" NATS JetStream consumer "nervix_{{test_id}}" of stream "suspended_{{test_id}}" holds 2 messages for delivery and none awaiting acknowledgement
    When the entity gate pause for domain "{{domain}}" is released
    Then the background Plexus execution succeeds
    And within "30s" the relay subscription receives payloads
      """
      "user_id":2
      "user_id":3
      """
    And within "30s" NATS JetStream consumer "nervix_{{test_id}}" of stream "suspended_{{test_id}}" acknowledges through stream sequence 3 with nothing pending

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @nats_stream_ingestion @nats_stream_release_deadline
  Scenario Outline: A stalled NATS STREAM pull release reports the client deadline and lets STOP finish
    Given NATS is running
    And a stallable endpoint "nats_release_peer" stands in front of "nats_addr"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And NATS JetStream stream "release_{{test_id}}" exists for subject "release_{{test_id}}"
    And NATS JetStream durable pull consumer "nervix_{{test_id}}" exists on stream "release_{{test_id}}"
    And client "observer" is connected to the leader node
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification (user_id I64);
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (user_id integer);
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE NATS CLIENT nats_main CONFIG {
        'addr' = '{{nats_release_peer}}', 'max_message_size' = 1048576, 'timeout_ms' = 500
      } INGESTOR { 'max_pull_bytes' = 1048576 };
      CREATE NATS STREAM INGESTOR nats_orders
        FROM nats_main STREAM 'release_{{test_id}}' CONSUMER 'nervix_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 10s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      START;
      """
    Then within "30s" NATS JetStream consumer "nervix_{{test_id}}" of stream "release_{{test_id}}" has a waiting pull request
    When the stallable endpoint "nats_release_peer" is paused
    And these Plexus commands begin executing in the background
      """
      STOP;
      """
    Then within "10s" client "observer" receives a runtime error containing "releasing the NATS JetStream pull did not finish within timeout_ms 500ms"
    And within "10s" the background Plexus execution reaches a successful outcome
    And the last command output contains
      """
      stopped domain '{{domain}}'
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # An in-place alteration writes only the parts it names: the ingestor moves to another stream and
  # another delivery mode and keeps its consumer and quiesce mode. Its next deliveries come from the
  # consumer of the stream it now names, and the consumer it left keeps its position, with what is
  # published to its stream afterwards pending for it.
  @nats_stream_ingestion @nats_stream_alter_in_place
  Scenario Outline: ALTER NATS STREAM INGESTOR changes its stream and delivery mode in place
    Given NATS is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And NATS JetStream stream "first_{{test_id}}" exists for subject "first_{{test_id}}"
    And NATS JetStream durable pull consumer "nervix_{{test_id}}" exists on stream "first_{{test_id}}"
    And NATS JetStream stream "second_{{test_id}}" exists for subject "second_{{test_id}}"
    And NATS JetStream durable pull consumer "nervix_{{test_id}}" exists on stream "second_{{test_id}}"
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (user_id I64);
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (user_id integer);
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE NATS CLIENT nats_main CONFIG {
        'addr' = '{{nats_addr}}', 'max_message_size' = 1048576
      } INGESTOR { 'max_pull_bytes' = 1048576 };
      CREATE NATS STREAM INGESTOR nats_orders
        FROM nats_main STREAM 'first_{{test_id}}' CONSUMER 'nervix_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 10s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION notifications_subscription TO notifications;
      START;
      """
    And NATS JetStream message is published to subject "first_{{test_id}}"
      """
      {"user_id":1}
      """
    Then within "30s" the relay subscription receives payloads
      """
      "user_id":1
      """
    And within "30s" NATS JetStream consumer "nervix_{{test_id}}" of stream "first_{{test_id}}" acknowledges through stream sequence 1 with nothing pending
    When these Plexus commands are executed
      """
      ALTER NATS STREAM INGESTOR nats_orders
        SET STREAM 'second_{{test_id}}',
        SET MODE ACK PARALLEL MAX 4 BATCH TIMEOUT 50ms ACK TIMEOUT 10s RETRY POLICY BACKOFF 100ms MAX 1s;
      """
    And these Plexus commands are executed
      """
      SHOW CREATE INGESTOR nats_orders;
      """
    Then the last command output contains
      """
      STREAM 'second_{{test_id}}' CONSUMER 'nervix_{{test_id}}' MODE ACK PARALLEL MAX 4 BATCH TIMEOUT 50ms ACK TIMEOUT 10s RETRY POLICY BACKOFF 100ms MAX 1s
      """
    And the last command output contains
      """
      ON QUIESCE SUSPEND
      """
    When NATS JetStream message is published to subject "second_{{test_id}}"
      """
      {"user_id":2}
      """
    Then within "30s" the relay subscription receives payloads
      """
      "user_id":2
      """
    And within "30s" NATS JetStream consumer "nervix_{{test_id}}" of stream "second_{{test_id}}" acknowledges through stream sequence 1 with nothing pending
    When NATS JetStream message is published to subject "first_{{test_id}}"
      """
      {"user_id":3}
      """
    And NATS JetStream message is published to subject "first_{{test_id}}"
      """
      {"user_id":4}
      """
    Then within "10s" NATS JetStream consumer "nervix_{{test_id}}" of stream "first_{{test_id}}" holds 2 messages for delivery and none awaiting acknowledgement

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # The consumer's position lives in the stream, so an ingestor that moves to another node when its
  # owner stops resumes after the last message it acknowledged: nothing it acknowledged is delivered
  # again and nothing published while it moved is lost.
  @nats_stream_ingestion
  Scenario: A NATS STREAM ingestor that fails over to another node resumes from its consumer's position
    Given NATS is running
    And the production sticky scheduler is configured
    And runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And NATS JetStream stream "failover_{{test_id}}" exists for subject "failover_{{test_id}}"
    And NATS JetStream durable pull consumer "nervix_{{test_id}}" exists on stream "failover_{{test_id}}"
    And NATS subject "failover_out_{{test_id}}" is observed
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (user_id I64);
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (user_id integer);
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE NATS CLIENT nats_main CONFIG {
        'addr' = '{{nats_addr}}', 'max_message_size' = 1048576
      } INGESTOR { 'max_pull_bytes' = 1048576 };
      CREATE NATS STREAM INGESTOR nats_orders
        FROM nats_main STREAM 'failover_{{test_id}}' CONSUMER 'nervix_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 10s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE;
      CREATE NATS SUBJECT EMITTER nats_forward FROM notifications
        TO nats_main SUBJECT 'failover_out_{{test_id}}'
          MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 1s
        ON LOST IN FLIGHT RESEND ENCODE USING notification_codec
          INHERIT ALL
          FLUSH IMMEDIATE;
      START;
      DESCRIBE INGESTOR nats_orders;
      """
    Then the last command output owner is saved as placeholder "failed_owner"
    When NATS JetStream message is published to subject "failover_{{test_id}}"
      """
      {"user_id":1}
      """
    And NATS JetStream message is published to subject "failover_{{test_id}}"
      """
      {"user_id":2}
      """
    Then within "30s" the observed broker receives exactly these payloads
      """
      {"user_id":1}
      {"user_id":2}
      """
    And within "30s" NATS JetStream consumer "nervix_{{test_id}}" of stream "failover_{{test_id}}" acknowledges through stream sequence 2 with nothing pending
    When node "{{failed_owner}}" is stopped
    And NATS JetStream message is published to subject "failover_{{test_id}}"
      """
      {"user_id":3}
      """
    And NATS JetStream message is published to subject "failover_{{test_id}}"
      """
      {"user_id":4}
      """
    Then within "90s" the observed broker receives exactly these payloads
      """
      {"user_id":3}
      {"user_id":4}
      """
    And within "30s" NATS JetStream consumer "nervix_{{test_id}}" of stream "failover_{{test_id}}" acknowledges through stream sequence 4 with nothing pending
