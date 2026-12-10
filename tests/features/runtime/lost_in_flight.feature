Feature: An emitter's statement says what happens to the messages of a transfer that broke partway
  A Syslog collector streams one frame after another over TCP or TLS, and its server answers none
  of them. When the connection breaks while the collector writes a batch, nobody knows which of the
  frames it had written the server kept. The statement's ON LOST IN FLIGHT clause decides:
  RESEND writes them again, ASSUME DELIVERED counts them as delivered, and FAIL gives each one's
  record an unavailable publish error whose outcome is unknown. Frames of the batch that were not
  written yet are written as usual under every choice. The clause is required over TCP and TLS,
  and refused over UDP, where every frame is a datagram of its own.

  The delivery scenarios post the records of two branches, interleaved, in one request. Each
  branch has a small first record, a bulk record larger than the TCP buffers between the collector
  and its server, and a small last record. The endpoint in front of the server forwards the first
  512 bytes the collector writes and then cuts that connection. The branch the collector writes
  first reaches the server with its first record whole and its bulk record cut partway, and its
  last record is never written on that connection. So the transfer that breaks has written exactly
  two messages, the first and the bulk record of one branch. The server's relay keeps each record's
  branch and name only, so every record it receives fits one subscription frame.

  @lost_in_flight @slots_8
  Scenario Outline: ON LOST IN FLIGHT RESEND writes the frames of a broken transfer again and loses none
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And a stallable endpoint "syslog_cut" stands in front of the Syslog listener
    And the stallable endpoint "syslog_cut" cuts its connection after forwarding 512 bytes
    And a repeated text placeholder "bulk_message" of 8000000 bytes is prepared
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event (branch STRING, record STRING, message STRING);
      CREATE SCHEMA event_branch (branch STRING);
      CREATE SCHEMA failed_event (record STRING, error_code STRING, operation STRING);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (branch string, record string, message string);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE JAQ JSON CODEC intake_codec TO SCHEMA event WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE PARAMETRIZER by_branch SCHEMA event_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_branch;
      CREATE RELAY failed_events SCHEMA failed_event PARAMETRIZED BY by_branch;
      CREATE SCHEMA received_event (branch STRING, record STRING);
      CREATE RELAY received_events SCHEMA received_event UNPARAMETRIZED;
      CREATE VHOST edge lost-in-flight-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT events_endpoint ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR http_events
        FROM events_endpoint MODE ACK MAX 8 ACK TIMEOUT 120s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING intake_codec
        TO events INHERIT ALL PARAMETRIZED BY by_branch SET branch = message.branch
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE SYSLOG CLIENT syslog_listener CONFIG {
        'protocol' = 'tcp',
        'addr' = '{{syslog_ingest_addr}}'
      } INGESTOR { 'max_connections' = '64', 'max_message_size' = '16777216' };
      CREATE SYSLOG LISTENER INGESTOR syslog_intake
        FROM syslog_listener MODE NO ACK
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO received_events SET branch = message.branch, record = message.record UNPARAMETRIZED
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE SYSLOG CLIENT syslog_forwarder CONFIG {
        'protocol' = 'tcp', 'addr' = '{{syslog_cut}}'
      };
      CREATE SYSLOG COLLECTOR EMITTER syslog_forward FROM events
        TO syslog_forwarder MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 1s ON LOST IN FLIGHT RESEND
          ENCODE USING event_codec
        INHERIT ALL FLUSH IMMEDIATE
        ON ANY ERROR SEND TO failed_events
          SET record = input.record, error_code = error.class, operation = error.operation
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION received_subscription TO received_events;
      CREATE SUBSCRIPTION failed_subscription TO failed_events;
      START;
      """
    And endpoint request "records" is posted on node "node-1" host "lost-in-flight-{{test_id}}.example.com" path "/events"
      """
      [{"branch":"alpha","record":"alpha-first","message":"first"},
       {"branch":"beta","record":"beta-first","message":"first"},
       {"branch":"alpha","record":"alpha-bulk","message":"{{bulk_message}}"},
       {"branch":"beta","record":"beta-bulk","message":"{{bulk_message}}"},
       {"branch":"alpha","record":"alpha-last","message":"last"},
       {"branch":"beta","record":"beta-last","message":"last"}]
      """
    Then the stallable endpoint "syslog_cut" eventually cuts a connection
    # The cut branch's first record reached the server before the cut and again after it. Its bulk
    # record was cut partway, which the server drops, and arrives whole once written again.
    And within "120s" the branches "alpha" and "beta" settle in the subscriptions, one cut and the other not, as
      | subscription          | branch | first | bulk | last | carries |
      | received_subscription | cut    | 2     | 1    | 1    | -       |
      | received_subscription | other  | 1     | 1    | 1    | -       |
      | failed_subscription   | cut    | 0     | 0    | 0    | -       |
      | failed_subscription   | other  | 0     | 0    | 0    | -       |
    And endpoint request "records" answers HTTP 200 with "completed" cause "none"
    And within "30s" DESCRIBE EMITTER "syslog_forward" on the leader node contains
      """
      mode: NO ACK RETRY POLICY BACKOFF 100ms MAX 1s ON LOST IN FLIGHT RESEND
      """
    And within "30s" DESCRIBE EMITTER "syslog_forward" on the leader node contains
      """
      action=resend messages=2 at=
      """
    And the last command output owner is saved as placeholder "forward_owner"
    And node "{{forward_owner}}" observability metric "nervix_emitter_records_lost_in_flight_total" with labels eventually equals 2
      """
      emitter="syslog_forward"
      action="resend"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @lost_in_flight @slots_8
  Scenario Outline: ON LOST IN FLIGHT ASSUME DELIVERED confirms the frames of a broken transfer and writes none of them again
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And a stallable endpoint "syslog_cut" stands in front of the Syslog listener
    And the stallable endpoint "syslog_cut" cuts its connection after forwarding 512 bytes
    And a repeated text placeholder "bulk_message" of 8000000 bytes is prepared
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event (branch STRING, record STRING, message STRING);
      CREATE SCHEMA event_branch (branch STRING);
      CREATE SCHEMA failed_event (record STRING, error_code STRING, operation STRING);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (branch string, record string, message string);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE JAQ JSON CODEC intake_codec TO SCHEMA event WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE PARAMETRIZER by_branch SCHEMA event_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_branch;
      CREATE RELAY failed_events SCHEMA failed_event PARAMETRIZED BY by_branch;
      CREATE SCHEMA received_event (branch STRING, record STRING);
      CREATE RELAY received_events SCHEMA received_event UNPARAMETRIZED;
      CREATE VHOST edge lost-in-flight-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT events_endpoint ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR http_events
        FROM events_endpoint MODE ACK MAX 8 ACK TIMEOUT 120s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING intake_codec
        TO events INHERIT ALL PARAMETRIZED BY by_branch SET branch = message.branch
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE SYSLOG CLIENT syslog_listener CONFIG {
        'protocol' = 'tcp',
        'addr' = '{{syslog_ingest_addr}}'
      } INGESTOR { 'max_connections' = '64', 'max_message_size' = '16777216' };
      CREATE SYSLOG LISTENER INGESTOR syslog_intake
        FROM syslog_listener MODE NO ACK
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO received_events SET branch = message.branch, record = message.record UNPARAMETRIZED
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE SYSLOG CLIENT syslog_forwarder CONFIG {
        'protocol' = 'tcp', 'addr' = '{{syslog_cut}}'
      };
      CREATE SYSLOG COLLECTOR EMITTER syslog_forward FROM events
        TO syslog_forwarder MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 1s
          ON LOST IN FLIGHT ASSUME DELIVERED
          ENCODE USING event_codec
        INHERIT ALL FLUSH IMMEDIATE
        ON ANY ERROR SEND TO failed_events
          SET record = input.record, error_code = error.class, operation = error.operation
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION received_subscription TO received_events;
      CREATE SUBSCRIPTION failed_subscription TO failed_events;
      START;
      """
    And endpoint request "records" is posted on node "node-1" host "lost-in-flight-{{test_id}}.example.com" path "/events"
      """
      [{"branch":"alpha","record":"alpha-first","message":"first"},
       {"branch":"beta","record":"beta-first","message":"first"},
       {"branch":"alpha","record":"alpha-bulk","message":"{{bulk_message}}"},
       {"branch":"beta","record":"beta-bulk","message":"{{bulk_message}}"},
       {"branch":"alpha","record":"alpha-last","message":"last"},
       {"branch":"beta","record":"beta-last","message":"last"}]
      """
    Then the stallable endpoint "syslog_cut" eventually cuts a connection
    # The cut branch's bulk record counts as delivered although the server dropped its cut part,
    # so it never arrives: ASSUME DELIVERED trades that loss for writing nothing twice.
    And within "120s" the branches "alpha" and "beta" settle in the subscriptions, one cut and the other not, as
      | subscription          | branch | first | bulk | last | carries |
      | received_subscription | cut    | 1     | 0    | 1    | -       |
      | received_subscription | other  | 1     | 1    | 1    | -       |
      | failed_subscription   | cut    | 0     | 0    | 0    | -       |
      | failed_subscription   | other  | 0     | 0    | 0    | -       |
    And endpoint request "records" answers HTTP 200 with "completed" cause "none"
    And within "30s" DESCRIBE EMITTER "syslog_forward" on the leader node contains
      """
      action=assume_delivered messages=2 at=
      """
    And the last command output owner is saved as placeholder "forward_owner"
    And node "{{forward_owner}}" observability metric "nervix_emitter_records_lost_in_flight_total" with labels eventually equals 2
      """
      emitter="syslog_forward"
      action="assume_delivered"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @lost_in_flight @slots_8
  Scenario Outline: ON LOST IN FLIGHT FAIL gives the records of a broken transfer's frames an unavailable error and delivers the rest
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And a stallable endpoint "syslog_cut" stands in front of the Syslog listener
    And the stallable endpoint "syslog_cut" cuts its connection after forwarding 512 bytes
    And a repeated text placeholder "bulk_message" of 8000000 bytes is prepared
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event (branch STRING, record STRING, message STRING);
      CREATE SCHEMA event_branch (branch STRING);
      CREATE SCHEMA failed_event (record STRING, error_code STRING, operation STRING);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (branch string, record string, message string);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE JAQ JSON CODEC intake_codec TO SCHEMA event WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE PARAMETRIZER by_branch SCHEMA event_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_branch;
      CREATE RELAY failed_events SCHEMA failed_event PARAMETRIZED BY by_branch;
      CREATE SCHEMA received_event (branch STRING, record STRING);
      CREATE RELAY received_events SCHEMA received_event UNPARAMETRIZED;
      CREATE VHOST edge lost-in-flight-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT events_endpoint ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR http_events
        FROM events_endpoint MODE ACK MAX 8 ACK TIMEOUT 120s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING intake_codec
        TO events INHERIT ALL PARAMETRIZED BY by_branch SET branch = message.branch
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE SYSLOG CLIENT syslog_listener CONFIG {
        'protocol' = 'tcp',
        'addr' = '{{syslog_ingest_addr}}'
      } INGESTOR { 'max_connections' = '64', 'max_message_size' = '16777216' };
      CREATE SYSLOG LISTENER INGESTOR syslog_intake
        FROM syslog_listener MODE NO ACK
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO received_events SET branch = message.branch, record = message.record UNPARAMETRIZED
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE SYSLOG CLIENT syslog_forwarder CONFIG {
        'protocol' = 'tcp', 'addr' = '{{syslog_cut}}'
      };
      CREATE SYSLOG COLLECTOR EMITTER syslog_forward FROM events
        TO syslog_forwarder MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 1s ON LOST IN FLIGHT FAIL
          ENCODE USING event_codec
        INHERIT ALL FLUSH IMMEDIATE
        ON ANY ERROR SEND TO failed_events
          SET record = input.record, error_code = error.class, operation = error.operation
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION received_subscription TO received_events;
      CREATE SUBSCRIPTION failed_subscription TO failed_events;
      START;
      """
    And endpoint request "records" is posted on node "node-1" host "lost-in-flight-{{test_id}}.example.com" path "/events"
      """
      [{"branch":"alpha","record":"alpha-first","message":"first"},
       {"branch":"beta","record":"beta-first","message":"first"},
       {"branch":"alpha","record":"alpha-bulk","message":"{{bulk_message}}"},
       {"branch":"beta","record":"beta-bulk","message":"{{bulk_message}}"},
       {"branch":"alpha","record":"alpha-last","message":"last"},
       {"branch":"beta","record":"beta-last","message":"last"}]
      """
    Then the stallable endpoint "syslog_cut" eventually cuts a connection
    # The cut branch's first record reached the server before the cut, yet its outcome was unknown
    # to the collector, so its record fails like the bulk record's. The last record was never
    # written on the broken connection and is delivered.
    And within "120s" the branches "alpha" and "beta" settle in the subscriptions, one cut and the other not, as
      | subscription          | branch | first | bulk | last | carries                                          |
      | received_subscription | cut    | 1     | 0    | 1    | -                                                |
      | received_subscription | other  | 1     | 1    | 1    | -                                                |
      | failed_subscription   | cut    | 1     | 1    | 0    | "error_code":"unavailable" "operation":"publish" |
      | failed_subscription   | other  | 0     | 0    | 0    | -                                                |
    And endpoint request "records" answers HTTP 200 with "completed" cause "none"
    And within "30s" DESCRIBE EMITTER "syslog_forward" on the leader node contains
      """
      action=fail messages=2 at=
      """
    And the last command output owner is saved as placeholder "forward_owner"
    And node "{{forward_owner}}" observability metric "nervix_emitter_records_lost_in_flight_total" with labels eventually equals 2
      """
      emitter="syslog_forward"
      action="fail"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @lost_in_flight
  Scenario Outline: A Syslog collector over <protocol> must say what happens to the frames of a write that breaks
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (host STRING, message STRING);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (host string, message string);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE SYSLOG CLIENT forwarder CONFIG { 'protocol' = '<protocol>', 'addr' = '127.0.0.1:5514' };
      """
    When these Plexus commands fail
      """
      CREATE SYSLOG COLLECTOR EMITTER unsaid FROM events TO forwarder
        MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING event_codec INHERIT ALL
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      """
    Then the last command error contains
      """
      SYSLOG COLLECTOR emitter 'unsaid' in domain '{{domain}}' cannot use client 'forwarder': a write over protocol '<protocol>' can break after part of it was written, so the emitter must write ON LOST IN FLIGHT RESEND, ASSUME DELIVERED or FAIL
      """

    Examples:
      | cluster_size | protocol |
      | 1            | tcp      |
      | 3            | tcp      |
      | 1            | tls      |
      | 3            | tls      |

  @lost_in_flight
  Scenario Outline: A Syslog collector over UDP takes no ON LOST IN FLIGHT
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (host STRING, message STRING);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (host string, message string);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE SYSLOG CLIENT forwarder CONFIG { 'protocol' = 'udp', 'addr' = '127.0.0.1:5514' };
      """
    When these Plexus commands fail
      """
      CREATE SYSLOG COLLECTOR EMITTER datagrams FROM events TO forwarder
        MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ON LOST IN FLIGHT RESEND
          ENCODE USING event_codec INHERIT ALL
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      """
    Then the last command error contains
      """
      SYSLOG COLLECTOR emitter 'datagrams' in domain '{{domain}}' cannot use client 'forwarder': a write over protocol 'udp' cannot break after part of it was written, so the emitter takes no ON LOST IN FLIGHT
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @lost_in_flight
  Scenario Outline: Moving a Syslog collector between a UDP and a TCP client writes its ON LOST IN FLIGHT change in the same statement
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (host STRING, message STRING);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (host string, message string);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE SYSLOG CLIENT datagrams CONFIG { 'protocol' = 'udp', 'addr' = '127.0.0.1:5514' };
      CREATE SYSLOG CLIENT stream CONFIG { 'protocol' = 'tcp', 'addr' = '127.0.0.1:5515' };
      CREATE SYSLOG COLLECTOR EMITTER moving FROM events TO datagrams
        MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING event_codec INHERIT ALL
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      """
    When these Plexus commands fail
      """
      ALTER SYSLOG COLLECTOR EMITTER moving SET CLIENT stream;
      """
    Then the last command error contains
      """
      SYSLOG COLLECTOR emitter 'moving' in domain '{{domain}}' cannot use client 'stream': a write over protocol 'tcp' can break after part of it was written, so the emitter must write ON LOST IN FLIGHT RESEND, ASSUME DELIVERED or FAIL
      """
    When these Plexus commands are executed
      """
      ALTER SYSLOG COLLECTOR EMITTER moving SET CLIENT stream, SET ON LOST IN FLIGHT ASSUME DELIVERED;
      SHOW CREATE EMITTER moving;
      """
    Then the last command output contains
      """
      MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ON LOST IN FLIGHT ASSUME DELIVERED
      """
    When these Plexus commands fail
      """
      ALTER SYSLOG COLLECTOR EMITTER moving SET CLIENT datagrams;
      """
    Then the last command error contains
      """
      SYSLOG COLLECTOR emitter 'moving' in domain '{{domain}}' cannot use client 'datagrams': a write over protocol 'udp' cannot break after part of it was written, so the emitter takes no ON LOST IN FLIGHT
      """
    When these Plexus commands are executed
      """
      ALTER SYSLOG COLLECTOR EMITTER moving SET CLIENT datagrams, SET MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s;
      SHOW CREATE EMITTER moving;
      """
    Then the last command output does not contain
      """
      ON LOST IN FLIGHT
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @lost_in_flight
  Scenario Outline: An emitter whose transfers cannot break partway refuses ON LOST IN FLIGHT by name
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (id STRING);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (id string);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '127.0.0.1:1' };
      """
    When these Plexus commands fail
      """
      CREATE KAFKA TOPIC EMITTER answered FROM events TO kafka_main TOPIC 'answered_{{test_id}}'
        MODE ACK SEQUENTIAL ACK TIMEOUT 1s RETRY POLICY BACKOFF 100ms MAX 500ms
          ON LOST IN FLIGHT RESEND
          ENCODE USING event_codec
        INHERIT ALL FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      """
    Then the last command error contains
      """
      KAFKA TOPIC emitters take no ON LOST IN FLIGHT
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
