Feature: Altering ingestors
  @alter_ingestor_show_create_roundtrip
  Scenario Outline: ALTER INGESTOR applies ordered operations and SHOW CREATE renders the result
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE WIRE JSON CODEC event_codec_v2 FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY outgoing SCHEMA event UNPARAMETRIZED;
      CREATE RELAY audit SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}-alter-ingestor-roundtrip.example.com;
      CREATE HTTP ENDPOINT ingress_a ON edge PATH '/a';
      CREATE HTTP ENDPOINT ingress_b ON edge PATH '/b';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor
        FROM ingress_a MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO outgoing INHERIT ALL UNPARAMETRIZED
        FLUSH EACH 30s MAX BATCH SIZE 1MiB
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;

      ALTER HTTP ENDPOINT INGESTOR event_ingestor
        SET FROM ingress_b MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE,
        SET DECODE USING event_codec_v2,
        SET TIMESTAMP NOW,
        SET FILTER WHERE input.seq > 0,
        REPLACE ROUTE TO outgoing SET seq = input.seq + 1 UNPARAMETRIZED
          FLUSH IMMEDIATE ON MESSAGE ERROR IGNORE,
        ADD ROUTE TO audit INHERIT ALL UNPARAMETRIZED
          FLUSH EACH 10ms MAX BATCH SIZE 512KiB ON MESSAGE ERROR LOG,
        SET GENERAL ERROR IGNORE;
      SHOW CREATE INGESTOR event_ingestor;
      """
    Then the last command output contains
      """
      CREATE HTTP ENDPOINT INGESTOR event_ingestor
        FROM ingress_b MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE
        DECODE USING event_codec_v2
        TIMESTAMP NOW
        FILTER WHERE input.seq > 0
        TO outgoing
          SET seq = input.seq + 1
          UNPARAMETRIZED
          FLUSH IMMEDIATE
          ON MESSAGE ERROR IGNORE
        TO audit
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH EACH 10ms MAX BATCH SIZE 512KiB
          ON MESSAGE ERROR LOG
        ON GENERAL ERROR IGNORE;
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @entity_pause_ingestor_source_swap
  Scenario Outline: An ingestor source swap stops intake, replaces the source, and resumes flow
    Given entity gate deadline is configured as "5s"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY outgoing SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}-alter-ingestor-swap.example.com;
      CREATE HTTP ENDPOINT ingress_a ON edge PATH '/a';
      CREATE HTTP ENDPOINT ingress_b ON edge PATH '/b';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor
        FROM ingress_a MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO outgoing INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION outgoing_subscription TO outgoing;
      START;
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}-alter-ingestor-swap.example.com" path "/a"
      """
      {"seq":1}
      """
    Then the relay subscription receives a payload
      """
      "seq":1
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER HTTP ENDPOINT INGESTOR event_ingestor
        SET FROM ingress_b MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE;
      """
    Then the last command output contains
      """
      quiesce level: ENTITY_PAUSE
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}-alter-ingestor-swap.example.com" path "/b"
      """
      {"seq":2}
      """
    Then the relay subscription receives a payload
      """
      "seq":2
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @entity_pause_ingestor_buffer
  Scenario Outline: An endpoint ingestor buffers intake through an entity-pause alteration
    Given entity gate deadline is configured as "30s"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And ZeroMQ emission endpoint "{{zeromq_emit_addr}}" is observed
    And the entity gate for domain "{{domain}}" pauses after engagement
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA buffered_event ( seq I64 );
      CREATE WIRE JSON SCHEMA buffered_event_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC buffered_event_codec
        FROM WIRE SCHEMA buffered_event_wire TO SCHEMA buffered_event;
      CREATE WIRE JSON CODEC buffered_event_codec_v2
        FROM WIRE SCHEMA buffered_event_wire TO SCHEMA buffered_event;
      CREATE RELAY buffered_events SCHEMA buffered_event UNPARAMETRIZED CAPACITY 2;
      CREATE VHOST buffered_edge http-{{test_id}}-buffered-alter.example.com;
      CREATE HTTP ENDPOINT buffered_ingress ON buffered_edge PATH '/buffered-alter';
      CREATE ZEROMQ CLIENT buffered_sink CONFIG {
        'addr' = '{{zeromq_emit_addr}}',
        'bind' = 'false'
      };
      CREATE HTTP ENDPOINT INGESTOR buffered_ingestor
        FROM buffered_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING buffered_event_codec
        TO buffered_events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE ON MESSAGE ERROR LOG ON GENERAL ERROR LOG;
      CREATE ZEROMQ PUSH EMITTER buffered_out FROM buffered_events
        TO buffered_sink MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s
        ENCODE USING buffered_event_codec INHERIT ALL
        FLUSH IMMEDIATE ON MESSAGE ERROR LOG ON GENERAL ERROR LOG;
      START;
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}-buffered-alter.example.com" path "/buffered-alter"
      """
      {"seq":1}
      """
    And these Plexus commands begin executing in the background
      """
      ALTER HTTP ENDPOINT INGESTOR buffered_ingestor SET DECODE USING buffered_event_codec_v2;
      """
    Then the entity gate pause for domain "{{domain}}" is reached
    Then within "5s" node "node-1" eventually reports describe ingestor "buffered_ingestor" as "status: quiesced"
    And within "5s" node "node-1" eventually reports describe ingestor "buffered_ingestor" as "quiesce state: entity hold"
    When http payload is posted to node "node-1" with host "http-{{test_id}}-buffered-alter.example.com" path "/buffered-alter"
      """
      {"seq":2}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}-buffered-alter.example.com" path "/buffered-alter"
      """
      {"seq":3}
      """
    Then within "5s" node "node-1" eventually reports describe ingestor "buffered_ingestor" as "nervix_ingestor_quiesce_buffered_records: 2"
    When the entity gate pause for domain "{{domain}}" is released
    Then the background Plexus execution succeeds
    And within "5s" the observed broker receives payloads
      """
      "seq":1
      "seq":2
      "seq":3
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @set_ingestor_quiesce
  Scenario Outline: SET QUIESCE changes only to a mode the source's entity declares and its delivery mode honors
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA quiesce_event ( seq I64 );
      CREATE WIRE JSON SCHEMA quiesce_event_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC quiesce_event_codec
        FROM WIRE SCHEMA quiesce_event_wire TO SCHEMA quiesce_event;
      CREATE RELAY quiesce_events SCHEMA quiesce_event UNPARAMETRIZED;
      CREATE VHOST quiesce_edge http-{{test_id}}-set-quiesce.example.com;
      CREATE HTTP ENDPOINT quiesce_ingress ON quiesce_edge PATH '/set-quiesce';
      CREATE HTTP ENDPOINT INGESTOR quiesce_ingestor
        FROM quiesce_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING quiesce_event_codec
        TO quiesce_events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE ON MESSAGE ERROR LOG ON GENERAL ERROR LOG;
      START;
      ALTER HTTP ENDPOINT INGESTOR quiesce_ingestor SET QUIESCE REJECT RETRY AFTER 7s;
      """
    Then the last command output contains
      """
      quiesce level: ENTITY_PAUSE
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE INGESTOR quiesce_ingestor;
      """
    Then the last command output contains
      """
      ON QUIESCE REJECT RETRY AFTER 7s
      """
    When these Plexus commands fail with "found SUSPEND"
      """
      ALTER HTTP ENDPOINT INGESTOR quiesce_ingestor SET QUIESCE SUSPEND;
      """
    And these Plexus commands are executed on the leader node
      """
      ALTER HTTP ENDPOINT INGESTOR quiesce_ingestor SET MODE ACK MAX 8 ACK TIMEOUT 5s;
      """
    And these Plexus commands fail with "HTTP ENDPOINT ingestors do not support ON QUIESCE BUFFER"
      """
      ALTER HTTP ENDPOINT INGESTOR quiesce_ingestor SET QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE;
      """
    And these Plexus commands are executed on the leader node
      """
      SHOW CREATE INGESTOR quiesce_ingestor;
      """
    Then the last command output contains
      """
      MODE ACK MAX 8 ACK TIMEOUT 5s
      """
    And the last command output contains
      """
      ON QUIESCE REJECT RETRY AFTER 7s
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @paced_ingestor_timestamp_alter_rejected
  Scenario Outline: A paced domain rejects dropping an ingestor timestamp source
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE PACED DOMAIN {{domain}} WITH PERIOD 100ms SKEW 100000h;
      """
    And ZeroMQ emission endpoint "{{zeromq_emit_addr}}" is observed
    When these Plexus commands are executed on the leader node
      """
      START AT NOW TIME RATE 1.0;

      CREATE SCHEMA paced_event ( seq I64 );
      CREATE WIRE JSON SCHEMA paced_event_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC paced_event_codec
        FROM WIRE SCHEMA paced_event_wire
        TO SCHEMA paced_event;
      CREATE RELAY paced_events SCHEMA paced_event UNPARAMETRIZED;

      CREATE ZEROMQ CLIENT paced_sink
        CONFIG {
          'addr' = '{{zeromq_emit_addr}}',
          'bind' = 'false'
        };

      CREATE VHOST paced_edge http-{{test_id}}-paced-alter.example.com;
      CREATE HTTP ENDPOINT paced_ingress ON paced_edge PATH '/paced-alter';

      CREATE HTTP ENDPOINT INGESTOR paced_ingestor
        FROM paced_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING paced_event_codec
        TIMESTAMP NOW
        TO paced_events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;

      CREATE ZEROMQ PUSH EMITTER paced_out
        FROM paced_events
        TO paced_sink MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING paced_event_codec
        INHERIT ALL
        FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}-paced-alter.example.com" path "/paced-alter"
      """
      {"seq":1}
      """
    Then the observed broker receives a payload
      """
      "seq":1
      """
    When these Plexus commands fail with "requires ingestor 'paced_ingestor' to declare TIMESTAMP NOW"
      """
      ALTER HTTP ENDPOINT INGESTOR paced_ingestor DROP TIMESTAMP;
      """
    And these Plexus commands are executed on the leader node
      """
      SHOW CREATE INGESTOR paced_ingestor;
      """
    Then the last command output contains
      """
      TIMESTAMP NOW
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}-paced-alter.example.com" path "/paced-alter"
      """
      {"seq":2}
      """
    Then the observed broker receives a payload
      """
      "seq":2
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
