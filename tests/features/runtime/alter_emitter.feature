Feature: Altering emitters
  @alter_emitter_show_create_roundtrip
  Scenario Outline: ALTER EMITTER applies ordered operations and SHOW CREATE renders the result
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
      CREATE RELAY outgoing SCHEMA event UNPARAMETRIZED;
      CREATE ZEROMQ CLIENT emitter_a CONFIG {
        'addr' = 'tcp://127.0.0.1:63001',
        'bind' = 'false',
        'max_message_size' = '16777216'
      };
      CREATE ZEROMQ CLIENT emitter_b CONFIG {
        'addr' = 'tcp://127.0.0.1:63002',
        'bind' = 'false',
        'max_message_size' = '16777216'
      };
      CREATE ZEROMQ PUSH EMITTER event_emitter FROM outgoing
        TO emitter_a MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING event_codec INHERIT ALL
        FLUSH EACH 30s MAX BATCH SIZE 1MiB ON GENERAL ERROR LOG;

      ALTER ZEROMQ PUSH EMITTER event_emitter
        SET TO emitter_b MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING event_codec,
        SET COLLECT FOR 10ms MAX BATCH SIZE 512KiB,
        SET DETACHED,
        SET FLUSH IMMEDIATE;
      SHOW CREATE EMITTER event_emitter;
      """
    Then the last command output contains
      """
      CREATE ZEROMQ PUSH EMITTER event_emitter
        FROM outgoing COLLECT FOR 10ms MAX BATCH SIZE 512KiB
        DETACHED
        TO emitter_b
          MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s
          ENCODE USING event_codec
        INHERIT ALL
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @dynamic_emitter_flush_policy_change
  Scenario Outline: A dynamic emitter flush change preserves and releases buffered output
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And ZeroMQ emission endpoint "{{zeromq_emit_addr}}" is observed
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY outgoing SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}-alter-emitter-flush.example.com;
      CREATE HTTP ENDPOINT event_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor
        FROM event_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO outgoing INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE ZEROMQ CLIENT emitter CONFIG {
        'addr' = '{{zeromq_emit_addr}}',
        'bind' = 'false',
        'max_message_size' = '16777216'
      };
      CREATE ZEROMQ PUSH EMITTER event_emitter FROM outgoing
        TO emitter MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING event_codec INHERIT ALL
        FLUSH EACH 30s MAX BATCH SIZE 1MiB ON GENERAL ERROR LOG;
      START;
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}-alter-emitter-flush.example.com" path "/events"
      """
      {"seq":1}
      """
    Then the observed broker does not receive a payload within "300ms"
    When these Plexus commands are executed on the leader node
      """
      ALTER ZEROMQ PUSH EMITTER event_emitter SET FLUSH IMMEDIATE;
      """
    Then the last command output contains
      """
      quiesce level: DYNAMIC
      """
    And the observed broker receives a payload
      """
      "seq":1
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @dynamic_emitter_flush_policy_change
  Scenario Outline: A flush change completes while a forced publish waits for its destination
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers unscripted requests with "hold response until released"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event (id STRING);
      CREATE JAQ JSON CODEC event_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]' ON EMITTING '.';
      CREATE RELAY outgoing SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge flush-change-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO outgoing INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE HTTP CLIENT api CONFIG {
        'endpoint' = '{{http_receiver.api}}', 'timeout_ms' = 600000
      };
      CREATE HTTP REQUEST EMITTER published FROM outgoing
        TO api METHOD 'POST' PATH '/events'
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING event_codec
        INHERIT ALL
        FLUSH EACH 1h MAX BATCH SIZE 1MiB ON GENERAL ERROR LOG;
      START;
      """
    Then within "30s" DESCRIBE EMITTER "published" on the leader node contains
      """
      flush:
      """
    And the last command output owner is saved as placeholder "flush_owner"
    When http payload is posted to host "flush-change-{{test_id}}.example.com" path "/events"
      """
      [{"id":"1"}]
      """
    Then node "{{flush_owner}}" observability metric "nervix_emitter_work_messages" with labels eventually equals 1
      """
      emitter="published"
      state="buffered"
      """
    # A dynamic change requests a domain force flush. The destination keeps that publish waiting.
    When these Plexus commands are executed on the leader node
      """
      ALTER HTTP REQUEST EMITTER published SET FLUSH EACH 30m MAX BATCH SIZE 1MiB;
      """
    Then HTTP receiver "api" eventually receives at least 1 request
    And HTTP receiver "api" request 1 is
      """
      POST /events

      {"id": "1"}
      """
    When within "15s" these Plexus commands complete on the leader node
      """
      ALTER HTTP REQUEST EMITTER published SET FLUSH IMMEDIATE;
      """
    Then the last command output contains
      """
      quiesce level: DYNAMIC
      """
    When HTTP receiver "api" releases its held responses with "respond 204"
    And http payload is posted to host "flush-change-{{test_id}}.example.com" path "/events"
      """
      [{"id":"2"}]
      """
    Then HTTP receiver "api" eventually receives at least 2 requests
    And HTTP receiver "api" request 2 is
      """
      POST /events

      {"id": "2"}
      """
    And HTTP receiver "api" has captured exactly 2 requests

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @entity_pause_emitter_swap
  Scenario Outline: An emitter client and mode swap gates only its source relay and resumes flow
    Given entity gate deadline is configured as "5s"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And ZeroMQ emission endpoint "{{zeromq_emit_addr}}" is observed
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY outgoing SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}-alter-emitter-swap.example.com;
      CREATE HTTP ENDPOINT event_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor
        FROM event_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO outgoing INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE ZEROMQ CLIENT emitter_a CONFIG {
        'addr' = '{{zeromq_emit_addr}}',
        'bind' = 'false',
        'max_message_size' = '16777216'
      };
      CREATE ZEROMQ CLIENT emitter_b CONFIG {
        'addr' = '{{zeromq_emit_addr}}',
        'bind' = 'false',
        'max_message_size' = '16777216'
      };
      CREATE ZEROMQ PUSH EMITTER event_emitter FROM outgoing
        TO emitter_a MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING event_codec INHERIT ALL
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}-alter-emitter-swap.example.com" path "/events"
      """
      {"seq":1}
      """
    Then the observed broker receives a payload
      """
      "seq":1
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER ZEROMQ PUSH EMITTER event_emitter SET CLIENT emitter_b, SET DETACHED;
      """
    Then the last command output contains
      """
      quiesce level: ENTITY_PAUSE
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}-alter-emitter-swap.example.com" path "/events"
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

  @domain_pause_emitter_source_swap
  Scenario Outline: An emitter source and client swap replaces its relay edge and resumes flow
    Given entity gate deadline is configured as "5s"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And ZeroMQ emission endpoint "{{zeromq_emit_addr}}" is observed
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY outgoing SCHEMA event UNPARAMETRIZED;
      CREATE RELAY replacement SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}-alter-emitter-swap.example.com;
      CREATE HTTP ENDPOINT event_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor
        FROM event_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO outgoing INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE
        TO replacement INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE ZEROMQ CLIENT emitter_a CONFIG {
        'addr' = '{{zeromq_emit_addr}}',
        'bind' = 'false',
        'max_message_size' = '16777216'
      };
      CREATE ZEROMQ CLIENT emitter_b CONFIG {
        'addr' = '{{zeromq_emit_addr}}',
        'bind' = 'false',
        'max_message_size' = '16777216'
      };
      CREATE ZEROMQ PUSH EMITTER event_emitter FROM outgoing
        TO emitter_a MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING event_codec INHERIT ALL
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}-alter-emitter-swap.example.com" path "/events"
      """
      {"seq":1}
      """
    Then the observed broker receives a payload
      """
      "seq":1
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER ZEROMQ PUSH EMITTER event_emitter
        ADD FROM replacement,
        DROP FROM outgoing,
        SET CLIENT emitter_b,
        SET DETACHED;
      """
    Then the last command output contains
      """
      quiesce level: DOMAIN_PAUSE
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}-alter-emitter-swap.example.com" path "/events"
      """
      {"seq":2}
      """
    Then the observed broker receives a payload
      """
      "seq":2
      """
    And the observed broker does not receive a payload within "300ms"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
