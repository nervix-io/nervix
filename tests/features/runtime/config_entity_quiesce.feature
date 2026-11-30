Feature: Config entity quiesce classification
  Background:
    Given schema change drain timeout is configured as "20s"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a 1 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And ZeroMQ emission endpoint "{{zeromq_emit_addr}}" is observed
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA config_event ( seq I64 );
      CREATE WIRE JSON SCHEMA config_event_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON SCHEMA config_event_wire_v2 MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC config_event_codec
        FROM WIRE SCHEMA config_event_wire
        TO SCHEMA config_event;
      CREATE RELAY config_events SCHEMA config_event UNPARAMETRIZED;

      CREATE ZEROMQ CLIENT config_sink
        CONFIG {
          'addr' = '{{zeromq_emit_addr}}',
          'bind' = 'false'
        };

      CREATE VHOST config_edge http-{{test_id}}-config.example.com;
      CREATE HTTP ENDPOINT config_ingress ON config_edge PATH '/config-quiesce';

      CREATE HTTP ENDPOINT INGESTOR config_ingestor
        FROM config_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING config_event_codec
        TO config_events
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;

      CREATE ZEROMQ PUSH EMITTER config_out
        FROM config_events
        TO config_sink MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING config_event_codec
        INHERIT ALL
        FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      START;
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}-config.example.com" path "/config-quiesce"
      """
      {"seq":1}
      """
    Then the observed broker receives a payload
      """
      "seq":1
      """

  @codec_recreate_pauses_the_domain
  Scenario: Recreating a codec with a changed definition quiesces the domain
    When emitter "config_out" enters stall mode
    And http payload is posted to node "node-1" with host "http-{{test_id}}-config.example.com" path "/config-quiesce"
      """
      {"seq":2}
      """
    And these Plexus commands begin executing in the background
      """
      BEGIN;
      DROP CODEC config_event_codec;
      CREATE WIRE JSON CODEC config_event_codec
        FROM WIRE SCHEMA config_event_wire_v2
        TO SCHEMA config_event;
      COMMIT;
      """
    Then node "node-1" eventually reports status containing "{{domain}} status=Paused"
    When emitter "config_out" leaves stall mode
    Then the observed broker receives a payload
      """
      "seq":2
      """
    And the background Plexus execution succeeds
    When http payload is posted to node "node-1" with host "http-{{test_id}}-config.example.com" path "/config-quiesce"
      """
      {"seq":3}
      """
    Then the observed broker receives a payload
      """
      "seq":3
      """

  @client_recreate_pauses_the_domain
  Scenario: Recreating a client with a changed configuration quiesces the domain
    When emitter "config_out" enters stall mode
    And http payload is posted to node "node-1" with host "http-{{test_id}}-config.example.com" path "/config-quiesce"
      """
      {"seq":2}
      """
    And these Plexus commands begin executing in the background
      """
      BEGIN;
      DROP EMITTER config_out;
      DROP CLIENT config_sink;
      CREATE ZEROMQ CLIENT config_sink
        CONFIG {
          'addr' = '{{zeromq_emit_addr}}',
          'bind' = 'false',
          'timeout_ms' = 5000
        };
      CREATE ZEROMQ PUSH EMITTER config_out
        FROM config_events
        TO config_sink MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING config_event_codec
        INHERIT ALL
        FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      COMMIT;
      """
    Then node "node-1" eventually reports status containing "{{domain}} status=Paused"
    When emitter "config_out" leaves stall mode
    Then the observed broker receives a payload
      """
      "seq":2
      """
    And the background Plexus execution succeeds
    When http payload is posted to node "node-1" with host "http-{{test_id}}-config.example.com" path "/config-quiesce"
      """
      {"seq":3}
      """
    Then the observed broker receives a payload
      """
      "seq":3
      """
