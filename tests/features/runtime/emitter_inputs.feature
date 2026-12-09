Feature: Emitter relay inputs

  Scenario Outline: One emitter drains every already-ready same-schema relay batch
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And ZeroMQ emission endpoint "{{zeromq_emit_addr}}" is observed
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event (
        seq I64,
        tenant STRING,
        source STRING
      );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (
        seq integer,
        tenant string,
        source string
      );
      CREATE WIRE JSON CODEC event_codec
        FROM WIRE SCHEMA event_wire
        TO SCHEMA event;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_source_a SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE PARAMETRIZER by_source_b SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY source_a_events SCHEMA event PARAMETRIZED BY by_source_a;
      CREATE RELAY source_b_events SCHEMA event PARAMETRIZED BY by_source_b;
      CREATE VHOST edge emitter-inputs-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT source_a_ingress ON edge PATH '/a';
      CREATE HTTP ENDPOINT source_b_ingress ON edge PATH '/b';
      CREATE HTTP ENDPOINT INGESTOR ingestor_a
        FROM source_a_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO source_a_events
          INHERIT ALL
          PARAMETRIZED BY by_source_a
          SET tenant = message.tenant
          FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE HTTP ENDPOINT INGESTOR ingestor_b
        FROM source_b_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO source_b_events
          INHERIT ALL
          PARAMETRIZED BY by_source_b
          SET tenant = message.tenant
          FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE ZEROMQ CLIENT emitter
        CONFIG {
          'addr' = '{{zeromq_emit_addr}}',
          'bind' = 'false',
          'max_message_size' = '16777216'
        };
      CREATE ZEROMQ PUSH EMITTER combined_emitter
        FROM source_a_events WHERE input.source = 'a',
             source_b_events WHERE input.source = 'b'
        COLLECT FOR 20ms MAX BATCH SIZE 1MiB
        TO emitter MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING event_codec
          INHERIT ALL
          FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      START;
      """
    When emitter "combined_emitter" enters stall mode
    And http payload is posted to host "emitter-inputs-{{test_id}}.example.com" path "/a"
      """
      {"seq":1,"tenant":"acme","source":"a"}
      """
    Then within "5s" DESCRIBE EMITTER "combined_emitter" on the leader node contains
      """
      transient error: fault injector stalled emitter publish
      """
    When http payload is posted to host "emitter-inputs-{{test_id}}.example.com" path "/a"
      """
      {"seq":2,"tenant":"beta","source":"a"}
      """
    And http payload is posted to host "emitter-inputs-{{test_id}}.example.com" path "/b"
      """
      {"seq":3,"tenant":"beta","source":"b"}
      """
    And emitter "combined_emitter" leaves fault mode
    Then within "5s" the observed broker receives payloads
      """
      "seq":1
      "seq":2
      "seq":3
      """
    When http payload is posted to host "emitter-inputs-{{test_id}}.example.com" path "/a"
      """
      {"seq":99,"tenant":"acme","source":"b"}
      """
    Then the observed broker does not receive a payload within "300ms"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
