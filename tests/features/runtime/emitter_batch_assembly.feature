Feature: Emitter payload assembly across Arrow carriers
  A batching emitter packs compatible rows from successive carriers of one source relay and
  branch. Metadata boundaries, a branch of another parametrization and the two payload limits divide
  the stream without changing its source order.

  @emitter_batch_assembly
  Scenario Outline: A flush combines compatible carriers and seals payloads at limits and source boundaries
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "assembled_{{test_id}}" exists with 1 partitions
    And Kafka topic "assembled_{{test_id}}" is observed
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64, tenant STRING, source STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (
        seq integer, tenant string, source string
      );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_source_a SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE PARAMETRIZER by_source_b SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY source_a_events SCHEMA event PARAMETRIZED BY by_source_a;
      CREATE RELAY source_b_events SCHEMA event PARAMETRIZED BY by_source_b;
      CREATE VHOST edge assembled-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT source_a_ingress ON edge PATH '/a';
      CREATE HTTP ENDPOINT source_b_ingress ON edge PATH '/b';
      CREATE HTTP ENDPOINT INGESTOR ingestor_a
        FROM source_a_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO source_a_events
          INHERIT ALL PARAMETRIZED BY by_source_a SET tenant = message.tenant
          FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE HTTP ENDPOINT INGESTOR ingestor_b
        FROM source_b_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO source_b_events
          INHERIT ALL PARAMETRIZED BY by_source_b SET tenant = message.tenant
          FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC EMITTER assembled
        FROM source_a_events, source_b_events
        TO kafka_main TOPIC 'assembled_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 50ms MAX 1s
          ENCODE USING event_codec
        INHERIT ALL
        INVOKE write_header('source', output.source)
        BATCH MAX MESSAGES <max_messages> MAX SIZE <max_size>
        FLUSH EACH 20s MAX BATCH SIZE 1MiB ON GENERAL ERROR LOG;
      START;
      """
    And http payload is posted to host "assembled-{{test_id}}.example.com" path "/a"
      """
      {"seq":1,"tenant":"acme","source":"a"}
      """
    And http payload is posted to host "assembled-{{test_id}}.example.com" path "/a"
      """
      {"seq":2,"tenant":"acme","source":"a"}
      """
    And http payload is posted to host "assembled-{{test_id}}.example.com" path "/a"
      """
      {"seq":3,"tenant":"acme","source":"a"}
      """
    # HTTP admission does not order independent relay queues at the emitter. Establish the
    # intended ingestor run there before allowing another ingestor to become ready.
    Then within "10s" DESCRIBE EMITTER "assembled" on the leader node reports "messages_total" "received" relay "source_a_events" totalling "3"
    When http payload is posted to host "assembled-{{test_id}}.example.com" path "/b"
      """
      {"seq":5,"tenant":"acme","source":"a"}
      """
    And http payload is posted to host "assembled-{{test_id}}.example.com" path "/b"
      """
      {"seq":6,"tenant":"acme","source":"a"}
      """
    Then within "10s" DESCRIBE EMITTER "assembled" on the leader node reports "messages_total" "received" relay "source_b_events" totalling "2"
    When http payload is posted to host "assembled-{{test_id}}.example.com" path "/a"
      """
      {"seq":4,"tenant":"acme","source":"divider"}
      """
    And http payload is posted to host "assembled-{{test_id}}.example.com" path "/a"
      """
      {"seq":7,"tenant":"acme","source":"a"}
      """
    Then within "45s" the observed broker receives exactly these payloads
      """
      [{"seq":1,"tenant":"acme","source":"a"},{"seq":2,"tenant":"acme","source":"a"}]
      [{"seq":3,"tenant":"acme","source":"a"}]
      [{"seq":5,"tenant":"acme","source":"a"},{"seq":6,"tenant":"acme","source":"a"}]
      [{"seq":4,"tenant":"acme","source":"divider"}]
      [{"seq":7,"tenant":"acme","source":"a"}]
      """

    Examples:
      | cluster_size | max_messages | max_size |
      | 1            | 2            | 100B     |
      | 3            | 2            | 100B     |
      | 1            | 3            | 80B      |
      | 3            | 3            | 80B      |
