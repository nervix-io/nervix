Feature: Forwarded record acknowledgements across a gap in the receiver's live view
  A node that holds the acknowledgement of a record another node forwarded reports it to that
  node until it resolves. A failure detector can briefly drop a slow node from another node's live
  view while its run goes on. Such a gap does not end the run, so the receiver keeps the
  acknowledgement and returns its outcome once the relay owner is back, and the source commits the
  record once instead of sending it again.

  # The guest keeps the forwarded record undecided, which holds its acknowledgement on the processor's
  # node while that node misses the relay owner for one look. A record from another source then has
  # the guest release it. The first source is sequential: it reads no later record before the held
  # one resolves, so once the later record is committed every resend of the held one has already
  # reached the relay, and the exact relay total settles whether the source sent it again.
  Scenario: A forwarded record's acknowledgement survives a brief gap in the receiver's live view
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And node "node-1" has WASM processor fixture resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "live_view_gap_in_{{test_id}}" exists with 1 partitions
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE live_view_gap_filter;
      UPLOAD RESOURCE live_view_gap_filter VERSION '{{wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA metric ( value I32, tenant STRING );
      CREATE WIRE JSON SCHEMA metric_wire MODE STRICT ( value integer, tenant string );
      CREATE WIRE JSON CODEC metric_codec FROM WIRE SCHEMA metric_wire TO SCHEMA metric;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY raw_metrics SCHEMA metric PARAMETRIZED BY by_tenant;
      CREATE RELAY filtered_metrics SCHEMA metric PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT kafka_ingress CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR metric_ingestor
        FROM kafka_ingress TOPIC 'live_view_gap_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'live_view_gap_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s
            RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING metric_codec
        TO raw_metrics
          INHERIT ALL
          PARAMETRIZED BY by_tenant
          SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE VHOST edge live-view-gap-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/metrics';
      CREATE HTTP ENDPOINT INGESTOR release_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING metric_codec
        TO raw_metrics
        INHERIT ALL
        PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WASM PROCESSOR filter_even_rows FROM raw_metrics
        USING RESOURCE live_view_gap_filter VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        PARAMETRIZED BY by_tenant
        TO filtered_metrics
        SET value = value, tenant = tenant;
      START;
      """
    And these Plexus commands are executed on the leader node
      """
      RELOCATE INGESTOR metric_ingestor ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY raw_metrics ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE WASM PROCESSOR filter_even_rows ONTO NODE node-2 IGNORE PREFERENCES;
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=relay name=raw_metrics owner=node-1
      """
    And the last command output contains
      """
      - domain={{domain}} kind=wasm_processor name=filter_even_rows owner=node-2
      """
    And Kafka consumer group "live_view_gap_group_{{test_id}}" eventually has 1 consumers
    When Kafka message is published to topic "live_view_gap_in_{{test_id}}"
      """
      {"value":-600,"tenant":"alpha"}
      """
    Then within "30s" the 1 branches of WASM PROCESSOR "filter_even_rows" have published revision 1
    When node "node-2" briefly misses node "node-1" in its live view
    And http payload is posted to host "live-view-gap-{{test_id}}.example.com" path "/metrics"
      """
      {"value":-601,"tenant":"alpha"}
      """
    And Kafka message is published to topic "live_view_gap_in_{{test_id}}"
      """
      {"value":2,"tenant":"alpha"}
      """
    Then within "90s" Kafka consumer group "live_view_gap_group_{{test_id}}" next offset for topic "live_view_gap_in_{{test_id}}" partition 0 is "at least 2"
    And within "30s" DESCRIBE DOMAIN section "input_output" metric "messages_total" "sent" relay "raw_metrics" across physical nodes totals 3
