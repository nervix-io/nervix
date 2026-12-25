Feature: WASM guest-state checkpoint durability
  A WASM processor saves its guest's state in memory after every callback, answers the callback's
  inputs and takes the next one. The copy to each replica and the write to the owner's disk follow
  on their own, so a slow disk, or a replica that is slow, failing or gone, never holds up or
  refuses a message.

  The guests of these scenarios number the rows or the batches of each branch and keep the
  even-numbered ones. That number is the state they save, so what a branch emits proves which state
  it continued from: a count that went back, or a message that was never counted, turns the parity
  of everything that follows.

  # The source is sequential, so its offset moves past a message only once Nervix answered it. The
  # replica refuses every copy, and then the disk holds every write back too, until the scenario
  # ends both. The revisions show how far each copy fell behind.
  # Once the disk and the replica take copies again, they hold the newest save, not each one missed.
  Scenario Outline: A replica and a disk that take no copies hold up no answer on <cluster_size> nodes with <replica_count> replicas
    Given Kafka is running
    And runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has state-counting WASM processor fixture resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "wasm_checkpoint_copies_in_{{test_id}}" exists with 1 partitions
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE wasm_copied_counter;
      UPLOAD RESOURCE wasm_copied_counter VERSION '{{wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA counted_input_event ( tenant STRING, sequence I32 );
      CREATE SCHEMA counted_output_event ( tenant STRING OPTIONAL, note STRING OPTIONAL );
      CREATE WIRE JSON SCHEMA counted_input_wire MODE STRICT ( tenant string, sequence integer );
      CREATE WIRE JSON CODEC counted_input_codec FROM WIRE SCHEMA counted_input_wire TO SCHEMA counted_input_event;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY counted_input_events SCHEMA counted_input_event PARAMETRIZED BY by_tenant;
      CREATE RELAY counted_events SCHEMA counted_output_event PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT kafka_ingress CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR counted_source
        FROM kafka_ingress TOPIC 'wasm_checkpoint_copies_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'wasm_checkpoint_copies_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s
            RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING counted_input_codec
        TO counted_input_events
          INHERIT ALL
          PARAMETRIZED BY by_tenant
          SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE WASM PROCESSOR counting_guest FROM counted_input_events
        USING RESOURCE wasm_copied_counter VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        PARAMETRIZED BY by_tenant
        TO counted_events
        SET tenant = branch.tenant,
            note = coalesce(note, "even");
      CREATE SUBSCRIPTION counted_events_subscription TO counted_events;
      START;
      """
    Then Kafka consumer group "wasm_checkpoint_copies_group_{{test_id}}" eventually has 1 consumers
    When Kafka message is published to topic "wasm_checkpoint_copies_in_{{test_id}}"
      """
      {"tenant":"alpha","sequence":1}
      """
    And Kafka message is published to topic "wasm_checkpoint_copies_in_{{test_id}}"
      """
      {"tenant":"beta","sequence":1}
      """
    Then within "60s" Kafka consumer group "wasm_checkpoint_copies_group_{{test_id}}" next offset for topic "wasm_checkpoint_copies_in_{{test_id}}" partition 0 is "at least 2"
    And within "30s" the 2 branches of WASM PROCESSOR "counting_guest" have revision 1 on disk and on <replica_count> replicas
    When runtime state replica installations fail on every node
    And Kafka message is published to topic "wasm_checkpoint_copies_in_{{test_id}}"
      """
      {"tenant":"alpha","sequence":2}
      """
    And Kafka message is published to topic "wasm_checkpoint_copies_in_{{test_id}}"
      """
      {"tenant":"beta","sequence":2}
      """
    Then within "60s" Kafka consumer group "wasm_checkpoint_copies_group_{{test_id}}" next offset for topic "wasm_checkpoint_copies_in_{{test_id}}" partition 0 is "at least 4"
    And within "30s" the 2 branches of WASM PROCESSOR "counting_guest" have published revision 2 and persisted revision 2
    And within "30s" the 2 branches of WASM PROCESSOR "counting_guest" have published revision 2 and <replica_count> replicas at revision 1
    When runtime state snapshots wait for stable storage on every node
    And Kafka message is published to topic "wasm_checkpoint_copies_in_{{test_id}}"
      """
      {"tenant":"alpha","sequence":3}
      """
    And Kafka message is published to topic "wasm_checkpoint_copies_in_{{test_id}}"
      """
      {"tenant":"beta","sequence":3}
      """
    Then within "60s" Kafka consumer group "wasm_checkpoint_copies_group_{{test_id}}" next offset for topic "wasm_checkpoint_copies_in_{{test_id}}" partition 0 is "at least 6"
    When Kafka message is published to topic "wasm_checkpoint_copies_in_{{test_id}}"
      """
      {"tenant":"alpha","sequence":4}
      """
    And Kafka message is published to topic "wasm_checkpoint_copies_in_{{test_id}}"
      """
      {"tenant":"beta","sequence":4}
      """
    Then within "60s" Kafka consumer group "wasm_checkpoint_copies_group_{{test_id}}" next offset for topic "wasm_checkpoint_copies_in_{{test_id}}" partition 0 is "at least 8"
    And within "30s" the 2 branches of WASM PROCESSOR "counting_guest" have published revision 4 and persisted revision 2
    When runtime state snapshots reach stable storage again on every node
    And runtime state replica installations succeed again on every node
    Then within "60s" the 2 branches of WASM PROCESSOR "counting_guest" have revision 4 on disk and on <replica_count> replicas
    And within "10s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "note":"even"
      key={"tenant":"beta"} | "tenant":"beta" | "note":"even"
      key={"tenant":"alpha"} | "tenant":"alpha" | "note":"even"
      key={"tenant":"beta"} | "tenant":"beta" | "note":"even"
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  # Node-1 stays cordoned, so no server can take the lost replica's place, and the whole graph runs
  # on the owner, so the lost server takes no other part of it along. The first messages after the
  # loss arrive while the schedule still names the lost server.
  Scenario: Losing the only replica holds up and refuses no message of a source that cannot send again
    Given runtime replication is configured with replica count 1 and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And node "node-1" has WASM processor fixture resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    Then node "node-1" eventually observes a stable leader
    When these Plexus commands are executed through the client on node "node-1"
      """
      CORDON NODE node-1;
      """
    And these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE wasm_lost_replica_filter;
      UPLOAD RESOURCE wasm_lost_replica_filter VERSION '{{wasm_processor}}';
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
      CREATE VHOST edge lost-replica-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/metrics';
      CREATE HTTP ENDPOINT INGESTOR metric_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING metric_codec
        TO raw_metrics
        INHERIT ALL
        PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WASM PROCESSOR filter_even_rows FROM raw_metrics
        USING RESOURCE wasm_lost_replica_filter VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        PARAMETRIZED BY by_tenant
        TO filtered_metrics
        SET value = value, tenant = tenant;
      CREATE PLACEMENT one_server DOMAIN WIDE REQUIRE COLOCATION;
      START;
      """
    And these Plexus commands are executed through the client on node "node-1"
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "wasm_processor" "filter_even_rows" is saved as placeholder "owner"
    And the first replica for scheduled "wasm_processor" "filter_even_rows" in the last cluster status is saved as placeholder "lost_replica"
    When these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION filtered_metrics_subscription TO filtered_metrics;
      """
    And http payload is posted to node "{{owner}}" with host "lost-replica-{{test_id}}.example.com" path "/metrics"
      """
      {"value":1,"tenant":"alpha"}
      """
    And http payload is posted to node "{{owner}}" with host "lost-replica-{{test_id}}.example.com" path "/metrics"
      """
      {"value":11,"tenant":"beta"}
      """
    And http payload is posted to node "{{owner}}" with host "lost-replica-{{test_id}}.example.com" path "/metrics"
      """
      {"value":2,"tenant":"alpha"}
      """
    And http payload is posted to node "{{owner}}" with host "lost-replica-{{test_id}}.example.com" path "/metrics"
      """
      {"value":12,"tenant":"beta"}
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "value":2
      key={"tenant":"beta"} | "tenant":"beta" | "value":12
      """
    When node "{{lost_replica}}" is stopped
    And http payload is posted to node "{{owner}}" with host "lost-replica-{{test_id}}.example.com" path "/metrics"
      """
      {"value":3,"tenant":"alpha"}
      """
    And http payload is posted to node "{{owner}}" with host "lost-replica-{{test_id}}.example.com" path "/metrics"
      """
      {"value":13,"tenant":"beta"}
      """
    And http payload is posted to node "{{owner}}" with host "lost-replica-{{test_id}}.example.com" path "/metrics"
      """
      {"value":4,"tenant":"alpha"}
      """
    And http payload is posted to node "{{owner}}" with host "lost-replica-{{test_id}}.example.com" path "/metrics"
      """
      {"value":14,"tenant":"beta"}
      """
    Then within "10s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "value":4
      key={"tenant":"beta"} | "tenant":"beta" | "value":14
      """
    And within "90s" node "node-1" eventually reports scheduled "wasm_processor" "filter_even_rows" with "replicas=-"
    When http payload is posted to node "{{owner}}" with host "lost-replica-{{test_id}}.example.com" path "/metrics"
      """
      {"value":5,"tenant":"alpha"}
      """
    And http payload is posted to node "{{owner}}" with host "lost-replica-{{test_id}}.example.com" path "/metrics"
      """
      {"value":15,"tenant":"beta"}
      """
    And http payload is posted to node "{{owner}}" with host "lost-replica-{{test_id}}.example.com" path "/metrics"
      """
      {"value":6,"tenant":"alpha"}
      """
    And http payload is posted to node "{{owner}}" with host "lost-replica-{{test_id}}.example.com" path "/metrics"
      """
      {"value":16,"tenant":"beta"}
      """
    Then within "10s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "value":6
      key={"tenant":"beta"} | "tenant":"beta" | "value":16
      """

  # Each input is one guest callback, and the scenario waits until its save replaced the copy its
  # branch had on every node. The nodes' runtime state stores are counted after every node stopped
  # and before any starts again, so the count shows whether a stored checkpoint kept only the
  # revision-index entry its current revision needs; the continuation then shows each branch
  # restored from it.
  @long_running
  Scenario Outline: Repeated guest checkpoints keep one revision-index entry for each stored checkpoint on <cluster_size> nodes
    Given Kafka is running
    And runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has WASM processor fixture resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "wasm_checkpoint_replacement_in_{{test_id}}" exists with 1 partitions
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE wasm_checkpointed_filter;
      UPLOAD RESOURCE wasm_checkpointed_filter VERSION '{{wasm_processor}}';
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
      } INGESTOR { 'session.timeout.ms' = '6000', 'heartbeat.interval.ms' = '500' };
      CREATE KAFKA TOPIC INGESTOR metric_ingestor
        FROM kafka_ingress TOPIC 'wasm_checkpoint_replacement_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'wasm_checkpoint_replacement_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s
            RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING metric_codec
        TO raw_metrics
          INHERIT ALL
          PARAMETRIZED BY by_tenant
          SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE WASM PROCESSOR filter_even_rows FROM raw_metrics
        USING RESOURCE wasm_checkpointed_filter VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        PARAMETRIZED BY by_tenant
        TO filtered_metrics
        SET value = value, tenant = tenant;
      CREATE SUBSCRIPTION filtered_metrics_subscription TO filtered_metrics;
      START;
      """
    Then Kafka consumer group "wasm_checkpoint_replacement_group_{{test_id}}" eventually has 1 consumers
    When Kafka message is published to topic "wasm_checkpoint_replacement_in_{{test_id}}"
      """
      {"value":1,"tenant":"alpha"}
      """
    And Kafka message is published to topic "wasm_checkpoint_replacement_in_{{test_id}}"
      """
      {"value":11,"tenant":"beta"}
      """
    Then within "60s" Kafka consumer group "wasm_checkpoint_replacement_group_{{test_id}}" next offset for topic "wasm_checkpoint_replacement_in_{{test_id}}" partition 0 is "at least 2"
    And within "30s" the 2 branches of WASM PROCESSOR "filter_even_rows" have their newest revision on disk and on <replica_count> replicas
    When Kafka message is published to topic "wasm_checkpoint_replacement_in_{{test_id}}"
      """
      {"value":2,"tenant":"alpha"}
      """
    And Kafka message is published to topic "wasm_checkpoint_replacement_in_{{test_id}}"
      """
      {"value":12,"tenant":"beta"}
      """
    Then within "60s" Kafka consumer group "wasm_checkpoint_replacement_group_{{test_id}}" next offset for topic "wasm_checkpoint_replacement_in_{{test_id}}" partition 0 is "at least 4"
    And within "30s" the 2 branches of WASM PROCESSOR "filter_even_rows" have their newest revision on disk and on <replica_count> replicas
    When Kafka message is published to topic "wasm_checkpoint_replacement_in_{{test_id}}"
      """
      {"value":3,"tenant":"alpha"}
      """
    And Kafka message is published to topic "wasm_checkpoint_replacement_in_{{test_id}}"
      """
      {"value":13,"tenant":"beta"}
      """
    Then within "60s" Kafka consumer group "wasm_checkpoint_replacement_group_{{test_id}}" next offset for topic "wasm_checkpoint_replacement_in_{{test_id}}" partition 0 is "at least 6"
    And within "30s" the 2 branches of WASM PROCESSOR "filter_even_rows" have their newest revision on disk and on <replica_count> replicas
    And within "10s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "value":2
      key={"tenant":"beta"} | "tenant":"beta" | "value":12
      """
    When the cluster is restarted after counting the runtime state each node stored for domain "{{domain}}"
    Then the stopped nodes stored at least <stored_checkpoints> runtime state checkpoints, each with one revision-index entry
    And node "node-1" eventually observes a stable leader
    And within "120s" Kafka consumer group "wasm_checkpoint_replacement_group_{{test_id}}" eventually has 1 consumers
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION filtered_metrics_subscription TO filtered_metrics;
      """
    And Kafka message is published to topic "wasm_checkpoint_replacement_in_{{test_id}}"
      """
      {"value":4,"tenant":"alpha"}
      """
    And Kafka message is published to topic "wasm_checkpoint_replacement_in_{{test_id}}"
      """
      {"value":14,"tenant":"beta"}
      """
    Then within "60s" Kafka consumer group "wasm_checkpoint_replacement_group_{{test_id}}" next offset for topic "wasm_checkpoint_replacement_in_{{test_id}}" partition 0 is "at least 8"
    And within "10s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "value":4
      key={"tenant":"beta"} | "tenant":"beta" | "value":14
      """

    Examples:
      | cluster_size | replica_count | stored_checkpoints |
      | 1            | 0             | 2                  |
      | 3            | 0             | 2                  |
      | 3            | 1             | 4                  |

  # A change that is taken back gives the processor the state identity it had before, and so does a
  # processor created again with its name and its schemas. What its nodes kept under that identity
  # ended with it, so the guest goes on as a new processor's does.
  Scenario Outline: A WASM processor goes on acknowledging its source after <event> on <cluster_size> nodes
    Given Kafka is running
    And runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has WASM processor fixture resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "wasm_returned_in_{{test_id}}" exists with 1 partitions
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE wasm_returned_filter;
      UPLOAD RESOURCE wasm_returned_filter VERSION '{{wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA metric ( value I32, tenant STRING );
      CREATE SCHEMA filtered_metric ( value I32, tenant STRING );
      CREATE WIRE JSON SCHEMA metric_wire MODE STRICT ( value integer, tenant string );
      CREATE WIRE JSON CODEC metric_codec FROM WIRE SCHEMA metric_wire TO SCHEMA metric;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY raw_metrics SCHEMA metric PARAMETRIZED BY by_tenant;
      CREATE RELAY filtered_metrics SCHEMA filtered_metric PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT kafka_ingress CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR metric_ingestor
        FROM kafka_ingress TOPIC 'wasm_returned_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'wasm_returned_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s
            RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING metric_codec
        TO raw_metrics
          INHERIT ALL
          PARAMETRIZED BY by_tenant
          SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE WASM PROCESSOR filter_even_rows FROM raw_metrics
        USING RESOURCE wasm_returned_filter VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        PARAMETRIZED BY by_tenant
        TO filtered_metrics
        SET value = value, tenant = tenant;
      START;
      """
    And these Kafka messages are rapidly published to topic "wasm_returned_in_{{test_id}}"
      """
      {"value":1,"tenant":"alpha"}
      {"value":11,"tenant":"beta"}
      """
    Then within "60s" Kafka consumer group "wasm_returned_group_{{test_id}}" next offset for topic "wasm_returned_in_{{test_id}}" partition 0 is "at least 2"
    When these Plexus commands are executed on the leader node
      """
      <change>
      """
    And these Plexus commands are executed on the leader node
      """
      <return>
      """
    And these Kafka messages are rapidly published to topic "wasm_returned_in_{{test_id}}"
      """
      {"value":2,"tenant":"alpha"}
      {"value":12,"tenant":"beta"}
      """
    Then within "60s" Kafka consumer group "wasm_returned_group_{{test_id}}" next offset for topic "wasm_returned_in_{{test_id}}" partition 0 is "at least 4"
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE WASM PROCESSOR filter_even_rows;
      """
    Then the last command output contains
      """
      failed checkpoints: 0
      """

    Examples:
      | event                                                         | cluster_size | replica_count | change                                                       | return                                                                                                                                                                                                                                                                                         |
      | the schema it writes got a field and lost it again            | 3            | 1             | ALTER SCHEMA filtered_metric ADD FIELD note STRING OPTIONAL; | ALTER SCHEMA filtered_metric DROP FIELD note;                                                                                                                                                                                                                                                  |
      | it was dropped and created again while its domain ran         | 3            | 1             | DROP WASM PROCESSOR filter_even_rows;                        | CREATE WASM PROCESSOR filter_even_rows FROM raw_metrics USING RESOURCE wasm_returned_filter VERSION 1 FILE 'processors/filter_even.wasm' MAX FUEL 1000000000 MAX MEMORY 64MiB MAX TABLE ELEMENTS 4096 PARAMETRIZED BY by_tenant TO filtered_metrics SET value = value, tenant = tenant;        |
      | it was dropped and created again while its domain was stopped | 1            | 0             | STOP; DROP WASM PROCESSOR filter_even_rows;                  | CREATE WASM PROCESSOR filter_even_rows FROM raw_metrics USING RESOURCE wasm_returned_filter VERSION 1 FILE 'processors/filter_even.wasm' MAX FUEL 1000000000 MAX MEMORY 64MiB MAX TABLE ELEMENTS 4096 PARAMETRIZED BY by_tenant TO filtered_metrics SET value = value, tenant = tenant; START; |
      | it was dropped and created again while its domain was stopped | 3            | 1             | STOP; DROP WASM PROCESSOR filter_even_rows;                  | CREATE WASM PROCESSOR filter_even_rows FROM raw_metrics USING RESOURCE wasm_returned_filter VERSION 1 FILE 'processors/filter_even.wasm' MAX FUEL 1000000000 MAX MEMORY 64MiB MAX TABLE ELEMENTS 4096 PARAMETRIZED BY by_tenant TO filtered_metrics SET value = value, tenant = tenant; START; |
