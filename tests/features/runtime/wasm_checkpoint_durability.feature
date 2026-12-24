Feature: WASM guest-state checkpoint durability
  A WASM processor acknowledges its input only after the guest-state checkpoint that covers the
  input has reached its completion boundary: this node's stable storage, and every replica the
  schedule assigns to the processor when it has any. The scenarios ingest from Kafka in
  `ACK SEQUENTIAL` mode, so the consumer group's committed offset is the source acknowledgement.

  The fixture guest numbers the rows of each branch and keeps even-numbered rows. Its row count is
  the durable computation state it saves, so which rows a branch emits proves which state it
  continued from. A negatively acknowledged input is delivered again, possibly more than once, so
  every emitted row the scenarios assert belongs to an input the branch receives only after all of
  its earlier inputs were acknowledged.

  @retained_task_handles
  Scenario Outline: A WASM processor withholds source acknowledgement until its checkpoint reaches stable storage
    Given Kafka is running
    And runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has WASM processor fixture resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "wasm_checkpoint_local_in_{{test_id}}" exists with 1 partitions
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
      };
      CREATE KAFKA TOPIC INGESTOR metric_ingestor
        FROM kafka_ingress TOPIC 'wasm_checkpoint_local_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'wasm_checkpoint_local_group_{{test_id}}' START AT EARLIEST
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
    Then Kafka consumer group "wasm_checkpoint_local_group_{{test_id}}" eventually has 1 consumers
    When Kafka message is published to topic "wasm_checkpoint_local_in_{{test_id}}"
      """
      {"value":1,"tenant":"alpha"}
      """
    And Kafka message is published to topic "wasm_checkpoint_local_in_{{test_id}}"
      """
      {"value":11,"tenant":"beta"}
      """
    Then within "60s" Kafka consumer group "wasm_checkpoint_local_group_{{test_id}}" next offset for topic "wasm_checkpoint_local_in_{{test_id}}" partition 0 is "at least 2"
    When WASM guest-state checkpoints fail to reach stable storage on every node
    And Kafka message is published to topic "wasm_checkpoint_local_in_{{test_id}}"
      """
      {"value":2,"tenant":"alpha"}
      """
    Then within "30s" the active session observes a server error containing
      """
      wasm processor 'filter_even_rows' local state persistence failed (branch 40238306d5ebf339fe640ae723e4705c5bb1743e39d0ec207ed8de19fead54b1
      """
    And within "4s" Kafka consumer group "wasm_checkpoint_local_group_{{test_id}}" next offset for topic "wasm_checkpoint_local_in_{{test_id}}" partition 0 is "below 3"
    When WASM guest-state checkpoints reach stable storage again on every node
    And Kafka message is published to topic "wasm_checkpoint_local_in_{{test_id}}"
      """
      {"value":12,"tenant":"beta"}
      """
    Then within "60s" Kafka consumer group "wasm_checkpoint_local_group_{{test_id}}" next offset for topic "wasm_checkpoint_local_in_{{test_id}}" partition 0 is "at least 4"
    And within "10s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "value":2
      key={"tenant":"beta"} | "tenant":"beta" | "value":12
      """
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE WASM PROCESSOR filter_even_rows;
      """
    Then the last command output contains
      """
      failed checkpoints: 0
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  # Each acknowledged input is one guest callback whose checkpoint replaced its branch's previous
  # checkpoint. The nodes' runtime state stores are counted after every node stopped and before any
  # starts again, so the count shows whether a stored checkpoint kept only the revision-index
  # entry its current revision needs; the continuation then shows each branch restored from it.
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
    When Kafka message is published to topic "wasm_checkpoint_replacement_in_{{test_id}}"
      """
      {"value":2,"tenant":"alpha"}
      """
    And Kafka message is published to topic "wasm_checkpoint_replacement_in_{{test_id}}"
      """
      {"value":12,"tenant":"beta"}
      """
    Then within "60s" Kafka consumer group "wasm_checkpoint_replacement_group_{{test_id}}" next offset for topic "wasm_checkpoint_replacement_in_{{test_id}}" partition 0 is "at least 4"
    When Kafka message is published to topic "wasm_checkpoint_replacement_in_{{test_id}}"
      """
      {"value":3,"tenant":"alpha"}
      """
    And Kafka message is published to topic "wasm_checkpoint_replacement_in_{{test_id}}"
      """
      {"value":13,"tenant":"beta"}
      """
    Then within "60s" Kafka consumer group "wasm_checkpoint_replacement_group_{{test_id}}" next offset for topic "wasm_checkpoint_replacement_in_{{test_id}}" partition 0 is "at least 6"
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

  # The checkpoint is held for longer than the source's ACK TIMEOUT, so the source sends the held
  # input again unless the branch reports it alive. The checkpoint has no deadline of its own.
  # The source is sequential: it commits no later offset before the held batch resolves,
  # so once the later input is committed every resend has already reached the relay and the exact
  # relay total settles the outcome.
  Scenario Outline: A checkpoint that outlasts its source's ACK TIMEOUT keeps the input alive on <cluster_size> nodes
    Given Kafka is running
    And runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has WASM processor fixture resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "wasm_checkpoint_alive_in_{{test_id}}" exists with 1 partitions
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
      };
      CREATE KAFKA TOPIC INGESTOR metric_ingestor
        FROM kafka_ingress TOPIC 'wasm_checkpoint_alive_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'wasm_checkpoint_alive_group_{{test_id}}' START AT EARLIEST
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
    Then Kafka consumer group "wasm_checkpoint_alive_group_{{test_id}}" eventually has 1 consumers
    When Kafka message is published to topic "wasm_checkpoint_alive_in_{{test_id}}"
      """
      {"value":1,"tenant":"alpha"}
      """
    And Kafka message is published to topic "wasm_checkpoint_alive_in_{{test_id}}"
      """
      {"value":11,"tenant":"beta"}
      """
    Then within "60s" Kafka consumer group "wasm_checkpoint_alive_group_{{test_id}}" next offset for topic "wasm_checkpoint_alive_in_{{test_id}}" partition 0 is "at least 2"
    When the next guest-state checkpoint of WASM processor "filter_even_rows" pauses <window>
    And Kafka message is published to topic "wasm_checkpoint_alive_in_{{test_id}}"
      """
      {"value":2,"tenant":"alpha"}
      """
    Then a guest-state checkpoint of WASM processor "filter_even_rows" is held <window>
    When physical time passes for "40s"
    And every held WASM guest-state checkpoint is released
    And Kafka message is published to topic "wasm_checkpoint_alive_in_{{test_id}}"
      """
      {"value":12,"tenant":"beta"}
      """
    Then within "90s" Kafka consumer group "wasm_checkpoint_alive_group_{{test_id}}" next offset for topic "wasm_checkpoint_alive_in_{{test_id}}" partition 0 is "at least 4"
    And within "10s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "value":2
      key={"tenant":"beta"} | "tenant":"beta" | "value":12
      """
    And within "30s" DESCRIBE DOMAIN section "input_output" metric "messages_total" "sent" relay "raw_metrics" across physical nodes totals 4

    Examples:
      | cluster_size | replica_count | window                 |
      | 1            | 0             | after_local_durability |
      | 3            | 1             | after_local_durability |

  # The guest keeps the first batch it receives and decides it only in its next callback, so the held
  # checkpoint covers a row nothing has decided yet, and the guest cannot decide it before the
  # checkpoint ended. An ingestor on the guest's own node hears of that row from the branch alone. One
  # on another node also hears of it from the delivery between them. A row sent again would reach the
  # relay twice and shift the number the guest gives every later row of its branch.
  Scenario Outline: A checkpoint that outlasts its source's ACK TIMEOUT keeps a row its guest still holds alive on <cluster_size> nodes under <placement>
    Given Kafka is running
    And runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has WASM processor fixture resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "wasm_checkpoint_undecided_in_{{test_id}}" exists with 1 partitions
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
      };
      CREATE KAFKA TOPIC INGESTOR metric_ingestor
        FROM kafka_ingress TOPIC 'wasm_checkpoint_undecided_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'wasm_checkpoint_undecided_group_{{test_id}}' START AT EARLIEST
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
      CREATE PLACEMENT whole_path DOMAIN WIDE <placement> RANK 1;
      CREATE SUBSCRIPTION filtered_metrics_subscription TO filtered_metrics;
      START;
      """
    Then Kafka consumer group "wasm_checkpoint_undecided_group_{{test_id}}" eventually has 1 consumers
    When the next guest-state checkpoint of WASM processor "filter_even_rows" pauses after_local_durability
    And Kafka message is published to topic "wasm_checkpoint_undecided_in_{{test_id}}"
      """
      {"value":1,"tenant":"alpha"}
      """
    Then a guest-state checkpoint of WASM processor "filter_even_rows" is held after_local_durability
    When physical time passes for "40s"
    And every held WASM guest-state checkpoint is released
    And these Kafka messages are rapidly published to topic "wasm_checkpoint_undecided_in_{{test_id}}"
      """
      {"value":11,"tenant":"beta"}
      {"value":2,"tenant":"alpha"}
      {"value":12,"tenant":"beta"}
      """
    Then within "90s" Kafka consumer group "wasm_checkpoint_undecided_group_{{test_id}}" next offset for topic "wasm_checkpoint_undecided_in_{{test_id}}" partition 0 is "at least 4"
    And within "10s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "value":2
      key={"tenant":"beta"} | "tenant":"beta" | "value":12
      """
    And within "30s" DESCRIBE DOMAIN section "input_output" metric "messages_total" "sent" relay "raw_metrics" across physical nodes totals 4

    Examples:
      | cluster_size | replica_count | placement          |
      | 1            | 0             | REQUIRE COLOCATION |
      | 3            | 1             | REQUIRE COLOCATION |
      | 3            | 1             | SUGGEST SEPARATION |

  @long_running
  Scenario: A WASM processor withholds source acknowledgement until its replica durably holds the checkpoint
    Given Kafka is running
    And runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And a 3 node nervix cluster is started
    And node "node-1" has WASM processor fixture resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "wasm_checkpoint_replica_in_{{test_id}}" exists with 1 partitions
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE wasm_replicated_filter;
      UPLOAD RESOURCE wasm_replicated_filter VERSION '{{wasm_processor}}';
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
        FROM kafka_ingress TOPIC 'wasm_checkpoint_replica_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'wasm_checkpoint_replica_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s
            RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING metric_codec
        TO raw_metrics
          INHERIT ALL
          PARAMETRIZED BY by_tenant
          SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE WASM PROCESSOR filter_even_rows FROM raw_metrics
        USING RESOURCE wasm_replicated_filter VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        PARAMETRIZED BY by_tenant
        TO filtered_metrics
        SET value = value, tenant = tenant;
      CREATE SUBSCRIPTION filtered_metrics_subscription TO filtered_metrics;
      START;
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      kind=wasm_processor name=filter_even_rows owner=
      """
    And Kafka consumer group "wasm_checkpoint_replica_group_{{test_id}}" eventually has 1 consumers
    When Kafka message is published to topic "wasm_checkpoint_replica_in_{{test_id}}"
      """
      {"value":1,"tenant":"alpha"}
      """
    And Kafka message is published to topic "wasm_checkpoint_replica_in_{{test_id}}"
      """
      {"value":11,"tenant":"beta"}
      """
    Then within "60s" Kafka consumer group "wasm_checkpoint_replica_group_{{test_id}}" next offset for topic "wasm_checkpoint_replica_in_{{test_id}}" partition 0 is "at least 2"
    When runtime state replica installations fail on every node
    And Kafka message is published to topic "wasm_checkpoint_replica_in_{{test_id}}"
      """
      {"value":2,"tenant":"alpha"}
      """
    # The callback's output leaves before its checkpoint. The live replica refuses to install the
    # checkpoint, so its source acknowledgement waits for that replica instead of failing.
    Then within "60s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "value":2
      """
    And within "15s" Kafka consumer group "wasm_checkpoint_replica_group_{{test_id}}" next offset for topic "wasm_checkpoint_replica_in_{{test_id}}" partition 0 is "below 3"
    When runtime state replica installations succeed again on every node
    And Kafka message is published to topic "wasm_checkpoint_replica_in_{{test_id}}"
      """
      {"value":12,"tenant":"beta"}
      """
    Then within "90s" Kafka consumer group "wasm_checkpoint_replica_group_{{test_id}}" next offset for topic "wasm_checkpoint_replica_in_{{test_id}}" partition 0 is "at least 4"
    And within "10s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"beta"} | "tenant":"beta" | "value":12
      """

  Scenario: Guest state acknowledged through a replica survives the loss of its owner
    Given Kafka is running
    And runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And node "node-1" has WASM processor fixture resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "wasm_checkpoint_failover_in_{{test_id}}" exists with 1 partitions
    Then node "node-1" eventually observes a stable leader
    When these Plexus commands are executed through the client on node "node-1"
      """
      CORDON NODE node-1;
      """
    And these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE wasm_failover_filter;
      UPLOAD RESOURCE wasm_failover_filter VERSION '{{wasm_processor}}';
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
        FROM kafka_ingress TOPIC 'wasm_checkpoint_failover_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'wasm_checkpoint_failover_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s
            RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING metric_codec
        TO raw_metrics
          INHERIT ALL
          PARAMETRIZED BY by_tenant
          SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE WASM PROCESSOR filter_even_rows FROM raw_metrics
        USING RESOURCE wasm_failover_filter VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        PARAMETRIZED BY by_tenant
        TO filtered_metrics
        SET value = value, tenant = tenant;
      START;
      """
    # Keep node-1 cordoned so the surviving replica owns recovery through the output assertion.
    And these Plexus commands are executed through the client on node "node-1"
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "wasm_processor" "filter_even_rows" is saved as placeholder "failed_owner"
    And the first replica for scheduled "wasm_processor" "filter_even_rows" in the last cluster status is saved as placeholder "promoted_replica"
    When these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION filtered_metrics_subscription TO filtered_metrics;
      """
    Then Kafka consumer group "wasm_checkpoint_failover_group_{{test_id}}" eventually has 1 consumers
    When Kafka message is published to topic "wasm_checkpoint_failover_in_{{test_id}}"
      """
      {"value":1,"tenant":"alpha"}
      """
    And Kafka message is published to topic "wasm_checkpoint_failover_in_{{test_id}}"
      """
      {"value":11,"tenant":"beta"}
      """
    And Kafka message is published to topic "wasm_checkpoint_failover_in_{{test_id}}"
      """
      {"value":2,"tenant":"alpha"}
      """
    And Kafka message is published to topic "wasm_checkpoint_failover_in_{{test_id}}"
      """
      {"value":12,"tenant":"beta"}
      """
    And Kafka message is published to topic "wasm_checkpoint_failover_in_{{test_id}}"
      """
      {"value":3,"tenant":"alpha"}
      """
    And Kafka message is published to topic "wasm_checkpoint_failover_in_{{test_id}}"
      """
      {"value":13,"tenant":"beta"}
      """
    Then within "60s" Kafka consumer group "wasm_checkpoint_failover_group_{{test_id}}" next offset for topic "wasm_checkpoint_failover_in_{{test_id}}" partition 0 is "at least 6"
    And within "10s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "value":2
      key={"tenant":"beta"} | "tenant":"beta" | "value":12
      """
    When runtime state replica installations fail on every node
    And Kafka message is published to topic "wasm_checkpoint_failover_in_{{test_id}}"
      """
      {"value":4,"tenant":"alpha"}
      """
    Then within "20s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "value":4
      """
    And within "4s" Kafka consumer group "wasm_checkpoint_failover_group_{{test_id}}" next offset for topic "wasm_checkpoint_failover_in_{{test_id}}" partition 0 is "below 7"
    When node "{{failed_owner}}" is stopped
    And runtime state replica installations succeed again on every node
    Then node "{{promoted_replica}}" eventually observes a stable leader
    And within "60s" node "{{promoted_replica}}" eventually reports scheduled "wasm_processor" "filter_even_rows" owner equals placeholder "promoted_replica"
    # Settle the failed input before the next state probe: its rejection can rewind this partition.
    And within "90s" Kafka consumer group "wasm_checkpoint_failover_group_{{test_id}}" next offset for topic "wasm_checkpoint_failover_in_{{test_id}}" partition 0 is "at least 7"
    When Kafka message is published to topic "wasm_checkpoint_failover_in_{{test_id}}"
      """
      {"value":14,"tenant":"beta"}
      """
    Then within "90s" Kafka consumer group "wasm_checkpoint_failover_group_{{test_id}}" next offset for topic "wasm_checkpoint_failover_in_{{test_id}}" partition 0 is "at least 8"
    And within "20s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"beta"} | "tenant":"beta" | "value":14
      """

  # A change that is taken back gives the processor the state identity it had before, and so does a
  # processor created again with its name and its schemas. What its nodes kept under that identity
  # ended with it, so the guest's next saves reach their boundary as a new processor's do.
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
