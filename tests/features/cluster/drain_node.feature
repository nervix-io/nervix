Feature: Drain node

  Scenario: Draining a live owner uses the gated handoff
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA handoff_event ( id I64 );
      CREATE RELAY handoff_input SCHEMA handoff_event UNPARAMETRIZED;
      CREATE RELAY handoff_output SCHEMA handoff_event UNPARAMETRIZED;
      CREATE JUNCTION handoff_junction FROM handoff_input UNPARAMETRIZED
        TO handoff_output INHERIT ALL FLUSH IMMEDIATE;
      START;
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "junction" "handoff_junction" is saved as placeholder "drained_owner"
    Given the entity gate for domain "{{domain}}" pauses after engagement
    When these Plexus commands begin executing in the background
      """
      DRAIN NODE {{drained_owner}};
      """
    Then the entity gate pause for domain "{{domain}}" is reached
    When the entity gate pause for domain "{{domain}}" is released
    Then the background Plexus execution succeeds
    And the last command output contains
      """
      drained node '{{drained_owner}}' (moved 2 of 2 scheduled graph node(s))
      quiesce level: ENTITY_PAUSE
      - kind=junction name=handoff_junction from={{drained_owner}} to=
      """

  Scenario: A drain retries a gate engagement whose interconnect stream broke
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA transport_event ( id I64 );
      CREATE RELAY transport_input SCHEMA transport_event UNPARAMETRIZED;
      CREATE RELAY transport_output SCHEMA transport_event UNPARAMETRIZED;
      CREATE JUNCTION transport_junction FROM transport_input UNPARAMETRIZED
        TO transport_output INHERIT ALL FLUSH IMMEDIATE;
      START;
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "junction" "transport_junction" is saved as placeholder "drained_owner"
    Given the next ownership handoff gate engagement request in domain "{{domain}}" breaks in transport
    When these Plexus commands are executed on the leader node
      """
      DRAIN NODE {{drained_owner}};
      """
    Then the last command output contains
      """
      drained node '{{drained_owner}}' (moved 2 of 2 scheduled graph node(s))
      """
    And the broken ownership handoff gate engagement request in domain "{{domain}}" was delivered

  @planned-handoff-owner-loss @slots_3
  Scenario: Losing the former owner during a held drain leaves relocation to failover
    Given entity gate deadline is configured as "60s"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CORDON NODE node-1;
      CORDON NODE node-3;
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA owner_loss_event ( seq I64 );
      CREATE RELAY owner_loss_input SCHEMA owner_loss_event UNPARAMETRIZED;
      CREATE RELAY owner_loss_output SCHEMA owner_loss_event UNPARAMETRIZED;
      CREATE JUNCTION owner_loss_junction FROM owner_loss_input UNPARAMETRIZED
        TO owner_loss_output INHERIT ALL FLUSH IMMEDIATE;
      START;
      UNCORDON NODE node-1;
      UNCORDON NODE node-3;
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=junction name=owner_loss_junction owner=node-2
      """
    And the last cluster status owner for scheduled "junction" "owner_loss_junction" is saved as placeholder "former_owner"
    Given the entity gate for domain "{{domain}}" pauses after engagement
    When these Plexus commands begin executing in the background
      """
      DRAIN NODE node-2;
      """
    Then the entity gate pause for domain "{{domain}}" is reached
    When node "node-2" is stopped
    And the entity gate pause for domain "{{domain}}" is released
    # The pause precedes the owner-incarnation precheck, so either stage can observe the stopped node.
    Then the background Plexus execution fails because either "former owner 'node-2' became unavailable during ownership handoff" or "former owner 'node-2' is unavailable before ownership handoff"
    And node "node-1" eventually observes a stable leader
    And within "60s" node "node-1" eventually reports scheduled "junction" "owner_loss_junction" owner different from placeholder "former_owner"

  @planned-handoff-timeout
  Scenario: A stalled schedule unit fails independently and can be retried
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And ZeroMQ emission endpoint "{{zeromq_emit_addr}}" is observed
    When these Plexus commands are executed on the leader node
      """
      CORDON NODE node-2;
      CORDON NODE node-3;
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA drain_event ( seq I64 );
      CREATE WIRE JSON SCHEMA drain_event_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC drain_event_codec
        FROM WIRE SCHEMA drain_event_wire
        TO SCHEMA drain_event;
      CREATE RELAY stalled_output SCHEMA drain_event UNPARAMETRIZED CAPACITY 1;
      CREATE RELAY control_input SCHEMA drain_event UNPARAMETRIZED;
      CREATE RELAY control_output SCHEMA drain_event UNPARAMETRIZED;
      CREATE VHOST edge drain-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT drain_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR drain_ingestor
        FROM drain_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING drain_event_codec
        TO stalled_output INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE ZEROMQ CLIENT drain_sink CONFIG {
        'addr' = '{{zeromq_emit_addr}}',
        'bind' = 'false',
        'max_message_size' = '16777216'
      };
      CREATE ZEROMQ PUSH EMITTER stalled_emitter FROM stalled_output
        TO drain_sink MODE NO ACK RETRY POLICY BACKOFF 10ms MAX 100ms
          ENCODE USING drain_event_codec
        INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION movable_junction FROM control_input UNPARAMETRIZED
        TO control_output INHERIT ALL FLUSH IMMEDIATE;
      START;
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      """
    When emitter "stalled_emitter" enters stall mode
    And http payload is posted to node "node-1" with host "drain-{{test_id}}.example.com" path "/events"
      """
      {"seq":1}
      """
    Then within "5s" DESCRIBE EMITTER "stalled_emitter" on the leader node contains
      """
      transient error: fault injector stalled emitter publish
      """
    Given the next pending entity drain in domain "{{domain}}" is forced to time out
    When these Plexus commands fail with "timed out draining domain"
      """
      DRAIN NODE node-1;
      """
    Then the last command error contains
      """
      drained node 'node-1' (moved 4 of 5 scheduled graph node(s))
      quiesce level: ENTITY_PAUSE
      - kind=emitter name=stalled_emitter owner=node-1 failed:
      """
    And the last command error contains
      """
      - kind=junction name=movable_junction from=node-1 to=
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "emitter" "stalled_emitter" is saved as placeholder "stalled_owner"
    And within "5s" node "node-1" eventually reports scheduled "junction" "movable_junction" owner different from placeholder "stalled_owner"
    When emitter "stalled_emitter" leaves fault mode
    Then the observed broker receives a payload
      """
      "seq":1
      """
    When these Plexus commands are executed on the leader node
      """
      DRAIN NODE node-1;
      """
    Then the last command output contains
      """
      drained node 'node-1' (moved 1 of 1 scheduled graph node(s))
      quiesce level: ENTITY_PAUSE
      - kind=emitter name=stalled_emitter from=node-1 to=
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then within "5s" node "node-1" eventually reports scheduled "emitter" "stalled_emitter" owner different from placeholder "stalled_owner"

  @planned-replica-handoff
  Scenario: Draining a primary promotes a live replica
    Given runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    When these Plexus commands are executed through the client on node "node-1"
      """
      CREATE UNPACED DOMAIN {{domain}};

      CREATE SCHEMA transaction (
        transaction_id STRING,
        amount I64
      );

      CREATE WIRE JSON SCHEMA transaction_wire MODE STRICT (
        transaction_id string,
        amount integer
      );

      CREATE WIRE JSON CODEC transaction_codec
        FROM WIRE SCHEMA transaction_wire
        TO SCHEMA transaction;

      CREATE IF NOT EXISTS SCHEMA transaction_id_branch ( transaction_id STRING );

      CREATE IF NOT EXISTS SCHEMA transaction_id_branch ( transaction_id STRING );

      CREATE IF NOT EXISTS PARAMETRIZER by_source_txns SCHEMA transaction_id_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;

      CREATE RELAY inbound SCHEMA transaction PARAMETRIZED BY by_source_txns;

      CREATE RELAY deduped SCHEMA transaction PARAMETRIZED BY by_source_txns;

      CREATE VHOST edge http-{{test_id}}.example.com;

      CREATE HTTP ENDPOINT ingress
        ON edge
        PATH '/dedup';

      CREATE HTTP ENDPOINT INGESTOR ingestor_txns
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING transaction_codec
        TO inbound
        INHERIT ALL
        PARAMETRIZED BY by_source_txns
        SET transaction_id = message.transaction_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;

      CREATE IF NOT EXISTS SCHEMA dedup_txns_key (transaction_id STRING);
      CREATE DEDUPLICATOR dedup_txns FROM inbound
        DEDUPLICATE ON SCHEMA dedup_txns_key INHERIT transaction_id
        MAX TIME 10m
        PARAMETRIZED BY by_source_txns
        TO deduped
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;

      DESCRIBE DEDUPLICATOR dedup_txns;
      """
    Then the last command output owner is saved as placeholder "drained_primary_node"
    And the first replica in the last command output is saved as placeholder "expected_promoted_replica"
    When these Plexus commands are executed through the client on node "node-1"
      """
      DRAIN NODE {{drained_primary_node}};
      DESCRIBE DEDUPLICATOR dedup_txns;
      """
    Then the last command output owner equals placeholder "expected_promoted_replica"
    And the last command output contains
      """
      replicas: {{drained_primary_node}}
      """
    When these Plexus commands are executed on the leader node
      """
      START;
      """
    And these Plexus commands are executed on node "{{expected_promoted_replica}}"
      """
      CREATE SUBSCRIPTION after_handoff TO deduped;
      """
    When node "{{drained_primary_node}}" is stopped
    Then node "{{expected_promoted_replica}}" eventually accepts http traffic for host "http-{{test_id}}.example.com" path "/dedup"
      """
      {"transaction_id":"after-handoff","amount":17}
      """
    And within "10s" the relay subscription receives a payload
      """
      "transaction_id":"after-handoff"
      """

  @planned-replicated-group-handoff
  Scenario: Draining the host of a replicated REQUIRE COLOCATION group moves its work once and keeps the node as a replica
    Given runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA corridor_event ( id I64 );
      CREATE RELAY corridor_input SCHEMA corridor_event UNPARAMETRIZED;
      CREATE RELAY corridor_stage SCHEMA corridor_event UNPARAMETRIZED;
      CREATE RELAY corridor_output SCHEMA corridor_event UNPARAMETRIZED;
      CREATE JUNCTION corridor_source FROM corridor_input UNPARAMETRIZED
        TO corridor_stage INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION corridor_target FROM corridor_stage UNPARAMETRIZED
        TO corridor_output INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION side_route FROM corridor_input UNPARAMETRIZED
        TO corridor_output INHERIT ALL FLUSH IMMEDIATE;
      CREATE PLACEMENT keep_corridor_local
        FROM corridor_source TO corridor_target REQUIRE COLOCATION;
      START;
      RELOCATE RELAY corridor_input ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY corridor_output ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE JUNCTION corridor_source ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE JUNCTION side_route ONTO NODE node-2 IGNORE PREFERENCES;
      """
    And these Plexus commands begin executing in the background
      """
      DRAIN NODE node-2;
      """
    Then within "60s" the background Plexus execution reaches a successful outcome
    And the last command output contains
      """
      drained node 'node-2' (moved 4 of 4 scheduled graph node(s))
      quiesce level: ENTITY_PAUSE
      """
    And the last command output contains
      """
      - kind=junction name=corridor_source from=node-2 to=
      """
    And the last command output contains
      """
      - kind=junction name=corridor_target from=node-2 to=
      """
    And the last command output contains
      """
      - kind=junction name=side_route from=node-2 to=
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "junction" "corridor_source" is saved as placeholder "corridor_owner"
    And the last command output contains
      """
      kind=junction name=corridor_source owner={{corridor_owner}} replicas=node-2
      """
    And the last command output contains
      """
      kind=junction name=corridor_target owner={{corridor_owner}} replicas=node-2
      """
    # The node now holds only replicas of the group, and a drain moves nothing that runs elsewhere.
    When these Plexus commands begin executing in the background
      """
      DRAIN NODE node-2;
      """
    Then within "60s" the background Plexus execution reaches a successful outcome
    And the last command output contains
      """
      drained node 'node-2' (moved 0 of 0 scheduled graph node(s))
      """

  # A partitioned corridor has one hard group per partition. Node-2 handed partition 0 to node-1
  # before the drain, so it replicates that group while it runs the group of partition 1.
  @planned-replicated-group-handoff
  Scenario: Draining the host of one partition of a REQUIRE COLOCATION corridor leaves the partition it only replicates
    Given runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA corridor_event ( site STRING, id I64 );
      CREATE SCHEMA site_key ( site STRING );
      CREATE PARAMETRIZER by_site SCHEMA site_key TTL 1h PARTITIONS 2 MAX BRANCHES 64 EVICT LRU;
      CREATE RELAY corridor_input SCHEMA corridor_event PARAMETRIZED BY by_site;
      CREATE RELAY corridor_stage SCHEMA corridor_event PARAMETRIZED BY by_site;
      CREATE RELAY corridor_output SCHEMA corridor_event PARAMETRIZED BY by_site;
      CREATE JUNCTION corridor_source FROM corridor_input PARAMETRIZED BY by_site
        TO corridor_stage INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION corridor_target FROM corridor_stage PARAMETRIZED BY by_site
        TO corridor_output INHERIT ALL FLUSH IMMEDIATE;
      CREATE PLACEMENT keep_corridor_local
        FROM corridor_source TO corridor_target REQUIRE COLOCATION;
      START;
      RELOCATE JUNCTION corridor_source PARTITION 0 ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE JUNCTION corridor_source PARTITION 0 ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE JUNCTION corridor_source PARTITION 1 ONTO NODE node-2 IGNORE PREFERENCES;
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      kind=junction name=corridor_source unit=partition:0 owner=node-1 replicas=node-2
      """
    And the last command output contains
      """
      kind=junction name=corridor_source unit=partition:1 owner=node-2 replicas=
      """
    When these Plexus commands begin executing in the background
      """
      DRAIN NODE node-2;
      """
    Then within "60s" the background Plexus execution reaches a successful outcome
    And the last command output contains
      """
      - kind=junction name=corridor_source unit=partition:1 from=node-2 to=
      """
    And the last command output contains
      """
      - kind=junction name=corridor_target unit=partition:1 from=node-2 to=
      """
    And the last command output does not contain
      """
      name=corridor_source unit=partition:0
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      kind=junction name=corridor_source unit=partition:0 owner=node-1 replicas=node-2
      """
    And the last command output does not contain
      """
      owner=node-2
      """

  @planned-bound-group-drain
  Scenario Outline: Draining a node beside a node-rule-bound placement group moves other work and fails naming what stayed (replicas=<replicas>)
    Given runtime replication is configured with replica count <replicas> and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And node-3 starts with node-tags = zone=eu
    And a 3 node nervix cluster is started
    When leadership is transferred to node "node-1"
    And these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA route_event ( id I64 );
      CREATE RELAY eu_input SCHEMA route_event UNPARAMETRIZED;
      CREATE RELAY eu_stage SCHEMA route_event UNPARAMETRIZED;
      CREATE RELAY eu_output SCHEMA route_event UNPARAMETRIZED;
      CREATE JUNCTION eu_source FROM eu_input UNPARAMETRIZED
        TO eu_stage INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION eu_target FROM eu_stage UNPARAMETRIZED
        TO eu_output INHERIT ALL FLUSH IMMEDIATE;
      CREATE RELAY free_input SCHEMA route_event UNPARAMETRIZED;
      CREATE RELAY free_stage SCHEMA route_event UNPARAMETRIZED;
      CREATE RELAY free_output SCHEMA route_event UNPARAMETRIZED;
      CREATE JUNCTION free_source FROM free_input UNPARAMETRIZED
        TO free_stage INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION free_target FROM free_stage UNPARAMETRIZED
        TO free_output INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION side_junction FROM free_input UNPARAMETRIZED
        TO free_output INHERIT ALL FLUSH IMMEDIATE;
      CREATE PLACEMENT eu_group FROM eu_source TO eu_target REQUIRE COLOCATION;
      CREATE PLACEMENT eu_only FOR eu_source REQUIRE NODES WHERE tag('zone') = 'eu';
      CREATE PLACEMENT free_group FROM free_source TO free_target REQUIRE COLOCATION;
      START;
      RELOCATE RELAY eu_input ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY eu_output ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY free_input ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY free_output ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE JUNCTION free_source ONTO NODE node-3 IGNORE PREFERENCES;
      RELOCATE JUNCTION side_junction ONTO NODE node-3 IGNORE PREFERENCES;
      """
    Then node "node-1" eventually reports status containing "kind=junction name=eu_source owner=node-3"
    And node "node-1" eventually reports status containing "kind=junction name=free_source owner=node-3"
    And node "node-1" eventually reports status containing "kind=junction name=side_junction owner=node-3"
    When these Plexus commands fail with "eu_only"
      """
      DRAIN NODE node-3;
      """
    Then the last command error contains
      """
      drained node 'node-3' (moved 4 of 7 scheduled graph node(s))
      quiesce level: ENTITY_PAUSE
      """
    And the last command error contains
      """
      placement group [eu_source, eu_target, eu_stage] owner=node-3 not moved:
      """
    And the last command error contains
      """
      - kind=junction name=free_source from=node-3 to=
      """
    And the last command error contains
      """
      - kind=junction name=free_target from=node-3 to=
      """
    And the last command error contains
      """
      - kind=junction name=side_junction from=node-3 to=
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      kind=junction name=eu_source owner=node-3
      """
    And the last command output contains
      """
      kind=junction name=eu_target owner=node-3
      """
    And the last command output does not contain
      """
      kind=junction name=free_source owner=node-3
      """
    And the last command output does not contain
      """
      kind=junction name=side_junction owner=node-3
      """

    Examples:
      | replicas |
      | 0        |
      | 1        |

  @planned-bound-unit-drain
  Scenario Outline: Draining a node beside a single node-rule-bound unit moves other work and fails naming what stayed (replicas=<replicas>)
    Given runtime replication is configured with replica count <replicas> and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And node-3 starts with node-tags = zone=eu
    And a 3 node nervix cluster is started
    When leadership is transferred to node "node-1"
    And these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA route_event ( id I64 );
      CREATE RELAY route_input SCHEMA route_event UNPARAMETRIZED;
      CREATE RELAY route_output SCHEMA route_event UNPARAMETRIZED;
      CREATE JUNCTION bound_junction FROM route_input UNPARAMETRIZED
        TO route_output INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION free_junction FROM route_input UNPARAMETRIZED
        TO route_output INHERIT ALL FLUSH IMMEDIATE;
      CREATE PLACEMENT eu_only FOR bound_junction REQUIRE NODES WHERE tag('zone') = 'eu';
      START;
      RELOCATE RELAY route_input ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY route_output ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE JUNCTION free_junction ONTO NODE node-3 IGNORE PREFERENCES;
      """
    Then node "node-1" eventually reports status containing "kind=junction name=bound_junction owner=node-3"
    And node "node-1" eventually reports status containing "kind=junction name=free_junction owner=node-3"
    When these Plexus commands fail with "eu_only"
      """
      DRAIN NODE node-3;
      """
    Then the last command error contains
      """
      drained node 'node-3' (moved 1 of 2 scheduled graph node(s))
      quiesce level: ENTITY_PAUSE
      """
    And the last command error contains
      """
      junction bound_junction owner=node-3 not moved:
      """
    And the last command error contains
      """
      - kind=junction name=free_junction from=node-3 to=
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      kind=junction name=bound_junction owner=node-3
      """
    And the last command output does not contain
      """
      kind=junction name=free_junction owner=node-3
      """

    Examples:
      | replicas |
      | 0        |
      | 1        |

  @planned-required-wait-handoff @retained_task_handles
  Scenario: A pending REQUIRED WAIT batch does not block its owner's drain
    Given entity gate deadline is configured as "5s"
    And Kafka is running
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And Kafka topic "wait_events_{{test_id}}" exists with 1 partitions
    And Kafka topic "wait_state_{{test_id}}" exists with 1 partitions
    When these Plexus commands are executed through the client on node "node-1"
      """
      CORDON NODE node-2;
      CORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA wait_event ( id I64, source STRING );
      CREATE WIRE JSON SCHEMA wait_event_wire MODE STRICT (
        id integer,
        source string
      );
      CREATE WIRE JSON CODEC wait_event_codec
        FROM WIRE SCHEMA wait_event_wire
        TO SCHEMA wait_event;
      CREATE RELAY event_state SCHEMA wait_event UNPARAMETRIZED
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY waiting_input SCHEMA wait_event UNPARAMETRIZED;
      CREATE RELAY waiting_output SCHEMA wait_event UNPARAMETRIZED;
      CREATE KAFKA CLIENT wait_kafka
        CONFIG {
          'bootstrap.servers' = '{{kafka_addr}}'
        };
      CREATE KAFKA TOPIC INGESTOR event_ingestor
        FROM wait_kafka TOPIC 'wait_events_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'nervix_cucumber_wait_events_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s
          RETRY POLICY BACKOFF 100ms MAX 500ms
        ON QUIESCE SUSPEND DECODE USING wait_event_codec
        TO waiting_input
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC INGESTOR state_ingestor
        FROM wait_kafka TOPIC 'wait_state_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'nervix_cucumber_wait_state_{{test_id}}' START AT EARLIEST
          MODE NO ACK
        ON QUIESCE SUSPEND DECODE USING wait_event_codec
        TO event_state
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE JUNCTION wait_for_state FROM waiting_input UNPARAMETRIZED
        USING MATERIALIZED STATE event_state REQUIRED WAIT
        TO waiting_output
        INHERIT ALL
        SET source = relay_state.event_state.source
        FLUSH IMMEDIATE;
      CREATE PLACEMENT keep_waiting_ack_local
        FROM event_ingestor
        TO wait_for_state
        REQUIRE COLOCATION;
      CREATE PLACEMENT keep_waiting_state_local
        FROM state_ingestor
        TO wait_for_state
        REQUIRE COLOCATION;
      START;
      """
    And these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=ingestor name=event_ingestor unit=instance:0 owner=node-1
      """
    And the last command output contains
      """
      - domain={{domain}} kind=junction name=wait_for_state owner=node-1
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION waiting_input_seen TO waiting_input;
      """
    And Kafka message is published to topic "wait_events_{{test_id}}"
      """
      {"id":7,"source":"input"}
      """
    Then within "10s" the relay subscription receives a payload
      """
      {"id":7,"source":"input"}
      """
    When these Plexus commands are executed on the active session
      """
      DELETE SUBSCRIPTION waiting_input_seen;
      CREATE SUBSCRIPTION waiting_output_seen TO waiting_output;
      """
    Then the relay subscription does not receive a payload within "1s"
    When these Plexus commands begin executing in the background
      """
      DRAIN NODE node-1;
      """
    Then the background Plexus execution succeeds
    And the last command output contains
      """
      quiesce level: ENTITY_PAUSE
      """
    And the last command output contains
      """
      - kind=ingestor name=event_ingestor unit=instance:0 from=node-1 to=
      """
    And the last command output contains
      """
      - kind=junction name=wait_for_state from=node-1 to=
      """
    When Kafka message is published to topic "wait_state_{{test_id}}"
      """
      {"id":7,"source":"state"}
      """
    Then within "15s" the relay subscription receives a payload
      """
      {"id":7,"source":"state"}
      """
    And the relay subscription does not receive a payload within "2s"

  Scenario: Draining a node cordons it and moves scheduled graph nodes away
    Given Kafka is running
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    When these Plexus commands are executed through the client on node "node-1"
      """
      CREATE UNPACED DOMAIN {{domain}};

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

      CREATE KAFKA CLIENT kafka_main
        CONFIG {
          'bootstrap.servers' = '{{kafka_addr}}'
        };

      CREATE KAFKA TOPIC INGESTOR kafka_a
        FROM kafka_main TOPIC 'notifications_a_{{test_id}}' OFFSET BY CONSUMER GROUP 'nervix_cucumber_a_{{test_id}}' START AT EARLIEST MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;

      CREATE KAFKA TOPIC INGESTOR kafka_b
        FROM kafka_main TOPIC 'notifications_b_{{test_id}}' OFFSET BY CONSUMER GROUP 'nervix_cucumber_b_{{test_id}}' START AT EARLIEST MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;

      CREATE KAFKA TOPIC INGESTOR kafka_c
        FROM kafka_main TOPIC 'notifications_c_{{test_id}}' OFFSET BY CONSUMER GROUP 'nervix_cucumber_c_{{test_id}}' START AT EARLIEST MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;

      DRAIN NODE node-2;
      """
    Then the last command output contains
      """
      drained node 'node-2' (moved
      """
    When these Plexus commands are executed through the client on node "node-1"
      """
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      raft.cordoned_nodes: node-2
      """
    When these Plexus commands are executed through the client on node "node-1"
      """
      DESCRIBE INGESTOR kafka_a;
      """
    Then the last command output does not contain
      """
      owner: node-2
      """
    When these Plexus commands are executed through the client on node "node-1"
      """
      DESCRIBE INGESTOR kafka_b;
      """
    Then the last command output does not contain
      """
      owner: node-2
      """
    When these Plexus commands are executed through the client on node "node-1"
      """
      DESCRIBE INGESTOR kafka_c;
      """
    Then the last command output does not contain
      """
      owner: node-2
      """
