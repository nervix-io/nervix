@shutdown_qualification
Feature: Graceful shutdown

  @shutdown_leader_change @deloxide_stress
  Scenario: A stopping follower resumes its remaining ownership moves after the leader changes
    Given graceful shutdown drain is enabled
    And shutdown timeout is configured as "30s"
    And runtime replication is configured with replica count 0 and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA drain_event ( id I64 );
      CREATE RELAY drain_input SCHEMA drain_event UNPARAMETRIZED;
      CREATE RELAY drain_output SCHEMA drain_event UNPARAMETRIZED;
      CREATE JUNCTION drain_route FROM drain_input UNPARAMETRIZED
        TO drain_output INHERIT ALL FLUSH IMMEDIATE;
      START;
      RELOCATE JUNCTION drain_route ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then node "node-1" eventually reports status containing "kind=junction name=drain_route owner=node-2"
    When leadership is transferred to node "node-3"
    Given ownership handoff for domain "{{domain}}" pauses after preparation
    When node "node-2" begins stopping
    Then the ownership handoff preparation pause for domain "{{domain}}" is reached
    When leadership is transferred to node "node-1"
    Then node "node-3" eventually reports leader "node-1"
    When the ownership handoff preparation pause for domain "{{domain}}" is released
    And node "node-2" is stopped
    Then the last shutdown of node "node-2" reports its moves "Moved"
    And node "node-1" eventually reports status containing "raft.cordoned_nodes: (none)"
    When these Plexus commands are executed through the client on node "node-1"
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "junction" "drain_route" is saved as placeholder "drain_route_destination"
    And the last command output contains
      """
      kind=junction name=drain_route owner={{drain_route_destination}} replicas=- transition_from=node-2 state_recovery=complete
      """

  @shutdown_handoff_bystander
  Scenario: A stopping owner hands its work over while the leader cannot reach a node that runs none of it
    Given graceful shutdown drain is enabled
    And shutdown timeout is configured as "30s"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    When leadership is transferred to node "node-1"
    And these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA bystander_event ( id I64 );
      CREATE RELAY bystander_input SCHEMA bystander_event UNPARAMETRIZED;
      CREATE RELAY bystander_output SCHEMA bystander_event UNPARAMETRIZED;
      CREATE JUNCTION bystander_route FROM bystander_input UNPARAMETRIZED
        TO bystander_output INHERIT ALL FLUSH IMMEDIATE;
      START;
      RELOCATE RELAY bystander_input ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY bystander_output ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE JUNCTION bystander_route ONTO NODE node-3 IGNORE PREFERENCES;
      CORDON NODE node-2;
      """
    Then node "node-1" eventually reports status containing "kind=junction name=bystander_route owner=node-3"
    Given the ownership handoff gate engagement requests node "node-1" sends to node "node-2" are lost
    When node "node-3" is gracefully stopped
    Then the last shutdown of node "node-3" reports its moves "Moved"
    And the link from node "node-1" to node "node-2" lost no ownership handoff gate engagement request
    When these Plexus commands are executed through the client on node "node-1"
      """
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      kind=junction name=bystander_route owner=node-1 replicas=- transition_from=node-3 state_recovery=complete
      """

  @shutdown_handoff_bystander_preparation
  Scenario: A stopping owner hands its work over within its drain budget while a bystander's runtime preparation is held
    Given graceful shutdown drain is enabled
    And shutdown timeout is configured as "30s"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    When leadership is transferred to node "node-1"
    And these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA bystander_event ( id I64 );
      CREATE RELAY bystander_input SCHEMA bystander_event UNPARAMETRIZED;
      CREATE RELAY bystander_output SCHEMA bystander_event UNPARAMETRIZED;
      CREATE JUNCTION bystander_route FROM bystander_input UNPARAMETRIZED
        TO bystander_output INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION bystander_echo FROM bystander_input UNPARAMETRIZED
        TO bystander_output INHERIT ALL FLUSH IMMEDIATE;
      START;
      RELOCATE RELAY bystander_input ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY bystander_output ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE JUNCTION bystander_route ONTO NODE node-3 IGNORE PREFERENCES;
      RELOCATE JUNCTION bystander_echo ONTO NODE node-3 IGNORE PREFERENCES;
      CORDON NODE node-2;
      """
    Then node "node-1" eventually reports status containing "kind=junction name=bystander_route owner=node-3"
    And node "node-1" eventually reports status containing "kind=junction name=bystander_echo owner=node-3"
    When runtime preparation on node "node-2" is paused
    And node "node-3" is gracefully stopped
    Then the last shutdown of node "node-3" reports its moves "Moved"
    And node "node-2" reaches its runtime preparation pause
    When runtime preparation on node "node-2" is released
    And these Plexus commands are executed through the client on node "node-1"
      """
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      kind=junction name=bystander_route owner=node-1 replicas=- transition_from=node-3 state_recovery=complete
      """
    And the last command output contains
      """
      kind=junction name=bystander_echo owner=node-1 replicas=- transition_from=node-3 state_recovery=complete
      """

  @shutdown_replicated_group_handoff
  Scenario: A stopping node hands over a replicated REQUIRE COLOCATION group and the window beside it with every row
    Given graceful shutdown drain is enabled
    And shutdown timeout is configured as "30s"
    And runtime replication is configured with replica count 1 and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    When leadership is transferred to node "node-1"
    And these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA reading ( tenant STRING, value I64 );
      CREATE SCHEMA reading_total ( tenant STRING, counted_by STRING, samples I64, total I64 );
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT ( tenant string, value integer );
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 30m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE RELAY routed_readings SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE RELAY reading_totals SCHEMA reading_total PARAMETRIZED BY by_tenant;
      CREATE VHOST edge group-stop-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TO readings INHERIT ALL PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE JUNCTION reading_route FROM readings PARAMETRIZED BY by_tenant
        TO routed_readings INHERIT ALL FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR grouped_window FROM routed_readings
        WIDTH 3 MESSAGES STEP 3 MESSAGES PARAMETRIZED BY by_tenant
        TO reading_totals
        SET tenant = FIRST(input.tenant), counted_by = 'grouped_window',
            samples = COUNT(input.value), total = SUM(input.value);
      CREATE WINDOW PROCESSOR side_window FROM readings
        WIDTH 3 MESSAGES STEP 3 MESSAGES PARAMETRIZED BY by_tenant
        TO reading_totals
        SET tenant = FIRST(input.tenant), counted_by = 'side_window',
            samples = COUNT(input.value), total = SUM(input.value);
      CREATE PLACEMENT keep_reading_route_local
        FROM reading_route TO grouped_window REQUIRE COLOCATION;
      START;
      RELOCATE JUNCTION reading_route ONTO NODE node-3 IGNORE PREFERENCES;
      RELOCATE WINDOW PROCESSOR side_window ONTO NODE node-3 IGNORE PREFERENCES;
      CREATE SUBSCRIPTION reading_totals_seen TO reading_totals;
      """
    Then node "node-1" eventually reports status containing "kind=window_processor name=grouped_window owner=node-3"
    And node "node-1" eventually reports status containing "kind=window_processor name=side_window owner=node-3"
    When http payloads are posted in order to node "node-1" with host "group-stop-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","value":10}
      {"tenant":"globex","value":100}
      """
    And node "node-3" begins stopping
    And http payloads are posted in order to node "node-1" with host "group-stop-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","value":20}
      {"tenant":"globex","value":200}
      """
    And node "node-3" is stopped
    Then the last shutdown of node "node-3" reports its moves "Moved"
    When http payloads are posted in order to node "node-1" with host "group-stop-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","value":30}
      {"tenant":"globex","value":300}
      """
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "counted_by":"grouped_window" | "samples":3 | "total":60
      key={"tenant":"acme"} | "counted_by":"side_window" | "samples":3 | "total":60
      key={"tenant":"globex"} | "counted_by":"grouped_window" | "samples":3 | "total":600
      key={"tenant":"globex"} | "counted_by":"side_window" | "samples":3 | "total":600
      """

  @shutdown_bound_group_handoff
  Scenario Outline: A stopping node moves its other work and reports NowhereToMove when a placement group is bound to it (replicas=<replicas>)
    Given graceful shutdown drain is enabled
    And shutdown timeout is configured as "30s"
    And runtime replication is configured with replica count <replicas> and snapshot interval "10m"
    And the production sticky scheduler is configured
    And node-3 starts with node-tags = zone=eu
    And a 3 node nervix cluster is started
    When leadership is transferred to node "node-1"
    And these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA reading ( tenant STRING, value I64 );
      CREATE SCHEMA reading_total ( tenant STRING, counted_by STRING, samples I64, total I64 );
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT ( tenant string, value integer );
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 30m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY kept_readings SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE RELAY kept_totals SCHEMA reading_total PARAMETRIZED BY by_tenant;
      CREATE RELAY eu_readings SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE RELAY eu_routed SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE RELAY eu_totals SCHEMA reading_total PARAMETRIZED BY by_tenant;
      CREATE VHOST edge bound-stop-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT kept_ingress ON edge PATH '/kept';
      CREATE HTTP ENDPOINT eu_ingress ON edge PATH '/eu';
      CREATE HTTP ENDPOINT INGESTOR kept_ingestor
        FROM kept_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TO kept_readings INHERIT ALL PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR eu_ingestor
        FROM eu_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TO eu_readings INHERIT ALL PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE JUNCTION eu_route FROM eu_readings PARAMETRIZED BY by_tenant
        TO eu_routed INHERIT ALL FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR eu_window FROM eu_routed
        WIDTH 3 MESSAGES STEP 3 MESSAGES PARAMETRIZED BY by_tenant
        TO eu_totals
        SET tenant = FIRST(input.tenant), counted_by = 'eu_window',
            samples = COUNT(input.value), total = SUM(input.value);
      CREATE WINDOW PROCESSOR kept_window FROM kept_readings
        WIDTH 3 MESSAGES STEP 3 MESSAGES PARAMETRIZED BY by_tenant
        TO kept_totals
        SET tenant = FIRST(input.tenant), counted_by = 'kept_window',
            samples = COUNT(input.value), total = SUM(input.value);
      CREATE PLACEMENT eu_group FROM eu_route TO eu_window REQUIRE COLOCATION;
      CREATE PLACEMENT eu_only FOR eu_route REQUIRE NODES WHERE tag('zone') = 'eu';
      START;
      RELOCATE RELAY kept_readings ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY kept_totals ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY eu_readings ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY eu_totals ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE WINDOW PROCESSOR kept_window ONTO NODE node-3 IGNORE PREFERENCES;
      CREATE SUBSCRIPTION kept_totals_seen TO kept_totals;
      """
    Then node "node-1" eventually reports status containing "kind=junction name=eu_route owner=node-3"
    And node "node-1" eventually reports status containing "kind=window_processor name=eu_window owner=node-3"
    And node "node-1" eventually reports status containing "kind=window_processor name=kept_window owner=node-3"
    When http payloads are posted in order to node "node-1" with host "bound-stop-{{test_id}}.example.com" path "/kept"
      """
      {"tenant":"acme","value":10}
      {"tenant":"globex","value":100}
      {"tenant":"acme","value":20}
      {"tenant":"globex","value":200}
      """
    And http payloads are posted in order to node "node-1" with host "bound-stop-{{test_id}}.example.com" path "/eu"
      """
      {"tenant":"acme","value":10}
      {"tenant":"globex","value":100}
      {"tenant":"acme","value":20}
      {"tenant":"globex","value":200}
      """
    And node "node-3" is stopped
    Then the last shutdown of node "node-3" reports its moves "NowhereToMove"
    When http payloads are posted in order to node "node-1" with host "bound-stop-{{test_id}}.example.com" path "/kept"
      """
      {"tenant":"acme","value":30}
      {"tenant":"globex","value":300}
      """
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "counted_by":"kept_window" | "samples":3 | "total":60
      key={"tenant":"globex"} | "counted_by":"kept_window" | "samples":3 | "total":600
      """
    When these Plexus commands are executed on the active session
      """
      DELETE SUBSCRIPTION kept_totals_seen;
      CREATE SUBSCRIPTION eu_totals_seen TO eu_totals;
      """
    And node "node-3" is started
    Then node "node-3" eventually observes a stable leader
    And node "node-1" eventually reports status containing "kind=window_processor name=eu_window owner=node-3"
    When http payloads are posted in order to node "node-1" with host "bound-stop-{{test_id}}.example.com" path "/eu"
      """
      {"tenant":"acme","value":30}
      {"tenant":"globex","value":300}
      """
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "counted_by":"eu_window" | "samples":3 | "total":60
      key={"tenant":"globex"} | "counted_by":"eu_window" | "samples":3 | "total":600
      """

    Examples:
      | replicas |
      | 0        |
      | 1        |

  @shutdown_handoff_busy_gossip
  Scenario: A stopping owner hands its work over within its drain budget while another task keeps taking the leader's gossip state
    Given graceful shutdown drain is enabled
    And shutdown timeout is configured as "30s"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    When leadership is transferred to node "node-1"
    And these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA busy_gossip_event ( id I64 );
      CREATE RELAY busy_gossip_input SCHEMA busy_gossip_event UNPARAMETRIZED;
      CREATE RELAY busy_gossip_output SCHEMA busy_gossip_event UNPARAMETRIZED;
      CREATE JUNCTION busy_gossip_route FROM busy_gossip_input UNPARAMETRIZED
        TO busy_gossip_output INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION busy_gossip_echo FROM busy_gossip_input UNPARAMETRIZED
        TO busy_gossip_output INHERIT ALL FLUSH IMMEDIATE;
      START;
      RELOCATE RELAY busy_gossip_input ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY busy_gossip_output ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE JUNCTION busy_gossip_route ONTO NODE node-3 IGNORE PREFERENCES;
      RELOCATE JUNCTION busy_gossip_echo ONTO NODE node-3 IGNORE PREFERENCES;
      CORDON NODE node-2;
      """
    Then node "node-1" eventually reports status containing "kind=junction name=busy_gossip_route owner=node-3"
    And node "node-1" eventually reports status containing "kind=junction name=busy_gossip_echo owner=node-3"
    When another task holds the gossip state of node "node-1" for "100ms" at a time
    And node "node-3" is gracefully stopped
    Then the last shutdown of node "node-3" reports its moves "Moved"
    When the gossip state of node "node-1" is left free
    And these Plexus commands are executed through the client on node "node-1"
      """
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      kind=junction name=busy_gossip_route owner=node-1 replicas=- transition_from=node-3 state_recovery=complete
      """
    And the last command output contains
      """
      kind=junction name=busy_gossip_echo owner=node-1 replicas=- transition_from=node-3 state_recovery=complete
      """

  Scenario: Graceful shutdown preserves an operator cordon across restart
    Given graceful shutdown drain is enabled
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    When leadership is transferred to node "node-2"
    And these Plexus commands are executed on the leader node
      """
      CORDON NODE node-2;
      """
    And node "node-2" is gracefully stopped
    And node "node-2" is started
    And these Plexus commands are executed through the client on node "node-1"
      """
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      raft.cordoned_nodes: node-2
      """

  @shutdown_kafka_handoff @deloxide_stress
  Scenario: A stopping Kafka ingestor closes intake while its attached emitter hands over
    Given Kafka is running
    And graceful shutdown drain is enabled
    And shutdown timeout is configured as "30s"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And Kafka topic "shutdown_handoff_in_{{test_id}}" exists with 1 partitions
    And Kafka topic "shutdown_handoff_out_{{test_id}}" is observed
    When these Plexus commands are executed on the leader node
      """
      CORDON NODE node-2;
      CORDON NODE node-3;
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA handoff_event ( event_id I64 );
      CREATE WIRE JSON SCHEMA handoff_wire MODE STRICT ( event_id integer );
      CREATE WIRE JSON CODEC handoff_codec
        FROM WIRE SCHEMA handoff_wire TO SCHEMA handoff_event;
      CREATE RELAY handoff_records SCHEMA handoff_event UNPARAMETRIZED CAPACITY 1;
      CREATE KAFKA CLIENT handoff_kafka CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR handoff_ingestor
        FROM handoff_kafka TOPIC 'shutdown_handoff_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'shutdown_handoff_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s
          RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING handoff_codec
        TO handoff_records INHERIT ALL UNPARAMETRIZED
          FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER handoff_output FROM handoff_records
        ATTACHED
        TO handoff_kafka TOPIC 'shutdown_handoff_out_{{test_id}}'
          MODE ACK PARALLEL MAX 2 ACK TIMEOUT 30s
          RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING handoff_codec
        INHERIT ALL FLUSH IMMEDIATE;
      START;
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      """
    And leadership is transferred to node "node-2"
    When emitter "handoff_output" enters stall mode
    And these Kafka messages are rapidly published to topic "shutdown_handoff_in_{{test_id}}"
      """
      {"event_id":1}
      {"event_id":2}
      {"event_id":3}
      """
    Then within "30s" DESCRIBE EMITTER "handoff_output" on the leader node contains
      """
      transient error: fault injector stalled emitter publish
      """
    Given ownership handoff for domain "{{domain}}" pauses after requesting flush
    When node "node-1" begins stopping
    Then the ownership handoff flush pause for domain "{{domain}}" is reached
    And within "5s" node "node-2" eventually reports describe ingestor "handoff_ingestor" as "quiesce state: shutdown"
    When emitter "handoff_output" leaves stall mode
    And the ownership handoff flush pause for domain "{{domain}}" is released
    And node "node-1" is stopped
    Then the last shutdown of node "node-1" reports its moves "Moved"
    And within "30s" the observed broker receives payloads
      """
      {"event_id":1}
      {"event_id":2}
      {"event_id":3}
      """
    And within "30s" Kafka consumer group "shutdown_handoff_group_{{test_id}}" next offset for topic "shutdown_handoff_in_{{test_id}}" partition 0 is "at least 3"
    And the observed broker does not receive a payload within "2s"
    When these Plexus commands are executed on node "node-2"
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "ingestor" "handoff_ingestor" is saved as placeholder "handoff_source_destination"
    And the last cluster status owner for scheduled "emitter" "handoff_output" is saved as placeholder "handoff_emitter_destination"
    And the last command output contains
      """
      kind=ingestor name=handoff_ingestor unit=instance:0 owner={{handoff_source_destination}} replicas=- transition_from=node-1 state_recovery=complete
      """
    And the last command output contains
      """
      kind=emitter name=handoff_output owner={{handoff_emitter_destination}} replicas=- transition_from=node-1 state_recovery=complete
      """

  @shutdown_flush_before_freeze @deloxide_stress
  Scenario: A stopping ingestor flushes its admitted route before freezing ownership state
    Given Kafka is running
    And graceful shutdown drain is enabled
    And shutdown timeout is configured as "30s"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And Kafka topic "shutdown_flush_in_{{test_id}}" exists with 1 partitions
    And Kafka topic "shutdown_flush_out_{{test_id}}" is observed
    When these Plexus commands are executed on the leader node
      """
      CORDON NODE node-2;
      CORDON NODE node-3;
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA flush_event ( event_id I64 );
      CREATE WIRE JSON SCHEMA flush_wire MODE STRICT ( event_id integer );
      CREATE WIRE JSON CODEC flush_codec
        FROM WIRE SCHEMA flush_wire TO SCHEMA flush_event;
      CREATE RELAY flush_records SCHEMA flush_event UNPARAMETRIZED CAPACITY 1;
      CREATE KAFKA CLIENT flush_kafka CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR flush_ingestor
        FROM flush_kafka TOPIC 'shutdown_flush_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'shutdown_flush_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s
          RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING flush_codec
        TO flush_records INHERIT ALL UNPARAMETRIZED
          FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      CREATE KAFKA TOPIC EMITTER flush_output FROM flush_records
        ATTACHED
        TO flush_kafka TOPIC 'shutdown_flush_out_{{test_id}}'
          MODE ACK PARALLEL MAX 2 ACK TIMEOUT 30s
          RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING flush_codec
        INHERIT ALL FLUSH IMMEDIATE;
      START;
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      """
    Given ingestor "flush_ingestor" pauses before polling its route
    When these Kafka messages are rapidly published to topic "shutdown_flush_in_{{test_id}}"
      """
      {"event_id":1}
      """
    Then ingestor "flush_ingestor" reaches the route poll pause
    Given ownership handoff for domain "{{domain}}" pauses after requesting flush
    When node "node-1" begins stopping
    Then the ownership handoff flush pause for domain "{{domain}}" is reached
    When ingestor "flush_ingestor" leaves the route poll pause
    And the ownership handoff flush pause for domain "{{domain}}" is released
    And node "node-1" is stopped
    Then the last shutdown of node "node-1" reports its moves "Moved"
    And within "30s" the observed broker receives payloads
      """
      {"event_id":1}
      """
    And within "30s" Kafka consumer group "shutdown_flush_group_{{test_id}}" next offset for topic "shutdown_flush_in_{{test_id}}" partition 0 is "at least 1"
    And the observed broker does not receive a payload within "2s"

  @shutdown_cordon_release @deloxide_stress
  Scenario Outline: A stopping <role> whose cordon release outlasts one second completes its drain and leaves no cordon
    Given graceful shutdown drain is enabled
    And shutdown timeout is configured as "30s"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA cordon_event ( id I64 );
      CREATE RELAY cordon_input SCHEMA cordon_event UNPARAMETRIZED;
      CREATE RELAY cordon_output SCHEMA cordon_event UNPARAMETRIZED;
      CREATE JUNCTION cordon_route FROM cordon_input UNPARAMETRIZED
        TO cordon_output INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    When leadership is transferred to node "<leader>"
    And these Plexus commands are executed on the leader node
      """
      RELOCATE JUNCTION cordon_route ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then node "node-1" eventually reports status containing "kind=junction name=cordon_route owner=node-2"
    When the leader takes "2s" to release the shutdown drain cordon of node "node-2"
    And node "node-2" is gracefully stopped
    Then the last shutdown of node "node-2" reports its moves "Moved"
    And node "node-1" eventually reports status containing "raft.cordoned_nodes: (none)"
    When node "node-2" is started
    Then node "node-2" eventually reports status containing "raft.cordoned_nodes: (none)"

    Examples:
      | role     | leader |
      | leader   | node-2 |
      | follower | node-1 |

  Scenario: A follower started without the default user's password hands its work to another node before it stops
    Given graceful shutdown drain is enabled
    And shutdown timeout is configured as "30s"
    And runtime replication is configured with replica count 0 and snapshot interval "10m"
    And the production sticky scheduler is configured
    And only the bootstrap node is given the default user's password
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When leadership is transferred to node "node-1"
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA transaction ( tenant STRING, transaction_id STRING, amount I64 );
      CREATE WIRE JSON SCHEMA transaction_wire MODE STRICT (
        tenant string,
        transaction_id string,
        amount integer
      );
      CREATE WIRE JSON CODEC transaction_codec
        FROM WIRE SCHEMA transaction_wire
        TO SCHEMA transaction;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY inbound SCHEMA transaction PARAMETRIZED BY by_tenant;
      CREATE RELAY deduped SCHEMA transaction PARAMETRIZED BY by_tenant;
      CREATE VHOST edge follower-drain-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/follower-drain';
      CREATE HTTP ENDPOINT INGESTOR ingestor_txns
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING transaction_codec
        TO inbound INHERIT ALL PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA dedup_txns_key (transaction_id STRING);
      CREATE DEDUPLICATOR dedup_txns FROM inbound
        DEDUPLICATE ON SCHEMA dedup_txns_key INHERIT transaction_id MAX TIME 10m
        PARAMETRIZED BY by_tenant
        TO deduped INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION deduped_seen TO deduped;
      """
    Then node "node-1" eventually accepts http traffic for host "follower-drain-{{test_id}}.example.com" path "/follower-drain"
      """
      {"tenant":"acme","transaction_id":"txn-warmup","amount":1}
      """
    And within "20s" the relay subscription receives a payload
      """
      "transaction_id":"txn-warmup"
      """
    When these Plexus commands are executed on the active session
      """
      RELOCATE DEDUPLICATOR dedup_txns ONTO NODE node-2 IGNORE PREFERENCES;
      """
    And these Plexus commands are executed on the active session
      """
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=deduplicator name=dedup_txns owner=node-2
      """
    When http payload is posted to node "node-1" with host "follower-drain-{{test_id}}.example.com" path "/follower-drain"
      """
      {"tenant":"acme","transaction_id":"txn-1","amount":10}
      """
    Then within "10s" the relay subscription receives a payload
      """
      {"amount":10,"tenant":"acme","transaction_id":"txn-1"}
      """
    When node "node-2" is gracefully stopped
    Then the last shutdown of node "node-2" reports its moves "Moved"
    When these Plexus commands are executed on the active session
      """
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      raft.cordoned_nodes: (none)
      """
    And the last cluster status owner for scheduled "deduplicator" "dedup_txns" is saved as placeholder "drain_destination"
    And the last command output contains
      """
      - domain={{domain}} kind=deduplicator name=dedup_txns owner={{drain_destination}} replicas=- transition_from=node-2 state_recovery=complete
      """
    When http payload is posted to node "node-1" with host "follower-drain-{{test_id}}.example.com" path "/follower-drain"
      """
      {"tenant":"acme","transaction_id":"txn-1","amount":10}
      """
    Then the relay subscription does not receive a payload within "5s"
    When http payload is posted to node "node-1" with host "follower-drain-{{test_id}}.example.com" path "/follower-drain"
      """
      {"tenant":"acme","transaction_id":"txn-2","amount":11}
      """
    Then within "15s" the relay subscription receives a payload
      """
      {"amount":11,"tenant":"acme","transaction_id":"txn-2"}
      """

  Scenario: Placement excludes a terminating process and admits its next incarnation
    Given graceful shutdown drain is enabled
    And shutdown timeout is configured as "30s"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA shutdown_event ( id I64 );
      CREATE RELAY shutdown_input SCHEMA shutdown_event UNPARAMETRIZED;
      CREATE RELAY shutdown_output SCHEMA shutdown_event UNPARAMETRIZED;
      CREATE JUNCTION shutdown_route FROM shutdown_input UNPARAMETRIZED
        TO shutdown_output INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    When these Plexus commands are executed through the client on node "node-1"
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "junction" "shutdown_route" is saved as placeholder "terminating_owner"
    And a node other than placeholder "terminating_owner" is saved as placeholder "drain_leader"
    When leadership is transferred to node "{{drain_leader}}"
    Given ownership handoff for domain "{{domain}}" pauses after preparation
    When node "{{terminating_owner}}" begins stopping
    Then node "{{drain_leader}}" eventually reports status containing "terminating: true"
    When these Plexus commands are attempted on node "{{drain_leader}}"
      """
      DESCRIBE RELOCATION JUNCTION shutdown_route
        ONTO NODE {{terminating_owner}} FOLLOW PREFERENCES;
      """
    And the ownership handoff preparation pause for domain "{{domain}}" is released
    Then the last command error contains
      """
      node '{{terminating_owner}}' is terminating
      """
    When node "{{terminating_owner}}" is stopped
    And node "{{terminating_owner}}" is started
    And these Plexus commands are executed on node "{{drain_leader}}"
      """
      DESCRIBE RELOCATION JUNCTION shutdown_route
        ONTO NODE {{terminating_owner}} FOLLOW PREFERENCES;
      """
    Then the last command output contains
      """
      relocation onto node '{{terminating_owner}}'
      """

  Scenario: A delayed remote acknowledgement completes while its source owner drains
    Given graceful shutdown drain is enabled
    And shutdown timeout is configured as "30s"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And ZeroMQ emission endpoint "{{zeromq_emit_addr}}" is observed
    When these Plexus commands are executed through the client on node "node-1"
      """
      CORDON NODE node-2;
      CORDON NODE node-3;
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA shutdown_ack_event ( id I64 );
      CREATE WIRE JSON SCHEMA shutdown_ack_wire MODE STRICT ( id integer );
      CREATE WIRE JSON CODEC shutdown_ack_codec
        FROM WIRE SCHEMA shutdown_ack_wire
        TO SCHEMA shutdown_ack_event;
      CREATE RELAY shutdown_ack_input SCHEMA shutdown_ack_event UNPARAMETRIZED;
      CREATE RELAY shutdown_ack_output SCHEMA shutdown_ack_event UNPARAMETRIZED;
      CREATE VHOST edge shutdown-ack-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT shutdown_ack_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR shutdown_ack_ingestor
        FROM shutdown_ack_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING shutdown_ack_codec
        TO shutdown_ack_input INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE JUNCTION shutdown_ack_route FROM shutdown_ack_input UNPARAMETRIZED
        TO shutdown_ack_output INHERIT ALL FLUSH IMMEDIATE;
      CREATE ZEROMQ CLIENT shutdown_ack_sink CONFIG {
        addr = '{{zeromq_emit_addr}}',
        bind = 'false',
        max_message_size = '16777216'
      };
      CREATE ZEROMQ PUSH EMITTER shutdown_ack_output_emitter FROM shutdown_ack_output
        TO shutdown_ack_sink MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 5s
        ENCODE USING shutdown_ack_codec INHERIT ALL FLUSH IMMEDIATE;
      CREATE PLACEMENT keep_shutdown_ack_downstream_local
        FROM shutdown_ack_route TO shutdown_ack_output_emitter REQUIRE COLOCATION;
      START;
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      SHOW CLUSTER STATUS;
      """
    Then node "node-1" eventually reports status containing "kind=ingestor name=shutdown_ack_ingestor owner=- replicas=node"
    When these Plexus commands are executed through the client on node "node-1"
      """
      SHOW CLUSTER STATUS;
      """
    Then the first replica for scheduled "ingestor" "shutdown_ack_ingestor" in the last cluster status is saved as placeholder "shutdown_ack_source_owner"
    And a node other than placeholder "shutdown_ack_source_owner" is saved as placeholder "shutdown_ack_downstream_owner"
    When these Plexus commands are executed on the leader node
      """
      RELOCATE JUNCTION shutdown_ack_route
        ONTO NODE {{shutdown_ack_downstream_owner}} IGNORE PREFERENCES;
      """
    Then within "10s" node "node-1" eventually reports scheduled "junction" "shutdown_ack_route" owner equals placeholder "shutdown_ack_downstream_owner"
    Given remote relay admission for domain "{{domain}}" is paused
    When http payload begins posting in the background to node "{{shutdown_ack_source_owner}}" with host "shutdown-ack-{{test_id}}.example.com" path "/events"
      """
      {"id":7}
      """
    Then the remote relay admission pause for domain "{{domain}}" is reached
    When node "{{shutdown_ack_source_owner}}" begins stopping
    Then node "{{shutdown_ack_downstream_owner}}" eventually reports status containing "terminating: true"
    When the remote relay admission pause for domain "{{domain}}" is released
    Then the observed broker receives a payload
      """
      "id":7
      """
    When node "{{shutdown_ack_source_owner}}" is stopped while timing shutdown
    Then the last cluster operation completes within "5s"

  Scenario: A single node publishes work held by long cadences before it stops
    Given graceful shutdown drain is enabled
    And shutdown timeout is configured as "30s"
    And a 1 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE PACED DOMAIN {{domain}} WITH PERIOD 100ms SKEW 100ms;
      """
    And ZeroMQ emission endpoint "{{zeromq_emit_addr}}" is observed
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA held_event ( sequence I64, tenant STRING );
      CREATE WIRE JSON SCHEMA held_event_wire MODE STRICT ( sequence integer, tenant string );
      CREATE WIRE JSON CODEC held_event_codec
        FROM WIRE SCHEMA held_event_wire
        TO SCHEMA held_event;
      CREATE RELAY held_ingested SCHEMA held_event UNPARAMETRIZED;
      CREATE RELAY held_routed SCHEMA held_event UNPARAMETRIZED;
      CREATE VHOST edge held-shutdown-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT held_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR held_ingestor
        FROM held_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING held_event_codec
        TIMESTAMP NOW
        TO held_ingested
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      CREATE JUNCTION held_route FROM held_ingested UNPARAMETRIZED
        TO held_routed INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      CREATE ZEROMQ CLIENT held_sink CONFIG {
        addr = '{{zeromq_emit_addr}}',
        bind = 'false',
        max_message_size = '16777216'
      };
      CREATE ZEROMQ PUSH EMITTER held_output FROM held_routed
        TO held_sink MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 5s
        ENCODE USING held_event_codec
        INHERIT ALL
        FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      START AT '2000-01-01T00:00:00Z' TIME RATE 0.0001;
      """
    And http payload is posted to node "node-1" with host "held-shutdown-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":1}
      """
    Then the observed broker does not receive a payload within "2s"
    When node "node-1" begins stopping
    Then within "20s" the observed broker receives payloads
      """
      {"sequence":1,"tenant":"alpha"}
      """
    When node "node-1" is stopped while timing shutdown
    Then the last cluster operation completes within "30s"
    When node "node-1" is started
    Then node "node-1" eventually observes a stable leader

  # The consumer reads the batch and answers nothing, and its session ends when the node closes
  # admission, so no consumer is left to take the batch. Only a consumer that attaches could move
  # it, so the save holds it as work that cannot move on and cuts it instead of waiting for it.
  Scenario: A single node whose client emitter's consumer leaves as it stops saves what it holds and stops
    Given graceful shutdown drain is enabled
    And a 1 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA incoming (id STRING, amount I64);
      CREATE SCHEMA outgoing (id STRING, cents I64);
      CREATE RELAY orders SCHEMA incoming UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR orders_in
        FROM SCHEMA incoming
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO orders INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE CLIENT CONSUMER EMITTER app_output FROM orders
        TO SCHEMA outgoing
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        INHERIT id SET cents = input.amount * 100
        BATCH MAX MESSAGES 16 MAX SIZE 1MiB FLUSH IMMEDIATE;
      START;
      """
    And client "app" is connected to node "node-1"
    When client "app" opens producer "input" on ingestor "orders_in" expecting fields "id STRING, amount I64"
    And client "app" opens consumer "output" on emitter "app_output" expecting fields "id STRING, cents I64"
    And producer "input" submits batch "before the stop" with rows
      | id  | amount |
      | one | 7      |
    And consumer "output" reads output batch "unanswered"
    And node "node-1" is stopped while timing shutdown
    Then the last cluster operation completes within "30s"
    And the last shutdown of node "node-1" reports its moves "NowhereToMove"

  # The save rests once the NO ACK emitter delivered its records to its producer, which lingers for
  # two minutes. Stopping the domain's execution finishes the emitter within the domain drain timeout,
  # so the producer sends the records it still holds before the node stops.
  @shutdown_emitter_finish @deloxide_stress
  Scenario: A single node sends the records its NO ACK Kafka emitter's producer holds before it stops
    Given Kafka is running
    And graceful shutdown drain is enabled
    And shutdown timeout is configured as "30s"
    And a 1 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "held_shutdown_out_{{test_id}}" exists with 1 partitions
    And Kafka topic "held_shutdown_out_{{test_id}}" is observed
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA held_event ( sequence I64 );
      CREATE WIRE JSON SCHEMA held_event_wire MODE STRICT ( sequence integer );
      CREATE WIRE JSON CODEC held_event_codec FROM WIRE SCHEMA held_event_wire TO SCHEMA held_event;
      CREATE RELAY held_events SCHEMA held_event UNPARAMETRIZED;
      CREATE VHOST edge held-finish-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT held_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR held_ingestor
        FROM held_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING held_event_codec
        TIMESTAMP NOW
        TO held_events
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE;
      CREATE KAFKA CLIENT lingering_kafka CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      } EMITTER { 'linger.ms' = '120000' };
      CREATE KAFKA TOPIC EMITTER held_output FROM held_events
        TO lingering_kafka TOPIC 'held_shutdown_out_{{test_id}}' MODE NO ACK
          RETRY POLICY BACKOFF 100ms MAX 5s
        ENCODE USING held_event_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    And http payload is posted to node "node-1" with host "held-finish-{{test_id}}.example.com" path "/events"
      """
      {"sequence":1}
      """
    And http payload is posted to node "node-1" with host "held-finish-{{test_id}}.example.com" path "/events"
      """
      {"sequence":2}
      """
    Then within "30s" DESCRIBE EMITTER "held_output" on the leader node contains
      """
      messages_total sent relay=held_events
      """
    And the last command output owner is saved as placeholder "held_owner"
    And within "30s" DESCRIBE EMITTER "held_output" on the leader node contains
      """
      messages_total sent relay=held_events physical_node={{held_owner}} total=2
      """
    # The producer holds the two delivered records for the rest of its two-minute linger.
    And the observed broker does not receive a payload within "2s"
    When node "node-1" begins stopping
    Then within "30s" the observed broker receives exactly these payloads
      """
      {"sequence":1}
      {"sequence":2}
      """
    When node "node-1" is stopped while timing shutdown
    Then the last cluster operation completes within "30s"
    When node "node-1" is started
    Then node "node-1" eventually observes a stable leader

  Scenario: The last schedulable node completes interleaved branch work and commits its source offsets
    Given Kafka is running
    And graceful shutdown drain is enabled
    And shutdown timeout is configured as "30s"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And Kafka topic "shutdown_orders_{{test_id}}" exists with 1 partitions
    And ZeroMQ emission endpoint "{{zeromq_emit_addr}}" is observed
    When these Plexus commands are executed through the client on node "node-1"
      """
      CORDON NODE node-2;
      CORDON NODE node-3;
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA shutdown_order ( order_id I64, tenant STRING );
      CREATE WIRE JSON SCHEMA shutdown_order_wire MODE STRICT ( order_id integer, tenant string );
      CREATE WIRE JSON CODEC shutdown_order_codec
        FROM WIRE SCHEMA shutdown_order_wire
        TO SCHEMA shutdown_order;
      CREATE SCHEMA shutdown_tenant ( tenant STRING );
      CREATE PARAMETRIZER by_shutdown_tenant SCHEMA shutdown_tenant TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY shutdown_orders SCHEMA shutdown_order PARAMETRIZED BY by_shutdown_tenant;
      CREATE RELAY shutdown_unique_orders SCHEMA shutdown_order PARAMETRIZED BY by_shutdown_tenant;
      CREATE KAFKA CLIENT shutdown_kafka CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR shutdown_order_ingestor
        FROM shutdown_kafka TOPIC 'shutdown_orders_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'nervix_cucumber_shutdown_orders_{{test_id}}' START AT EARLIEST
          MODE ACK PARALLEL MAX 8 BATCH TIMEOUT 100ms ACK TIMEOUT 5m
          RETRY POLICY BACKOFF 200ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING shutdown_order_codec
        TO shutdown_orders
          INHERIT ALL
          PARAMETRIZED BY by_shutdown_tenant
          SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA shutdown_order_dedup_key (order_id I64);
      CREATE DEDUPLICATOR shutdown_order_dedup FROM shutdown_orders
        DEDUPLICATE ON SCHEMA shutdown_order_dedup_key INHERIT order_id
        MAX TIME 10m
        PARAMETRIZED BY by_shutdown_tenant
        TO shutdown_unique_orders
          INHERIT ALL
          FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      CREATE ZEROMQ CLIENT shutdown_order_sink CONFIG {
        addr = '{{zeromq_emit_addr}}',
        bind = 'false',
        max_message_size = '16777216'
      };
      CREATE ZEROMQ PUSH EMITTER shutdown_order_output FROM shutdown_unique_orders
        TO shutdown_order_sink MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 5s
        ENCODE USING shutdown_order_codec
        INHERIT ALL
        FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      START;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION shutdown_orders_admitted TO shutdown_orders;
      """
    And these Kafka messages are rapidly published to topic "shutdown_orders_{{test_id}}"
      """
      {"order_id":11,"tenant":"acme"}
      {"order_id":11,"tenant":"beta"}
      {"order_id":11,"tenant":"acme"}
      {"order_id":22,"tenant":"beta"}
      {"order_id":12,"tenant":"acme"}
      """
    Then within "30s" the relay subscription receives payloads
      """
      payload={"order_id":11,"tenant":"acme"}
      payload={"order_id":11,"tenant":"beta"}
      payload={"order_id":11,"tenant":"acme"}
      payload={"order_id":22,"tenant":"beta"}
      payload={"order_id":12,"tenant":"acme"}
      """
    And the observed broker does not receive a payload within "2s"
    And within "2s" Kafka consumer group "nervix_cucumber_shutdown_orders_{{test_id}}" next offset for topic "shutdown_orders_{{test_id}}" partition 0 is "below 1"
    When node "node-1" is gracefully stopped
    Then the last cluster operation completes within "30s"
    And within "10s" the observed broker receives payloads
      """
      {"order_id":11,"tenant":"acme"}
      {"order_id":11,"tenant":"beta"}
      {"order_id":22,"tenant":"beta"}
      {"order_id":12,"tenant":"acme"}
      """
    And the observed broker does not receive a payload within "2s"
    And within "10s" Kafka consumer group "nervix_cucumber_shutdown_orders_{{test_id}}" next offset for topic "shutdown_orders_{{test_id}}" partition 0 is "at least 5"

  @shutdown_source_confirmation @deloxide_stress
  Scenario: A node that stops in place keeps draining until its transport confirms the source offsets
    Given Kafka is running
    And graceful shutdown drain is enabled
    And shutdown timeout is configured as "40s"
    And schema change drain timeout is configured as "40s"
    And entity gate deadline is configured as "40s"
    And a 1 node nervix cluster is started
    And Kafka topic "shutdown_confirm_in_{{test_id}}" exists with 1 partitions
    And Kafka topic "shutdown_confirm_out_{{test_id}}" is observed
    And the transport of ingestor "confirm_ingestor" takes "10s" to confirm its acknowledgements
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA confirm_event ( event_id I64 );
      CREATE WIRE JSON SCHEMA confirm_wire MODE STRICT ( event_id integer );
      CREATE WIRE JSON CODEC confirm_codec
        FROM WIRE SCHEMA confirm_wire TO SCHEMA confirm_event;
      CREATE RELAY confirm_records SCHEMA confirm_event UNPARAMETRIZED;
      CREATE KAFKA CLIENT confirm_kafka CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR confirm_ingestor
        FROM confirm_kafka TOPIC 'shutdown_confirm_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'shutdown_confirm_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s
          RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING confirm_codec
        TO confirm_records INHERIT ALL UNPARAMETRIZED
          FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER confirm_output FROM confirm_records
        TO confirm_kafka TOPIC 'shutdown_confirm_out_{{test_id}}'
          MODE ACK PARALLEL MAX 2 ACK TIMEOUT 30s
          RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING confirm_codec
        INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And Kafka message is published to topic "shutdown_confirm_in_{{test_id}}"
      """
      {"event_id":1}
      """
    Then within "30s" the observed broker receives payloads
      """
      {"event_id":1}
      """
    When node "node-1" is gracefully stopped
    Then the last shutdown of node "node-1" reports its moves "NowhereToMove"
    And within "10s" Kafka consumer group "shutdown_confirm_group_{{test_id}}" next offset for topic "shutdown_confirm_in_{{test_id}}" partition 0 is "at least 1"

  @shutdown_source_confirmation_handoff @deloxide_stress
  Scenario: A stopping node hands a Kafka ingestor over only once its transport confirms the source offsets
    Given Kafka is running
    And graceful shutdown drain is enabled
    And shutdown timeout is configured as "40s"
    And schema change drain timeout is configured as "40s"
    And entity gate deadline is configured as "40s"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And Kafka topic "shutdown_confirm_handoff_in_{{test_id}}" exists with 1 partitions
    And Kafka topic "shutdown_confirm_handoff_out_{{test_id}}" is observed
    And the transport of ingestor "handoff_confirm_ingestor" takes "10s" to confirm its acknowledgements
    When these Plexus commands are executed on the leader node
      """
      CORDON NODE node-2;
      CORDON NODE node-3;
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA handoff_confirm_event ( event_id I64 );
      CREATE WIRE JSON SCHEMA handoff_confirm_wire MODE STRICT ( event_id integer );
      CREATE WIRE JSON CODEC handoff_confirm_codec
        FROM WIRE SCHEMA handoff_confirm_wire TO SCHEMA handoff_confirm_event;
      CREATE RELAY handoff_confirm_records SCHEMA handoff_confirm_event UNPARAMETRIZED;
      CREATE KAFKA CLIENT handoff_confirm_kafka CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR handoff_confirm_ingestor
        FROM handoff_confirm_kafka TOPIC 'shutdown_confirm_handoff_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'shutdown_confirm_handoff_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s
          RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING handoff_confirm_codec
        TO handoff_confirm_records INHERIT ALL UNPARAMETRIZED
          FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER handoff_confirm_output FROM handoff_confirm_records
        TO handoff_confirm_kafka TOPIC 'shutdown_confirm_handoff_out_{{test_id}}'
          MODE ACK PARALLEL MAX 2 ACK TIMEOUT 30s
          RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING handoff_confirm_codec
        INHERIT ALL FLUSH IMMEDIATE;
      START;
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      """
    And leadership is transferred to node "node-2"
    And Kafka message is published to topic "shutdown_confirm_handoff_in_{{test_id}}"
      """
      {"event_id":1}
      """
    Then within "30s" the observed broker receives payloads
      """
      {"event_id":1}
      """
    When node "node-1" is gracefully stopped
    Then the last shutdown of node "node-1" reports its moves "Moved"
    And within "10s" Kafka consumer group "shutdown_confirm_handoff_group_{{test_id}}" next offset for topic "shutdown_confirm_handoff_in_{{test_id}}" partition 0 is "at least 1"
    And the observed broker does not receive a payload within "10s"

  @shutdown_kafka_refused_commit @deloxide_stress
  Scenario Outline: A Kafka batch whose commit the broker refused is read and committed again, so restarting its owner on <cluster_size> nodes does not read it again
    Given graceful shutdown drain is enabled
    And shutdown timeout is configured as "40s"
    And schema change drain timeout is configured as "40s"
    And entity gate deadline is configured as "40s"
    And the production sticky scheduler is configured
    And a mock Kafka broker serves topic "refused_stop_in_{{test_id}}"
    And the mock Kafka broker also serves topic "refused_stop_out_{{test_id}}"
    And the mock Kafka broker refuses the next offset commit
    And a <cluster_size> node nervix cluster is started
    And mock Kafka topic "refused_stop_out_{{test_id}}" is observed
    # After a group's last member leaves, the mock coordinator answers the next join only once
    # the leaving member's session timeout has nearly passed, so the client keeps it short.
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA refused_stop_event ( event_id I64 );
      CREATE WIRE JSON SCHEMA refused_stop_wire MODE STRICT ( event_id integer );
      CREATE WIRE JSON CODEC refused_stop_codec
        FROM WIRE SCHEMA refused_stop_wire TO SCHEMA refused_stop_event;
      CREATE RELAY refused_stop_records SCHEMA refused_stop_event UNPARAMETRIZED;
      CREATE KAFKA CLIENT refused_stop_kafka CONFIG {
        'bootstrap.servers' = '{{mock_kafka_addr}}'
      } INGESTOR { 'session.timeout.ms' = '10000' };
      CREATE KAFKA TOPIC INGESTOR refused_stop_ingestor
        FROM refused_stop_kafka TOPIC 'refused_stop_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'refused_stop_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s
          RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING refused_stop_codec
        TO refused_stop_records INHERIT ALL UNPARAMETRIZED
          FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER refused_stop_output FROM refused_stop_records
        TO refused_stop_kafka TOPIC 'refused_stop_out_{{test_id}}'
          MODE ACK PARALLEL MAX 2 ACK TIMEOUT 30s
          RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING refused_stop_codec
        INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And mock Kafka message is published to topic "refused_stop_in_{{test_id}}"
      """
      {"event_id":1}
      """
    Then within "30s" mock Kafka consumer group "refused_stop_group_{{test_id}}" next offset for topic "refused_stop_in_{{test_id}}" partition 0 is "at least 1"
    And within "10s" the observed broker receives exactly these payloads
      """
      {"event_id":1}
      {"event_id":1}
      """
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE INGESTOR refused_stop_ingestor;
      """
    Then the last command output owner is saved as placeholder "refused_stop_owner"
    When node "{{refused_stop_owner}}" is gracefully stopped
    And node "{{refused_stop_owner}}" is started
    And mock Kafka message is published to topic "refused_stop_in_{{test_id}}"
      """
      {"event_id":2}
      """
    Then within "60s" the observed broker receives exactly these payloads
      """
      {"event_id":2}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario: A node whose only uncordoned peer is terminating completes its admitted work in place
    Given graceful shutdown drain is enabled
    And shutdown timeout is configured as "30s"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And ZeroMQ emission endpoint "{{zeromq_emit_addr}}" is observed
    When these Plexus commands are executed through the client on node "node-1"
      """
      CORDON NODE node-2;
      CORDON NODE node-3;
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA eligible_event ( sequence I64, tenant STRING );
      CREATE WIRE JSON SCHEMA eligible_event_wire MODE STRICT ( sequence integer, tenant string );
      CREATE WIRE JSON CODEC eligible_event_codec
        FROM WIRE SCHEMA eligible_event_wire
        TO SCHEMA eligible_event;
      CREATE RELAY eligible_ingested SCHEMA eligible_event UNPARAMETRIZED;
      CREATE RELAY eligible_routed SCHEMA eligible_event UNPARAMETRIZED;
      CREATE RELAY handoff_input SCHEMA eligible_event UNPARAMETRIZED;
      CREATE RELAY handoff_output SCHEMA eligible_event UNPARAMETRIZED;
      CREATE VHOST edge eligible-shutdown-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT eligible_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR eligible_ingestor
        FROM eligible_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING eligible_event_codec
        TO eligible_ingested
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      CREATE JUNCTION eligible_route FROM eligible_ingested UNPARAMETRIZED
        TO eligible_routed INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      CREATE JUNCTION handoff_route FROM handoff_input UNPARAMETRIZED
        TO handoff_output INHERIT ALL FLUSH IMMEDIATE;
      CREATE ZEROMQ CLIENT eligible_sink CONFIG {
        addr = '{{zeromq_emit_addr}}',
        bind = 'false',
        max_message_size = '16777216'
      };
      CREATE ZEROMQ PUSH EMITTER eligible_output FROM eligible_routed
        TO eligible_sink MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 5s
        ENCODE USING eligible_event_codec
        INHERIT ALL
        FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      START;
      UNCORDON NODE node-2;
      """
    And these Plexus commands are executed on the leader node
      """
      RELOCATE JUNCTION handoff_route ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then node "node-1" eventually reports status containing "kind=junction name=handoff_route owner=node-2"
    When leadership is transferred to node "node-3"
    Given ownership handoff for domain "{{domain}}" pauses after preparation
    When node "node-2" begins stopping
    Then the ownership handoff preparation pause for domain "{{domain}}" is reached
    And node "node-1" eventually reports status containing "terminating: true"
    When http payload is posted to node "node-1" with host "eligible-shutdown-{{test_id}}.example.com" path "/events"
      """
      {"sequence":1,"tenant":"alpha"}
      """
    Then the observed broker does not receive a payload within "2s"
    When node "node-1" begins stopping
    Then within "20s" the observed broker receives payloads
      """
      {"sequence":1,"tenant":"alpha"}
      """
    When the ownership handoff preparation pause for domain "{{domain}}" is released
    And node "node-1" is stopped
    And node "node-2" is stopped

  # A stopping node can still be saving when the leader resumes a move into it: here the move
  # was prepared before node-1 began stopping and held there, and node-1's save waits for the
  # input its junction accepted. Node-1 refuses to confirm the move because it is terminating, so
  # the unit stays saved on node-2, and node-1's save still ends once that input moves on.
  Scenario: A node still saving when a held move into it resumes ends its save and stops cleanly
    Given graceful shutdown drain is enabled
    And shutdown timeout is configured as "30s"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And ZeroMQ emission endpoint "{{zeromq_emit_addr}}" is observed
    When these Plexus commands are executed through the client on node "node-1"
      """
      CORDON NODE node-2;
      CORDON NODE node-3;
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA eligible_event ( sequence I64, tenant STRING );
      CREATE WIRE JSON SCHEMA eligible_event_wire MODE STRICT ( sequence integer, tenant string );
      CREATE WIRE JSON CODEC eligible_event_codec
        FROM WIRE SCHEMA eligible_event_wire
        TO SCHEMA eligible_event;
      CREATE RELAY eligible_ingested SCHEMA eligible_event UNPARAMETRIZED;
      CREATE RELAY eligible_routed SCHEMA eligible_event UNPARAMETRIZED;
      CREATE RELAY handoff_input SCHEMA eligible_event UNPARAMETRIZED;
      CREATE RELAY handoff_output SCHEMA eligible_event UNPARAMETRIZED;
      CREATE VHOST edge eligible-shutdown-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT eligible_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR eligible_ingestor
        FROM eligible_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING eligible_event_codec
        TO eligible_ingested
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      CREATE JUNCTION eligible_route FROM eligible_ingested UNPARAMETRIZED
        TO eligible_routed INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      CREATE JUNCTION handoff_route FROM handoff_input UNPARAMETRIZED
        TO handoff_output INHERIT ALL FLUSH IMMEDIATE;
      CREATE ZEROMQ CLIENT eligible_sink CONFIG {
        addr = '{{zeromq_emit_addr}}',
        bind = 'false',
        max_message_size = '16777216'
      };
      CREATE ZEROMQ PUSH EMITTER eligible_output FROM eligible_routed
        TO eligible_sink MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 5s
        ENCODE USING eligible_event_codec
        INHERIT ALL
        FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      START;
      UNCORDON NODE node-2;
      """
    And these Plexus commands are executed on the leader node
      """
      RELOCATE JUNCTION handoff_route ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then node "node-1" eventually reports status containing "kind=junction name=handoff_route owner=node-2"
    When leadership is transferred to node "node-3"
    Given ownership handoff for domain "{{domain}}" pauses after preparation
    And processor "junction" "eligible_route" pauses around its accepted input's first poll
    When node "node-2" begins stopping
    Then the ownership handoff preparation pause for domain "{{domain}}" is reached
    And node "node-1" eventually reports status containing "terminating: true"
    When http payload is posted to node "node-1" with host "eligible-shutdown-{{test_id}}.example.com" path "/events"
      """
      {"sequence":1,"tenant":"alpha"}
      """
    When node "node-1" begins stopping
    Then processor "junction" "eligible_route" has accepted its paused input
    And node "node-1" is still saving or moving its units after "2s"
    When the ownership handoff preparation pause for domain "{{domain}}" is released
    And node "node-2" is stopped
    Then node "node-1" is still saving or moving its units after "1s"
    And node "node-3" eventually reports status containing "kind=junction name=handoff_route owner=node-2"
    When processor "junction" "eligible_route" first polls its paused input
    And processor "junction" "eligible_route" resumes its paused input
    Then within "20s" the observed broker receives payloads
      """
      {"sequence":1,"tenant":"alpha"}
      """
    When node "node-1" is stopped
    Then node "node-1" reports that its last shutdown finished cleanly
    And node "node-2" reports that its last shutdown finished cleanly

  Scenario: Every node terminating at once completes its admitted work and commits its source offsets
    Given Kafka is running
    And graceful shutdown drain is enabled
    And shutdown timeout is configured as "30s"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And Kafka topic "shutdown_everyone_{{test_id}}" exists with 1 partitions
    And ZeroMQ emission endpoint "{{zeromq_emit_addr}}" is observed
    When these Plexus commands are executed through the client on node "node-1"
      """
      CORDON NODE node-2;
      CORDON NODE node-3;
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA everyone_event ( event_id I64 );
      CREATE WIRE JSON SCHEMA everyone_event_wire MODE STRICT ( event_id integer );
      CREATE WIRE JSON CODEC everyone_event_codec
        FROM WIRE SCHEMA everyone_event_wire
        TO SCHEMA everyone_event;
      CREATE RELAY everyone_ingested SCHEMA everyone_event UNPARAMETRIZED;
      CREATE RELAY everyone_routed SCHEMA everyone_event UNPARAMETRIZED;
      CREATE KAFKA CLIENT everyone_kafka CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR everyone_ingestor
        FROM everyone_kafka TOPIC 'shutdown_everyone_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'nervix_cucumber_shutdown_everyone_{{test_id}}' START AT EARLIEST
          MODE ACK PARALLEL MAX 8 BATCH TIMEOUT 100ms ACK TIMEOUT 5m
          RETRY POLICY BACKOFF 200ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING everyone_event_codec
        TO everyone_ingested
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE;
      CREATE JUNCTION everyone_route FROM everyone_ingested UNPARAMETRIZED
        TO everyone_routed INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      CREATE ZEROMQ CLIENT everyone_sink CONFIG {
        addr = '{{zeromq_emit_addr}}',
        bind = 'false',
        max_message_size = '16777216'
      };
      CREATE ZEROMQ PUSH EMITTER everyone_output FROM everyone_routed
        TO everyone_sink MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 5s
        ENCODE USING everyone_event_codec
        INHERIT ALL
        FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      CREATE PLACEMENT everyone_together FROM everyone_ingestor TO everyone_output REQUIRE COLOCATION;
      START;
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION everyone_admitted TO everyone_ingested;
      """
    And these Kafka messages are rapidly published to topic "shutdown_everyone_{{test_id}}"
      """
      {"event_id":1}
      {"event_id":2}
      """
    Then within "30s" the relay subscription receives payloads
      """
      {"event_id":1}
      {"event_id":2}
      """
    And the observed broker does not receive a payload within "2s"
    When all nodes are gracefully stopped
    Then the last cluster operation completes within "120s"
    And within "10s" the observed broker receives payloads
      """
      {"event_id":1}
      {"event_id":2}
      """
    And within "10s" Kafka consumer group "nervix_cucumber_shutdown_everyone_{{test_id}}" next offset for topic "shutdown_everyone_{{test_id}}" partition 0 is "at least 2"

  @shutdown_terminating_destination @deloxide_stress
  Scenario: A leader stopping with peers it has not seen terminate keeps its ingestor when the chosen peer refuses it
    Given Kafka is running
    And graceful shutdown drain is enabled
    And shutdown timeout is configured as "30s"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And node "node-1" eventually reports leader "node-1"
    And Kafka topic "terminating_peer_{{test_id}}" exists with 1 partitions
    When these Plexus commands are executed through the client on node "node-1"
      """
      CORDON NODE node-2;
      CORDON NODE node-3;
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA peer_event ( event_id I64 );
      CREATE WIRE JSON SCHEMA peer_wire MODE STRICT ( event_id integer );
      CREATE WIRE JSON CODEC peer_codec FROM WIRE SCHEMA peer_wire TO SCHEMA peer_event;
      CREATE RELAY peer_records SCHEMA peer_event UNPARAMETRIZED;
      CREATE KAFKA CLIENT peer_kafka CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR peer_ingestor
        FROM peer_kafka TOPIC 'terminating_peer_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'terminating_peer_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s
          RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING peer_codec
        TO peer_records INHERIT ALL UNPARAMETRIZED
          FLUSH IMMEDIATE;
      START;
      UNCORDON NODE node-2;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION peer_seen TO peer_records;
      """
    And Kafka message is published to topic "terminating_peer_{{test_id}}"
      """
      {"event_id":1}
      """
    Then within "30s" the relay subscription receives payloads
      """
      {"event_id":1}
      """
    Given the graceful drain of node "node-2" pauses before it moves its work
    And the graceful drain of node "node-3" pauses before it moves its work
    When gossip exchanges involving node "node-2" are blocked with a "0s" send delay
    And consensus connectivity for node "node-3" is blocked
    And node "node-2" begins stopping
    And node "node-3" begins stopping
    Then node "node-2" reaches its graceful drain pause
    And node "node-3" reaches its graceful drain pause
    When node "node-1" is stopped
    And the graceful drain pause of node "node-2" is released
    And the graceful drain pause of node "node-3" is released
    And node "node-2" is stopped
    And node "node-3" is stopped
    And gossip exchanges involving node "node-2" are restored
    And consensus connectivity for node "node-3" is restored
    And the cluster is restarted
    And these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=ingestor name=peer_ingestor unit=instance:0 owner=node-1
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION restarted_peer_seen TO peer_records;
      """
    And Kafka message is published to topic "terminating_peer_{{test_id}}"
      """
      {"event_id":2}
      """
    Then within "30s" the relay subscription receives payloads
      """
      {"event_id":2}
      """

  # The leader plans its own unit's move onto a peer it still sees staying, and holds that peer in
  # the move's gate. Both peers then stop and leave before the leader asks whether the gate has
  # drained. A node that left the cluster holds nothing the move must wait for, so once the
  # cluster's liveness finds the peers gone, the leader stops waiting for an answer that cannot
  # come instead of waiting out its shutdown timeout: the move ends, no other node can take the
  # unit, and the leader saves it in place, which is no disruption.
  @shutdown_gate_participant_left
  Scenario: A stopping leader whose gated peers stop and leave ends its moves without waiting out its shutdown timeout
    Given graceful shutdown drain is enabled
    And shutdown timeout is configured as "30s"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And node "node-1" eventually reports leader "node-1"
    When these Plexus commands are executed through the client on node "node-1"
      """
      CORDON NODE node-2;
      CORDON NODE node-3;
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA gated_event ( id I64 );
      CREATE RELAY gated_input SCHEMA gated_event UNPARAMETRIZED;
      CREATE RELAY gated_output SCHEMA gated_event UNPARAMETRIZED;
      CREATE JUNCTION gated_route FROM gated_input UNPARAMETRIZED
        TO gated_output INHERIT ALL FLUSH IMMEDIATE;
      START;
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      """
    Then node "node-1" eventually reports status containing "kind=junction name=gated_route owner=node-1"
    Given the entity gate for domain "{{domain}}" pauses after engagement
    When node "node-1" begins stopping
    Then the entity gate pause for domain "{{domain}}" is reached
    When node "node-2" begins stopping
    And node "node-3" begins stopping
    And node "node-2" is gracefully stopped
    And node "node-3" is gracefully stopped
    And the entity gate pause for domain "{{domain}}" is released
    And node "node-1" is gracefully stopped
    Then the last shutdown of node "node-1" reports its moves "NowhereToMove"
    And every node reports that its last shutdown did not disrupt the cluster

  @shutdown_unactivated_handoff @deloxide_stress
  Scenario: A relocated ingestor whose destination restarted before activating resumes there from its kept copy, and its former owner releases its storage when it stops
    Given Kafka is running
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And node "node-1" eventually reports leader "node-1"
    And Kafka topic "unactivated_handoff_{{test_id}}" exists with 1 partitions
    When these Plexus commands are executed through the client on node "node-1"
      """
      CORDON NODE node-2;
      CORDON NODE node-3;
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA unactivated_event ( event_id I64 );
      CREATE WIRE JSON SCHEMA unactivated_wire MODE STRICT ( event_id integer );
      CREATE WIRE JSON CODEC unactivated_codec
        FROM WIRE SCHEMA unactivated_wire TO SCHEMA unactivated_event;
      CREATE RELAY unactivated_records SCHEMA unactivated_event UNPARAMETRIZED;
      CREATE KAFKA CLIENT unactivated_kafka CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR unactivated_ingestor
        FROM unactivated_kafka TOPIC 'unactivated_handoff_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'unactivated_handoff_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s
          RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING unactivated_codec
        TO unactivated_records INHERIT ALL UNPARAMETRIZED
          FLUSH IMMEDIATE;
      START;
      UNCORDON NODE node-2;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION unactivated_seen TO unactivated_records;
      """
    And Kafka message is published to topic "unactivated_handoff_{{test_id}}"
      """
      {"event_id":1}
      """
    Then within "30s" the relay subscription receives payloads
      """
      {"event_id":1}
      """
    Given ownership handoff for domain "{{domain}}" pauses before activation
    When these Plexus commands begin executing in the background
      """
      RELOCATE INGESTOR unactivated_ingestor ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the ownership handoff activation pause for domain "{{domain}}" is reached
    When node "node-2" is stopped
    And node "node-2" is started
    Then node "node-1" eventually reports interconnect to "node-2" as "connected"
    And node "node-2" eventually reports interconnect to "node-1" as "connected"
    And every other node's gossip eventually lists a run of node "node-2" that is not terminating
    And within "60s" node "node-1" eventually describes the current run of node "node-2" as recorded
    When the ownership handoff activation pause for domain "{{domain}}" is released
    # The destination kept its prepared copy across its restart, so applying the recorded switch
    # activates the ingestor there, and the relocation answers that the ingestor moved.
    Then the background Plexus execution succeeds
    And the last command output contains
      """
      relocated 1 of 1 execution unit(s) onto node 'node-2'
      """
    When node "node-1" is stopped
    And node "node-1" is started
    And these Plexus commands are executed through the client on node "node-1"
      """
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=ingestor name=unactivated_ingestor unit=instance:0 owner=node-2
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION restarted_unactivated_seen TO unactivated_records;
      """
    And Kafka message is published to topic "unactivated_handoff_{{test_id}}"
      """
      {"event_id":2}
      """
    Then within "30s" the relay subscription receives payloads
      """
      {"event_id":2}
      """

  @long_running @slots_2
  Scenario Outline: Every node stopping at once ends its generators together on a cluster of <cluster_size>
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "10m"
    And shutdown timeout is configured as "20s"
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    When a materialized restore workload with 40 relays is created
    And round 1 of 512 KiB materialized rows is submitted for 2 tenants
    Then within "180s" the materialized generators report round 1, 512 KiB, 40 relays and 2 tenants
    When the materialized summary subscription "summary_subscription" is closed
    And all nodes are stopped
    Then every node reports that its last shutdown did not disrupt the cluster

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  Scenario: A generator releases its buffered output and stops producing when its node drains
    Given graceful shutdown drain is enabled
    And shutdown timeout is configured as "30s"
    And a 1 node nervix cluster is started
    And ZeroMQ emission endpoint "{{zeromq_emit_addr}}" is observed
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA tenant_amount ( amount I64, tenant STRING );
      CREATE SCHEMA tenant_total ( tenant STRING, total I64 );
      CREATE WIRE JSON SCHEMA tenant_amount_wire MODE STRICT ( amount integer, tenant string );
      CREATE WIRE JSON SCHEMA tenant_total_wire MODE STRICT ( tenant string, total integer );
      CREATE WIRE JSON CODEC tenant_amount_codec
        FROM WIRE SCHEMA tenant_amount_wire
        TO SCHEMA tenant_amount;
      CREATE WIRE JSON CODEC tenant_total_codec
        FROM WIRE SCHEMA tenant_total_wire
        TO SCHEMA tenant_total;
      CREATE SCHEMA generated_tenant ( tenant STRING );
      CREATE PARAMETRIZER by_generated_tenant SCHEMA generated_tenant TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY tenant_amounts SCHEMA tenant_amount PARAMETRIZED BY by_generated_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY generated_totals SCHEMA tenant_total PARAMETRIZED BY by_generated_tenant;
      CREATE VHOST edge generated-shutdown-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT tenant_amount_ingress ON edge PATH '/amounts';
      CREATE HTTP ENDPOINT INGESTOR tenant_amount_ingestor
        FROM tenant_amount_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING tenant_amount_codec
        TO tenant_amounts
          INHERIT ALL
          PARAMETRIZED BY by_generated_tenant
          SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE GENERATOR tenant_totals
        USING MATERIALIZED STATE tenant_amounts
        EACH 100ms
        PARAMETRIZED BY by_generated_tenant
        TO generated_totals
          SET tenant = relay_state.tenant_amounts.tenant,
              total = relay_state.tenant_amounts.amount
          FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      CREATE ZEROMQ CLIENT generated_sink CONFIG {
        addr = '{{zeromq_emit_addr}}',
        bind = 'false',
        max_message_size = '16777216'
      };
      CREATE ZEROMQ PUSH EMITTER generated_output FROM generated_totals
        TO generated_sink MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 5s
        ENCODE USING tenant_total_codec
        INHERIT ALL
        FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      START;
      """
    And http payload is posted to node "node-1" with host "generated-shutdown-{{test_id}}.example.com" path "/amounts"
      """
      {"amount":10,"tenant":"acme"}
      """
    And http payload is posted to node "node-1" with host "generated-shutdown-{{test_id}}.example.com" path "/amounts"
      """
      {"amount":20,"tenant":"beta"}
      """
    Then the observed broker does not receive a payload within "2s"
    When node "node-1" is gracefully stopped
    Then the last cluster operation completes within "20s"
    And within "10s" the observed broker receives payloads
      """
      {"tenant":"acme","total":10}
      {"tenant":"beta","total":20}
      """

  Scenario: A pending REQUIRED WAIT message does not hold a graceful shutdown drain open
    Given Kafka is running
    And graceful shutdown drain is enabled
    And shutdown timeout is configured as "30s"
    And a 1 node nervix cluster is started
    And Kafka topic "shutdown_waiting_{{test_id}}" exists with 1 partitions
    And ZeroMQ emission endpoint "{{zeromq_emit_addr}}" is observed
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA wait_event ( id I64, source STRING );
      CREATE WIRE JSON SCHEMA wait_event_wire MODE STRICT ( id integer, source string );
      CREATE WIRE JSON CODEC wait_event_codec
        FROM WIRE SCHEMA wait_event_wire
        TO SCHEMA wait_event;
      CREATE RELAY wait_state SCHEMA wait_event UNPARAMETRIZED
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY waiting_input SCHEMA wait_event UNPARAMETRIZED;
      CREATE RELAY waiting_output SCHEMA wait_event UNPARAMETRIZED;
      CREATE KAFKA CLIENT wait_kafka CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR wait_event_ingestor
        FROM wait_kafka TOPIC 'shutdown_waiting_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'nervix_cucumber_shutdown_waiting_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m
          RETRY POLICY BACKOFF 200ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING wait_event_codec
        TO waiting_input
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE;
      CREATE VHOST edge wait-state-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT wait_state_ingress ON edge PATH '/state';
      CREATE HTTP ENDPOINT INGESTOR wait_state_ingestor
        FROM wait_state_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING wait_event_codec
        TO wait_state
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE;
      CREATE JUNCTION wait_for_state FROM waiting_input UNPARAMETRIZED
        USING MATERIALIZED STATE wait_state REQUIRED WAIT
        TO waiting_output
          INHERIT ALL
          SET source = relay_state.wait_state.source
          FLUSH IMMEDIATE;
      CREATE ZEROMQ CLIENT wait_sink CONFIG {
        addr = '{{zeromq_emit_addr}}',
        bind = 'false',
        max_message_size = '16777216'
      };
      CREATE ZEROMQ PUSH EMITTER wait_output FROM waiting_output
        TO wait_sink MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 5s
        ENCODE USING wait_event_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION waiting_input_seen TO waiting_input;
      START;
      """
    And Kafka message is published to topic "shutdown_waiting_{{test_id}}"
      """
      {"id":7,"source":"input"}
      """
    Then within "30s" the relay subscription receives a payload
      """
      {"id":7,"source":"input"}
      """
    When node "node-1" is gracefully stopped
    Then the last cluster operation completes within "15s"
    And within "2s" Kafka consumer group "nervix_cucumber_shutdown_waiting_{{test_id}}" next offset for topic "shutdown_waiting_{{test_id}}" partition 0 is "below 1"
    When node "node-1" is started
    Then node "node-1" eventually accepts http traffic for host "wait-state-{{test_id}}.example.com" path "/state"
      """
      {"id":0,"source":"state"}
      """
    And within "60s" the observed broker receives payloads
      """
      {"id":7,"source":"state"}
      """
    And within "30s" Kafka consumer group "nervix_cucumber_shutdown_waiting_{{test_id}}" next offset for topic "shutdown_waiting_{{test_id}}" partition 0 is "at least 1"

  Scenario: A save that cuts a record its emitter cannot deliver leaves Kafka offsets uncommitted for redelivery after restart
    Given Kafka is running
    And graceful shutdown drain is enabled
    And schema change drain timeout is configured as "3s"
    And entity gate deadline is configured as "3s"
    And a 1 node nervix cluster is started
    And Kafka topic "shutdown_stalled_{{test_id}}" exists with 1 partitions
    And ZeroMQ emission endpoint "{{zeromq_emit_addr}}" is observed
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA stalled_event ( event_id I64 );
      CREATE WIRE JSON SCHEMA stalled_event_wire MODE STRICT ( event_id integer );
      CREATE WIRE JSON CODEC stalled_event_codec
        FROM WIRE SCHEMA stalled_event_wire
        TO SCHEMA stalled_event;
      CREATE RELAY stalled_events SCHEMA stalled_event UNPARAMETRIZED;
      CREATE KAFKA CLIENT stalled_kafka CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR stalled_ingestor
        FROM stalled_kafka TOPIC 'shutdown_stalled_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'nervix_cucumber_shutdown_stalled_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m
          RETRY POLICY BACKOFF 200ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING stalled_event_codec
        TO stalled_events
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE;
      CREATE ZEROMQ CLIENT stalled_sink CONFIG {
        addr = '{{zeromq_emit_addr}}',
        bind = 'false',
        max_message_size = '16777216'
      };
      CREATE ZEROMQ PUSH EMITTER stalled_output FROM stalled_events
        TO stalled_sink MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 1s
        ENCODE USING stalled_event_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    And emitter "stalled_output" enters stall mode
    And Kafka message is published to topic "shutdown_stalled_{{test_id}}"
      """
      {"event_id":7}
      """
    Then within "30s" DESCRIBE EMITTER "stalled_output" on the leader node contains
      """
      transient error: fault injector stalled emitter publish
      """
    When node "node-1" is gracefully stopped
    Then the last cluster operation completes within "20s"
    And within "2s" Kafka consumer group "nervix_cucumber_shutdown_stalled_{{test_id}}" next offset for topic "shutdown_stalled_{{test_id}}" partition 0 is "below 1"
    And the observed broker does not receive a payload within "1s"
    When emitter "stalled_output" leaves stall mode
    And node "node-1" is started
    Then within "60s" the observed broker receives payloads
      """
      {"event_id":7}
      """
    And within "30s" Kafka consumer group "nervix_cucumber_shutdown_stalled_{{test_id}}" next offset for topic "shutdown_stalled_{{test_id}}" partition 0 is "at least 1"

  Scenario: Every node stopping at once saves its parametrized work and ends promptly
    Given graceful shutdown drain is enabled
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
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
      """
    When all nodes are gracefully stopped
    Then the last cluster operation completes within "5s"

  Scenario: A transaction commit still running when its node turns off is cancelled and completed after restart
    Given graceful shutdown drain is enabled
    And a 1 node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    Given client "owner" is connected to node "node-1"
    When client "owner" executes these Plexus commands
      """
      BEGIN;
      CREATE SCHEMA deadline_record (value STRING);
      """
    Then client "owner" transaction id is saved as placeholder "transaction_id"
    Given transaction commit on node "node-1" pauses after 1 statement
    When client "owner" begins executing these Plexus commands in the background
      """
      COMMIT;
      """
    Then the transaction commit pause on node "node-1" after 1 statement is reached
    When node "node-1" is stopped while timing shutdown
    Then the last cluster operation completes within "60s"
    And node "node-1" reports that its last shutdown finished cleanly
    When the transaction commit pause on node "node-1" after 1 statement is released
    And node "node-1" is started
    Then transaction "{{transaction_id}}" eventually has state "COMMITTED"

  Scenario: A command still waiting for admission is cancelled without an effect when its node stops
    Given graceful shutdown drain is enabled
    And a 1 node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    Given command admission on node "node-1" pauses before proposal
    When this Plexus command request begins executing in the background on the leader node
      """
      CREATE SCHEMA held_admission_event ( id I64 );
      """
    Then the command admission pause on node "node-1" is reached
    When node "node-1" is stopped while timing shutdown
    Then the last cluster operation completes within "60s"
    And node "node-1" reports that its last shutdown finished cleanly
    And the background command request ends without an answer
    When the command admission pause on node "node-1" is released
    And node "node-1" is started
    Then node "node-1" eventually observes a stable leader
    When this Plexus command request is executed on the leader node
      """
      SHOW CREATE SCHEMA held_admission_event;
      """
    Then the last command error contains
      """
      schema 'held_admission_event' does not exist in domain '{{domain}}'
      """

  # The other scenarios of this feature drain before they stop. This node stops as the harness
  # stops nodes by default, straight to terminal teardown, which is where a scenario's cleanup
  # stops every node of its cluster at once.
  Scenario: A stopping node ends a parametrized ingestor task that holds a delivery a live peer keeps waiting
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA teardown_event ( id I64, tenant STRING );
      CREATE WIRE JSON SCHEMA teardown_wire MODE STRICT ( id integer, tenant string );
      CREATE WIRE JSON CODEC teardown_codec
        FROM WIRE SCHEMA teardown_wire
        TO SCHEMA teardown_event;
      CREATE SCHEMA teardown_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA teardown_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY teardown_input SCHEMA teardown_event PARAMETRIZED BY by_tenant;
      CREATE RELAY teardown_output SCHEMA teardown_event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge teardown-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT teardown_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR teardown_ingestor
        FROM teardown_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING teardown_codec
        TO teardown_input INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE JUNCTION teardown_route FROM teardown_input PARAMETRIZED BY by_tenant
        TO teardown_output INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And these Plexus commands are executed on the leader node
      """
      RELOCATE RELAY teardown_input ONTO NODE node-2 IGNORE PREFERENCES;
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=relay name=teardown_input owner=node-2
      """
    # The relay's owner holds the delivery while it lives, so node-1's parametrized ingestor task still
    # holds that delivery when node-1 stops.
    Given remote relay admission for domain "{{domain}}" is paused
    When http payload begins posting in the background to node "node-1" with host "teardown-{{test_id}}.example.com" path "/events"
      """
      {"id":1,"tenant":"acme"}
      """
    Then the remote relay admission pause for domain "{{domain}}" is reached
    # Terminal teardown ends the parametrized route at once, as an enforced stop does, however long the
    # peer would keep that delivery waiting.
    When node "node-1" is stopped while timing shutdown
    Then the last cluster operation completes within "30s"
    When the remote relay admission pause for domain "{{domain}}" is released

  # The owner of a delivery stops just before the node that sends it. The sender's failure detection
  # has not judged that owner gone yet, so ending the delivery waits for it to, and the sender keeps
  # judging its peers until its runtime has stopped. Only a cluster has a delivery to another node.
  Scenario: A stopping node ends a delivery whose owner stopped just before it once failure detection judges that owner gone
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      ALTER CLUSTER SET NODE_UNAVAILABILITY_TIMEOUT = 20s;
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA teardown_event ( id I64, tenant STRING );
      CREATE WIRE JSON SCHEMA teardown_wire MODE STRICT ( id integer, tenant string );
      CREATE WIRE JSON CODEC teardown_codec
        FROM WIRE SCHEMA teardown_wire
        TO SCHEMA teardown_event;
      CREATE SCHEMA teardown_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA teardown_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY teardown_input SCHEMA teardown_event PARAMETRIZED BY by_tenant;
      CREATE RELAY teardown_output SCHEMA teardown_event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge teardown-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT teardown_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR teardown_ingestor
        FROM teardown_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING teardown_codec
        TO teardown_input INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE JUNCTION teardown_route FROM teardown_input PARAMETRIZED BY by_tenant
        TO teardown_output INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And these Plexus commands are executed on the leader node
      """
      RELOCATE RELAY teardown_input ONTO NODE node-2 IGNORE PREFERENCES;
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=relay name=teardown_input owner=node-2
      """
    Given remote relay admission for domain "{{domain}}" is paused
    When http payload begins posting in the background to node "node-1" with host "teardown-{{test_id}}.example.com" path "/events"
      """
      {"id":1,"tenant":"acme"}
      """
    Then the remote relay admission pause for domain "{{domain}}" is reached
    And node "node-1" eventually reports status containing "node=node-1 node-unavailability-timeout running=20s"
    # The owner leaves holding node-1's delivery, and node-1 stops at once, long before it can judge
    # node-2 gone, NODE_UNAVAILABILITY_TIMEOUT after node-2's last answer. Its runtime waits for that.
    When node "node-2" is stopped
    And node "node-1" begins stopping
    Then within "15s" the terminal teardown of node "node-1" is on the step "stopping the runtime"
    When node "node-1" is stopped while timing shutdown
    Then the last cluster operation completes within "60s"
    When the remote relay admission pause for domain "{{domain}}" is released

  # The save of a node that no other node can take work from is woken when the work it waits for
  # comes to rest, so the node stops within moments of its flush, whatever the cluster commits.
  @graceful_shutdown_save_answers_on_events
  Scenario Outline: A node no other node can take work from saves what it holds as soon as its work rests on <cluster_size> nodes
    Given graceful shutdown drain is enabled
    And shutdown timeout is configured as "3m"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And ZeroMQ emission endpoint "{{zeromq_emit_addr}}" is observed
    When these Plexus commands are executed through the client on node "node-1"
      """
      <cordons>
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA saved_event ( sequence I64, tenant STRING );
      CREATE WIRE JSON SCHEMA saved_event_wire MODE STRICT ( sequence integer, tenant string );
      CREATE WIRE JSON CODEC saved_event_codec
        FROM WIRE SCHEMA saved_event_wire
        TO SCHEMA saved_event;
      CREATE RELAY saved_ingested SCHEMA saved_event UNPARAMETRIZED;
      CREATE RELAY saved_routed SCHEMA saved_event UNPARAMETRIZED;
      CREATE VHOST edge saved-shutdown-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT saved_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR saved_ingestor
        FROM saved_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING saved_event_codec
        TO saved_ingested
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      CREATE JUNCTION saved_route FROM saved_ingested UNPARAMETRIZED
        TO saved_routed INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      CREATE ZEROMQ CLIENT saved_sink CONFIG {
        addr = '{{zeromq_emit_addr}}',
        bind = 'false',
        max_message_size = '16777216'
      };
      CREATE ZEROMQ PUSH EMITTER saved_output FROM saved_routed
        TO saved_sink MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 5s
        ENCODE USING saved_event_codec
        INHERIT ALL
        FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      START;
      """
    And http payload is posted to node "node-1" with host "saved-shutdown-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":1}
      """
    Then the observed broker does not receive a payload within "2s"
    When node "node-1" is stopped while timing shutdown
    Then the last cluster operation completes within "15s"
    And within "5s" the observed broker receives payloads
      """
      {"sequence":1,"tenant":"alpha"}
      """

    Examples:
      | cluster_size | cordons                                 |
      | 1            |                                         |
      | 3            | CORDON NODE node-2; CORDON NODE node-3; |
