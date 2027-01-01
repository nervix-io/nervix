@shutdown_qualification
Feature: Runtime startup admission

  @placement_input_waits
  Scenario Outline: A node resumes HTTP intake as soon as its new run is recorded in a cluster of <nodes>
    Given the production sticky scheduler is configured
    And a <nodes> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA admission_row (sequence U64);
      CREATE WIRE JSON SCHEMA admission_wire MODE STRICT (sequence integer);
      CREATE WIRE JSON CODEC admission_codec FROM WIRE SCHEMA admission_wire TO SCHEMA admission_row;
      CREATE RELAY admission_input SCHEMA admission_row UNPARAMETRIZED;
      CREATE VHOST admission_edge http-quick-admission-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT admission_ingress ON admission_edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR admission_ingestor
        FROM admission_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING admission_codec
        TO admission_input INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      START;
      """
    Then node "node-<nodes>" eventually accepts http traffic for host "http-quick-admission-{{test_id}}.example.com" path "/events"
      """
      {"sequence":1}
      """
    When node "node-<nodes>" is stopped
    Given node-<nodes> starts with control-plane-runtime-state-retry-interval = 1m
    When node "node-<nodes>" holds back the announcement of its node record
    And node "node-<nodes>" restarts and resumes HTTP intake within "15s" for host "http-quick-admission-{{test_id}}.example.com" path "/events"
      """
      {"sequence":2}
      """

    Examples:
      | nodes |
      | 1     |
      | 3     |

  Scenario: A restarting node waits for linearizable consensus catch-up before executing persisted ownership
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "runtime_admission_out_{{test_id}}" is observed
    When these Plexus commands are executed through the client on node "node-1"
      """
      CORDON NODE node-1;
      CORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA admission_event (
        sequence U64
      );

      CREATE WIRE JSON SCHEMA admission_event_wire MODE STRICT (
        sequence integer
      );

      CREATE WIRE JSON CODEC admission_event_codec
        FROM WIRE SCHEMA admission_event_wire
        TO SCHEMA admission_event;

      CREATE RELAY admission_input SCHEMA admission_event UNPARAMETRIZED;
      CREATE RELAY admission_output SCHEMA admission_event UNPARAMETRIZED;

      CREATE VHOST admission_edge http-admission-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT admission_ingress
        ON admission_edge
        PATH '/events';

      CREATE HTTP ENDPOINT INGESTOR admission_ingestor
        FROM admission_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING admission_event_codec
        TO admission_input
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE;

      CREATE JUNCTION admission_forwarder FROM admission_input
        UNPARAMETRIZED
        TO admission_output
        INHERIT ALL
        FLUSH IMMEDIATE;

      CREATE KAFKA CLIENT kafka_main
        CONFIG {
          'bootstrap.servers' = '{{kafka_addr}}'
        };

      CREATE KAFKA TOPIC EMITTER admission_emitter
        FROM admission_output
        TO kafka_main TOPIC 'runtime_admission_out_{{test_id}}'
        MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s
        ENCODE USING admission_event_codec
        INHERIT ALL
        FLUSH IMMEDIATE;

      START;
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=junction name=admission_forwarder owner=node-2
      """
    And the last cluster status owner for scheduled "junction" "admission_forwarder" is saved as placeholder "persisted_owner"
    And node "node-2" eventually accepts http traffic for host "http-admission-{{test_id}}.example.com" path "/events"
      """
      {"sequence":1}
      """
    And the observed broker receives a payload
      """
      {"sequence":1}
      """
    When these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-1;
      """
    And node "node-2" is stopped
    Then within "20s" node "node-1" eventually reports scheduled "junction" "admission_forwarder" owner different from placeholder "persisted_owner"
    And the last command output contains
      """
      - domain={{domain}} kind=junction name=admission_forwarder owner=node-1
      """
    When node "node-2" is started while consensus connectivity is blocked
    Then node "node-2" eventually reports interconnect to "node-1" as "connected"
    When these Plexus commands are executed on node "node-2"
      """
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      raft.id: node-2
      """
    When endpoint request "uninstalled" is posted on node "node-2" host "http-admission-{{test_id}}.example.com" path "/events"
      """
      {"sequence":2}
      """
    Then endpoint request "uninstalled" answers HTTP 503
    And the observed broker does not receive a payload within "2s"
    When consensus connectivity for node "node-2" is restored
    Then within "20s" node "node-2" eventually reports scheduled "junction" "admission_forwarder" owner different from placeholder "persisted_owner"
    And the last command output contains
      """
      - domain={{domain}} kind=junction name=admission_forwarder owner=node-1
      """
    And node "node-2" eventually forwards http traffic for host "http-admission-{{test_id}}.example.com" path "/events" to the observed broker
      """
      {"sequence":3}
      """

  Scenario Outline: A returning server waits for the scheduler even when its name is unchanged
    Given the production sticky scheduler is configured
    And a <nodes> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE PACED DOMAIN {{domain}} WITH PERIOD 200ms SKEW 1s;
      CREATE SCHEMA reaffirm_row (sequence U64);
      CREATE WIRE JSON SCHEMA reaffirm_wire MODE STRICT (sequence integer);
      CREATE WIRE JSON CODEC reaffirm_codec FROM WIRE SCHEMA reaffirm_wire TO SCHEMA reaffirm_row;
      CREATE RELAY reaffirm_input SCHEMA reaffirm_row UNPARAMETRIZED;
      CREATE VHOST reaffirm_edge http-reaffirm-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT reaffirm_ingress ON reaffirm_edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR reaffirm_ingestor
        FROM reaffirm_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reaffirm_codec
        TIMESTAMP NOW
        TO reaffirm_input INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      START;
      """
    Then node "node-<nodes>" eventually accepts http traffic for host "http-reaffirm-{{test_id}}.example.com" path "/events"
      """
      {"sequence":1}
      """
    And within "15s" node "node-<nodes>" reports readiness as ready
    When node "node-<nodes>" is stopped
    And node "node-<nodes>" holds back the scheduler admission decision
    And node "node-<nodes>" is started until public observation is available
    Then within "20s" node "node-<nodes>" eventually describes the current run of node "node-<nodes>" as recorded
    When endpoint request "held-before-decision" is posted on node "node-<nodes>" host "http-reaffirm-{{test_id}}.example.com" path "/events"
      """
      {"sequence":2}
      """
    Then endpoint request "held-before-decision" answers HTTP 503
    And node "node-<nodes>" stays not ready for "1s"
    When node "node-<nodes>" releases the scheduler admission decision
    Then within "20s" node "node-<nodes>" reports readiness as ready
    And node "node-<nodes>" eventually accepts http traffic for host "http-reaffirm-{{test_id}}.example.com" path "/events"
      """
      {"sequence":3}
      """

    Examples:
      | nodes |
      | 1     |
      | 3     |

  Scenario: A returning server with a newer incarnation does not reclaim switched work and waits visibly when no destination is eligible
    Given runtime replication is configured with replica count 0 and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    Then node "node-1" eventually observes a stable leader
    When these Plexus commands are executed through the client on node "node-1"
      """
      CORDON NODE node-1;
      CORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA switch_event ( tenant STRING, event_id STRING );
      CREATE WIRE JSON SCHEMA switch_wire MODE STRICT (
        tenant string,
        event_id string
      );
      CREATE WIRE JSON CODEC switch_codec
        FROM WIRE SCHEMA switch_wire
        TO SCHEMA switch_event;
      CREATE SCHEMA switch_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA switch_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY inbound SCHEMA switch_event PARAMETRIZED BY by_tenant;
      CREATE RELAY deduped SCHEMA switch_event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge http-switch-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR ingestor_events
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING switch_codec
        TO inbound INHERIT ALL PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE SCHEMA dedup_key ( event_id STRING );
      CREATE DEDUPLICATOR dedup_events FROM inbound
        DEDUPLICATE ON SCHEMA dedup_key INHERIT event_id MAX TIME 10m
        PARAMETRIZED BY by_tenant
        TO deduped INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-1;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION deduped_seen TO deduped;
      """
    Then node "node-2" eventually accepts http traffic for host "http-switch-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","event_id":"e-1"}
      """
    And within "20s" the relay subscription receives a payload
      """
      "event_id":"e-1"
      """
    When these Plexus commands are executed on the active session
      """
      RELOCATE DEDUPLICATOR dedup_events ONTO NODE node-1 IGNORE PREFERENCES;
      """
    Then the last command output contains
      """
      relocated 1 of 1 execution unit(s) onto node 'node-1'
      """
    When node "node-2" is stopped
    And node "node-2" holds back the scheduler admission decision
    And node "node-2" is started until public observation is available
    Then within "20s" node "node-1" eventually describes the current run of node "node-2" as recorded
    And node "node-2" stays not ready for "1s"
    When node "node-2" releases the scheduler admission decision
    Then within "20s" node "node-2" reports readiness as ready
    When these Plexus commands are executed on node "node-2"
      """
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=deduplicator name=dedup_events owner=node-1
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION deduped_after_return TO deduped;
      """
    When http payload is posted to node "node-2" with host "http-switch-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","event_id":"e-1"}
      """
    And http payload is posted to node "node-2" with host "http-switch-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","event_id":"e-2"}
      """
    Then within "15s" the relay subscription receives a payload
      """
      "event_id":"e-2"
      """
    When these Plexus commands are executed through the client on node "node-1"
      """
      CORDON NODE node-1;
      CORDON NODE node-2;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE RELAY unplaced_relay SCHEMA switch_event UNPARAMETRIZED;
      """
    And these Plexus commands are executed on node "node-1"
      """
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=relay name=unplaced_relay owner=- replicas=-
      """

  Scenario: Whole-cluster restart requires fresh scheduler decisions and preserves interleaved keyed state and offsets
    Given Kafka is running
    And runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And Kafka topic "whole_restart_in_{{test_id}}" exists with 1 partitions
    And Kafka topic "whole_restart_out_{{test_id}}" is observed
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA kv_event ( tenant STRING, event_id STRING );
      CREATE WIRE JSON SCHEMA kv_wire MODE STRICT (
        tenant string,
        event_id string
      );
      CREATE WIRE JSON CODEC kv_codec
        FROM WIRE SCHEMA kv_wire
        TO SCHEMA kv_event;
      CREATE SCHEMA kv_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA kv_branch TTL 10m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY inbound SCHEMA kv_event PARAMETRIZED BY by_tenant;
      CREATE RELAY deduped SCHEMA kv_event PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT restart_kafka CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR kv_ingestor
        FROM restart_kafka TOPIC 'whole_restart_in_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'whole_restart_group_{{test_id}}' START AT EARLIEST INSTANCES 1
        MODE NO ACK
        ON QUIESCE SUSPEND
        DECODE USING kv_codec
        TO inbound INHERIT ALL
        PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE SCHEMA kv_dedup_key ( event_id STRING );
      CREATE DEDUPLICATOR kv_dedup FROM inbound
        DEDUPLICATE ON SCHEMA kv_dedup_key INHERIT event_id MAX TIME 10m
        PARAMETRIZED BY by_tenant
        TO deduped INHERIT ALL FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER kv_emitter
        FROM deduped
        TO restart_kafka TOPIC 'whole_restart_out_{{test_id}}'
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 2s
        ENCODE USING kv_codec
        INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    When these Kafka messages are rapidly published to topic "whole_restart_in_{{test_id}}"
      """
      {"tenant":"k1","event_id":"seq-1"}
      {"tenant":"k2","event_id":"seq-1"}
      {"tenant":"k1","event_id":"seq-1"}
      {"tenant":"k3","event_id":"seq-1"}
      {"tenant":"k2","event_id":"seq-1"}
      """
    Then within "30s" the observed broker receives exactly these payloads
      """
      {"tenant":"k1","event_id":"seq-1"}
      {"tenant":"k2","event_id":"seq-1"}
      {"tenant":"k3","event_id":"seq-1"}
      """
    When node "node-3" is stopped
    And node "node-2" is stopped
    And node "node-1" is stopped
    And node "node-2" holds back the scheduler admission decision
    And node "node-1" is started until public observation is available
    And node "node-2" is started until public observation is available
    And node "node-3" is started until public observation is available
    Then within "30s" node "node-1" reports readiness as ready
    And within "30s" node "node-3" reports readiness as ready
    And node "node-2" stays not ready for "1s"
    When node "node-2" releases the scheduler admission decision
    Then within "30s" node "node-2" reports readiness as ready
    When these Kafka messages are rapidly published to topic "whole_restart_in_{{test_id}}"
      """
      {"tenant":"k1","event_id":"seq-1"}
      {"tenant":"k2","event_id":"seq-1"}
      {"tenant":"k3","event_id":"seq-1"}
      {"tenant":"k1","event_id":"seq-2"}
      {"tenant":"k3","event_id":"seq-2"}
      {"tenant":"k2","event_id":"seq-2"}
      """
    Then within "30s" the observed broker receives exactly these payloads
      """
      {"tenant":"k1","event_id":"seq-2"}
      {"tenant":"k3","event_id":"seq-2"}
      {"tenant":"k2","event_id":"seq-2"}
      """
