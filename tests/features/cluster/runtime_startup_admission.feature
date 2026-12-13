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
