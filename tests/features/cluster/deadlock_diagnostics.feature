@deadlock_diagnostics
Feature: Diagnostic nodes track their blocking locks for active deadlocks
  A diagnostic build selects the `deloxide` mode: every thread-blocking lock of a process is tracked
  in one wait-for graph, and the process installs its deadlock detector once, before any tracked
  lock or runtime worker exists. The first active deadlock the detector reports is described on
  standard error, recorded as evidence, and ends the process. These scenarios run only in a scenario
  binary built for that mode, through `just test-deloxide` or `just test-deloxide-order`; the ordinary suite leaves them out.
  Deadlocks are provoked only in the disposable processes of nervix-deadlock's probes: no node can be
  made to deadlock on request.

  @deloxide_stress
  Scenario Outline: In-process diagnostic nodes run a workload with every blocking lock tracked on a <nodes> node cluster
    Given the scenario process tracks its blocking locks for deadlocks
    And a <nodes> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64 );
      CREATE SCHEMA event_error ( seq I64, operation STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY incoming SCHEMA event UNPARAMETRIZED;
      CREATE RELAY outgoing SCHEMA event UNPARAMETRIZED;
      CREATE RELAY event_errors SCHEMA event_error UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}-deadlock-diagnostics.example.com;
      CREATE HTTP ENDPOINT event_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor
        FROM event_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO incoming INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE JUNCTION route_events
        FROM incoming
        UNPARAMETRIZED
        TO outgoing INHERIT ALL
          WHERE input.seq / (input.seq - 2) >= -100
          FLUSH EACH 100ms MAX BATCH SIZE 1MiB
          ON MESSAGE ERROR SEND TO event_errors
            SET seq = input.seq, operation = error.operation;
      CREATE SUBSCRIPTION outgoing_subscription TO outgoing;
      START;
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}-deadlock-diagnostics.example.com" path "/events"
      """
      {"seq":1}
      """
    Then the relay subscription receives a payload
      """
      "seq":1
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER JUNCTION route_events SET FILTER WHERE input.seq >= 10;
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}-deadlock-diagnostics.example.com" path "/events"
      """
      {"seq":10}
      """
    Then the relay subscription receives a payload
      """
      "seq":10
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER JUNCTION route_events SET FILTER WHERE input.seq >= 1;
      CREATE SUBSCRIPTION event_errors_subscription TO event_errors;
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}-deadlock-diagnostics.example.com" path "/events"
      """
      {"seq":2}
      """
    Then the relay subscription receives a payload
      """
      "seq":2
      """
    And the last relay subscription payload contains
      """
      "operation":"route_where"
      """
    And the scenario process has recorded no deadlock findings

    Examples:
      | nodes |
      | 1     |
      | 3     |

  @deloxide_stress
  Scenario Outline: Diagnostic server processes record a running detector and stop gracefully on a <nodes> node cluster
    Given a <nodes> node diagnostic nervix-server process cluster is started with deadlock evidence
    And the server process cluster is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( seq I64 );
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      START;
      """
    Then the server process cluster has schema "event"
    When every server process of the cluster receives SIGTERM
    Then every server process of the cluster exits with status 0
    And no server process log of the cluster contains the deadlock detector's start-up output
    And every server process of the cluster recorded a running deadlock detector and no findings

    Examples:
      | nodes |
      | 1     |
      | 3     |
