@shutdown_qualification
Feature: A vital service failure gives the whole Nervix process one shutdown deadline

  @fatal_shutdown_service_proof @deloxide_stress
  Scenario Outline: A failed service lets a healthy node save its work and exit with failure
    Given a <nodes> node process cluster uses the fatal shutdown default
    When the "<service>" of process node "<node>" ends unexpectedly
    Then process node "<node>" exits with failure between "0s" and "28s" after the service trigger
    And the fatal shutdown log of process node "<node>" contains "shutdown save phase finished outcome=Completed"
    And the fatal shutdown log of process node "<node>" contains "shutdown terminal-teardown phase finished outcome=Completed"
    And the fatal shutdown log of process node "<node>" contains "fatal service failure; stopping this node"
    And the fatal shutdown log of process node "<node>" contains "<cause>"

    Examples:
      | nodes | node   | service         | cause                                              |
      | 1     | node-1 | public listener | public listener grpc ended unexpectedly (returned) |
      | 3     | node-2 | gossip service  | gossip server ended unexpectedly (returned)        |

  Scenario Outline: A blocked shutdown phase cannot keep a failed node alive
    Given a <nodes> node process cluster gives fatal shutdown "2s" and holds "<phase>"
    When the "public listener" of process node "<node>" ends unexpectedly
    Then process node "<node>" exits with failure between "2s" and "10s" after the service trigger
    And process node "<node>" logged its held "<phase>"
    And the fatal shutdown log of process node "<node>" contains "fatal shutdown deadline expired; forcing process exit"

    Examples:
      | nodes | node   | phase    |
      | 1     | node-1 | save     |
      | 3     | node-2 | teardown |

  Scenario: A single node restores an accepted row after a fatal listener stop
    Given a 1 node process cluster uses the fatal shutdown default
    And the server process cluster is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY saved_events SCHEMA event UNPARAMETRIZED WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE VHOST edge fatal-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT event_input ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR receive_event FROM event_input MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO saved_events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      START;
      """
    When this HTTP payload is accepted on process node "node-1" at host "fatal-{{test_id}}.example.com" and path "/events"
      """
      {"seq":271828}
      """
    And the "public listener" of process node "node-1" ends unexpectedly
    Then process node "node-1" exits with failure between "0s" and "28s" after the service trigger
    And the fatal shutdown log of process node "node-1" contains "shutdown save phase finished outcome=Completed"
    When server process node "node-1" restarts from its existing database
    Then the process cluster reads a saved row with sequence 271828

  Scenario Outline: A vital service failure bounds a node that was already trying to stop
    Given a <nodes> node process cluster gives fatal shutdown "2s" and holds "<phase>"
    And process node "<node>" has begun an ordinary shutdown and reached its held "<phase>"
    When the "gossip service" of process node "<node>" ends unexpectedly
    Then process node "<node>" exits with failure between "2s" and "10s" after the service trigger
    And the fatal shutdown log of process node "<node>" contains "gossip server ended unexpectedly"
    And the fatal shutdown log of process node "<node>" contains "fatal shutdown deadline expired; forcing process exit"

    Examples:
      | nodes | node   | phase    |
      | 3     | node-2 | save     |
      | 1     | node-1 | teardown |

  Scenario: A full log pipe cannot keep a failed node alive
    Given a process cluster gives fatal shutdown "2s" and blocks its log sink on failure
    When the "public listener" of process node "node-1" ends unexpectedly
    Then process node "node-1" exits with failure between "2s" and "10s" after the service trigger

  Scenario: An immediate failure interrupts a fatal stop already trying to save work
    Given a 1 node process cluster gives fatal shutdown "30s" and holds "save"
    And process node "node-1" has reached its held fatal save
    When the "secure generator" of process node "node-1" ends unexpectedly
    Then process node "node-1" exits with failure between "0s" and "8s" after the service trigger
    And the fatal shutdown log of process node "node-1" contains "fatal failure requires immediate process exit: cause=secure random generation failed"

  Scenario: A reported generator failure ends the process before the runtime starts
    # This uses the startup failure handoff directly. The AWS-LC boundary tests inject a
    # provider error separately, because the native provider aborts when it cannot fill.
    When a nervix-server process is started with environment variable "NERVIX_TEST_NATIVE_FATAL_AT_START" set to "1"
    Then the server process exits with status 1
    And the server process log contains "fatal failure requires immediate process exit: cause=secure random generation failed"
