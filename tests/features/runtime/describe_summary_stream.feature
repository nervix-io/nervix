Feature: A DESCRIBE summary streams each unit's state as its owner answers, with no time limit
  # A summary asks every unit's owner at once and waits for each for as long as the owner lives.
  # Each unit's lines arrive as soon as its owner answers, in whatever order the answers come, and
  # the final reply holds the complete description, units in unit order. An operator's interrupt
  # stops it at once and changes nothing. With PARTITIONS 2 the tenant eta lands in partition 0 and
  # acme in partition 1, as relay_partitions.feature documents.

  @processor_state_inspection
  Scenario Outline: A DESCRIBE reports a slow owner's counts when it answers, after the other units
    # Every node's own state-inspection-read-timeout is far shorter than the hold below, so a limit per
    # unit or per command would report the held unit as unavailable (deadline).
    Given node-1 starts with state-inspection-read-timeout = 1s
    And node-2 starts with state-inspection-read-timeout = 1s
    And node-3 starts with state-inspection-read-timeout = 1s
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, sequence I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, sequence integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY ordered SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge describe-stream-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR events FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE SCHEMA held_order ( sequence I64 );
      CREATE REORDERER held
        FROM incoming
        BY SCHEMA held_order INHERIT sequence
        MAX TIME 10m
        PARAMETRIZED BY by_tenant
        TO ordered INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      START;
      """
    And http payload is posted to node "node-1" with host "describe-stream-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"eta","sequence":2}
      """
    And http payload is posted to node "node-1" with host "describe-stream-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","sequence":2}
      """
    And http payload is posted to node "node-1" with host "describe-stream-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"eta","sequence":1}
      """
    And http payload is posted to node "node-1" with host "describe-stream-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","sequence":1}
      """
    Given client "reader" is connected to node "node-1"
    Then within "30s" client "reader" sees reorderer "held" hold 4 rows
    Given the count answer of partition 1 of REORDERER "held" is held
    When client "reader" runs this DESCRIBE in the background
      """
      DESCRIBE REORDERER held;
      """
    Then the count answer hold of partition 1 of REORDERER "held" is reached
    And within "30s" the background DESCRIBE has streamed these lines
      """
      partition 0 branches: 1
      partition 0 rows: 2
      """
    When physical time passes for "3s"
    Then the background DESCRIBE has streamed no line starting with "partition 1 "
    When the count answer hold of partition 1 of REORDERER "held" is released
    Then within "30s" the background DESCRIBE completes with every unit in order
      """
      partition 0 branches: 1
      partition 0 rows: 2
      partition 1 branches: 1
      partition 1 rows: 2
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @processor_state_inspection
  Scenario Outline: An interrupted DESCRIBE stops at once and frees its session for the next statement
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, sequence I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY ordered SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE SCHEMA held_order ( sequence I64 );
      CREATE REORDERER held
        FROM incoming
        BY SCHEMA held_order INHERIT sequence
        MAX TIME 10m
        PARAMETRIZED BY by_tenant
        TO ordered INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      START;
      """
    Given client "reader" is connected to node "node-1"
    Given the count answer of partition 1 of REORDERER "held" is held
    When client "reader" runs this DESCRIBE in the background
      """
      DESCRIBE REORDERER held;
      """
    Then the count answer hold of partition 1 of REORDERER "held" is reached
    When the background DESCRIBE is interrupted
    Then within "10s" the background DESCRIBE ends as cancelled with nothing changed
    And within "10s" client "reader" completes these Plexus statements
      """
      DESCRIBE RELAY incoming;
      """
    When the count answer hold of partition 1 of REORDERER "held" is released

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @materialized_state_inspection
  Scenario Outline: A materialized relay's DESCRIBE reports a slow owner's counts when it answers
    Given node-1 starts with state-inspection-read-timeout = 1s
    And node-2 starts with state-inspection-read-timeout = 1s
    And node-3 starts with state-inspection-read-timeout = 1s
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      START;
      """
    Given client "reader" is connected to node "node-1"
    Given the count answer of partition 1 of RELAY "events" is held
    When client "reader" runs this DESCRIBE in the background
      """
      DESCRIBE RELAY events;
      """
    Then the count answer hold of partition 1 of RELAY "events" is reached
    And within "30s" the background DESCRIBE has streamed these lines
      """
      partition 0: branches: 0
      partition 0: rows: 0
      """
    When physical time passes for "3s"
    # The description already shows placement. The held owner controls the state counts.
    Then the background DESCRIBE has streamed no line starting with "partition 1: branches:"
    And the background DESCRIBE has streamed no line starting with "partition 1: rows:"
    And the background DESCRIBE has streamed no line starting with "partition 1: state bytes:"
    When the count answer hold of partition 1 of RELAY "events" is released
    Then within "30s" the background DESCRIBE completes with every unit in order
      """
      partition 0: branches: 0
      partition 0: rows: 0
      partition 1: branches: 0
      partition 1: rows: 0
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
