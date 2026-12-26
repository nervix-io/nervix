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

  # A node that has just started takes statements before it runs its domains again. Until then it has
  # nothing to count, so it says that it is not ready. The DESCRIBE waits for it and asks again.
  @materialized_state_inspection
  Scenario Outline: A DESCRIBE through node "<reader>" waits until a node that has just started runs its state again on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    # The node is held for longer than a read of state rows may take. A summary has no such limit.
    And node-1 starts with state-inspection-read-timeout = 1s
    And node-2 starts with state-inspection-read-timeout = 1s
    And node-3 starts with state-inspection-read-timeout = 1s
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE JAQ JSON CODEC event_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 1 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE VHOST edge describe-start-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      START;
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "relay" "events" is saved as placeholder "owner"
    When a node other than "{{owner}}", when the cluster has one, is saved as placeholder "other"
    And http payload is posted to node "node-1" with host "describe-start-{{test_id}}.example.com" path "/events"
      """
      [ {"tenant":"gamma","seq":3}, {"tenant":"beta","seq":1}, {"tenant":"eta","seq":2} ]
      """
    Then within "30s" a client of every node sees relay "events" hold 3 materialized rows
    When the cluster is restarted while runtime installation on node "{{owner}}" waits
    Then node "{{owner}}" reaches its runtime installation pause
    Given client "reader" is connected to node "<reader>"
    When client "reader" runs this DESCRIBE in the background
      """
      DESCRIBE RELAY events;
      """
    And physical time passes for "3s"
    Then the background DESCRIBE has streamed no line starting with "rows:"
    When runtime installation on node "{{owner}}" is released
    Then within "60s" the background DESCRIBE completes with every unit in order
      """
      branches: 3
      rows: 3
      """

    Examples:
      | cluster_size | reader    |
      | 1            | {{owner}} |
      | 3            | {{owner}} |
      | 3            | {{other}} |
