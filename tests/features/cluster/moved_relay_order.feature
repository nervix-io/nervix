@moved_relay_order
Feature: A moved relay keeps each key's records in order while a staying reader's queue is full
  When a planned move shifts a relay to another server while an emitter on a third server is held
  back, the emitter's server confirms the former owner's batch before handing it into the emitter's
  queue. The planned move completes without waiting for that staying reader, and the next owner's
  first batch for the same key still waits its turn behind the former owner's confirmed batch.

  Scenario Outline: A planned move keeps one key's records in order and does not wait on a held reader (<move_kind>, <layout>)
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA order_event (id STRING, cents I64);
      CREATE SCHEMA customer_key (id STRING);
      CREATE PARAMETRIZER customers SCHEMA customer_key TTL 5m <partitions> MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA order_event PARAMETRIZED BY customers CAPACITY 4;
      CREATE RELAY orders SCHEMA order_event PARAMETRIZED BY customers CAPACITY 1;
      CREATE CLIENT PRODUCER INGESTOR orders_in
        FROM SCHEMA order_event
          MODE ACK PARALLEL MAX 8 ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO incoming INHERIT ALL PARAMETRIZED BY customers SET id = message.id
          FLUSH IMMEDIATE;
      CREATE JUNCTION forwarder FROM incoming PARAMETRIZED BY customers
        TO orders INHERIT ALL FLUSH IMMEDIATE;
      CREATE CLIENT CONSUMER EMITTER orders_out FROM orders
        ATTACHED
        TO SCHEMA order_event
          MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s
        INHERIT ALL
        BATCH MAX MESSAGES 1 MAX SIZE 1MiB FLUSH IMMEDIATE;
      START;
      RELOCATE INGESTOR orders_in ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE RELAY incoming ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE JUNCTION forwarder ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE RELAY orders ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE EMITTER orders_out ONTO NODE node-3 IGNORE PREFERENCES;
      """
    And client "app" is connected to node "node-2"
    When client "app" opens consumer "output" on emitter "orders_out" expecting fields "id STRING, cents I64"
    And client "app" opens producer "input" on ingestor "orders_in" expecting fields "id STRING, cents I64"
    # Hold the staying emitter on node-3 on batch "hold" (unacknowledged).
    When producer "input" submits batch "hold" with rows
      | id    | cents |
      | alice | 0     |
    And consumer "output" reads output batch "d0"
    Then output batch "d0" contains id "alice" and cents 0
    # Pause the former owner's next routed batch right after node-3 confirms receipt, before it
    # reaches the emitter's queue.
    Given the next admitted remote relay dispatch for domain "{{domain}}" is paused
    When producer "input" submits batch "first" with rows
      | id    | cents |
      | alice | 1     |
    Then the admitted remote relay dispatch pause for domain "{{domain}}" is reached
    # Move the relay from node-1 to node-2 while node-3's reader is still held on d0.
    When these Plexus commands are executed on the leader node
      """
      <move_commands>
      """
    # Release node-3's held emitter while "first" is still paused after its confirmation.
    When output batch "d0" is acknowledged
    # Send alice's second record through the new relay owner (node-2). Without pre-confirmation
    # turns, "second" enters node-3's queue immediately and overtakes "first".
    When producer "input" submits batch "second" with rows
      | id    | cents |
      | alice | 2     |
    Then consumer "output" receives no further output for "300ms"
    When consumer "output" starts waiting for output batch "d1"
    And the admitted remote relay dispatch pause for domain "{{domain}}" is released
    And consumer "output" finishes waiting for output batch "d1"
    Then output batch "d1" contains id "alice" and cents 1
    When output batch "d1" is acknowledged
    And consumer "output" reads output batch "d2"
    Then output batch "d2" contains id "alice" and cents 2
    When output batch "d2" is acknowledged
    Then batch "hold" completes
    And batch "first" completes
    And batch "second" completes
    And consumer "output" receives no further output for "300ms"

    Examples:
      | move_kind        | layout        | partitions   | move_commands                                                                                 |
      | drain            | unpartitioned |              | CORDON NODE node-3; DRAIN NODE node-1;                                                        |
      | relocate         | unpartitioned |              | RELOCATE RELAY orders ONTO NODE node-2 IGNORE PREFERENCES;                                    |
      | placement-change | unpartitioned |              | CORDON NODE node-3; CREATE PLACEMENT orders_home FROM forwarder TO orders REQUIRE COLOCATION; |
      | drain            | partitioned   | PARTITIONS 2 | CORDON NODE node-3; DRAIN NODE node-1;                                                        |
      | relocate         | partitioned   | PARTITIONS 2 | RELOCATE RELAY orders ONTO NODE node-2 IGNORE PREFERENCES;                                    |
      | placement-change | partitioned   | PARTITIONS 2 | CORDON NODE node-3; CREATE PLACEMENT orders_home FROM forwarder TO orders REQUIRE COLOCATION; |

  Scenario Outline: Graceful shutdown of the relay's node keeps one key's records in order (<layout>)
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And graceful shutdown drain is enabled
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA order_event (id STRING, cents I64);
      CREATE SCHEMA customer_key (id STRING);
      CREATE PARAMETRIZER customers SCHEMA customer_key TTL 5m <partitions> MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY orders SCHEMA order_event PARAMETRIZED BY customers CAPACITY 1;
      CREATE CLIENT PRODUCER INGESTOR orders_in
        FROM SCHEMA order_event
          MODE ACK PARALLEL MAX 8 ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO orders INHERIT ALL PARAMETRIZED BY customers SET id = message.id
          FLUSH IMMEDIATE;
      CREATE CLIENT CONSUMER EMITTER orders_out FROM orders
        ATTACHED
        TO SCHEMA order_event
          MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s
        INHERIT ALL
        BATCH MAX MESSAGES 1 MAX SIZE 1MiB FLUSH IMMEDIATE;
      START;
      RELOCATE INGESTOR orders_in ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY orders ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE EMITTER orders_out ONTO NODE node-3 IGNORE PREFERENCES;
      CORDON NODE node-3;
      """
    And client "app" is connected to node "node-1"
    When client "app" opens consumer "output" on emitter "orders_out" expecting fields "id STRING, cents I64"
    And client "app" opens producer "input" on ingestor "orders_in" expecting fields "id STRING, cents I64"
    When producer "input" submits batch "hold" with rows
      | id    | cents |
      | alice | 0     |
    And consumer "output" reads output batch "d0"
    Then output batch "d0" contains id "alice" and cents 0
    Given the next admitted remote relay dispatch for domain "{{domain}}" is paused
    When producer "input" submits batch "first" with rows
      | id    | cents |
      | alice | 1     |
    Then the admitted remote relay dispatch pause for domain "{{domain}}" is reached
    When node "node-2" is gracefully stopped
    Then the last shutdown of node "node-2" reports its moves "Moved"
    When output batch "d0" is acknowledged
    When producer "input" submits batch "second" with rows
      | id    | cents |
      | alice | 2     |
    Then consumer "output" receives no further output for "300ms"
    When consumer "output" starts waiting for output batch "d1"
    And the admitted remote relay dispatch pause for domain "{{domain}}" is released
    And consumer "output" finishes waiting for output batch "d1"
    Then output batch "d1" contains id "alice" and cents 1
    When output batch "d1" is acknowledged
    And consumer "output" reads output batch "d2"
    Then output batch "d2" contains id "alice" and cents 2
    When output batch "d2" is acknowledged
    Then batch "second" completes
    And consumer "output" receives no further output for "300ms"

    Examples:
      | layout        | partitions   |
      | unpartitioned |              |
      | partitioned   | PARTITIONS 2 |
