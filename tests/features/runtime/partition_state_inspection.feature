@partition_state_inspection
Feature: A moving processor key has one inspection partition
  A key that moves to its new partition is read under exactly one partition, and DESCRIBE
  PARAMETRIZER reports how far each unit has come with the move, by counts and never by key.

  Scenario Outline: DESCRIBE PARAMETRIZER streams ready owners and lets the operator stop a slow read on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And node-1 starts with session-collection-entries = 15
    And node-1 starts with session-subscription-rows-per-frame = 15
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event (tenant STRING, seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (tenant string, seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY outgoing SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge describe-move-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR events FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA quick_key (seq I64);
      CREATE DEDUPLICATOR quick FROM incoming DEDUPLICATE ON SCHEMA quick_key INHERIT seq MAX TIME 1h
        PARAMETRIZED BY by_tenant TO outgoing INHERIT ALL FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA remembered_key (seq I64);
      CREATE DEDUPLICATOR remembered FROM incoming DEDUPLICATE ON SCHEMA remembered_key INHERIT seq MAX TIME 1h
        PARAMETRIZED BY by_tenant TO outgoing INHERIT ALL FLUSH IMMEDIATE;
      CREATE PLACEMENT quickest FOR quick REQUIRE NODES WHERE node.name = 'node-1';
      CREATE PLACEMENT slowest FOR remembered REQUIRE NODES WHERE node.name = '<held_owner>';
      START;
      """
    And http payload is posted to node "node-1" with host "describe-move-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":1}
      """
    Given client "reader" is connected to node "node-1"
    Then within "30s" client "reader" sees deduplicator "quick" hold 1 rows
    And within "30s" client "reader" sees deduplicator "remembered" hold 1 rows
    When these Plexus commands are executed on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;
      """
    Then within "30s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" reports these moves, whatever their owners
      """
      keys pending: 2
      """
    Given node "<held_owner>" has its holdings answer for parametrizer "by_tenant" held
    When client "reader" runs this DESCRIBE in the background
      """
      DESCRIBE PARAMETRIZER by_tenant;
      """
    Then node "<held_owner>" reaches the holdings answer hold for parametrizer "by_tenant"
    And within "30s" the background DESCRIBE has streamed these lines
      """
      parametrizer: by_tenant
      previous partitions: 4
      """
    And within "30s" the background DESCRIBE has streamed <ready_units> lines starting with "deduplicator quick partition "
    And the background DESCRIBE has streamed no line starting with "deduplicator remembered partition "
    And the background DESCRIBE has streamed no line starting with "keys pending:"
    When node "<held_owner>" has its holdings answer hold released for parametrizer "by_tenant"
    Then within "30s" the background DESCRIBE has streamed these lines
      """
      keys pending: 2
      keys claimed: 1
      """
    And the background DESCRIBE has streamed node "node-1" in at least <min_groups> progress groups of at most 15 units, covering at least <min_units> units
    And within "30s" the background DESCRIBE completes with every unit in order
      """
      keys pending: 2
      keys claimed: 1
      deduplicator quick partition 0: owner=node-1 held=0 claiming=0 waiting=0 claimed=0
      deduplicator quick partition 1: owner=node-1 held=1 claiming=0 waiting=0 claimed=0
      deduplicator remembered partition 0: owner=<held_owner> held=0 claiming=0 waiting=0 claimed=0
      deduplicator remembered partition 1: owner=<held_owner> held=1 claiming=0 waiting=0 claimed=0
      """
    Given node "<held_owner>" has its holdings answer for parametrizer "by_tenant" held
    When client "reader" runs this DESCRIBE in the background
      """
      DESCRIBE PARAMETRIZER by_tenant;
      """
    Then node "<held_owner>" reaches the holdings answer hold for parametrizer "by_tenant"
    When the background DESCRIBE is interrupted
    Then within "10s" the background DESCRIBE ends as cancelled with nothing changed
    And within "10s" client "reader" completes these Plexus statements
      """
      DESCRIBE RELAY incoming;
      """
    When node "<held_owner>" has its holdings answer hold released for parametrizer "by_tenant"

    Examples:
      | cluster_size | held_owner | ready_units | min_groups | min_units |
      | 1            | node-1     | 0           | 2          | 24        |
      | 3            | node-2     | 8           | 1          | 8         |

  Scenario Outline: A <kind> lists the holder before its claim and the claimant after forget, and is not ready while the key is handed over, as <before> partitions become <after> on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event (tenant STRING, seq I64);
      CREATE SCHEMA partition_read_key (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (tenant string, seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS <before> MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY outgoing SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge inspect-move-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR events FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      <definition>
      START;
      """
    And http payload is posted to node "node-1" with host "inspect-move-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":1}
      """
    And http payload is posted to node "node-1" with host "inspect-move-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"eta","seq":10}
      """
    Given client "reader" is connected to node "node-1"
    Then within "30s" client "reader" sees <kind> "remembered" hold 2 rows
    And the last processor state lists the moving branch under partition <holder>
    Given the <kind> key claim is paused before install and before forget
    When these Plexus commands are executed on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS <after>;
      """
    And http payload is posted to node "node-1" with host "inspect-move-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":2}
      """
    Then the <kind> key claim reaches the install pause
    And within "30s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" reports these moves, whatever their owners
      """
      keys pending: 2
      keys claimed: 1
      <model> remembered partition <holder>: held=1 claiming=0 waiting=0 claimed=0
      <model> remembered partition <claimant>: held=0 claiming=1 waiting=1 claimed=0
      """
    # The holder released the key to its claimant and no longer answers for it, and the claimant
    # does not answer for it before it installs it, so a read of every branch waits.
    And within "30s" client "reader" finds the <kind> "remembered" read refused with "not_ready"
    And the typed inspection refuses the read with "not_ready"
    When the <kind> key claim's install pause is released
    Then the <kind> key claim reaches the forget pause
    And within "30s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" reports these moves, whatever their owners
      """
      keys pending: 1
      keys claimed: 2
      <model> remembered partition <holder>: held=1 claiming=0 waiting=0 claimed=0
      <model> remembered partition <claimant>: held=0 claiming=0 waiting=0 claimed=1
      """
    # The holder keeps the released key until the claimant tells it to forget the key, so a read
    # of every branch still waits.
    And within "30s" client "reader" finds the <kind> "remembered" read refused with "not_ready"
    When the <kind> key claim's forget pause is released
    Then within "30s" client "reader" sees <kind> "remembered" hold 3 rows
    And the last processor state lists the moving branch under partition <claimant>
    And the last processor state preserves both tenants' input values
    And client "reader" reads <kind> "remembered" state one row per page with unchanged complete counts

    Examples:
      | cluster_size | kind         | model            | before | after | holder | claimant | definition                                                                                                                                                                                                        |
      | 1            | deduplicator | deduplicator     | 4      | 8     | 1      | 5        | CREATE DEDUPLICATOR remembered FROM incoming DEDUPLICATE ON SCHEMA partition_read_key INHERIT seq MAX TIME 1h PARAMETRIZED BY by_tenant TO outgoing INHERIT ALL FLUSH IMMEDIATE;                                  |
      | 3            | deduplicator | deduplicator     | 4      | 8     | 1      | 5        | CREATE DEDUPLICATOR remembered FROM incoming DEDUPLICATE ON SCHEMA partition_read_key INHERIT seq MAX TIME 1h PARAMETRIZED BY by_tenant TO outgoing INHERIT ALL FLUSH IMMEDIATE;                                  |
      | 1            | window       | window_processor | 4      | 8     | 1      | 5        | CREATE WINDOW PROCESSOR remembered FROM incoming WIDTH 10 MESSAGES 1h DURATION STEP 10 MESSAGES MAX STATE SIZE 1MiB PARAMETRIZED BY by_tenant TO outgoing SET tenant = FIRST(input.tenant), seq = SUM(input.seq); |
      | 3            | window       | window_processor | 4      | 8     | 1      | 5        | CREATE WINDOW PROCESSOR remembered FROM incoming WIDTH 10 MESSAGES 1h DURATION STEP 10 MESSAGES MAX STATE SIZE 1MiB PARAMETRIZED BY by_tenant TO outgoing SET tenant = FIRST(input.tenant), seq = SUM(input.seq); |
      | 1            | deduplicator | deduplicator     | 8      | 4     | 5      | 1        | CREATE DEDUPLICATOR remembered FROM incoming DEDUPLICATE ON SCHEMA partition_read_key INHERIT seq MAX TIME 1h PARAMETRIZED BY by_tenant TO outgoing INHERIT ALL FLUSH IMMEDIATE;                                  |
      | 3            | deduplicator | deduplicator     | 8      | 4     | 5      | 1        | CREATE DEDUPLICATOR remembered FROM incoming DEDUPLICATE ON SCHEMA partition_read_key INHERIT seq MAX TIME 1h PARAMETRIZED BY by_tenant TO outgoing INHERIT ALL FLUSH IMMEDIATE;                                  |
      | 1            | window       | window_processor | 8      | 4     | 5      | 1        | CREATE WINDOW PROCESSOR remembered FROM incoming WIDTH 10 MESSAGES 1h DURATION STEP 10 MESSAGES MAX STATE SIZE 1MiB PARAMETRIZED BY by_tenant TO outgoing SET tenant = FIRST(input.tenant), seq = SUM(input.seq); |
      | 3            | window       | window_processor | 8      | 4     | 5      | 1        | CREATE WINDOW PROCESSOR remembered FROM incoming WIDTH 10 MESSAGES 1h DURATION STEP 10 MESSAGES MAX STATE SIZE 1MiB PARAMETRIZED BY by_tenant TO outgoing SET tenant = FIRST(input.tenant), seq = SUM(input.seq); |

  Scenario Outline: A read of a moving window waits for <memory> memory while it holds no bulk memory on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    # The read waits for as long as the scenario holds the memory it needs, so its own deadline
    # ends none of the waits below.
    And node-1 starts with state-inspection-read-timeout = 10m
    And node-2 starts with state-inspection-read-timeout = 10m
    And node-3 starts with state-inspection-read-timeout = 10m
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event (tenant STRING, seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (tenant string, seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY outgoing SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge inspect-wait-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR events FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR remembered FROM incoming
        WIDTH 10 MESSAGES 1h DURATION STEP 10 MESSAGES MAX STATE SIZE 1MiB
        PARAMETRIZED BY by_tenant
        TO outgoing SET tenant = FIRST(input.tenant), seq = SUM(input.seq);
      START;
      """
    And http payload is posted to node "node-1" with host "inspect-wait-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":1}
      """
    And http payload is posted to node "node-1" with host "inspect-wait-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"eta","seq":10}
      """
    Given client "writer" is connected to node "node-1"
    Then within "30s" client "writer" sees window "remembered" hold 2 rows
    When these Plexus commands are executed on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;
      """
    And the cluster is restarted
    # A key that does not reappear stays in the partition that holds it, so the change stays open,
    # and every read first asks each partition for the stamp of its moves. A restarted owner publishes
    # the checkpoint of each window, sealed as it was stored, until the branch's next batch, and
    # opens it for every read, in restore metadata and state-read memory.
    Then within "60s" a client of every node sees window "remembered" hold 2 rows
    And the last processor state lists the moving branch under partition 1
    And the last state page reports private bytes and shared input
    # The scenario stands for an operation that holds the node's <memory> memory and needs its whole
    # bulk memory to finish. The read waits for <memory> memory meanwhile. It must hold no bulk
    # memory while it waits, or neither of the two could go on before the read's deadline.
    When inspection client "reader" connects to the owner of partition 1 of the last read
    And <memory> memory on the reading node keeps only "1" bytes free
    And client "reader" begins executing these Plexus commands in the background
      """
      SHOW WINDOW PROCESSOR remembered STATE rows FORMAT JSON;
      """
    Then within "60s" a charge waits for <memory> memory on the reading node
    And within "30s" the reading node grants its whole bulk memory
    And the background Plexus execution is still running after "100ms"
    When <memory> memory on the reading node is released
    Then within "60s" the background Plexus execution reaches a successful outcome
    And within "30s" client "reader" sees window "remembered" hold 2 rows
    And the last processor state lists the moving branch under partition 1

    Examples:
      | cluster_size | memory           |
      | 1            | state-read       |
      | 3            | state-read       |
      | 1            | restore-metadata |
      | 3            | restore-metadata |
