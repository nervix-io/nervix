@held_memory
Feature: A node counts the batches its graphs hold and shows the total
  Every batch a graph holds on a node counts in that node's held memory from the moment the node
  takes it until the node lets it go, whether it moves or waits. The total counts a buffer that
  several batches share once. Each line of the breakdown shows what holders of one kind hold now:
  a batch two kinds hold counts in both lines, so the lines need not add up to the total.
  DESCRIBE CLUSTER, SHOW NODES and the node's metrics show it, and the node that answers asks every
  live node for its figures. Nothing waits on these figures and no limit applies to them.

  The batch below carries 8 ids of 4096 bytes each, 32 KiB, beside an amount and a tenant per row.
  A line counts the bytes the batch's columns carry, so the relay's line lies between 32 KiB and
  36 KiB. The total counts the memory those columns were allocated in, which Arrow rounds up and
  a builder may have grown to twice what it holds, so the total lies between 32 KiB and 72 KiB.
  A node that holds nothing of the batch holds less than 4 KiB.

  Scenario Outline: A relay holding a batch shows it in its node's held memory on a <cluster_size> node cluster
    Given the production sticky scheduler is configured
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA incoming (id STRING, amount I64, tenant STRING);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER tenants SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY records SCHEMA incoming PARAMETRIZED BY tenants;
      CREATE CLIENT PRODUCER INGESTOR input
        FROM SCHEMA incoming MODE ACK SEQUENTIAL ACK TIMEOUT 1m
          RETRY POLICY BACKOFF 100ms MAX 1s ON QUIESCE SUSPEND TIMESTAMP NOW
        TO records INHERIT ALL PARAMETRIZED BY tenants SET tenant = message.tenant
          FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE CLIENT CONSUMER EMITTER output FROM records
        TO SCHEMA incoming MODE ACK SEQUENTIAL ACK TIMEOUT 1m
          RETRY POLICY BACKOFF 100ms MAX 1s
        INHERIT ALL BATCH MAX MESSAGES 16 MAX SIZE 1MiB FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      RELOCATE INGESTOR input ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY records ONTO NODE <relay_node> IGNORE PREFERENCES;
      RELOCATE EMITTER output ONTO NODE <emitter_node> IGNORE PREFERENCES;
      """
    Given client "app" is connected to node "<emitter_node>"
    When client "app" opens consumer "output" on emitter "output" expecting fields "id STRING, amount I64, tenant STRING"
    And client "app" opens producer "input" on ingestor "input" expecting fields "id STRING, amount I64, tenant STRING"
    Given relay owner fan-out for domain "{{domain}}" is paused before dispatch
    When producer "input" submits 8 interleaved rows with 4096-byte ids as batch "held"
    Then the relay owner fan-out pause for domain "{{domain}}" is reached
    And node "<relay_node>" eventually reports held memory "relays" between 32768 and 36864 bytes
    And node "<relay_node>" eventually reports held memory "total" between 32768 and 73728 bytes
    And node "node-1" eventually describes node "<relay_node>" holding "relays" between 32768 and 36864 bytes
    And node "node-1" eventually describes node "<relay_node>" holding "total" between 32768 and 73728 bytes
    And node "node-1" eventually shows node "<relay_node>" holding "relays" between 32768 and 36864 bytes
    And node "node-1" eventually shows node "<relay_node>" holding "total" between 32768 and 73728 bytes
    And node "node-1" eventually describes every node but "<relay_node>" holding "total" between 0 and 4095 bytes
    And node "node-1" eventually shows every node but "<relay_node>" holding "total" between 0 and 4095 bytes
    When the relay owner fan-out pause for domain "{{domain}}" is released
    Then consumer "output" receives 8 interleaved rows with 4096-byte ids exactly once and acknowledges them
    And batch "held" completes
    And node "<relay_node>" eventually reports held memory "relays" between 0 and 0 bytes
    And node "<relay_node>" eventually reports held memory "total" between 0 and 4095 bytes
    When these Plexus commands are executed on the leader node
      """
      STOP;
      """
    Then every node eventually reports held memory "total" between 0 and 0 bytes
    And node "node-1" eventually describes every node holding "total" between 0 and 0 bytes
    And node "node-1" eventually shows every node holding "total" between 0 and 0 bytes

    Examples:
      | cluster_size | relay_node | emitter_node |
      | 1            | node-1     | node-1       |
      | 3            | node-2     | node-3       |
