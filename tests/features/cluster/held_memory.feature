@held_memory
Feature: A node counts the batches its graphs hold and shows the total
  Every batch a graph holds on a node counts in that node's held memory from the moment the node
  takes it until the node lets it go, whether it moves or waits. The total counts a buffer that
  several batches share once. Each line of the breakdown shows what holders of one kind hold now:
  a batch two kinds hold counts in both lines, so the lines need not add up to the total.
  DESCRIBE CLUSTER, SHOW NODES and the node's metrics show it, and the node that answers asks every
  live node for its figures. Nothing waits on these figures and no limit applies to them.

  The batch below carries 8 ids of 4096 bytes each, 32 KiB, beside an amount and a tenant per row,
  and its rows alternate between two tenant values, so two branches hold them. A line counts the
  bytes the batch's columns carry, so the relay's line lies between 32 KiB and 36 KiB. The total
  counts the memory those columns were allocated in, which Arrow rounds up and a builder may have
  grown to twice what it holds, so the relay's share of the total lies between 32 KiB and 72 KiB.
  Once the domain stops, a node that received deliveries still keeps a relay channel watermark for
  each channel until its retention passes, so each total returns to what those watermarks hold.

  A client producer sends the batch encoded, 32 KiB to 36 KiB, under a credit of exactly that size.
  The credit's memory counts in the ingest line and the total of the node serving the producer from
  the moment that node holds it until the batch completes, and so does the share of the node that
  runs the producer's ingestor when the two are different nodes. Until the application settles a
  client consumer's delivery, the emitter keeps the delivery and the records it was prepared from,
  and the emitters line of the emitter's node counts each of them once. Live parametrized branches
  count their retained runtime bookkeeping and per-branch metric series in the branches line and
  the total until their branches end or the domain stops.

  Scenario Outline: Every node holding a client's batch shows it in its held memory until the batch completes on a <cluster_size> node cluster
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
          FLUSH IMMEDIATE;
      CREATE CLIENT CONSUMER EMITTER output FROM records
        TO SCHEMA incoming MODE ACK SEQUENTIAL ACK TIMEOUT 1m
          RETRY POLICY BACKOFF 100ms MAX 1s
        INHERIT ALL BATCH MAX MESSAGES 16 MAX SIZE 1MiB
        FLUSH EACH 1h MAX BATCH SIZE 32KiB;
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
    And node "<relay_node>" eventually reports held memory "total" between <relay_total_low> and <relay_total_high> bytes
    And node "<emitter_node>" eventually reports held memory "ingest" between 32768 and 36864 bytes
    And node "node-1" eventually reports held memory "ingest" between 32768 and 36864 bytes
    And node "node-1" eventually describes node "<relay_node>" holding "relays" between 32768 and 36864 bytes
    And node "node-1" eventually describes node "<relay_node>" holding "total" between <relay_total_low> and <relay_total_high> bytes
    And node "node-1" eventually describes node "<emitter_node>" holding "ingest" between 32768 and 36864 bytes
    And node "node-1" eventually shows node "<relay_node>" holding "relays" between 32768 and 36864 bytes
    And node "node-1" eventually shows node "<relay_node>" holding "total" between <relay_total_low> and <relay_total_high> bytes
    And node "node-1" eventually shows node "<emitter_node>" holding "ingest" between 32768 and 36864 bytes
    And node "node-1" eventually describes every node but "<relay_node>" holding "total" between 32768 and 49152 bytes
    And node "node-1" eventually shows every node but "<relay_node>" holding "total" between 32768 and 49152 bytes
    When the relay owner fan-out pause for domain "{{domain}}" is released
    Then within "30s" node "<emitter_node>" observability metric "nervix_client_emitter_retained_batches" with labels eventually equals 2
      """
      domain="{{domain}}"
      emitter="output"
      """
    And node "<emitter_node>" eventually reports held memory "emitters" between 65536 and 73727 bytes
    And node "<emitter_node>" keeps reporting held memory "emitters" between 65536 and 73727 bytes for "2s"
    And consumer "output" receives 8 interleaved rows with 4096-byte ids exactly once and acknowledges them
    And batch "held" completes
    And every node eventually reports held memory "ingest" between 0 and 0 bytes
    And every node eventually reports held memory "emitters" between 0 and 0 bytes
    And node "<relay_node>" eventually reports held memory "relays" between 0 and 0 bytes
    And node "<relay_node>" eventually reports held memory "total" between 1 and <idle_total_high> bytes
    When these Plexus commands are executed on the leader node
      """
      STOP;
      """
    Then every node eventually reports held memory "branches" between 0 and 0 bytes
    And every node eventually holds nothing in its total but the relay channel watermarks it retains
    And node "node-1" eventually describes every node holding nothing in its total but the relay channel watermarks it retains
    And node "node-1" eventually shows every node holding nothing in its total but the relay channel watermarks it retains

    # On one node, that node also serves the producer and runs its ingestor, so it holds the
    # producer's one credit beside the relay's batch. On three, the producer is served by node-3 and
    # forwarded to node-1, which each hold their share of its credit, and node-2 holds the batch.
    #
    # The relay can hand on the branches separately in either layout. Each branch carries about
    # 16 KiB of records. The emitter's 32 KiB size boundary is reached once both arrive, and its
    # one-hour interval leaves time for the size boundary to trigger the flush. That flush
    # prepares one delivery per branch. The two deliveries and their records count for about
    # 64 KiB together, and counting either delivery twice would exceed the expected range.
    Examples:
      | cluster_size | relay_node | emitter_node | relay_total_low | relay_total_high | idle_total_high |
      | 1            | node-1     | node-1       | 65536           | 114688           | 16384           |
      | 3            | node-2     | node-3       | 32768           | 77824            | 8192            |

  Scenario: Many idle customer branches stay small and show their cost in the node's held memory until the domain stops
    Given the production sticky scheduler is configured
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a 1 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA incoming (id STRING, amount I64, tenant STRING);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER tenants SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY raw_orders SCHEMA incoming PARAMETRIZED BY tenants;
      CREATE RELAY routed_orders SCHEMA incoming PARAMETRIZED BY tenants;
      CREATE CLIENT PRODUCER INGESTOR input
        FROM SCHEMA incoming MODE ACK SEQUENTIAL ACK TIMEOUT 1m
          RETRY POLICY BACKOFF 100ms MAX 1s ON QUIESCE SUSPEND TIMESTAMP NOW
        TO raw_orders INHERIT ALL PARAMETRIZED BY tenants SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE JUNCTION route_orders
        FROM raw_orders
        ATTACHED
        PARAMETRIZED BY tenants
        TO routed_orders INHERIT ALL FLUSH IMMEDIATE;
      CREATE CLIENT CONSUMER EMITTER output FROM routed_orders
        TO SCHEMA incoming MODE ACK SEQUENTIAL ACK TIMEOUT 1m
          RETRY POLICY BACKOFF 100ms MAX 1s
        INHERIT ALL BATCH MAX MESSAGES 64 MAX SIZE 1MiB
        FLUSH IMMEDIATE;
      START;
      """
    Given client "app" is connected to node "node-1"
    When client "app" opens consumer "output" on emitter "output" expecting fields "id STRING, amount I64, tenant STRING"
    And client "app" opens producer "input" on ingestor "input" expecting fields "id STRING, amount I64, tenant STRING"
    And producer "input" submits 200 rows for 200 distinct branches as batch "customers"
    Then consumer "output" receives 200 rows across 200 distinct branches exactly once and acknowledges them
    And batch "customers" completes
    And every node eventually reports held memory "ingest" between 0 and 0 bytes
    And every node eventually reports held memory "buffers" between 0 and 0 bytes
    And every node eventually reports held memory "relays" between 0 and 0 bytes
    And every node eventually reports held memory "emitters" between 0 and 0 bytes
    And node "node-1" eventually reports held memory "branches" between 1000000 and 8388608 bytes
    And node "node-1" eventually reports held memory "total" between 1000000 and 8388608 bytes
    And node "node-1" eventually describes node "node-1" holding "branches" between 1000000 and 8388608 bytes
    And node "node-1" eventually describes node "node-1" holding "total" between 1000000 and 8388608 bytes
    And node "node-1" eventually shows node "node-1" holding "branches" between 1000000 and 8388608 bytes
    And node "node-1" eventually shows node "node-1" holding "total" between 1000000 and 8388608 bytes
    When these Plexus commands are executed on the leader node
      """
      STOP;
      """
    Then every node eventually reports held memory "branches" between 0 and 0 bytes
    And every node eventually reports held memory "total" between 0 and 0 bytes
    And node "node-1" eventually describes every node holding "branches" between 0 and 0 bytes
    And node "node-1" eventually describes every node holding "total" between 0 and 0 bytes
    And node "node-1" eventually shows every node holding "branches" between 0 and 0 bytes
    And node "node-1" eventually shows every node holding "total" between 0 and 0 bytes
