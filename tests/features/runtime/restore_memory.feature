Feature: Saved state restores without waiting for memory its own restores hold
  A node reads saved state back through a bounded pool of memory, and a restore that finds the pool
  full waits for room. It takes all the room it needs at once, while it holds none, or gives back
  what it has before it waits for more. So any number of restores beside each other end in a pool
  that holds each of them alone, and a relay split into several parts starts however much its parts
  need together.

  # Reopening a saved relay renders each branch key again. The quoted and escaped key text must
  # remain the same when the opening reserves its temporary conversion memory.
  Scenario: A saved relay reopens an escaped two-field branch key within the default memory pools
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 1 node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA reading ( tenant STRING, site STRING, value I64 );
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT ( tenant string, site string, value integer );
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE SCHEMA branch_key ( tenant STRING, site STRING );
      CREATE PARAMETRIZER by_site SCHEMA branch_key TTL 30m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_site
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE VHOST edge key-restore-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TO readings INHERIT ALL PARAMETRIZED BY by_site
          SET tenant = message.tenant, site = message.site
        FLUSH IMMEDIATE;
      START;
      """
    Then node "node-1" eventually accepts http traffic for host "key-restore-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","site":"north\"west","value":1}
      """
    And within "60s" node "node-1" eventually reports materialized state for relay "readings" containing
      """
      {"branch":{"site":"north\"west","tenant":"acme"},"fields":{"tenant":"acme","site":"north\"west","value":1}}
      """
    When the cluster is restarted
    Then within "90s" node "node-1" eventually reports materialized state for relay "readings" containing
      """
      {"branch":{"site":"north\"west","tenant":"acme"},"fields":{"tenant":"acme","site":"north\"west","value":1}}
      """
    And node "node-1" eventually accepts http traffic for host "key-restore-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","site":"north\"west","value":2}
      """
    And within "60s" node "node-1" eventually reports materialized state for relay "readings" containing
      """
      {"branch":{"site":"north\"west","tenant":"acme"},"fields":{"tenant":"acme","site":"north\"west","value":2}}
      """

  # Three processors keep the same rows, one window per tenant, and each reopens its windows one after
  # another. Their restores wait behind a full quiesce memory class once they are released, so all three
  # ask for room together, in room for one window only.
  Scenario Outline: Window processors that restart beside each other keep every window in room for one of them on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And a repeated text placeholder "reading_note" of 65536 bytes is prepared
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA reading ( tenant STRING, value I64, note STRING );
      CREATE SCHEMA reading_summary ( tenant STRING, source STRING, samples I64, total I64 );
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT ( tenant string, value integer, note string );
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 30m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE RELAY summaries SCHEMA reading_summary PARAMETRIZED BY by_tenant;
      CREATE VHOST edge window-room-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TO readings INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR first_windows FROM readings
        WIDTH 3 MESSAGES STEP 1 MESSAGES PARAMETRIZED BY by_tenant
        TO summaries SET tenant = FIRST(input.tenant), source = 'first',
          samples = COUNT(input.value), total = SUM(input.value);
      CREATE WINDOW PROCESSOR second_windows FROM readings
        WIDTH 3 MESSAGES STEP 1 MESSAGES PARAMETRIZED BY by_tenant
        TO summaries SET tenant = FIRST(input.tenant), source = 'second',
          samples = COUNT(input.value), total = SUM(input.value);
      CREATE WINDOW PROCESSOR third_windows FROM readings
        WIDTH 3 MESSAGES STEP 1 MESSAGES PARAMETRIZED BY by_tenant
        TO summaries SET tenant = FIRST(input.tenant), source = 'third',
          samples = COUNT(input.value), total = SUM(input.value);
      START;
      RELOCATE WINDOW PROCESSOR first_windows ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE WINDOW PROCESSOR second_windows ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE WINDOW PROCESSOR third_windows ONTO NODE node-1 IGNORE PREFERENCES;
      CREATE SUBSCRIPTION results TO summaries;
      """
    Then node "node-1" eventually accepts http traffic for host "window-room-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","value":1,"note":"{{reading_note}}"}
      """
    When http payload is posted to node "node-1" with host "window-room-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","value":10,"note":"{{reading_note}}"}
      """
    And http payload is posted to node "node-1" with host "window-room-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","value":2,"note":"{{reading_note}}"}
      """
    And http payload is posted to node "node-1" with host "window-room-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","value":20,"note":"{{reading_note}}"}
      """
    And http payload is posted to node "node-1" with host "window-room-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","value":3,"note":"{{reading_note}}"}
      """
    And http payload is posted to node "node-1" with host "window-room-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","value":30,"note":"{{reading_note}}"}
      """
    Then within "60s" the relay subscription receives payloads containing all fragments
      """
      "tenant":"acme" | "source":"first" | "samples":3 | "total":6
      "tenant":"acme" | "source":"second" | "samples":3 | "total":6
      "tenant":"acme" | "source":"third" | "samples":3 | "total":6
      "tenant":"beta" | "source":"first" | "samples":3 | "total":60
      "tenant":"beta" | "source":"second" | "samples":3 | "total":60
      "tenant":"beta" | "source":"third" | "samples":3 | "total":60
      """
    When the next branch restore of window processor "first_windows" is held
    And the next branch restore of window processor "second_windows" is held
    And the next branch restore of window processor "third_windows" is held
    And the cluster is restarted
    Then within "60s" the branch restore of window processor "first_windows" reaches its hold
    And within "60s" the branch restore of window processor "second_windows" reaches its hold
    And within "60s" the branch restore of window processor "third_windows" reaches its hold
    # A window of two 64 KiB rows reopens in more than 256 KiB, so this room holds one and not two.
    When state-read memory on node "node-1" keeps only "400000" bytes free
    And quiesce memory on node "node-1" keeps only "1" bytes free
    And the held branch restore of window processor "first_windows" is released
    And the held branch restore of window processor "second_windows" is released
    And the held branch restore of window processor "third_windows" is released
    Then within "60s" a charge waits for quiesce memory on node "node-1"
    When quiesce memory on every node is released
    Then node "node-1" eventually observes a stable leader
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION restarted_results TO summaries;
      """
    Then node "node-1" eventually accepts http traffic for host "window-room-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","value":4,"note":"{{reading_note}}"}
      """
    When http payload is posted to node "node-1" with host "window-room-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","value":40,"note":"{{reading_note}}"}
      """
    Then within "60s" the relay subscription receives payloads containing all fragments
      """
      "tenant":"acme" | "source":"first" | "samples":3 | "total":9
      "tenant":"acme" | "source":"second" | "samples":3 | "total":9
      "tenant":"acme" | "source":"third" | "samples":3 | "total":9
      "tenant":"beta" | "source":"first" | "samples":3 | "total":90
      "tenant":"beta" | "source":"second" | "samples":3 | "total":90
      "tenant":"beta" | "source":"third" | "samples":3 | "total":90
      """
    # Nothing the restores took stays charged once the windows run.
    When state-read memory on node "node-1" is released
    Then within "60s" node "node-1" grants its whole state-read memory

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A window keeps its rows and the values its aggregates read, here the last two readings' 64 KiB
  # notes twice, and restores both parts as one charge. Each part reopens in about 135 KB, its section's
  # bytes and what decodes from them, and the whole window in more than 260000 bytes. The 200000-byte pool
  # of the first restart holds the startup preflight's pair of 80 KiB relay operations and either part,
  # never both. No wait could help, so the restore is refused at once, again at each attempt, until the
  # node starts with more room.
  Scenario Outline: A window larger than its node's pool is refused once and continues once a restart gives the pool room for it on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And a repeated text placeholder "reading_note" of 65536 bytes is prepared
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA reading ( tenant STRING, value I64, note STRING );
      CREATE SCHEMA reading_summary ( tenant STRING, samples I64, total I64 );
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT ( tenant string, value integer, note string );
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 30m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE RELAY summaries SCHEMA reading_summary PARAMETRIZED BY by_tenant;
      CREATE VHOST edge window-refused-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TO readings INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR reading_windows FROM readings
        WIDTH 3 MESSAGES STEP 1 MESSAGES PARAMETRIZED BY by_tenant
        TO summaries SET tenant = FIRST(input.tenant),
          samples = COUNT(input.note), total = SUM(input.value);
      START;
      RELOCATE WINDOW PROCESSOR reading_windows ONTO NODE node-1 IGNORE PREFERENCES;
      CREATE SUBSCRIPTION results TO summaries;
      """
    Then node "node-1" eventually accepts http traffic for host "window-refused-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","value":1,"note":"{{reading_note}}"}
      """
    When http payload is posted to node "node-1" with host "window-refused-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","value":2,"note":"{{reading_note}}"}
      """
    And http payload is posted to node "node-1" with host "window-refused-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","value":3,"note":"{{reading_note}}"}
      """
    Then within "60s" the relay subscription receives payloads containing all fragments
      """
      "tenant":"acme" | "samples":3 | "total":6
      """
    Given node-1 starts with execution-relay-encoded-bytes = 32KiB
    And node-1 starts with execution-relay-decoded-bytes = 32KiB
    And node-1 starts with execution-relay-scratch-bytes = 16KiB
    And node-1 starts with execution-state-read-memory-bytes = 200000
    When the cluster is restarted
    # The refusal fails the same way however often the restore is tried, so it is not tried again.
    Then within "60s" node "node-1" observability metric "nervix_execution_memory_rejections_total" with labels eventually reaches at least 1
      """
      class="state_read"
      """
    And within "60s" node "node-1" observability metric "nervix_execution_memory_reserved_bytes" with labels eventually equals 0
      """
      class="state_read"
      """
    Given node-1 starts with execution-relay-encoded-bytes = 4MiB
    And node-1 starts with execution-relay-decoded-bytes = 4MiB
    And node-1 starts with execution-relay-scratch-bytes = 2MiB
    And node-1 starts with execution-state-read-memory-bytes = 64MiB
    When the cluster is restarted
    Then node "node-1" eventually observes a stable leader
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION restarted_results TO summaries;
      """
    Then node "node-1" eventually accepts http traffic for host "window-refused-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","value":4,"note":"{{reading_note}}"}
      """
    And within "60s" the relay subscription receives payloads containing all fragments
      """
      "tenant":"acme" | "samples":3 | "total":9
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # With PARTITIONS 4, eta and theta land in partition 0, beta and gamma in 1, lambda and rho in 2, acme
  # and delta in 3. Each partition's two 64 KiB rows reopen in more than 256 KiB, so node-1's pool holds
  # each partition alone and not all four.
  Scenario Outline: A relay whose partitions together outgrow a node's pool restarts with every row on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And node-1 starts with execution-relay-encoded-bytes = 128KiB
    And node-1 starts with execution-relay-decoded-bytes = 128KiB
    And node-1 starts with execution-relay-scratch-bytes = 64KiB
    And node-1 starts with execution-state-read-memory-bytes = 640KiB
    And a <cluster_size> node nervix cluster is started
    And a repeated text placeholder "purchase_note" of 65536 bytes is prepared
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA purchase ( tenant STRING, amount I64, note STRING );
      CREATE WIRE JSON SCHEMA purchase_wire MODE STRICT ( tenant string, amount integer, note string );
      CREATE WIRE JSON CODEC purchase_codec FROM WIRE SCHEMA purchase_wire TO SCHEMA purchase;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 30m PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY latest_purchases SCHEMA purchase PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE VHOST edge relay-room-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/purchases';
      CREATE HTTP ENDPOINT INGESTOR purchase_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING purchase_codec
        TO latest_purchases INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      START;
      RELOCATE RELAY latest_purchases ONTO NODE node-1 IGNORE PREFERENCES;
      """
    Then node "node-1" eventually accepts http traffic for host "relay-room-{{test_id}}.example.com" path "/purchases"
      """
      {"tenant":"eta","amount":1,"note":"{{purchase_note}}"}
      """
    When http payload is posted to node "node-1" with host "relay-room-{{test_id}}.example.com" path "/purchases"
      """
      {"tenant":"theta","amount":2,"note":"{{purchase_note}}"}
      """
    And http payload is posted to node "node-1" with host "relay-room-{{test_id}}.example.com" path "/purchases"
      """
      {"tenant":"beta","amount":3,"note":"{{purchase_note}}"}
      """
    And http payload is posted to node "node-1" with host "relay-room-{{test_id}}.example.com" path "/purchases"
      """
      {"tenant":"gamma","amount":4,"note":"{{purchase_note}}"}
      """
    And http payload is posted to node "node-1" with host "relay-room-{{test_id}}.example.com" path "/purchases"
      """
      {"tenant":"lambda","amount":5,"note":"{{purchase_note}}"}
      """
    And http payload is posted to node "node-1" with host "relay-room-{{test_id}}.example.com" path "/purchases"
      """
      {"tenant":"rho","amount":6,"note":"{{purchase_note}}"}
      """
    And http payload is posted to node "node-1" with host "relay-room-{{test_id}}.example.com" path "/purchases"
      """
      {"tenant":"acme","amount":7,"note":"{{purchase_note}}"}
      """
    And http payload is posted to node "node-1" with host "relay-room-{{test_id}}.example.com" path "/purchases"
      """
      {"tenant":"delta","amount":8,"note":"{{purchase_note}}"}
      """
    Then within "60s" node "node-1" eventually reports materialized state for relay "latest_purchases" containing
      """
      {"branch":{"tenant":"eta"},"fields":{"tenant":"eta","amount":1},"field_prefixes":{"note":"aaaaaaaaaa"}}
      {"branch":{"tenant":"theta"},"fields":{"tenant":"theta","amount":2},"field_prefixes":{"note":"aaaaaaaaaa"}}
      {"branch":{"tenant":"beta"},"fields":{"tenant":"beta","amount":3},"field_prefixes":{"note":"aaaaaaaaaa"}}
      {"branch":{"tenant":"gamma"},"fields":{"tenant":"gamma","amount":4},"field_prefixes":{"note":"aaaaaaaaaa"}}
      {"branch":{"tenant":"lambda"},"fields":{"tenant":"lambda","amount":5},"field_prefixes":{"note":"aaaaaaaaaa"}}
      {"branch":{"tenant":"rho"},"fields":{"tenant":"rho","amount":6},"field_prefixes":{"note":"aaaaaaaaaa"}}
      {"branch":{"tenant":"acme"},"fields":{"tenant":"acme","amount":7},"field_prefixes":{"note":"aaaaaaaaaa"}}
      {"branch":{"tenant":"delta"},"fields":{"tenant":"delta","amount":8},"field_prefixes":{"note":"aaaaaaaaaa"}}
      """
    When the cluster is restarted
    Then within "90s" node "node-1" eventually reports materialized state for relay "latest_purchases" containing
      """
      {"branch":{"tenant":"eta"},"fields":{"tenant":"eta","amount":1},"field_prefixes":{"note":"aaaaaaaaaa"}}
      {"branch":{"tenant":"theta"},"fields":{"tenant":"theta","amount":2},"field_prefixes":{"note":"aaaaaaaaaa"}}
      {"branch":{"tenant":"beta"},"fields":{"tenant":"beta","amount":3},"field_prefixes":{"note":"aaaaaaaaaa"}}
      {"branch":{"tenant":"gamma"},"fields":{"tenant":"gamma","amount":4},"field_prefixes":{"note":"aaaaaaaaaa"}}
      {"branch":{"tenant":"lambda"},"fields":{"tenant":"lambda","amount":5},"field_prefixes":{"note":"aaaaaaaaaa"}}
      {"branch":{"tenant":"rho"},"fields":{"tenant":"rho","amount":6},"field_prefixes":{"note":"aaaaaaaaaa"}}
      {"branch":{"tenant":"acme"},"fields":{"tenant":"acme","amount":7},"field_prefixes":{"note":"aaaaaaaaaa"}}
      {"branch":{"tenant":"delta"},"fields":{"tenant":"delta","amount":8},"field_prefixes":{"note":"aaaaaaaaaa"}}
      """
    # The restarted relay takes new rows, and nothing its start restored in stays charged.
    Then node "node-1" eventually accepts http traffic for host "relay-room-{{test_id}}.example.com" path "/purchases"
      """
      {"tenant":"eta","amount":9,"note":"after"}
      """
    And within "60s" node "node-1" eventually reports materialized state for relay "latest_purchases" containing
      """
      {"branch":{"tenant":"eta"},"fields":{"tenant":"eta","amount":9,"note":"after"}}
      {"branch":{"tenant":"theta"},"fields":{"tenant":"theta","amount":2},"field_prefixes":{"note":"aaaaaaaaaa"}}
      """
    And within "60s" node "node-1" grants its whole state-read memory

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A node keeps the rows a relay's parts had while it ran them. A relay that moved away and back, over
  # a restart, starts from the rows it was moved with, not from those.
  Scenario: A relay that moves back to a node which restarted since starts from the rows it was moved with
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA purchase ( tenant STRING, amount I64, note STRING );
      CREATE WIRE JSON SCHEMA purchase_wire MODE STRICT ( tenant string, amount integer, note string );
      CREATE WIRE JSON CODEC purchase_codec FROM WIRE SCHEMA purchase_wire TO SCHEMA purchase;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 30m PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY latest_purchases SCHEMA purchase PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE VHOST edge moved-back-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/purchases';
      CREATE HTTP ENDPOINT INGESTOR purchase_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING purchase_codec
        TO latest_purchases INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      START;
      RELOCATE RELAY latest_purchases ONTO NODE node-1 IGNORE PREFERENCES;
      """
    Then node "node-1" eventually accepts http traffic for host "moved-back-{{test_id}}.example.com" path "/purchases"
      """
      {"tenant":"eta","amount":1,"note":"on node-1"}
      """
    When http payload is posted to node "node-1" with host "moved-back-{{test_id}}.example.com" path "/purchases"
      """
      {"tenant":"acme","amount":2,"note":"on node-1"}
      """
    Then within "60s" node "node-1" eventually reports materialized state for relay "latest_purchases" containing
      """
      {"branch":{"tenant":"eta"},"fields":{"tenant":"eta","amount":1,"note":"on node-1"}}
      {"branch":{"tenant":"acme"},"fields":{"tenant":"acme","amount":2,"note":"on node-1"}}
      """
    When these Plexus commands are executed on the leader node
      """
      RELOCATE RELAY latest_purchases ONTO NODE node-2 IGNORE PREFERENCES;
      """
    And http payload is posted to node "node-1" with host "moved-back-{{test_id}}.example.com" path "/purchases"
      """
      {"tenant":"eta","amount":11,"note":"on node-2"}
      """
    And http payload is posted to node "node-1" with host "moved-back-{{test_id}}.example.com" path "/purchases"
      """
      {"tenant":"acme","amount":12,"note":"on node-2"}
      """
    Then within "60s" node "node-2" eventually reports materialized state for relay "latest_purchases" containing
      """
      {"branch":{"tenant":"eta"},"fields":{"tenant":"eta","amount":11,"note":"on node-2"}}
      {"branch":{"tenant":"acme"},"fields":{"tenant":"acme","amount":12,"note":"on node-2"}}
      """
    When the cluster is restarted
    Then within "90s" node "node-2" eventually reports materialized state for relay "latest_purchases" containing
      """
      {"branch":{"tenant":"eta"},"fields":{"tenant":"eta","amount":11,"note":"on node-2"}}
      {"branch":{"tenant":"acme"},"fields":{"tenant":"acme","amount":12,"note":"on node-2"}}
      """
    When these Plexus commands are executed on the leader node
      """
      RELOCATE RELAY latest_purchases ONTO NODE node-1 IGNORE PREFERENCES;
      """
    Then within "60s" node "node-1" eventually reports materialized state for relay "latest_purchases" containing
      """
      {"branch":{"tenant":"eta"},"fields":{"tenant":"eta","amount":11,"note":"on node-2"}}
      {"branch":{"tenant":"acme"},"fields":{"tenant":"acme","amount":12,"note":"on node-2"}}
      """

  # One RELOCATE moves every partition in one change. Node-2's pool holds each partition alone and not
  # all four, so the move completes only if the partitions start one after another there.
  Scenario: A relay whose partitions together outgrow a node's pool moves to that node in one change
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And node-2 starts with execution-relay-encoded-bytes = 128KiB
    And node-2 starts with execution-relay-decoded-bytes = 128KiB
    And node-2 starts with execution-relay-scratch-bytes = 64KiB
    And node-2 starts with execution-state-read-memory-bytes = 640KiB
    And a 3 node nervix cluster is started
    And a repeated text placeholder "purchase_note" of 65536 bytes is prepared
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA purchase ( tenant STRING, amount I64, note STRING );
      CREATE WIRE JSON SCHEMA purchase_wire MODE STRICT ( tenant string, amount integer, note string );
      CREATE WIRE JSON CODEC purchase_codec FROM WIRE SCHEMA purchase_wire TO SCHEMA purchase;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 30m PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY latest_purchases SCHEMA purchase PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE VHOST edge moving-room-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/purchases';
      CREATE HTTP ENDPOINT INGESTOR purchase_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING purchase_codec
        TO latest_purchases INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      START;
      RELOCATE RELAY latest_purchases ONTO NODE node-1 IGNORE PREFERENCES;
      """
    Then node "node-1" eventually accepts http traffic for host "moving-room-{{test_id}}.example.com" path "/purchases"
      """
      {"tenant":"eta","amount":1,"note":"{{purchase_note}}"}
      """
    When http payload is posted to node "node-1" with host "moving-room-{{test_id}}.example.com" path "/purchases"
      """
      {"tenant":"theta","amount":2,"note":"{{purchase_note}}"}
      """
    And http payload is posted to node "node-1" with host "moving-room-{{test_id}}.example.com" path "/purchases"
      """
      {"tenant":"beta","amount":3,"note":"{{purchase_note}}"}
      """
    And http payload is posted to node "node-1" with host "moving-room-{{test_id}}.example.com" path "/purchases"
      """
      {"tenant":"gamma","amount":4,"note":"{{purchase_note}}"}
      """
    And http payload is posted to node "node-1" with host "moving-room-{{test_id}}.example.com" path "/purchases"
      """
      {"tenant":"lambda","amount":5,"note":"{{purchase_note}}"}
      """
    And http payload is posted to node "node-1" with host "moving-room-{{test_id}}.example.com" path "/purchases"
      """
      {"tenant":"rho","amount":6,"note":"{{purchase_note}}"}
      """
    And http payload is posted to node "node-1" with host "moving-room-{{test_id}}.example.com" path "/purchases"
      """
      {"tenant":"acme","amount":7,"note":"{{purchase_note}}"}
      """
    And http payload is posted to node "node-1" with host "moving-room-{{test_id}}.example.com" path "/purchases"
      """
      {"tenant":"delta","amount":8,"note":"{{purchase_note}}"}
      """
    Then within "60s" node "node-1" eventually reports materialized state for relay "latest_purchases" containing
      """
      {"branch":{"tenant":"eta"},"fields":{"tenant":"eta","amount":1},"field_prefixes":{"note":"aaaaaaaaaa"}}
      {"branch":{"tenant":"theta"},"fields":{"tenant":"theta","amount":2},"field_prefixes":{"note":"aaaaaaaaaa"}}
      {"branch":{"tenant":"beta"},"fields":{"tenant":"beta","amount":3},"field_prefixes":{"note":"aaaaaaaaaa"}}
      {"branch":{"tenant":"gamma"},"fields":{"tenant":"gamma","amount":4},"field_prefixes":{"note":"aaaaaaaaaa"}}
      {"branch":{"tenant":"lambda"},"fields":{"tenant":"lambda","amount":5},"field_prefixes":{"note":"aaaaaaaaaa"}}
      {"branch":{"tenant":"rho"},"fields":{"tenant":"rho","amount":6},"field_prefixes":{"note":"aaaaaaaaaa"}}
      {"branch":{"tenant":"acme"},"fields":{"tenant":"acme","amount":7},"field_prefixes":{"note":"aaaaaaaaaa"}}
      {"branch":{"tenant":"delta"},"fields":{"tenant":"delta","amount":8},"field_prefixes":{"note":"aaaaaaaaaa"}}
      """
    When these Plexus commands are executed on the leader node
      """
      RELOCATE RELAY latest_purchases ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then within "60s" node "node-2" eventually reports materialized state for relay "latest_purchases" containing
      """
      {"branch":{"tenant":"eta"},"fields":{"tenant":"eta","amount":1},"field_prefixes":{"note":"aaaaaaaaaa"}}
      {"branch":{"tenant":"theta"},"fields":{"tenant":"theta","amount":2},"field_prefixes":{"note":"aaaaaaaaaa"}}
      {"branch":{"tenant":"beta"},"fields":{"tenant":"beta","amount":3},"field_prefixes":{"note":"aaaaaaaaaa"}}
      {"branch":{"tenant":"gamma"},"fields":{"tenant":"gamma","amount":4},"field_prefixes":{"note":"aaaaaaaaaa"}}
      {"branch":{"tenant":"lambda"},"fields":{"tenant":"lambda","amount":5},"field_prefixes":{"note":"aaaaaaaaaa"}}
      {"branch":{"tenant":"rho"},"fields":{"tenant":"rho","amount":6},"field_prefixes":{"note":"aaaaaaaaaa"}}
      {"branch":{"tenant":"acme"},"fields":{"tenant":"acme","amount":7},"field_prefixes":{"note":"aaaaaaaaaa"}}
      {"branch":{"tenant":"delta"},"fields":{"tenant":"delta","amount":8},"field_prefixes":{"note":"aaaaaaaaaa"}}
      """
    And within "60s" node "node-2" grants its whole state-read memory
