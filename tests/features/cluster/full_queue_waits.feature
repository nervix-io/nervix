@full_queue_waits
Feature: Work no caller waits on waits for the capacity it needs
  A CPU semaphore whose permits are all held, or a memory class without room, refuses no job. Work
  the node or a peer already accepted, which no caller waits to be answered about, waits for the
  capacity it needs like every other job: checkpoints, backups, partition moves and the files they
  write wait for quiesce memory, state inspections and the compilation of a committed change wait for
  a control permit, and small encodes run at once on the async workers while every data-path
  permit is held.
  Each scenario holds the capacity the job needs, then releases it and sees the work complete once.

  # A batch the receiving node's relay bound cannot take whole is sent again as slices, and every
  # slice is encoded again on the sending node. A slice is small, so its encode runs at once on the
  # async worker and never waits for a data-path permit. Slicing exists only between nodes.
  @full_queue_relay_slicing
  Scenario: A relay slice is encoded at once while every data-path permit of the sending node is held and arrives once
    Given the production sticky scheduler is configured
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And node-2 starts with interconnect-relay-batch-bytes = 2KiB
    And a 3 node nervix cluster is started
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
          FLUSH EACH 250ms MAX BATCH SIZE 1MiB;
      CREATE CLIENT CONSUMER EMITTER output FROM records
        TO SCHEMA incoming MODE ACK SEQUENTIAL ACK TIMEOUT 1m
          RETRY POLICY BACKOFF 100ms MAX 1s
        INHERIT ALL BATCH MAX MESSAGES 16 MAX SIZE 1MiB FLUSH IMMEDIATE;
      START;
      RELOCATE INGESTOR input ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY records ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE EMITTER output ONTO NODE node-3 IGNORE PREFERENCES;
      """
    Then node "node-1" eventually describes node "node-2" accepting relay bodies of "2KiB"
    Given client "app" is connected to node "node-3"
    When client "app" opens consumer "output" on emitter "output" expecting fields "id STRING, amount I64, tenant STRING"
    And client "app" opens producer "input" on ingestor "input" expecting fields "id STRING, amount I64, tenant STRING"
    Given relay payloads for domain "{{domain}}" are held before their grant requests
    When producer "input" submits 8 interleaved rows with 512-byte ids as batch "sliced"
    Then a relay payload for domain "{{domain}}" is waiting before its grant request
    When data-path execution on node "node-1" is saturated
    And relay payload grant requests for domain "{{domain}}" are released
    Then consumer "output" receives 8 interleaved rows with 512-byte ids exactly once and acknowledges them
    And batch "sliced" completes
    And relay payloads to node "node-2" in domain "{{domain}}" respect "2KiB" with largest slice 2
    When data-path execution is released on every node

  # A relay's owner encodes a batch once for every session on another node that subscribes to the
  # relay. A small batch is encoded at once on the async worker and never waits for a data-path
  # permit. A remote subscriber exists only between nodes.
  @full_queue_subscription_fanout
  Scenario: A subscription delivery is encoded at once while every data-path permit of the relay owner is held and reaches a session on another node once
    Given the production sticky scheduler is configured
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA reading (id STRING, value I64);
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT (id string, value integer);
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE RELAY readings SCHEMA reading UNPARAMETRIZED;
      CREATE VHOST edge fanout-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TO readings INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      START;
      RELOCATE RELAY readings ONTO NODE node-1 IGNORE PREFERENCES;
      """
    When these Plexus commands are executed on node "node-3"
      """
      CREATE SUBSCRIPTION remote_readings TO readings;
      """
    And within "30s" the relay subscription receives a payload from repeated http posts to node "node-1" with host "fanout-{{test_id}}.example.com" path "/readings"
      """
      {"id":"warm","value":0}
      """
    Given relay owner fan-out for domain "{{domain}}" is paused before dispatch
    When http payload is posted to node "node-1" with host "fanout-{{test_id}}.example.com" path "/readings"
      """
      {"id":"held","value":1}
      """
    Then the relay owner fan-out pause for domain "{{domain}}" is reached
    When data-path execution on node "node-1" is saturated
    And the relay owner fan-out pause for domain "{{domain}}" is released
    Then within "30s" the relay subscription receives a payload
      """
      "id":"held"
      """
    When data-path execution is released on every node
    When http payload is posted to node "node-1" with host "fanout-{{test_id}}.example.com" path "/readings"
      """
      {"id":"barrier","value":2}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "id":"barrier" | "value":2
      """

  # A STOP seals the final checkpoint of every state owner before it answers, in quiesce memory. With
  # the periodic snapshot ten minutes away, that final checkpoint is the only state the domain's
  # next START restores.
  @full_queue_stop_checkpoint
  Scenario Outline: A STOP waits for quiesce memory to seal a window's final checkpoint on a <cluster_size> node cluster
    Given runtime replication is configured with replica count 0 and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA reading ( value I64 );
      CREATE SCHEMA reading_summary ( samples I64, total I64 );
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT ( value integer );
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE RELAY readings SCHEMA reading UNPARAMETRIZED;
      CREATE RELAY reading_summaries SCHEMA reading_summary UNPARAMETRIZED;
      CREATE VHOST edge stop-checkpoint-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TO readings INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR sliding_readings FROM readings
        WIDTH 2 MESSAGES STEP 1 MESSAGES UNPARAMETRIZED
        TO reading_summaries SET samples = COUNT(input.value), total = SUM(input.value);
      CREATE SUBSCRIPTION reading_summaries_subscription TO reading_summaries;
      START;
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "window_processor" "sliding_readings" is saved as placeholder "window_owner"
    And node "node-1" eventually accepts http traffic for host "stop-checkpoint-{{test_id}}.example.com" path "/readings"
      """
      {"value":10}
      """
    When http payload is posted to node "node-1" with host "stop-checkpoint-{{test_id}}.example.com" path "/readings"
      """
      {"value":20}
      """
    Then within "30s" the relay subscription receives a payload
      """
      "samples":2,"total":30
      """
    When quiesce memory on every node keeps only "1" bytes free
    And these Plexus commands begin executing in the background
      """
      STOP;
      """
    Then within "30s" a charge waits for quiesce memory on node "{{window_owner}}"
    And the background Plexus execution is still running after "1s"
    When quiesce memory on every node is released
    Then the background Plexus execution succeeds
    When these Plexus commands are executed on the leader node
      """
      START;
      CREATE SUBSCRIPTION restarted_summaries_subscription TO reading_summaries;
      """
    Then node "node-1" eventually accepts http traffic for host "stop-checkpoint-{{test_id}}.example.com" path "/readings"
      """
      {"value":30}
      """
    And within "30s" the relay subscription receives a payload
      """
      "samples":2,"total":50
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # Between two periodic snapshots a guest's newest save is only in memory, and its branch's last
  # write brings it to the disk. That write waits for the quiesce memory it takes, and STOP with it.
  @full_queue_stop_checkpoint
  Scenario Outline: A STOP waits for quiesce memory to write a guest's newest save on a <cluster_size> node cluster
    Given runtime replication is configured with replica count 0 and snapshot interval "10m"
    And every node starts with execution-completion-extra-bytes = 32MiB
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has state-counting WASM processor fixture resource directory "wasm_processor"
    And a parametrized state-counting WASM reset graph is running
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":1}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":2}
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "note":"even"
      """
    When runtime state snapshots wait for stable storage on every node
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":3}
      """
    Then within "10s" the 1 branches of WASM PROCESSOR "counting_guest" have published revision 3
    # When the guest stops, the memory it held returns to Completion first, leaving Quiesce full.
    When completion memory on every node keeps only "16777216" bytes free
    And quiesce memory on every node keeps only "1" bytes free
    And runtime state snapshots reach stable storage again on every node
    And these Plexus commands begin executing in the background
      """
      STOP;
      """
    Then within "30s" a charge waits for quiesce memory on some node
    And the background Plexus execution is still running after "1s"
    When quiesce memory on every node is released
    And completion memory on every node is released
    Then the background Plexus execution succeeds
    When these Plexus commands are executed on the leader node
      """
      START;
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":4}
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "note":"even"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A state inspection reads its page on the window's owner, which captures it behind the control
  # semaphore. With every control permit on the owner held, the inspection waits for one instead of
  # answering that the owner is unavailable, and answers with the window's rows once a permit frees.
  Scenario Outline: A window state inspection waits for a control permit on the window's owner and answers once it frees on a <cluster_size> node cluster
    Given runtime replication is configured with replica count 0 and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA reading ( value I64 );
      CREATE SCHEMA reading_summary ( samples I64, total I64 );
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT ( value integer );
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE RELAY readings SCHEMA reading UNPARAMETRIZED;
      CREATE RELAY reading_summaries SCHEMA reading_summary UNPARAMETRIZED;
      CREATE VHOST edge inspection-wait-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TO readings INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR sliding_readings FROM readings
        WIDTH 2 MESSAGES STEP 1 MESSAGES UNPARAMETRIZED
        TO reading_summaries SET samples = COUNT(input.value), total = SUM(input.value);
      CREATE SUBSCRIPTION reading_summaries_subscription TO reading_summaries;
      START;
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "window_processor" "sliding_readings" is saved as placeholder "window_owner"
    And node "node-1" eventually accepts http traffic for host "inspection-wait-{{test_id}}.example.com" path "/readings"
      """
      {"value":10}
      """
    When http payload is posted to node "node-1" with host "inspection-wait-{{test_id}}.example.com" path "/readings"
      """
      {"value":20}
      """
    Then within "30s" the relay subscription receives a payload
      """
      "samples":2,"total":30
      """
    When control execution on node "{{window_owner}}" is saturated
    And these Plexus commands begin executing in the background
      """
      SHOW WINDOW PROCESSOR sliding_readings STATE rows FORMAT JSON;
      """
    Then within "30s" a control job waits for a place on node "{{window_owner}}"
    And the background Plexus execution is still running after "1s"
    When control execution is released on every node
    Then the background Plexus execution succeeds
    And the last command output contains
      """
      "outcome": "table"
      """
    And the last command output contains
      """
      "value": 20
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A backup captures each primary's state on the node that owns it, in quiesce memory, and then
  # fetches every captured section from that node. With no room left in the window owner's Bulk
  # memory, the capture waits for it instead of failing the backup, which completes once room
  # frees.
  Scenario Outline: A backup waits for quiesce memory on the window's owner and completes once it frees on a <cluster_size> node cluster
    Given runtime replication is configured with replica count 0 and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA reading ( value I64 );
      CREATE SCHEMA reading_summary ( samples I64, total I64 );
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT ( value integer );
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE RELAY readings SCHEMA reading UNPARAMETRIZED;
      CREATE RELAY reading_summaries SCHEMA reading_summary UNPARAMETRIZED;
      CREATE VHOST edge backup-wait-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TO readings INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR sliding_readings FROM readings
        WIDTH 2 MESSAGES STEP 1 MESSAGES UNPARAMETRIZED
        TO reading_summaries SET samples = COUNT(input.value), total = SUM(input.value);
      CREATE SUBSCRIPTION reading_summaries_subscription TO reading_summaries;
      START;
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "window_processor" "sliding_readings" is saved as placeholder "window_owner"
    And node "node-1" eventually accepts http traffic for host "backup-wait-{{test_id}}.example.com" path "/readings"
      """
      {"value":10}
      """
    When http payload is posted to node "node-1" with host "backup-wait-{{test_id}}.example.com" path "/readings"
      """
      {"value":20}
      """
    Then within "30s" the relay subscription receives a payload
      """
      "samples":2,"total":30
      """
    And the current leader node is saved as placeholder "leader"
    When quiesce memory on node "{{window_owner}}" keeps only "1" bytes free
    And the CLI begins backing up "domain {{domain}} --timeout 2m --backup-wait-timeout 3m" from node "{{leader}}" into "held-bulk.nvxb" in the background
    Then within "30s" a charge waits for quiesce memory on node "{{window_owner}}"
    And the background CLI backup remains pending for "1s"
    When quiesce memory on node "{{window_owner}}" is released
    Then the background CLI backup finishes
    And the CLI backup succeeded with a JSON report naming domain "{{domain}}"
    When the CLI describes backup archive "held-bulk.nvxb" as text
    Then the CLI output contains "sliding_readings"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A materialized relay's checkpoint writer seals its rows into snapshot staging files and
  # publishes them to the owner's state store when its state changes. Hold quiesce memory before
  # releasing its seal pause, so the filesystem work cannot acquire its working set yet.
  # A restarted node reads the rows back.
  @full_queue_checkpoint_files
  Scenario Outline: A relay's checkpoint waits for quiesce memory and a restarted <cluster_size> node cluster reads its rows back
    Given runtime replication is configured with replica count 0 and snapshot interval "200ms"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA profile ( tenant STRING, tier STRING );
      CREATE WIRE JSON SCHEMA profile_wire MODE STRICT ( tenant string, tier string );
      CREATE WIRE JSON CODEC profile_codec FROM WIRE SCHEMA profile_wire TO SCHEMA profile;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY profiles SCHEMA profile PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE VHOST edge checkpoint-files-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT profile_ingress ON edge PATH '/profiles';
      CREATE HTTP ENDPOINT INGESTOR profile_ingestor FROM profile_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING profile_codec TIMESTAMP NOW
        TO profiles INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      START;
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "relay" "profiles" is saved as placeholder "relay_owner"
    And node "node-1" eventually accepts http traffic for host "checkpoint-files-{{test_id}}.example.com" path "/profiles"
      """
      {"tenant":"alpha","tier":"gold"}
      """
    And within "30s" node "node-1" eventually reports materialized state for relay "profiles" containing
      """
      {"branch":{"tenant":"alpha"},"fields":{"tenant":"alpha","tier":"gold"}}
      """
    Given the next checkpoint of relay "profiles" pauses before it seals its rows
    When http payload is posted to node "node-1" with host "checkpoint-files-{{test_id}}.example.com" path "/profiles"
      """
      {"tenant":"beta","tier":"silver"}
      """
    Then the checkpoint of relay "profiles" reaches its pause
    When quiesce memory on every node keeps only "0" bytes free
    And the checkpoint of relay "profiles" is released from its pause
    Then within "30s" a charge waits for quiesce memory on some node
    When quiesce memory on every node is released
    Then within "30s" every node has returned its quiesce extra
    Then within "30s" node "node-1" eventually reports materialized state for relay "profiles" containing
      """
      {"branch":{"tenant":"beta"},"fields":{"tenant":"beta","tier":"silver"}}
      """
    When the cluster is restarted
    Then node "node-1" eventually observes a stable leader
    And within "30s" node "node-1" eventually reports materialized state for relay "profiles" containing
      """
      {"branch":{"tenant":"alpha"},"fields":{"tenant":"alpha","tier":"gold"}}
      """
    And within "30s" node "node-1" eventually reports materialized state for relay "profiles" containing
      """
      {"branch":{"tenant":"beta"},"fields":{"tenant":"beta","tier":"silver"}}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A planned move captures the unit's state on its source node, in quiesce memory, before the
  # destination installs it. A move needs a second node.
  @full_queue_handoff_capture
  Scenario: A relay's move waits for quiesce memory on its source to capture its materialized state and keeps every row
    Given the production sticky scheduler is configured
    And runtime replication is configured with replica count 0 and snapshot interval "10m"
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA profile ( tenant STRING, tier STRING );
      CREATE WIRE JSON SCHEMA profile_wire MODE STRICT ( tenant string, tier string );
      CREATE WIRE JSON CODEC profile_codec FROM WIRE SCHEMA profile_wire TO SCHEMA profile;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY profiles SCHEMA profile PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE VHOST edge handoff-capture-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT profile_ingress ON edge PATH '/profiles';
      CREATE HTTP ENDPOINT INGESTOR profile_ingestor FROM profile_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING profile_codec TIMESTAMP NOW
        TO profiles INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      START;
      RELOCATE RELAY profiles ONTO NODE node-1 IGNORE PREFERENCES;
      """
    When http payload is posted to node "node-1" with host "handoff-capture-{{test_id}}.example.com" path "/profiles"
      """
      {"tenant":"alpha","tier":"gold"}
      """
    And http payload is posted to node "node-1" with host "handoff-capture-{{test_id}}.example.com" path "/profiles"
      """
      {"tenant":"beta","tier":"silver"}
      """
    Then within "30s" node "node-1" eventually reports materialized state for relay "profiles" containing
      """
      {"branch":{"tenant":"alpha"},"fields":{"tenant":"alpha","tier":"gold"}}
      """
    And within "30s" node "node-1" eventually reports materialized state for relay "profiles" containing
      """
      {"branch":{"tenant":"beta"},"fields":{"tenant":"beta","tier":"silver"}}
      """
    When data memory on node "node-1" keeps only "0" bytes free
    And quiesce memory on node "node-1" keeps only "1" bytes free
    And these Plexus commands begin executing in the background
      """
      RELOCATE RELAY profiles ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then within "30s" a charge waits for quiesce memory on node "node-1"
    And the background Plexus execution is still running after "1s"
    When quiesce memory on every node is released
    Then the background Plexus execution succeeds
    When data memory on node "node-1" is released
    Then within "30s" node "node-2" eventually reports materialized state for relay "profiles" containing
      """
      {"branch":{"tenant":"alpha"},"fields":{"tenant":"alpha","tier":"gold"}}
      """
    And within "30s" node "node-2" eventually reports materialized state for relay "profiles" containing
      """
      {"branch":{"tenant":"beta"},"fields":{"tenant":"beta","tier":"silver"}}
      """

  # Under four partitions beta lies in partition 1, and under eight in partition 5, whose unit
  # claims beta's profile from the unit that holds it as soon as the new count applies. The holder
  # encodes the row it releases in quiesce memory, and the claimant decodes it there.
  @full_queue_partition_move
  Scenario Outline: A moved key's materialized row waits for quiesce memory at its <side> and moves once on a <cluster_size> node cluster
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA profile ( tenant STRING, tier STRING );
      CREATE WIRE JSON SCHEMA profile_wire MODE STRICT ( tenant string, tier string );
      CREATE WIRE JSON CODEC profile_codec FROM WIRE SCHEMA profile_wire TO SCHEMA profile;
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA enriched_event ( tenant STRING, seq I64, tier STRING );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY profiles SCHEMA profile PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY enriched_events SCHEMA enriched_event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge partition-move-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT profile_ingress ON edge PATH '/profiles';
      CREATE HTTP ENDPOINT event_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR profile_ingestor FROM profile_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING profile_codec TIMESTAMP NOW
        TO profiles INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM event_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE JUNCTION enrich FROM events PARAMETRIZED BY by_tenant
        USING MATERIALIZED STATE profiles REQUIRED SKIP
        TO enriched_events INHERIT ALL SET tier = relay_state.profiles.tier
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION enriched_subscription TO enriched_events;
      START;
      """
    When http payload is posted to node "node-1" with host "partition-move-{{test_id}}.example.com" path "/profiles"
      """
      {"tenant":"beta","tier":"bronze"}
      """
    Then within "30s" node "node-1" eventually reports materialized state for relay "profiles" containing
      """
      {"branch":{"tenant":"beta"},"fields":{"tenant":"beta","tier":"bronze"}}
      """
    Given the <side> of a moved row of relay "profiles" pauses before handling it
    When these Plexus commands are executed on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;
      CREATE SUBSCRIPTION repartitioned_subscription TO enriched_events;
      """
    Then the <side> of a moved row of relay "profiles" reaches its pause
    When quiesce memory on every node keeps only "1" bytes free
    And the <side> of a moved row of relay "profiles" is released from its pause
    Then within "30s" a charge waits for quiesce memory on some node
    When quiesce memory on every node is released
    And http payload is posted to node "node-1" with host "partition-move-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":1}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"beta" | "seq":1 | "tier":"bronze"
      """

    Examples:
      | cluster_size | side     |
      | 1            | holder   |
      | 3            | holder   |
      | 1            | claimant |
      | 3            | claimant |

  # Beta moves from partition 1 to 5. Gamma stays in partition 1 and still uses the state
  # task that is releasing beta's row. Keep its materialized reader on the same node so the
  # probe does not need quiesce memory to fetch the row across the network.
  @full_queue_partition_release_sibling
  Scenario Outline: A materialized relay still applies its other keys while one row's move is held on <cluster_size> nodes
    Given the production sticky scheduler is configured
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA reading ( tenant STRING, value I64 );
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT ( tenant string, value integer );
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY probes SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE RELAY observed SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE VHOST edge release-sibling-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT reading_ingress ON edge PATH '/readings';
      CREATE HTTP ENDPOINT probe_ingress ON edge PATH '/probes';
      CREATE HTTP ENDPOINT INGESTOR readings_input FROM reading_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec TIMESTAMP NOW
        TO readings INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR probes_input FROM probe_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TO probes INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE JUNCTION read_latest FROM probes PARAMETRIZED BY by_tenant
        USING MATERIALIZED STATE readings REQUIRED WAIT
        TO observed INHERIT ALL EXCEPT value SET value = relay_state.readings.value
        FLUSH IMMEDIATE;
      CREATE PLACEMENT readings_here FOR readings REQUIRE NODES WHERE node.name = 'node-1';
      CREATE PLACEMENT reader_here FOR read_latest REQUIRE NODES WHERE node.name = 'node-1';
      START;
      """
    When http payload is posted to node "node-1" with host "release-sibling-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","value":41}
      """
    Then within "30s" node "node-1" eventually reports materialized state for relay "readings" containing
      """
      {"branch":{"tenant":"beta"},"fields":{"tenant":"beta","value":41}}
      """
    Given the holder of a moved row of relay "readings" pauses before handling it
    When these Plexus commands are executed on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;
      CREATE SUBSCRIPTION observations TO observed;
      """
    Then the holder of a moved row of relay "readings" reaches its pause
    # Keep only this move paused so the node can admit fresh ingress for the other key.
    When http payload is posted to node "node-1" with host "release-sibling-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"gamma","value":73}
      """
    And http payload is posted to node "node-1" with host "release-sibling-{{test_id}}.example.com" path "/probes"
      """
      {"tenant":"gamma","value":0}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"gamma" | "value":73
      """
    When the holder of a moved row of relay "readings" is released from its pause
    Then within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" reports no partition transition
    When http payload is posted to node "node-1" with host "release-sibling-{{test_id}}.example.com" path "/probes"
      """
      {"tenant":"beta","value":0}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"beta" | "value":41
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # Growing the parametrizer moves beta from partition 1 to partition 5. The first record that reaches
  # partition 5 claims beta, and once beta's holder has released its window, the claiming unit
  # reopens that window in its node's quiesce memory. With no room left there, the reopen waits
  # for room instead of being refused and the claim tried again, while the unit keeps beta's
  # record parked. The window then continues from the row beta's holder kept.
  @full_queue_window_claim
  Scenario Outline: A moved window key's claimed branch waits for quiesce memory and continues its window once on a <cluster_size> node cluster
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA metric ( value I32, tenant STRING );
      CREATE WIRE JSON SCHEMA metric_wire MODE STRICT ( value integer, tenant string );
      CREATE WIRE JSON CODEC metric_codec FROM WIRE SCHEMA metric_wire TO SCHEMA metric;
      CREATE SCHEMA summary (
        tenant STRING,
        samples I64,
        first_value I32 OPTIONAL,
        last_value I32 OPTIONAL
      );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY metrics SCHEMA metric PARAMETRIZED BY by_tenant;
      CREATE RELAY summaries SCHEMA summary PARAMETRIZED BY by_tenant;
      CREATE VHOST edge window-claim-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT metric_ingress ON edge PATH '/metrics';
      CREATE HTTP ENDPOINT INGESTOR metric_ingestor FROM metric_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING metric_codec
        TO metrics INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR pair_window FROM metrics
        WIDTH 2 MESSAGES
        STEP 1 MESSAGES
        PARAMETRIZED BY by_tenant
        TO summaries
          SET tenant = FIRST(input.tenant), samples = COUNT(input.value),
              first_value = FIRST(input.value), last_value = LAST(input.value);
      CREATE SUBSCRIPTION summaries_seen TO summaries;
      START;
      """
    When http payload is posted to node "node-1" with host "window-claim-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"beta","value":11}
      """
    And http payload is posted to node "node-1" with host "window-claim-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"beta","value":12}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"beta" | "samples":2 | "first_value":11 | "last_value":12
      """
    When the next partition install of window processor "pair_window" is held
    And these Plexus commands are executed on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;
      CREATE SUBSCRIPTION summaries_after_change TO summaries;
      """
    And http payload is posted to node "node-1" with host "window-claim-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"beta","value":71}
      """
    Then within "60s" the partition install of window processor "pair_window" reaches its hold
    When quiesce memory on every node keeps only "1" bytes free
    And the held partition install of window processor "pair_window" is released
    Then within "30s" a charge waits for quiesce memory on some node
    When quiesce memory on every node is released
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"beta" | "samples":2 | "first_value":12 | "last_value":71
      """
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" reports no partition transition

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A junction on node-3 reads the profile row of a materialized relay whose state node-2 owns, so it
  # asks node-2 to describe and send the row, which node-2 seals for it in quiesce memory. With no
  # room left there, the fetch waits for it instead of being refused, and only node-2's
  # liveness ends that wait: the class stays full for 40 s, and the event is held back rather than
  # dropped as an internal error. Once the class frees, the event is enriched and delivered once.
  # The periodic snapshot is ten minutes away: node-2 would answer the fetch from a generation its
  # checkpoint writer had already sealed, with no seal left to wait.
  @full_queue_remote_materialized_fetch
  Scenario: A junction's remote materialized fetch waits for transfer memory on the state's owner for as long as the owner lives and delivers its event once
    Given runtime replication is configured with replica count 0 and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA profile ( tenant STRING, tier STRING );
      CREATE WIRE JSON SCHEMA profile_wire MODE STRICT ( tenant string, tier string );
      CREATE WIRE JSON CODEC profile_codec FROM WIRE SCHEMA profile_wire TO SCHEMA profile;
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA enriched_event ( tenant STRING, seq I64, tier STRING );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY profiles SCHEMA profile PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY enriched_events SCHEMA enriched_event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge remote-fetch-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT profile_ingress ON edge PATH '/profiles';
      CREATE HTTP ENDPOINT event_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR profile_ingestor FROM profile_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING profile_codec TIMESTAMP NOW
        TO profiles INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM event_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE JUNCTION enrich FROM events PARAMETRIZED BY by_tenant
        USING MATERIALIZED STATE profiles REQUIRED SKIP
        TO enriched_events INHERIT ALL SET tier = relay_state.profiles.tier
        FLUSH IMMEDIATE;
      CREATE PLACEMENT profiles_on_node_2 FOR profiles REQUIRE NODES WHERE node.name = 'node-2';
      CREATE PLACEMENT enrich_on_node_3 FOR enrich REQUIRE NODES WHERE node.name = 'node-3';
      CREATE SUBSCRIPTION enriched_subscription TO enriched_events;
      START;
      """
    When http payload is posted to node "node-1" with host "remote-fetch-{{test_id}}.example.com" path "/profiles"
      """
      {"tenant":"beta","tier":"bronze"}
      """
    Then within "30s" node "node-2" eventually reports materialized state for relay "profiles" containing
      """
      {"branch":{"tenant":"beta"},"fields":{"tenant":"beta","tier":"bronze"}}
      """
    When transfer memory on node "node-2" keeps only "1" bytes free
    And http payload is posted to node "node-1" with host "remote-fetch-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":1}
      """
    Then within "20s" a charge waits for transfer memory on node "node-2"
    When physical time passes for "40s"
    And transfer memory on node "node-2" is released
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"beta" | "seq":1 | "tier":"bronze"
      """
    And the relay subscription does not receive a payload within "1s"

  # A committed change compiles each user-defined function it adds behind the control semaphore.
  # The change is already decided, and a held control permit holds the compilation back until it
  # frees.
  @full_queue_committed_compilation
  Scenario Outline: A committed CREATE UDF waits for a control permit to compile and its function runs once on a <cluster_size> node cluster
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( id STRING, value I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( id string, value integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY accepted SCHEMA event UNPARAMETRIZED;
      CREATE RELAY delivered SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge compile-udf-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR source FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        ON ANY ERROR DROP
        TO accepted INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION output TO delivered;
      START;
      """
    Then the current leader node is saved as placeholder "leader"
    When control execution is saturated on every node
    And these Plexus commands begin executing in the background
      """
      CREATE UDF add_one WITH ROTO_0_13 ARGS (value I64) RETURNS I64
        CODE $roto$ fn add_one(value: I64Column) -> I64Column { value.add_s(1) } $roto$;
      CREATE JUNCTION transform FROM accepted UNPARAMETRIZED
        TO delivered SET id = input.id, value = udf::add_one(input.value)
        FLUSH IMMEDIATE;
      """
    Then within "30s" a control job waits for a place on node "{{leader}}"
    And the background Plexus execution is still running after "1s"
    When control execution is released on every node
    Then the background Plexus execution succeeds
    When http payload is posted to node "node-1" with host "compile-udf-{{test_id}}.example.com" path "/events"
      """
      {"id":"compiled","value":41}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "id":"compiled" | "value":42
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A committed change also compiles each WASM module a processor it adds runs, behind the control
  # semaphore of every node that installs the processor.
  @full_queue_committed_compilation
  Scenario Outline: A committed CREATE WASM PROCESSOR waits for a control permit to compile its module and filters once on a <cluster_size> node cluster
    Given a <cluster_size> node nervix cluster is started
    And node "node-1" has WASM processor fixture resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE wasm_filter;
      UPLOAD RESOURCE wasm_filter VERSION '{{wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA metric ( value I32, tenant STRING );
      CREATE WIRE JSON SCHEMA metric_wire MODE STRICT ( value integer, tenant string );
      CREATE WIRE JSON CODEC metric_codec FROM WIRE SCHEMA metric_wire TO SCHEMA metric;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY raw_metrics SCHEMA metric PARAMETRIZED BY by_tenant;
      CREATE RELAY filtered_metrics SCHEMA metric PARAMETRIZED BY by_tenant;
      CREATE VHOST edge compile-wasm-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/metrics';
      CREATE HTTP ENDPOINT INGESTOR metric_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING metric_codec
        TO raw_metrics INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION filtered_metrics_subscription TO filtered_metrics;
      START;
      """
    Then the current leader node is saved as placeholder "leader"
    When control execution is saturated on every node
    And these Plexus commands begin executing in the background
      """
      CREATE WASM PROCESSOR filter_even_rows FROM raw_metrics
        USING RESOURCE wasm_filter VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        PARAMETRIZED BY by_tenant
        TO filtered_metrics
        SET value = value, tenant = tenant;
      """
    Then within "30s" a control job waits for a place on node "{{leader}}"
    And the background Plexus execution is still running after "1s"
    When control execution is released on every node
    Then the background Plexus execution succeeds
    When http payload is posted to node "node-1" with host "compile-wasm-{{test_id}}.example.com" path "/metrics"
      """
      {"value":1,"tenant":"alpha"}
      """
    And http payload is posted to node "node-1" with host "compile-wasm-{{test_id}}.example.com" path "/metrics"
      """
      {"value":2,"tenant":"alpha"}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "value":2
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A compile never waits behind operator code: with every data-path permit held, a statement that
  # compiles a function still takes the control permit at once and completes.
  @full_queue_committed_compilation
  Scenario Outline: A CREATE UDF compiles at once while every data-path permit is held on a <cluster_size> node cluster
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( id STRING, value I64 );
      CREATE RELAY accepted SCHEMA event UNPARAMETRIZED;
      CREATE RELAY delivered SCHEMA event UNPARAMETRIZED;
      START;
      """
    When data-path execution is saturated on every node
    And these Plexus commands begin executing in the background
      """
      CREATE UDF add_two WITH ROTO_0_13 ARGS (value I64) RETURNS I64
        CODE $roto$ fn add_two(value: I64Column) -> I64Column { value.add_s(2) } $roto$;
      CREATE JUNCTION transform FROM accepted UNPARAMETRIZED
        TO delivered SET id = input.id, value = udf::add_two(input.value)
        FLUSH IMMEDIATE;
      """
    Then within "30s" the background Plexus execution reaches a successful outcome
    When data-path execution is released on every node

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # The resource store reserves data memory for chunks as they arrive. An upload remains pending
  # while that memory is held, then installs one copy on every node.
  @full_queue_resource_store
  Scenario Outline: A resource upload waits for data memory and is installed once on every node of a <cluster_size> node cluster
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And node "node-1" has resource directory "proto_dir" containing
      """
      {
        "schema/root.proto": "syntax = \"proto3\";",
        "schema/types/common.proto": "message Common {}",
        "assets/lookup.csv": "id,name\n1,Alice\n2,Bob\n"
      }
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE DOMAIN {{domain}};
      CREATE RESOURCE proto;
      """
    Then the current leader node is saved as placeholder "leader"
    Given client "uploader" is connected to the leader node
    When client "uploader" selects domain "{{domain}}"
    And data memory on every node keeps only "0" bytes free
    And client "uploader" begins uploading resource "proto" from "{{proto_dir}}" with identity "full-store" in the background
    Then the background Plexus execution is still running after "1s"
    When data memory on every node is released
    Then the background Plexus execution succeeds
    When these Plexus commands are executed on node "node-1"
      """
      DESCRIBE RESOURCE proto;
      """
    Then the last command output contains
      """
      versions: 1
      """
    When these Plexus commands are executed on node "node-1"
      """
      DESCRIBE RESOURCE proto VERSION 1;
      """
    Then the last command output contains
      """
      - node-1 topology=alive state=ready
      """
    And the last command output contains
      """
      <peers_ready>
      """

    Examples:
      | cluster_size | peers_ready                         |
      | 1            | - node-1 topology=alive state=ready |
      | 3            | - node-3 topology=alive state=ready |
