Feature: Deduplicator and window restore conversions held back by a full node
  A restoring node whose data memory is full holds a deduplicator or window conversion back until
  room frees, for longer than the node's restore admission wait, which bounds only a full
  staging quota, and the restore completes instead of failing. A restore takes the memory of each
  conversion from the share it holds, or gives back everything it holds of a class before it waits
  for more of it, so a full class delays a restore and never stops it. A keyspace the class could
  never hold is refused before anything changes.

  Background:
    Given these Plexus commands are saved as placeholder "branch_state_models"
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA payment ( tenant STRING, transaction_id STRING, amount I64 );
      CREATE WIRE JSON SCHEMA payment_wire MODE STRICT ( tenant string, transaction_id string, amount integer );
      CREATE WIRE JSON CODEC payment_codec FROM WIRE SCHEMA payment_wire TO SCHEMA payment;
      CREATE SCHEMA metric ( tenant STRING, latency I64 );
      CREATE WIRE JSON SCHEMA metric_wire MODE STRICT ( tenant string, latency integer );
      CREATE WIRE JSON CODEC metric_codec FROM WIRE SCHEMA metric_wire TO SCHEMA metric;
      CREATE SCHEMA metric_summary (
        tenant STRING,
        samples I64,
        total I64 OPTIONAL,
        first_latency I64 OPTIONAL,
        last_latency I64 OPTIONAL,
        latency_p0 F64 OPTIONAL
      );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 30m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY payments SCHEMA payment PARAMETRIZED BY by_tenant;
      CREATE RELAY unique_payments SCHEMA payment PARAMETRIZED BY by_tenant;
      CREATE RELAY metrics SCHEMA metric PARAMETRIZED BY by_tenant;
      CREATE RELAY metric_summaries SCHEMA metric_summary PARAMETRIZED BY by_tenant;
      CREATE VHOST edge backup-branch-room-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT payment_ingress ON edge PATH '/payments';
      CREATE HTTP ENDPOINT metric_ingress ON edge PATH '/metrics';
      CREATE HTTP ENDPOINT INGESTOR payment_ingestor FROM payment_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING payment_codec
        TO payments INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR metric_ingestor FROM metric_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING metric_codec
        TO metrics INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA unique_payment_filter_key (transaction_id STRING, amount I64);
      CREATE DEDUPLICATOR unique_payment_filter FROM payments
        DEDUPLICATE ON SCHEMA unique_payment_filter_key INHERIT transaction_id, amount
        MAX TIME 30m
        PARAMETRIZED BY by_tenant
        TO unique_payments INHERIT ALL FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR latency_window FROM metrics
        WIDTH 2 MESSAGES
        STEP 1 MESSAGES
        PARAMETRIZED BY by_tenant
        TO metric_summaries
          SET tenant = FIRST(input.tenant), samples = COUNT(input.latency), total = SUM(input.latency),
              first_latency = FIRST(input.latency), last_latency = LAST(input.latency),
              latency_p0 = PERCENTILE_LINEAR_HISTOGRAM(input.latency, 0, 10, 0, 100, '10m');
      START;
      """

  Scenario Outline: A deduplicator keyspace converted while the restoring node's data memory is full waits and resumes exactly on <cluster_size> nodes
    Given restored-1 starts with control-plane-restore-admission-wait = 1s
    And restored-2 starts with control-plane-restore-admission-wait = 1s
    And restored-3 starts with control-plane-restore-admission-wait = 1s
    And runtime replication is configured with replica count <replica_count> and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      {{branch_state_models}}
      CREATE SUBSCRIPTION source_payments TO unique_payments;
      """
    And http payload is posted to host "backup-branch-room-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"alpha","transaction_id":"txn-1","amount":10}
      """
    And http payload is posted to host "backup-branch-room-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"beta","transaction_id":"txn-2","amount":20}
      """
    And http payload is posted to host "backup-branch-room-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"alpha","transaction_id":"txn-3","amount":30}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"alpha"} | "transaction_id":"txn-1"
      key={"tenant":"beta"} | "transaction_id":"txn-2"
      key={"tenant":"alpha"} | "transaction_id":"txn-3"
      """
    Then the current leader node is saved as placeholder "leader"
    When the CLI backs up "domain {{domain}}" from node "{{leader}}" into "held-keyspace.nvxb" reporting JSON
    Then the CLI backup succeeded with a JSON report naming domain "{{domain}}"
    When the CLI describes backup archive "held-keyspace.nvxb" as json
    Then the described backup has exactly 2 "deduplicator" state sections
    And the described backup has exactly 0 "window_processor" state sections
    Given the cluster is replaced by a fresh <cluster_size> node cluster whose nodes are named "restored"
    Then the current leader node is saved as placeholder "leader"
    Given the restore coordinator uses remote placement in a multi-node cluster
    And restoring domain "{{domain}}" pauses before it converts its first deduplicator or window state
    And command finalization on node "{{leader}}" pauses before its outcome is recorded
    When restore "DOMAIN {{domain}} RESUME" of backup archive "held-keyspace.nvxb" is streamed to node "{{leader}}" under execution reference "held_keyspace" in the background with outcome recovery
    Then the restore of domain "{{domain}}" pauses before it converts its first deduplicator or window state
    When data memory on node "{{leader}}" keeps only "1" bytes free
    And the paused restore conversion of domain "{{domain}}" is released
    Then within "30s" a charge waits for data memory on node "{{leader}}"
    # The conversion waits for room for longer than the node's one-second restore admission wait,
    # which bounds only a full staging quota: a full class holds it back and never ends it.
    When physical time passes for "3s"
    And data memory on node "{{leader}}" is released
    Then the background restore's outcome is held on node "{{leader}}" before it is recorded
    When restore coordinator "{{leader}}" yields leadership in a multi-node cluster
    And the command finalization pause on node "{{leader}}" is released
    Then the background restore stream's outcome is "completed" as "<restore_origin>"
    And the restore stream's report shows every step applied
    And within "60s" node "restored-1" accepts http payload for host "backup-branch-room-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"probe","latency":1}
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION restored_payments TO unique_payments;
      """
    And http payload is posted to node "restored-1" with host "backup-branch-room-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"alpha","transaction_id":"txn-1","amount":10}
      """
    And http payload is posted to node "restored-1" with host "backup-branch-room-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"beta","transaction_id":"txn-1","amount":10}
      """
    And http payload is posted to node "restored-1" with host "backup-branch-room-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"beta","transaction_id":"txn-2","amount":20}
      """
    And http payload is posted to node "restored-1" with host "backup-branch-room-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"alpha","transaction_id":"txn-3","amount":30}
      """
    And http payload is posted to node "restored-1" with host "backup-branch-room-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"alpha","transaction_id":"txn-2","amount":20}
      """
    And http payload is posted to node "restored-1" with host "backup-branch-room-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"beta","transaction_id":"txn-5","amount":50}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"beta"} | "transaction_id":"txn-1"
      key={"tenant":"alpha"} | "transaction_id":"txn-2"
      key={"tenant":"beta"} | "transaction_id":"txn-5"
      """
    And the relay subscription does not receive a payload within "3s"

    Examples:
      | cluster_size | replica_count | restore_origin |
      | 1            | 0             | executed       |
      | 3            | 1             | recovered      |

  Scenario Outline: A window converted while the restoring node's data memory is full waits and resumes exactly on <cluster_size> nodes
    Given restored-1 starts with control-plane-restore-admission-wait = 1s
    And restored-2 starts with control-plane-restore-admission-wait = 1s
    And restored-3 starts with control-plane-restore-admission-wait = 1s
    And runtime replication is configured with replica count <replica_count> and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      {{branch_state_models}}
      CREATE SUBSCRIPTION source_summaries TO metric_summaries;
      """
    And http payload is posted to host "backup-branch-room-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"alpha","latency":10}
      """
    And http payload is posted to host "backup-branch-room-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"beta","latency":20}
      """
    And http payload is posted to host "backup-branch-room-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"alpha","latency":70}
      """
    And http payload is posted to host "backup-branch-room-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"beta","latency":80}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"alpha"} | "samples":2 | "total":80 | "first_latency":10 | "last_latency":70 | "latency_p0":15.0
      key={"tenant":"beta"} | "samples":2 | "total":100 | "first_latency":20 | "last_latency":80 | "latency_p0":25.0
      """
    Then the current leader node is saved as placeholder "leader"
    When the CLI backs up "domain {{domain}}" from node "{{leader}}" into "held-window.nvxb" reporting JSON
    Then the CLI backup succeeded with a JSON report naming domain "{{domain}}"
    When the CLI describes backup archive "held-window.nvxb" as json
    Then the described backup has exactly 0 "deduplicator" state sections
    And the described backup has exactly 2 "window_processor" state sections
    Given the cluster is replaced by a fresh <cluster_size> node cluster whose nodes are named "restored"
    Then the current leader node is saved as placeholder "leader"
    Given the restore coordinator uses remote placement in a multi-node cluster
    And restoring domain "{{domain}}" pauses before it converts its first deduplicator or window state
    And command finalization on node "{{leader}}" pauses before its outcome is recorded
    When restore "DOMAIN {{domain}} RESUME" of backup archive "held-window.nvxb" is streamed to node "{{leader}}" under execution reference "held_window" in the background with outcome recovery
    Then the restore of domain "{{domain}}" pauses before it converts its first deduplicator or window state
    When data memory on node "{{leader}}" keeps only "1" bytes free
    And the paused restore conversion of domain "{{domain}}" is released
    Then within "30s" a charge waits for data memory on node "{{leader}}"
    # The conversion waits for room for longer than the node's one-second restore admission wait,
    # which bounds only a full staging quota: a full class holds it back and never ends it.
    When physical time passes for "3s"
    And data memory on node "{{leader}}" is released
    Then the background restore's outcome is held on node "{{leader}}" before it is recorded
    When restore coordinator "{{leader}}" yields leadership in a multi-node cluster
    And the command finalization pause on node "{{leader}}" is released
    Then the background restore stream's outcome is "completed" as "<restore_origin>"
    And the restore stream's report shows every step applied
    And within "60s" node "restored-1" accepts http payload for host "backup-branch-room-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"probe","latency":1}
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION restored_summaries TO metric_summaries;
      """
    And http payload is posted to node "restored-1" with host "backup-branch-room-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"alpha","latency":30}
      """
    And http payload is posted to node "restored-1" with host "backup-branch-room-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"beta","latency":40}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"alpha"} | "samples":2 | "total":100 | "first_latency":70 | "last_latency":30 | "latency_p0":15.0
      key={"tenant":"beta"} | "samples":2 | "total":120 | "first_latency":80 | "last_latency":40 | "latency_p0":25.0
      """

    Examples:
      | cluster_size | replica_count | restore_origin |
      | 1            | 0             | executed       |
      | 3            | 1             | recovered      |

  Scenario Outline: A restore beside an operation that waits for the whole restore metadata class gives its memory back and completes exactly on <cluster_size> nodes
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      {{branch_state_models}}
      CREATE SUBSCRIPTION source_payments TO unique_payments;
      """
    And http payload is posted to host "backup-branch-room-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"alpha","transaction_id":"txn-1","amount":10}
      """
    And http payload is posted to host "backup-branch-room-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"beta","transaction_id":"txn-2","amount":20}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"alpha"} | "transaction_id":"txn-1"
      key={"tenant":"beta"} | "transaction_id":"txn-2"
      """
    Then the current leader node is saved as placeholder "leader"
    When the CLI backs up "domain {{domain}}" from node "{{leader}}" into "shared-class.nvxb" reporting JSON
    Then the CLI backup succeeded with a JSON report naming domain "{{domain}}"
    When the CLI describes backup archive "shared-class.nvxb" as json
    Then the described backup has exactly 2 "deduplicator" state sections
    Given the cluster is replaced by a fresh <cluster_size> node cluster whose nodes are named "restored"
    Then the current leader node is saved as placeholder "leader"
    Given the restore coordinator uses remote placement in a multi-node cluster
    And restoring domain "{{domain}}" pauses before it converts its second deduplicator or window state
    And command finalization on node "{{leader}}" pauses before its outcome is recorded
    When restore "DOMAIN {{domain}} RESUME" of backup archive "shared-class.nvxb" is streamed to node "{{leader}}" under execution reference "shared_class" in the background
    Then the restore of domain "{{domain}}" pauses before it converts its second deduplicator or window state
    # The paused restore staged its first keyspace and holds its archive's description, which the
    # operation waits for. The keys the restore converts next find no room behind the operation: the
    # restore gives its description back, so the operation is granted the class, and the restore goes
    # on with its second keyspace after it.
    When the whole data memory of node "{{leader}}" is asked for
    And the paused restore conversion of domain "{{domain}}" is released
    Then within "60s" node "{{leader}}" grants the data memory it was asked for
    And the background restore's outcome is held on node "{{leader}}" before it is recorded
    When the command finalization pause on node "{{leader}}" is released
    Then the background restore stream's outcome is "completed" as "executed"
    And the restore stream's report shows every step applied
    And within "30s" node "{{leader}}" grants its whole data memory
    And within "60s" node "restored-1" accepts http payload for host "backup-branch-room-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"probe","latency":1}
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION restored_payments TO unique_payments;
      """
    And http payload is posted to node "restored-1" with host "backup-branch-room-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"alpha","transaction_id":"txn-1","amount":10}
      """
    And http payload is posted to node "restored-1" with host "backup-branch-room-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"beta","transaction_id":"txn-2","amount":20}
      """
    And http payload is posted to node "restored-1" with host "backup-branch-room-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"beta","transaction_id":"txn-1","amount":10}
      """
    And http payload is posted to node "restored-1" with host "backup-branch-room-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"alpha","transaction_id":"txn-2","amount":20}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"beta"} | "transaction_id":"txn-1"
      key={"tenant":"alpha"} | "transaction_id":"txn-2"
      """
    And the relay subscription does not receive a payload within "3s"

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  Scenario Outline: A keyspace converts within its own share of data memory with room for nothing else on <cluster_size> nodes
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      {{branch_state_models}}
      CREATE SUBSCRIPTION source_payments TO unique_payments;
      """
    And http payload is posted to host "backup-branch-room-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"alpha","transaction_id":"txn-1","amount":10}
      """
    And http payload is posted to host "backup-branch-room-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"beta","transaction_id":"txn-2","amount":20}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"alpha"} | "transaction_id":"txn-1"
      key={"tenant":"beta"} | "transaction_id":"txn-2"
      """
    Then the current leader node is saved as placeholder "leader"
    When the CLI backs up "domain {{domain}}" from node "{{leader}}" into "keyspace-share.nvxb" reporting JSON
    Then the CLI backup succeeded with a JSON report naming domain "{{domain}}"
    When the CLI describes backup archive "keyspace-share.nvxb" as json
    Then the described backup has exactly 2 "deduplicator" state sections
    And the described backup has exactly 0 "window_processor" state sections
    Given the cluster is replaced by a fresh <cluster_size> node cluster whose nodes are named "restored"
    Then the current leader node is saved as placeholder "leader"
    Given the restore coordinator uses remote placement in a multi-node cluster
    And restoring domain "{{domain}}" pauses before it converts its first deduplicator or window state
    And command finalization on node "{{leader}}" pauses before its outcome is recorded
    When restore "DOMAIN {{domain}}" of backup archive "keyspace-share.nvxb" is streamed to node "{{leader}}" under execution reference "keyspace_share" in the background
    Then the restore of domain "{{domain}}" pauses before it converts its first deduplicator or window state
    # The share a keyspace's conversion starts from, which is its encoding's 2 MiB, and not one byte
    # beside it.
    When data memory on node "{{leader}}" keeps only "2097152" bytes free
    And the paused restore conversion of domain "{{domain}}" is released
    Then the background restore's outcome is held on node "{{leader}}" before it is recorded
    When data memory on node "{{leader}}" is released
    And the command finalization pause on node "{{leader}}" is released
    Then the background restore stream's outcome is "completed" as "executed"
    And the restore stream's report shows every step applied
    When these Plexus commands are executed on the leader node
      """
      START;
      """
    Then within "60s" node "restored-1" accepts http payload for host "backup-branch-room-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"probe","latency":1}
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION restored_payments TO unique_payments;
      """
    And http payload is posted to node "restored-1" with host "backup-branch-room-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"alpha","transaction_id":"txn-1","amount":10}
      """
    And http payload is posted to node "restored-1" with host "backup-branch-room-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"beta","transaction_id":"txn-2","amount":20}
      """
    And http payload is posted to node "restored-1" with host "backup-branch-room-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"beta","transaction_id":"txn-1","amount":10}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"beta"} | "transaction_id":"txn-1"
      """
    And the relay subscription does not receive a payload within "3s"

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  Scenario Outline: A window converts within its own share of data memory with room for nothing else on <cluster_size> nodes
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      {{branch_state_models}}
      CREATE SUBSCRIPTION source_summaries TO metric_summaries;
      """
    And http payload is posted to host "backup-branch-room-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"alpha","latency":10}
      """
    And http payload is posted to host "backup-branch-room-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"beta","latency":20}
      """
    And http payload is posted to host "backup-branch-room-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"alpha","latency":70}
      """
    And http payload is posted to host "backup-branch-room-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"beta","latency":80}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"alpha"} | "samples":2 | "total":80 | "first_latency":10 | "last_latency":70 | "latency_p0":15.0
      key={"tenant":"beta"} | "samples":2 | "total":100 | "first_latency":20 | "last_latency":80 | "latency_p0":25.0
      """
    Then the current leader node is saved as placeholder "leader"
    When the CLI backs up "domain {{domain}}" from node "{{leader}}" into "window-share.nvxb" reporting JSON
    Then the CLI backup succeeded with a JSON report naming domain "{{domain}}"
    When the CLI describes backup archive "window-share.nvxb" as json
    Then the described backup has exactly 0 "deduplicator" state sections
    And the described backup has exactly 2 "window_processor" state sections
    Given the cluster is replaced by a fresh <cluster_size> node cluster whose nodes are named "restored"
    Then the current leader node is saved as placeholder "leader"
    Given the restore coordinator uses remote placement in a multi-node cluster
    And restoring domain "{{domain}}" pauses before it converts its first deduplicator or window state
    And command finalization on node "{{leader}}" pauses before its outcome is recorded
    When restore "DOMAIN {{domain}}" of backup archive "window-share.nvxb" is streamed to node "{{leader}}" under execution reference "window_share" in the background
    Then the restore of domain "{{domain}}" pauses before it converts its first deduplicator or window state
    # The share a window's conversion grows to for its identity record, twice the 2 MiB it starts
    # from, and not one byte beside it.
    When data memory on node "{{leader}}" keeps only "4194304" bytes free
    And the paused restore conversion of domain "{{domain}}" is released
    Then the background restore's outcome is held on node "{{leader}}" before it is recorded
    When data memory on node "{{leader}}" is released
    And the command finalization pause on node "{{leader}}" is released
    Then the background restore stream's outcome is "completed" as "executed"
    And the restore stream's report shows every step applied
    When these Plexus commands are executed on the leader node
      """
      START;
      """
    Then within "60s" node "restored-1" accepts http payload for host "backup-branch-room-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"probe","latency":1}
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION restored_summaries TO metric_summaries;
      """
    And http payload is posted to node "restored-1" with host "backup-branch-room-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"alpha","latency":30}
      """
    And http payload is posted to node "restored-1" with host "backup-branch-room-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"beta","latency":40}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"alpha"} | "samples":2 | "total":100 | "first_latency":70 | "last_latency":30 | "latency_p0":15.0
      key={"tenant":"beta"} | "samples":2 | "total":120 | "first_latency":80 | "last_latency":40 | "latency_p0":25.0
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  Scenario Outline: A keyspace the restoring node could never hold beside its archive's description is refused before anything changes on <cluster_size> nodes
    Given restored-1 starts with execution-data-memory-bytes = 6MiB
    And restored-1 starts with execution-relay-encoded-bytes = 384KiB
    And restored-1 starts with execution-relay-decoded-bytes = 384KiB
    And restored-1 starts with execution-relay-scratch-bytes = 192KiB
    And restored-1 starts with endpoint-http-max-request-body-bytes = 64KiB
    And restored-1 starts with public-listener-http1-buffer-bytes = 8KiB
    And restored-2 starts with execution-data-memory-bytes = 6MiB
    And restored-2 starts with execution-relay-encoded-bytes = 384KiB
    And restored-2 starts with execution-relay-decoded-bytes = 384KiB
    And restored-2 starts with execution-relay-scratch-bytes = 192KiB
    And restored-2 starts with endpoint-http-max-request-body-bytes = 64KiB
    And restored-2 starts with public-listener-http1-buffer-bytes = 8KiB
    And restored-3 starts with execution-data-memory-bytes = 6MiB
    And restored-3 starts with execution-relay-encoded-bytes = 384KiB
    And restored-3 starts with execution-relay-decoded-bytes = 384KiB
    And restored-3 starts with execution-relay-scratch-bytes = 192KiB
    And restored-3 starts with endpoint-http-max-request-body-bytes = 64KiB
    And restored-3 starts with public-listener-http1-buffer-bytes = 8KiB
    And runtime replication is configured with replica count <replica_count> and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    When a large branch state restore workload is created
    And round 1 of 4 large deduplicator keys is posted for tenant "large"
    And the large branch state subscription is closed
    Then the current leader node is saved as placeholder "leader"
    When the CLI backs up "domain {{domain}} --timeout 120s" from node "{{leader}}" into "never-fits.nvxb" reporting JSON
    Then the CLI backup succeeded with a JSON report naming domain "{{domain}}"
    Given the cluster is replaced by a fresh <cluster_size> node cluster whose nodes are named "restored"
    Then the current leader node is saved as placeholder "leader"
    # The class holds the archive's description, or the four keys of one mebibyte each, and never
    # both.
    When the CLI restores "domain {{domain}} --dry-run" from "never-fits.nvxb" on node "{{leader}}" reporting JSON
    Then the CLI restore failed with JSON error code "RESTORE_REFUSED" and a message containing "archived branch state of 'unique_key_filter' in domain '{{domain}}' could not be prepared"
    When the CLI restores "domain {{domain}}" from "never-fits.nvxb" on node "{{leader}}" reporting JSON
    Then the CLI restore failed with JSON error code "RESTORE_REFUSED" and a message containing "bytes of restore metadata, and the node has room for"
    And within "30s" node "{{leader}}" grants its whole data memory
    # The refused restores created nothing, and the configuration alone needs no room for keys.
    When the CLI restores "domain {{domain}} --without-state" from "never-fits.nvxb" on node "{{leader}}" reporting JSON
    Then the CLI restore succeeded, restoring domain "{{domain}}" with 0 resource versions and 22 models

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |
