@window_copy_recovery
Feature: A window that continues from an older copy reports the rows it lost
  A window confirms each row as it takes the row in, so a branch that continues from a copy older
  than its last confirmed row has lost the rows after that copy. Nothing sends them again, nothing
  counts them twice, and the node that continues the window reports the recovery.

  The list that says which branches exist belongs to their parametrizer's partition, and reaches a
  replica apart from the copies of their windows. A branch that the promoted replica's list does not
  name ends there with every row its copy holds, and the node reports that as well.

  The server with that list can be lost while the window's own server runs on. The window restores
  nothing then, and still loses the rows of a branch that the recovered list does not name. Its
  server reports that in the same way, once.

  Background:
    Given runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA reading (tenant STRING, value I64);
      CREATE SCHEMA summary (tenant STRING, samples I64, total I64);
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT (tenant string, value integer);
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 30m MAX BRANCHES 2 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE RELAY summaries SCHEMA summary PARAMETRIZED BY by_tenant;
      CREATE VHOST edge copy-recovery-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TO readings INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR copied_window FROM readings
        WIDTH 3 MESSAGES STEP 3 MESSAGES PARAMETRIZED BY by_tenant
        TO summaries SET tenant = FIRST(input.tenant), samples = COUNT(input.value),
          total = SUM(input.value);
      START;
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "window_processor" "copied_window" is saved as placeholder "owner"
    And the first replica for scheduled "window_processor" "copied_window" in the last cluster status is saved as placeholder "replica"

  Scenario: A promoted replica continues from its last copy, reports the recovery and counts no row twice
    When http payload is posted to node "{{replica}}" with host "copy-recovery-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","value":10}
      """
    And http payload is posted to node "{{replica}}" with host "copy-recovery-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","value":100}
      """
    Given window processor "copied_window" has complete checkpoints for both branches on replica "{{replica}}" of owner "{{owner}}"
    # From here the replica keeps the copy it holds: the owner's later copies never reach it.
    When runtime state replicas stop following their owners
    And http payload is posted to node "{{replica}}" with host "copy-recovery-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","value":20}
      """
    And http payload is posted to node "{{replica}}" with host "copy-recovery-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","value":200}
      """
    Then within "30s" a client of every node sees window "copied_window" hold 4 rows
    When node "{{owner}}" is stopped
    Then within "90s" node "{{replica}}" eventually reports scheduled "window_processor" "copied_window" owner equals placeholder "replica"
    And node "{{replica}}" observability metric "nervix_window_state_recoveries_total" with labels eventually equals 1
      """
      domain="{{domain}}"
      window="copied_window"
      physical_node_id="{{replica}}"
      """
    And node "{{replica}}" eventually observes a stable leader
    # A subscription waits for every node its own node counts as a member, so the stopped owner has
    # to be gone from that count first.
    And within "90s" node "{{replica}}" eventually reports status containing "raft member '{{owner}}' is not currently visible in gossip"
    When these Plexus commands are executed on node "{{replica}}"
      """
      CREATE SUBSCRIPTION recovered_summaries TO summaries;
      """
    And http payload is posted to node "{{replica}}" with host "copy-recovery-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","value":30}
      """
    And http payload is posted to node "{{replica}}" with host "copy-recovery-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","value":300}
      """
    And http payload is posted to node "{{replica}}" with host "copy-recovery-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","value":40}
      """
    And http payload is posted to node "{{replica}}" with host "copy-recovery-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","value":400}
      """
    # The rows the window confirmed after the replica's copy, 20 and 200, are lost; none is counted
    # twice.
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "samples":3 | "total":80
      key={"tenant":"beta"} | "samples":3 | "total":800
      """

  Scenario: A promoted replica ends a branch its list of branches lacks, reports it and starts its next window empty
    When http payload is posted to node "{{replica}}" with host "copy-recovery-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","value":10}
      """
    Then within "30s" a client of every node sees window "copied_window" hold 1 rows
    Given a node other than "{{owner}}" holds the current list of branches of parametrizer "by_tenant"
    # From here the replica keeps the list that names only acme, and goes on taking the copies of
    # the windows.
    When replicas keep the lists of branches they hold
    And http payload is posted to node "{{replica}}" with host "copy-recovery-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","value":100}
      """
    Then within "30s" a client of every node sees window "copied_window" hold 2 rows
    Given window processor "copied_window" has complete checkpoints for both branches on replica "{{replica}}" of owner "{{owner}}", beside an older list of branches
    When runtime state replicas stop following their owners
    And node "{{owner}}" is stopped
    Then within "90s" node "{{replica}}" eventually reports scheduled "window_processor" "copied_window" owner equals placeholder "replica"
    And node "{{replica}}" observability metric "nervix_window_state_recoveries_total" with labels eventually equals 1
      """
      domain="{{domain}}"
      window="copied_window"
      physical_node_id="{{replica}}"
      """
    And node "{{replica}}" observability metric "nervix_graph_node_lost_branches_total" with labels eventually equals 1
      """
      domain="{{domain}}"
      kind="window_processor"
      node="copied_window"
      physical_node_id="{{replica}}"
      """
    And node "{{replica}}" eventually observes a stable leader
    And within "90s" node "{{replica}}" eventually reports status containing "raft member '{{owner}}' is not currently visible in gossip"
    When these Plexus commands are executed on node "{{replica}}"
      """
      CREATE SUBSCRIPTION recovered_summaries TO summaries;
      """
    And http payload is posted to node "{{replica}}" with host "copy-recovery-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","value":30}
      """
    And http payload is posted to node "{{replica}}" with host "copy-recovery-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","value":300}
      """
    And http payload is posted to node "{{replica}}" with host "copy-recovery-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","value":40}
      """
    And http payload is posted to node "{{replica}}" with host "copy-recovery-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","value":400}
      """
    And http payload is posted to node "{{replica}}" with host "copy-recovery-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","value":500}
      """
    # The branch of beta ended with the row 100 its copy held: its next window counts only what came
    # after the takeover.
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "samples":3 | "total":80
      key={"tenant":"beta"} | "samples":3 | "total":1200
      """

  # The window runs on a server that did not take the list over, or on the one that did.
  Scenario Outline: A server that stayed up ends a branch the recovered list lacks and reports it once, on <window_server>
    Then a node other than placeholders "owner" and "replica" is saved as placeholder "third"
    When these Plexus commands are executed on the leader node
      """
      RELOCATE WINDOW PROCESSOR copied_window ONTO NODE {{<window_server>}} IGNORE PREFERENCES;
      """
    Then within "90s" node "{{<window_server>}}" eventually reports scheduled "window_processor" "copied_window" owner equals placeholder "<window_server>"
    When http payload is posted to node "{{replica}}" with host "copy-recovery-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","value":10}
      """
    Then within "30s" a client of every node sees window "copied_window" hold 1 rows
    Given a node other than "{{owner}}" holds the current list of branches of parametrizer "by_tenant"
    # From here the server that takes the list over keeps the one that names only acme.
    When replicas keep the lists of branches they hold
    And http payload is posted to node "{{replica}}" with host "copy-recovery-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","value":100}
      """
    Then within "30s" a client of every node sees window "copied_window" hold 2 rows
    # The window has moved away from the server with the list, which is all that stops here.
    When node "{{owner}}" is stopped
    Then within "90s" node "{{replica}}" eventually reports scheduled "relay" "readings" owner equals placeholder "replica"
    And node "{{<window_server>}}" observability metric "nervix_graph_node_lost_branches_total" with labels eventually equals 1
      """
      domain="{{domain}}"
      kind="window_processor"
      node="copied_window"
      physical_node_id="{{<window_server>}}"
      """
    And node "{{replica}}" eventually observes a stable leader
    And within "90s" node "{{replica}}" eventually reports status containing "raft member '{{owner}}' is not currently visible in gossip"
    When these Plexus commands are executed on node "{{replica}}"
      """
      CREATE SUBSCRIPTION recovered_summaries TO summaries;
      """
    And http payload is posted to node "{{replica}}" with host "copy-recovery-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","value":30}
      """
    And http payload is posted to node "{{replica}}" with host "copy-recovery-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","value":300}
      """
    And http payload is posted to node "{{replica}}" with host "copy-recovery-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","value":40}
      """
    And http payload is posted to node "{{replica}}" with host "copy-recovery-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","value":400}
      """
    And http payload is posted to node "{{replica}}" with host "copy-recovery-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","value":500}
      """
    # The branch of beta ended with the row 100 it held. The branch of acme went on with its row 10.
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "samples":3 | "total":80
      key={"tenant":"beta"} | "samples":3 | "total":1200
      """
    # The parametrizer keeps two branches, so a third tenant ends one of them with its two rows. The
    # partition decided that itself, so it is no loss.
    Given client "reader" is connected to node "{{replica}}"
    When http payload is posted to node "{{replica}}" with host "copy-recovery-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","value":50}
      """
    And http payload is posted to node "{{replica}}" with host "copy-recovery-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","value":600}
      """
    And http payload is posted to node "{{replica}}" with host "copy-recovery-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","value":60}
      """
    And http payload is posted to node "{{replica}}" with host "copy-recovery-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","value":700}
      """
    Then within "30s" client "reader" sees window "copied_window" hold 4 rows
    When http payload is posted to node "{{replica}}" with host "copy-recovery-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"gamma","value":1000}
      """
    Then within "30s" client "reader" sees window "copied_window" hold 3 rows
    And node "{{<window_server>}}" observability metric "nervix_graph_node_lost_branches_total" with labels eventually equals 1
      """
      domain="{{domain}}"
      kind="window_processor"
      node="copied_window"
      physical_node_id="{{<window_server>}}"
      """

    Examples:
      | window_server |
      | third         |
      | replica       |
