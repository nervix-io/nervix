@staging_room @deloxide_stress_restore
Feature: Backups, restores and saved rows share a node's staging area
  A node writes archives, and state on its way to or from another node, into one staging area of
  limited size. A backup or a restore that finds too little room there waits for all it needs, and
  holds nothing of the area while it waits. Rows a relay accepted never depend on that room: a node
  whose area is full saves them straight into its store.

  # The archive takes more than half of the area, so a second copy of its state never fits beside
  # it. The restore keeps the archive there and converts the state in the one mebibyte left.
  Scenario Outline: A backup larger than half of the staging area completes and is restored through the same area
    Given node-1 starts with runtime-snapshot-staging-bytes = 8MiB
    And node-2 starts with runtime-snapshot-staging-bytes = 8MiB
    And node-3 starts with runtime-snapshot-staging-bytes = 8MiB
    And runtime replication is configured with replica count <replica_count> and snapshot interval "10m"
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    When a materialized restore workload with 1 relays is created
    And round 1 of 1024 KiB materialized rows is submitted for 6 tenants
    Then within "60s" the materialized generators report round 1, 1024 KiB, 1 relays and 6 tenants
    When the materialized summary subscription "summary_subscription" is closed
    Then the current leader node is saved as placeholder "leader"
    When the CLI backs up "domain {{domain}} --timeout 120s" from node "{{leader}}" into "staged.nvxb" reporting JSON
    Then the CLI backup succeeded with a JSON report naming domain "{{domain}}"
    And backup archive "staged.nvxb" is larger than 5 MiB
    Given the restore coordinator uses remote placement in a multi-node cluster
    When the CLI restores "domain {{domain}} --as {{domain}}_restored" from "staged.nvxb" on node "{{leader}}" reporting JSON
    Then the CLI restore reports domain "{{domain}}_restored" as "STOPPED" at start version 1
    When the CLI backs up "domain {{domain}}_restored --timeout 120s" from node "{{leader}}" into "restored.nvxb" reporting JSON
    Then the CLI backup succeeded with a JSON report naming domain "{{domain}}_restored"
    And backup archives "staged.nvxb" and "restored.nvxb" preserve complete domain "{{domain}}" restored as stopped domain "{{domain}}_restored"

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  # The leader keeps the first archive, five of its eight mebibytes, until a client has taken it.
  # Neither the second backup nor the restore fits beside it, and each has its turn once it is gone.
  Scenario Outline: A backup and a restore wait while an archive nobody downloaded fills the staging area
    Given node-1 starts with runtime-snapshot-staging-bytes = 8MiB
    And node-2 starts with runtime-snapshot-staging-bytes = 8MiB
    And node-3 starts with runtime-snapshot-staging-bytes = 8MiB
    And runtime replication is configured with replica count <replica_count> and snapshot interval "10m"
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    When a materialized restore workload with 1 relays is created
    And round 1 of 1024 KiB materialized rows is submitted for 4 tenants
    Then within "60s" the materialized generators report round 1, 1024 KiB, 1 relays and 4 tenants
    When the materialized summary subscription "summary_subscription" is closed
    Then the current leader node is saved as placeholder "leader"
    When the CLI backs up "domain {{domain}} --timeout 120s" from node "{{leader}}" into "earlier.nvxb" reporting JSON
    Then the CLI backup succeeded with a JSON report naming domain "{{domain}}"
    When the session backs up the cluster on node "{{leader}}" without downloading its archive
    And the CLI begins backing up "domain {{domain}} --timeout 120s" from node "{{leader}}" into "waited.nvxb" in the background
    And restore "DOMAIN {{domain}} AS {{domain}}_restored" of backup archive "earlier.nvxb" is streamed to node "{{leader}}" under execution reference "waiting-restore" in the background
    Then the background restore stream remains pending for "5s"
    And the background CLI backup remains pending for "1s"
    When the backup's archive is downloaded from node "{{leader}}"
    Then the downloaded archive matches the backup's summary
    And within "120s" the background CLI backup finishes
    And the CLI backup succeeded with a JSON report naming domain "{{domain}}"
    And the background restore stream completes with a known outcome
    When the CLI backs up "domain {{domain}}_restored --timeout 120s" from node "{{leader}}" into "restored.nvxb" reporting JSON
    Then the CLI backup succeeded with a JSON report naming domain "{{domain}}_restored"
    And backup archives "earlier.nvxb" and "restored.nvxb" preserve complete domain "{{domain}}" restored as stopped domain "{{domain}}_restored"

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  # The kept archive leaves the relay's node no staging room at all, from before its rows arrive
  # until it stops. No other node holds a copy of those rows.
  Scenario Outline: Rows accepted while an archive fills the staging area survive an orderly restart
    Given node-1 starts with runtime-snapshot-staging-bytes = 4MiB
    And node-2 starts with runtime-snapshot-staging-bytes = 4MiB
    And node-3 starts with runtime-snapshot-staging-bytes = 4MiB
    And runtime replication is configured with replica count 0 and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And node "node-1" has resource directory "filler_dir" holding a 3 MiB file
    When a materialized restore workload with 1 relays is created
    And these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE filler;
      UPLOAD RESOURCE filler VERSION '{{filler_dir}}';
      """
    Then the current leader node is saved as placeholder "leader"
    When these Plexus statements are executed on the leader node
      """
      RELOCATE RELAY state_0 ONTO NODE {{leader}} IGNORE PREFERENCES;
      """
    And the session backs up the cluster's configuration on node "{{leader}}" without downloading its archive
    And round 1 of 256 KiB materialized rows is submitted for 4 tenants
    Then within "60s" the materialized generators report round 1, 256 KiB, 1 relays and 4 tenants
    When the cluster is restarted
    And these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION restarted_summaries TO summaries;
      """
    Then within "180s" the materialized generators report round 1, 256 KiB, 1 relays and 4 tenants

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
