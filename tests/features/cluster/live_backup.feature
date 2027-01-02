Feature: A live backup of a domain that changes meanwhile
  A live backup pauses nothing, so its domain can change while the servers that own its state read
  it. The archive still holds the domain as it was at one moment. Each scenario holds an owner once
  it knows which state it has to read and before it reads any of it, changes the domain, and lets
  the owner go on.

  Scenario Outline: A live backup holds the state of a branch that was reset while its owner read it on <cluster_size> nodes
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "10m"
    And the production sticky scheduler is configured
    And schema change drain timeout is configured as "120s"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has state-counting WASM processor fixture resource directory "wasm_processor"
    And a parametrized state-counting WASM reset graph is running
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":1}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":1}
      """
    Then within "30s" the 2 branches of WASM PROCESSOR "counting_guest" have published revision 1
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":2}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":2}
      """
    Then within "30s" the 2 branches of WASM PROCESSOR "counting_guest" have published revision 2
    When these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "wasm_processor" "counting_guest" is saved as placeholder "owner"
    And the current leader node is saved as placeholder "leader"
    Given node "{{owner}}" will wait before its copy for a backup of domain "{{domain}}"
    When the CLI begins backing up "domain {{domain}} --without-pause" from node "{{leader}}" into "live.nvxb" in the background
    Then node "{{owner}}" waits before its copy for the backup of domain "{{domain}}"
    When WASM processor "counting_guest" state is reset for branch
      """
      {"tenant":"alpha"}
      """
    Then within "30s" DESCRIBE WASM PROCESSOR "counting_guest" on the leader node contains
      """
      state reset: READY, branch, generation 2
      """
    When node "{{owner}}" begins its copy for the backup of domain "{{domain}}"
    Then the background CLI backup finishes
    And the CLI backup succeeded with a JSON report naming domain "{{domain}}"
    When the CLI backs up "domain {{domain}}" from node "{{leader}}" into "paused.nvxb" reporting JSON
    Then the CLI backup succeeded with a JSON report naming domain "{{domain}}"
    And backup archives "live.nvxb" and "paused.nvxb" have identical guest saves

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  Scenario Outline: A live backup holds the rows of a relay whose domain stopped while its owner read it on <cluster_size> nodes
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "10m"
    And the production sticky scheduler is configured
    And schema change drain timeout is configured as "120s"
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( tenant STRING, value I64, source STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, value integer, source string );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 30m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY state SCHEMA event PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE VHOST edge live-backup-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/state';
      CREATE HTTP ENDPOINT INGESTOR ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO state INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
          FLUSH IMMEDIATE;
      START;
      """
    And http payload is posted to host "live-backup-{{test_id}}.example.com" path "/state"
      """
      {"tenant":"alpha","value":1,"source":"alpha-first"}
      """
    And http payload is posted to host "live-backup-{{test_id}}.example.com" path "/state"
      """
      {"tenant":"beta","value":2,"source":"beta-state"}
      """
    And http payload is posted to host "live-backup-{{test_id}}.example.com" path "/state"
      """
      {"tenant":"alpha","value":3,"source":"alpha-state"}
      """
    Then within "30s" node "node-1" eventually reports materialized state for relay "state" containing
      """
      {"branch":{"tenant":"alpha"},"fields":{"source":"alpha-state","tenant":"alpha","value":3}}
      """
    And within "30s" node "node-1" eventually reports materialized state for relay "state" containing
      """
      {"branch":{"tenant":"beta"},"fields":{"source":"beta-state","tenant":"beta","value":2}}
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "relay" "state" is saved as placeholder "owner"
    And the current leader node is saved as placeholder "leader"
    Given node "{{owner}}" will wait before its copy for a backup of domain "{{domain}}"
    When the CLI begins backing up "domain {{domain}} --without-pause" from node "{{leader}}" into "live.nvxb" in the background
    Then node "{{owner}}" waits before its copy for the backup of domain "{{domain}}"
    # STOP returns once every server took the domain down, so the rows have left memory.
    When these Plexus commands are executed on the leader node
      """
      STOP;
      """
    And node "{{owner}}" begins its copy for the backup of domain "{{domain}}"
    Then the background CLI backup finishes
    And the CLI backup succeeded with a JSON report naming domain "{{domain}}"
    When the CLI backs up "domain {{domain}}" from node "{{leader}}" into "stopped.nvxb" reporting JSON
    Then the CLI backup succeeded with a JSON report naming domain "{{domain}}"
    And backup archives "live.nvxb" and "stopped.nvxb" have identical materialized generations

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  # The former owner either forgot the state or keeps an older copy as its replica. Neither is what
  # the archive must hold.
  Scenario Outline: A live backup holds the state of a processor that moved while its owner read it, with <replica_count> replicas
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "10m"
    And the production sticky scheduler is configured
    And schema change drain timeout is configured as "120s"
    And a 3 node nervix cluster is started
    And node "node-1" has state-counting WASM processor fixture resource directory "wasm_processor"
    And a node-1-owned parametrized state-counting WASM reset graph is running
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":1}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":1}
      """
    Then within "30s" the 2 branches of WASM PROCESSOR "counting_guest" have published revision 1
    And the current leader node is saved as placeholder "leader"
    Given node "node-1" will wait before its copy for a backup of domain "{{domain}}"
    When the CLI begins backing up "domain {{domain}} --without-pause" from node "{{leader}}" into "live.nvxb" in the background
    Then node "node-1" waits before its copy for the backup of domain "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      RELOCATE WASM PROCESSOR counting_guest ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then within "60s" node "node-1" eventually reports scheduled "wasm_processor" "counting_guest" with "owner=node-2"
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":2}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":2}
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "note":"even"
      key={"tenant":"beta"} | "tenant":"beta" | "note":"even"
      """
    And within "30s" the 2 branches of WASM PROCESSOR "counting_guest" have published revision 3
    When node "node-1" begins its copy for the backup of domain "{{domain}}"
    Then the background CLI backup finishes
    And the CLI backup succeeded with a JSON report naming domain "{{domain}}"
    When the CLI backs up "domain {{domain}}" from node "{{leader}}" into "paused.nvxb" reporting JSON
    Then the CLI backup succeeded with a JSON report naming domain "{{domain}}"
    And backup archives "live.nvxb" and "paused.nvxb" have identical guest saves

    Examples:
      | replica_count |
      | 0             |
      | 1             |

  Scenario: A live backup that runs out of time names the change that had its domain read again
    Given schema change drain timeout is configured as "5s"
    And a 1 node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( value I64 );
      CREATE RELAY state SCHEMA event UNPARAMETRIZED WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      START;
      """
    Given node "node-1" will wait before its copy for a backup of domain "{{domain}}"
    When the CLI begins backing up "domain {{domain}} --without-pause" from node "node-1" into "late.nvxb" in the background
    Then node "node-1" waits before its copy for the backup of domain "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE RELAY added SCHEMA event UNPARAMETRIZED;
      """
    Then the background CLI backup remains pending for "6s"
    When node "node-1" begins its copy for the backup of domain "{{domain}}"
    Then the background CLI backup finishes
    And the CLI backup failed with JSON error code "BACKUP_REFUSED"
    And the CLI backup failure mentions "timed out waiting to capture domain '{{domain}}'"
    And the CLI backup failure mentions "domain '{{domain}}' schedule changed"
    # The next one finds nothing left behind by the one that failed.
    When the CLI backs up "domain {{domain}} --without-pause" from node "node-1" into "live.nvxb" reporting JSON
    Then the CLI backup succeeded with a JSON report naming domain "{{domain}}"
