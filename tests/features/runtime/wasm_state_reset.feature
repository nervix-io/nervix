Feature: Coordinated WASM processor state reset
  A reset starts a new durable guest-state lifetime for exactly the requested processor scope.
  Records already completed before the reset remain completed, and records admitted afterwards
  can observe only the new lifetime.

  Scenario Outline: Resetting one WASM branch survives restart and leaves its sibling lifetime intact
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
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
    Then the relay subscription does not receive a payload within "1500ms"
    When WASM processor "counting_guest" state is reset for branch
      """
      {"tenant":"alpha"}
      """
    And WASM processor "counting_guest" state is reset for branch
      """
      {"tenant":"alpha"}
      """
    And the cluster is restarted
    Then node "node-1" eventually observes a stable leader
    And within "10s" DESCRIBE WASM PROCESSOR "counting_guest" on the leader node contains
      """
      state reset: READY, branch, generation 2
      state reset reason: GUEST
      state reset readiness: READY
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION counted_events_subscription TO counted_events;
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":2}
      """
    Then within "10s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"beta"} | "tenant":"beta" | "note":"even"
      """
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":2}
      """
    Then the relay subscription does not receive a payload within "1500ms"
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":3}
      """
    Then within "10s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "note":"even"
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  Scenario Outline: Resetting an unparametrized WASM processor starts one explicit fresh lifetime
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has state-counting WASM processor fixture resource directory "wasm_processor"
    And an unparametrized state-counting WASM reset graph is running
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"root","sequence":1}
      """
    Then the relay subscription does not receive a payload within "1500ms"
    When WASM processor "counting_guest" unparametrized state is reset
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"root","sequence":2}
      """
    Then the relay subscription does not receive a payload within "1500ms"
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"root","sequence":3}
      """
    Then within "10s" the relay subscription receives payloads containing all fragments
      """
      "tenant":"unparametrized" | "note":"even"
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  @slots_3
  Scenario Outline: Reset drains accepted buffered output once and cancels the old branch timer
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has timeout-buffering WASM processor fixture resource directory "wasm_processor"
    And a parametrized timeout-buffering WASM reset graph is running
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":1}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":1}
      """
    And WASM processor "counting_guest" state is reset for branch
      """
      {"tenant":"alpha"}
      """
    Then within "10s" the relay subscription receives payloads in order
      """
      "tenant":"alpha"
      "tenant":"beta"
      """
    And the relay subscription does not receive a payload within "1500ms"
    # The guest's timer bounds its buffering from above only: a node that applies a newer runtime
    # revision during the hold, as every node does after a failover, asks the guest to release
    # what it buffers.
    When the runtime revision each node applied is recorded
    And the next relay subscription payload is timed
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":2}
      """
    Then within "5s" the timed relay subscription payload arrives no sooner than "3s" after publication and contains all fragments, unless a node applied a newer runtime revision
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "note":"released"
      """
    And the relay subscription does not receive a payload within "1500ms"

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  Scenario: Fresh guest initialization failure preserves the pre-publication lifetime
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a 1 node nervix cluster is started
    And node "node-1" has state-counting WASM processor fixture resource directory "wasm_processor"
    And a parametrized state-counting WASM reset graph is running
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":1}
      """
    Then the relay subscription does not receive a payload within "1500ms"
    When fresh WASM reset guest initialization fails on every node
    And WASM processor "counting_guest" state reset for branch fails
      """
      {"tenant":"alpha"}
      """
    Then the last command error contains
      """
      failed to initialize fresh guest state for WASM processor 'counting_guest'
      """
    When fresh WASM reset guest initialization succeeds again on every node
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":2}
      """
    Then within "10s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "note":"even"
      """
    When WASM processor "counting_guest" state is reset for branch
      """
      {"tenant":"alpha"}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":3}
      """
    Then the relay subscription does not receive a payload within "1500ms"

  Scenario: Failed generation publication aborts preparation and preserves the current lifetime
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a 1 node nervix cluster is started
    And node "node-1" has state-counting WASM processor fixture resource directory "wasm_processor"
    And a parametrized state-counting WASM reset graph is running
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":1}
      """
    Then the relay subscription does not receive a payload within "1500ms"
    When WASM reset generation publications for domain "{{domain}}" fail
    And WASM processor "counting_guest" state reset for branch fails
      """
      {"tenant":"alpha"}
      """
    Then the last command error contains
      """
      failed to publish a new guest-state generation for WASM processor 'counting_guest'
      """
    And domain "{{domain}}" has WASM reset publication failure state delivered
    When the WASM reset publication failure for domain "{{domain}}" is cleared
    Then domain "{{domain}}" has WASM reset publication failure state disabled
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":2}
      """
    Then within "10s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "note":"even"
      """
    When WASM processor "counting_guest" state is reset for branch
      """
      {"tenant":"alpha"}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":3}
      """
    Then the relay subscription does not receive a payload within "1500ms"

  Scenario: One request reference cannot select two reset scopes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a 1 node nervix cluster is started
    And node "node-1" has state-counting WASM processor fixture resource directory "wasm_processor"
    And a parametrized state-counting WASM reset graph is running
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":1}
      """
    When WASM processor "counting_guest" state reset for branch fails
      """
      {"unexpected":"alpha"}
      """
    Then the last command error contains
      """
      reset target does not match WASM processor 'counting_guest' parametrization
      """
    When WASM processor "counting_guest" state is reset for branch
      """
      {"tenant":"alpha"}
      """
    And WASM processor "counting_guest" state reset for branch with the same request fails
      """
      {"tenant":"beta"}
      """
    Then the last command error contains
      """
      conflicts with the reset already publishing for WASM processor 'counting_guest'
      """

  Scenario: A follower forwards reset validation and coordination to the leader
    Given runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    When leadership is transferred to node "node-2"
    Then node "node-1" eventually reports leader "node-2"
    When WASM processor "counting_guest" state reset through node "node-1" for branch fails
      """
      {"tenant":"alpha"}
      """
    Then the last command error contains
      """
      domain '{{domain}}' does not exist
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And WASM processor "counting_guest" state reset through node "node-1" for branch fails
      """
      {"tenant":"alpha"}
      """
    Then the last command error contains
      """
      domain '{{domain}}' is not running
      """
    When these Plexus commands are executed on the leader node
      """
      START;
      """
    And WASM processor "counting_guest" state reset through node "node-1" for branch fails
      """
      {"tenant":"alpha"}
      """
    Then the last command error contains
      """
      WASM processor 'counting_guest' does not exist in domain '{{domain}}'
      """
    When these Plexus commands are executed on the leader node
      """
      STOP;
      """
    Given node "node-1" has state-counting WASM processor fixture resource directory "wasm_processor"
    And a parametrized state-counting WASM reset graph is running in the existing domain
    When WASM processor "counting_guest" state reset through node "node-1" for branch fails
      """
      {"unexpected":"alpha"}
      """
    Then the last command error contains
      """
      reset target does not match WASM processor 'counting_guest' parametrization
      """
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":0}
      """
    When WASM processor "counting_guest" state is reset through node "node-1" for branch
      """
      {"tenant":"alpha"}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":1}
      """
    Then the relay subscription does not receive a payload within "1500ms"
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":2}
      """
    Then within "10s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "note":"even"
      """

  Scenario: A committed reset that did not become ready is retried without starting another lifetime
    Given runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And a 3 node nervix cluster is started
    And node "node-1" has state-counting WASM processor fixture resource directory "wasm_processor"
    And a parametrized state-counting WASM reset graph is running
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":1}
      """
    Then the relay subscription does not receive a payload within "1500ms"
    When the next WASM reset readiness publication for domain "{{domain}}" fails
    And WASM processor "counting_guest" state reset for branch fails
      """
      {"tenant":"alpha"}
      """
    Then the last command error contains
      """
      reset was committed but its new lifetime is not usable
      """
    And within "10s" DESCRIBE WASM PROCESSOR "counting_guest" on the leader node contains
      """
      state reset: PUBLISHING, branch, generation 2
      """
    And within "10s" DESCRIBE WASM PROCESSOR "counting_guest" on the leader node contains
      """
      state reset readiness: AWAITING_USABLE_EXECUTION
      """
    When WASM processor "counting_guest" state reset for branch with a different request fails
      """
      {"tenant":"alpha"}
      """
    Then the last command error contains
      """
      conflicts with the reset already publishing for WASM processor 'counting_guest'
      """
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":2}
      """
    Then the relay subscription does not receive a payload within "1500ms"
    When WASM processor "counting_guest" state is reset for branch
      """
      {"tenant":"alpha"}
      """
    Then within "10s" DESCRIBE WASM PROCESSOR "counting_guest" on the leader node contains
      """
      state reset: READY, branch, generation 2
      """
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":3}
      """
    Then the relay subscription does not receive a payload within "1500ms"
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":4}
      """
    Then within "10s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "note":"even"
      """

  # Only the owner's memory holds the fresh guest's first state when the reset finishes, and the
  # copies the disk and the replica still have belong to the lifetime it replaced.
  Scenario Outline: A reset is ready while neither a disk nor a replica takes its first state on <cluster_size> nodes
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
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
    Then within "30s" the 2 branches of WASM PROCESSOR "counting_guest" have revision 1 on disk and on <replica_count> replicas
    When runtime state snapshots wait for stable storage on every node
    And runtime state replica installations fail on every node
    And WASM processor "counting_guest" state is reset for branch
      """
      {"tenant":"alpha"}
      """
    Then within "10s" DESCRIBE WASM PROCESSOR "counting_guest" on the leader node contains
      """
      state reset: READY, branch, generation 2
      """
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":2}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":2}
      """
    Then within "10s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"beta"} | "tenant":"beta" | "note":"even"
      """
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":3}
      """
    Then within "10s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "note":"even"
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  # The replica takes no copy from the reset until the owner is gone, so the only guest state it
  # holds belongs to the lifetime the reset replaced. Consensus committed the new every-branch
  # generation, so the promoted replica starts both branches empty in generation 2.
  Scenario: A reset whose owner is lost before its first copy starts the new lifetime empty
    Given runtime replication is configured with replica count 1 and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And node "node-1" has state-counting WASM processor fixture resource directory "wasm_processor"
    And a non-node-1-owned unparametrized state-counting WASM reset graph is running
    When these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "wasm_processor" "counting_guest" is saved as placeholder "lost_owner"
    And the first replica for scheduled "wasm_processor" "counting_guest" in the last cluster status is saved as placeholder "promoted_replica"
    When http payload is posted to node "{{lost_owner}}" with host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":1}
      """
    Then within "30s" the 1 branches of WASM PROCESSOR "counting_guest" have revision 1 on disk and on 1 replicas
    When runtime state replica installations fail on every node
    And WASM processor "counting_guest" unparametrized state is reset
    Then within "10s" DESCRIBE WASM PROCESSOR "counting_guest" on the leader node contains
      """
      state reset: READY, unparametrized, generation 2
      """
    When node "{{lost_owner}}" is stopped
    Then node "{{promoted_replica}}" eventually observes a stable leader
    And within "60s" node "{{promoted_replica}}" eventually reports scheduled "wasm_processor" "counting_guest" owner equals placeholder "promoted_replica"
    When runtime state replica installations succeed again on every node
    And http payload is posted to node "{{promoted_replica}}" with host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":2}
      """
    Then the relay subscription does not receive a payload within "1500ms"
    When http payload is posted to node "{{promoted_replica}}" with host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":3}
      """
    Then within "10s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"unparametrized" | "note":"even"
      """

  # Each lifetime counts its saves from the start. When alpha's new lifetime is saved for the second
  # time, the replica holds a second save already, of the lifetime the reset ended.
  Scenario: A promoted replica continues a reset branch from the saves of its new lifetime
    Given runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And node "node-1" has state-counting WASM processor fixture resource directory "wasm_processor"
    And a non-node-1-owned parametrized state-counting WASM reset graph is running
    When these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "wasm_processor" "counting_guest" is saved as placeholder "lost_owner"
    And the first replica for scheduled "wasm_processor" "counting_guest" in the last cluster status is saved as placeholder "promoted_replica"
    When http payload is posted to node "{{lost_owner}}" with host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":1}
      """
    And http payload is posted to node "{{lost_owner}}" with host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":1}
      """
    Then within "30s" the 2 branches of WASM PROCESSOR "counting_guest" have published revision 1
    When http payload is posted to node "{{lost_owner}}" with host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":2}
      """
    And http payload is posted to node "{{lost_owner}}" with host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":2}
      """
    Then within "10s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "note":"even"
      key={"tenant":"beta"} | "tenant":"beta" | "note":"even"
      """
    And within "30s" the 2 branches of WASM PROCESSOR "counting_guest" have revision 2 on disk and on 1 replicas
    When WASM processor "counting_guest" state is reset for branch
      """
      {"tenant":"alpha"}
      """
    And http payload is posted to node "{{lost_owner}}" with host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":3}
      """
    Then within "30s" the 2 branches of WASM PROCESSOR "counting_guest" have revision 2 on disk and on 1 replicas
    When node "{{lost_owner}}" is stopped
    Then node "{{promoted_replica}}" eventually observes a stable leader
    And within "60s" node "{{promoted_replica}}" eventually reports scheduled "wasm_processor" "counting_guest" owner equals placeholder "promoted_replica"
    # The promoted replica counts alpha's next message as the second of its new lifetime, and beta's
    # as the third.
    When http payload is posted to node "{{promoted_replica}}" with host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":4}
      """
    And http payload is posted to node "{{promoted_replica}}" with host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":3}
      """
    Then within "10s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "note":"even"
      """
    When http payload is posted to node "{{promoted_replica}}" with host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":4}
      """
    Then within "10s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"beta"} | "tenant":"beta" | "note":"even"
      """

  Scenario: A reset survives owner failover and cannot be resurrected by the former owner
    Given runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And node "node-1" has state-counting WASM processor fixture resource directory "wasm_processor"
    And a non-node-1-owned parametrized state-counting WASM reset graph is running
    When these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "wasm_processor" "counting_guest" is saved as placeholder "former_owner"
    And the first replica for scheduled "wasm_processor" "counting_guest" in the last cluster status is saved as placeholder "promoted_replica"
    When http payload is posted to node "{{former_owner}}" with host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":1}
      """
    And http payload is posted to node "{{former_owner}}" with host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":1}
      """
    Then the relay subscription does not receive a payload within "1500ms"
    When http payload is posted to node "{{former_owner}}" with host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":2}
      """
    Then within "10s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"beta"} | "tenant":"beta" | "note":"even"
      """
    When WASM processor "counting_guest" state is reset for branch
      """
      {"tenant":"alpha"}
      """
    Then within "30s" the 2 branches of WASM PROCESSOR "counting_guest" have their newest revision on disk and on 1 replicas
    When node "{{former_owner}}" is stopped
    Then node "{{promoted_replica}}" eventually observes a stable leader
    And within "60s" node "{{promoted_replica}}" eventually reports scheduled "wasm_processor" "counting_guest" owner equals placeholder "promoted_replica"
    When http payload is posted to node "{{promoted_replica}}" with host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":3}
      """
    And http payload is posted to node "{{promoted_replica}}" with host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":2}
      """
    Then the relay subscription does not receive a payload within "1500ms"
    When http payload is posted to node "{{promoted_replica}}" with host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":3}
      """
    And http payload is posted to node "{{promoted_replica}}" with host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":4}
      """
    Then within "10s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "note":"even"
      key={"tenant":"beta"} | "tenant":"beta" | "note":"even"
      """
    When node "{{former_owner}}" is started
    Then node "{{promoted_replica}}" eventually observes a stable leader
    And within "60s" node "{{promoted_replica}}" eventually reports scheduled "wasm_processor" "counting_guest" owner equals placeholder "promoted_replica"
    When http payload is posted to node "{{promoted_replica}}" with host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":4}
      """
    And http payload is posted to node "{{promoted_replica}}" with host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":5}
      """
    Then the relay subscription does not receive a payload within "1500ms"
    When http payload is posted to node "{{promoted_replica}}" with host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":6}
      """
    And http payload is posted to node "{{promoted_replica}}" with host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":5}
      """
    Then within "10s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"beta"} | "tenant":"beta" | "note":"even"
      key={"tenant":"alpha"} | "tenant":"alpha" | "note":"even"
      """

  @wasm_guest_state_reset @deloxide_stress
  Scenario Outline: A WASM guest replaces the state lifetime of its own branch and leaves its sibling counting
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has WASM processor fixture resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE wasm_guest_reset_filter;
      UPLOAD RESOURCE wasm_guest_reset_filter VERSION '{{wasm_processor}}';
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
      CREATE VHOST edge guest-reset-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/metrics';
      CREATE HTTP ENDPOINT INGESTOR metric_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING metric_codec
        TO raw_metrics
        INHERIT ALL
        PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WASM PROCESSOR filter_even_rows FROM raw_metrics
        USING RESOURCE wasm_guest_reset_filter VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        PARAMETRIZED BY by_tenant
        TO filtered_metrics
        SET value = value, tenant = tenant;
      CREATE SUBSCRIPTION filtered_metrics_subscription TO filtered_metrics;
      START;
      """
    And http payload is posted to host "guest-reset-{{test_id}}.example.com" path "/metrics"
      """
      {"value":1,"tenant":"alpha"}
      """
    And http payload is posted to host "guest-reset-{{test_id}}.example.com" path "/metrics"
      """
      {"value":1,"tenant":"beta"}
      """
    Then the relay subscription does not receive a payload within "1500ms"
    When http payload is posted to host "guest-reset-{{test_id}}.example.com" path "/metrics"
      """
      {"value":-500,"tenant":"alpha"}
      """
    Then within "60s" WASM processor "filter_even_rows" completes a guest-requested state reset
    When http payload is posted to host "guest-reset-{{test_id}}.example.com" path "/metrics"
      """
      {"value":2,"tenant":"beta"}
      """
    Then within "10s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"beta"} | "tenant":"beta" | "value":2
      """
    When http payload is posted to host "guest-reset-{{test_id}}.example.com" path "/metrics"
      """
      {"value":3,"tenant":"alpha"}
      """
    Then the relay subscription does not receive a payload within "1500ms"
    When http payload is posted to host "guest-reset-{{test_id}}.example.com" path "/metrics"
      """
      {"value":4,"tenant":"alpha"}
      """
    Then within "10s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "value":4
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  Scenario Outline: A guest request from a timeout callback discards the output that callback buffered
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has guest-requested-reset WASM processor fixture resource directory "wasm_processor"
    And an unparametrized timeout-buffering WASM reset graph is running
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"root","sequence":1}
      """
    Then within "60s" WASM processor "counting_guest" completes a guest-requested state reset
    And the relay subscription does not receive a payload within "5s"
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"root","sequence":2}
      """
    Then within "15s" the relay subscription receives payloads containing all fragments
      """
      "tenant":"unparametrized" | "note":"released"
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  Scenario: A failed guest-requested reset is reported and leaves the previous lifetime usable
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a 1 node nervix cluster is started
    And node "node-1" has WASM processor fixture resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE wasm_guest_reset_filter;
      UPLOAD RESOURCE wasm_guest_reset_filter VERSION '{{wasm_processor}}';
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
      CREATE VHOST edge guest-reset-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/metrics';
      CREATE HTTP ENDPOINT INGESTOR metric_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING metric_codec
        TO raw_metrics
        INHERIT ALL
        PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WASM PROCESSOR filter_even_rows FROM raw_metrics
        USING RESOURCE wasm_guest_reset_filter VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        PARAMETRIZED BY by_tenant
        TO filtered_metrics
        SET value = value, tenant = tenant;
      CREATE SUBSCRIPTION filtered_metrics_subscription TO filtered_metrics;
      START;
      """
    And http payload is posted to host "guest-reset-{{test_id}}.example.com" path "/metrics"
      """
      {"value":1,"tenant":"alpha"}
      """
    Then the relay subscription does not receive a payload within "1500ms"
    When fresh WASM reset guest initialization fails on every node
    And http payload is posted to host "guest-reset-{{test_id}}.example.com" path "/metrics"
      """
      {"value":-500,"tenant":"alpha"}
      """
    Then within "30s" the active session observes a server error containing
      """
      wasm processor 'filter_even_rows' in domain '{{domain}}' could not replace the guest-state lifetime its guest requested
      """
    When fresh WASM reset guest initialization succeeds again on every node
    And http payload is posted to host "guest-reset-{{test_id}}.example.com" path "/metrics"
      """
      {"value":2,"tenant":"alpha"}
      """
    Then within "10s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "value":2
      """


  Scenario Outline: Rebinding a WASM module starts a fresh lifetime in every branch
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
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
    Then the relay subscription does not receive a payload within "1500ms"
    When these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE wasm_reset_guest VERSION '{{wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """
      REBIND RESOURCE wasm_reset_guest TO VERSION 2;
      """
    Then the last command output contains
      """
      rebound 1 of 1 usage(s) of resource 'wasm_reset_guest' to version 2
      """
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":2}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":2}
      """
    Then the relay subscription does not receive a payload within "1500ms"
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":3}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":3}
      """
    Then within "10s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "note":"even"
      key={"tenant":"beta"} | "tenant":"beta" | "note":"even"
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  Scenario Outline: An upload and a no-op rebind keep every WASM guest lifetime
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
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
    Then the relay subscription does not receive a payload within "1500ms"
    When these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE wasm_reset_guest VERSION '{{wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """
      REBIND RESOURCE wasm_reset_guest TO VERSION 1;
      """
    Then the last command output contains
      """
      rebound 0 of 1 usage(s) of resource 'wasm_reset_guest' to version 1
      """
    And the last command output contains
      """
      quiesce level: DYNAMIC
      """
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":2}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":2}
      """
    Then within "10s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "note":"even"
      key={"tenant":"beta"} | "tenant":"beta" | "note":"even"
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  Scenario Outline: A rebound WASM module keeps only its new lifetime through a cluster restart
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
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
      {"tenant":"beta","sequence":1}
      """
    Then the relay subscription does not receive a payload within "1500ms"
    When these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE wasm_reset_guest VERSION '{{wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """
      REBIND RESOURCE wasm_reset_guest TO VERSION 2;
      """
    Then the last command output contains
      """
      rebound 1 of 1 usage(s) of resource 'wasm_reset_guest' to version 2
      """
    When the cluster is restarted
    Then node "node-1" eventually observes a stable leader
    And node "node-1" eventually reports status containing "{{domain}} status=Running"
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION counted_events_subscription TO counted_events;
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":2}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":2}
      """
    Then the relay subscription does not receive a payload within "1500ms"
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":3}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":3}
      """
    Then within "10s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "note":"even"
      key={"tenant":"beta"} | "tenant":"beta" | "note":"even"
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE WASM PROCESSOR counting_guest;
      """
    Then the last command output contains
      """
      USING RESOURCE wasm_reset_guest VERSION 2
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  Scenario Outline: A rebind rejected by an unusable module keeps the previous binding and its guest lifetimes
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has state-counting WASM processor fixture resource directory "wasm_processor"
    And node "node-1" has state-counting WASM processor fixture resource directory "wasm_unusable"
    And resource directory "wasm_unusable" additionally contains
      """
      {
        "processors/filter_even.wasm": "not a WebAssembly module"
      }
      """
    And a parametrized state-counting WASM reset graph is running
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":1}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":1}
      """
    Then the relay subscription does not receive a payload within "1500ms"
    When these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE wasm_reset_guest VERSION '{{wasm_unusable}}';
      """
    And these Plexus commands fail with "invalid WASM PROCESSOR 'counting_guest' in domain '{{domain}}'"
      """
      REBIND RESOURCE wasm_reset_guest TO VERSION 2;
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE WASM PROCESSOR counting_guest;
      """
    Then the last command output contains
      """
      USING RESOURCE wasm_reset_guest VERSION 1
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION counted_events_retained TO counted_events;
      """
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":2}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":2}
      """
    Then within "10s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "note":"even"
      key={"tenant":"beta"} | "tenant":"beta" | "note":"even"
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  Scenario Outline: A rebinding of two usages resets guest lifetimes only when the whole batch activates
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has state-counting WASM processor fixture resource directory "wasm_processor"
    And node "node-1" has state-counting WASM processor fixture resource directory "wasm_unusable"
    And resource directory "wasm_unusable" additionally contains
      """
      {
        "processors/filter_even.wasm": "not a WebAssembly module"
      }
      """
    And a parametrized state-counting WASM reset graph with a second usage of its resource is running
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":1}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":1}
      """
    Then the relay subscription does not receive a payload within "1500ms"
    When these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE wasm_reset_guest VERSION '{{wasm_unusable}}';
      """
    And these Plexus commands fail with "invalid WASM PROCESSOR"
      """
      REBIND RESOURCE wasm_reset_guest TO VERSION 2;
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE WASM PROCESSOR counting_guest;
      """
    Then the last command output contains
      """
      USING RESOURCE wasm_reset_guest VERSION 1
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE WASM PROCESSOR secondary_guest;
      """
    Then the last command output contains
      """
      USING RESOURCE wasm_reset_guest VERSION 1
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION counted_events_retained TO counted_events;
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":2}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":2}
      """
    Then within "10s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "note":"even"
      key={"tenant":"beta"} | "tenant":"beta" | "note":"even"
      """
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":3}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":3}
      """
    Then the relay subscription does not receive a payload within "1500ms"
    When these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE wasm_reset_guest VERSION '{{wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """
      REBIND RESOURCE wasm_reset_guest TO VERSION 3;
      """
    Then the last command output contains
      """
      rebound 2 of 2 usage(s) of resource 'wasm_reset_guest' to version 3
      """
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":4}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":4}
      """
    Then the relay subscription does not receive a payload within "1500ms"
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":5}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":5}
      """
    Then within "10s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "note":"even"
      key={"tenant":"beta"} | "tenant":"beta" | "note":"even"
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  Scenario Outline: A coordinated reset after a rebinding starts another lifetime on the rebound module
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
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
    Then the relay subscription does not receive a payload within "1500ms"
    When these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE wasm_reset_guest VERSION '{{wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """
      REBIND RESOURCE wasm_reset_guest TO VERSION 2;
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":2}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":2}
      """
    Then the relay subscription does not receive a payload within "1500ms"
    When WASM processor "counting_guest" state is reset for branch
      """
      {"tenant":"alpha"}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":3}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":3}
      """
    Then within "10s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"beta"} | "tenant":"beta" | "note":"even"
      """
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":4}
      """
    Then within "10s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "note":"even"
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |
