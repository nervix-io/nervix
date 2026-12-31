Feature: Coordinated WASM processor state reset
  A reset starts a new durable guest-state lifetime for exactly the requested processor scope.
  Records already completed before the reset remain completed, and records admitted afterwards
  can observe only the new lifetime.

  @execution_resource_plan
  Scenario Outline: Plexus resets one WASM branch through the public command path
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
    When these Plexus commands are executed through the client on the leader node
      """
      RESET WASM PROCESSOR counting_guest STATE FOR BRANCH KEY { tenant = 'alpha' };
      """
    Then within "10s" DESCRIBE WASM PROCESSOR "counting_guest" on the leader node contains
      """
      state reset: READY, branch, generation 2
      state reset reason: TRANSACTION
      state reset readiness: READY
      """
    And within "30s" the 2 branches of WASM PROCESSOR "counting_guest" have their newest revision on disk and on <replica_count> replicas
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
      key={"tenant":"beta"} | "tenant":"beta" | "note":"even"
      """
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":3}
      """
    Then within "10s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "note":"even"
      """

    When these Plexus commands are executed through the client on the leader node
      """
      RESET WASM PROCESSOR counting_guest STATE FOR BRANCH KEY { tenant = 'beta' };
      """
    Then within "10s" DESCRIBE WASM PROCESSOR "counting_guest" on the leader node contains
      """
      state reset: READY, branch, generation 3
      state reset reason: TRANSACTION
      state reset readiness: READY
      """
    And within "30s" the 2 branches of WASM PROCESSOR "counting_guest" have their newest revision on disk and on <replica_count> replicas

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  # Two branches may live at once, so the third key evicts one of the first two. The unit then
  # compares every branch it runs with the list its partition publishes. A reset gives a branch a
  # fresh guest and leaves it the same branch, so the unit finds the one that stays in the list and
  # keeps it running. Both are reset, because which of them was idle for longer is the partition's to
  # judge. Gamma's row comes first: the unit has seen gamma then, and runs one branch beside it.
  Scenario Outline: A branch keeps running after its reset when another branch leaves its partition on <cluster_size> nodes
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has state-counting WASM processor fixture resource directory "wasm_processor"
    And a parametrized state-counting WASM reset graph is running
    When these Plexus commands are executed on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET MAX BRANCHES 2;
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":1}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":1}
      """
    Then within "30s" the 2 branches of WASM PROCESSOR "counting_guest" have revision 1 on disk and on <replica_count> replicas
    When WASM processor "counting_guest" state is reset for all branches
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","sequence":1}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","sequence":2}
      """
    Then within "10s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"gamma"} | "tenant":"gamma" | "note":"even"
      """
    And cluster observability metric "nervix_branch_evictions_total" with labels eventually totals 1
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      reason="lru"
      """
    And within "30s" the 2 branches of WASM PROCESSOR "counting_guest" have their newest revision on disk and on <replica_count> replicas

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  # A reset prepares one branch's fresh guest on the data side of the processor's unit, so the
  # unit keeps taking the input of its other branches while the preparation is under way. The unit
  # takes no branch-lifecycle snapshot of its own while a reset prepares, so the preparation stays
  # held for longer than the 100ms snapshot interval before the sibling's input arrives.
  Scenario Outline: A branch reset that is still preparing keeps its sibling branch running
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
    When the next reset preparation of WASM processor "counting_guest" is held
    And these Plexus commands begin executing in the background
      """
      RESET WASM PROCESSOR counting_guest STATE FOR BRANCH KEY { tenant = 'alpha' };
      """
    Then within "60s" the reset preparation of WASM processor "counting_guest" reaches its hold
    When physical time passes for "1s"
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":2}
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"beta"} | "tenant":"beta" | "note":"even"
      """
    When the held reset preparation of WASM processor "counting_guest" is released
    Then within "60s" the background Plexus execution reaches a successful outcome
    And within "10s" DESCRIBE WASM PROCESSOR "counting_guest" on the leader node contains
      """
      state reset: READY, branch, generation 2
      state reset reason: TRANSACTION
      state reset readiness: READY
      """
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":2}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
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

  @wasm_reset_authority_recovery @deloxide_stress
  Scenario Outline: A branch reset survives authority refusals in both application attempts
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
    When the next 2 WASM reset publications for domain "{{domain}}" lose authority
    And this Plexus command request with execution reference "authority-reset-{{test_id}}" is executed on the leader node
      """
      RESET WASM PROCESSOR counting_guest STATE FOR BRANCH KEY { tenant = 'alpha' };
      """
    Then the last command request succeeded
    And domain "{{domain}}" has consumed 2 WASM reset publication authority refusals
    And within "10s" DESCRIBE WASM PROCESSOR "counting_guest" on the leader node contains
      """
      state reset: READY, branch, generation 2
      """
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":2}
      """
    And this Plexus command request with execution reference "authority-reset-{{test_id}}" is executed on the leader node
      """
      RESET WASM PROCESSOR counting_guest STATE FOR BRANCH KEY { tenant = 'alpha' };
      """
    Then the last command request succeeded
    And within "10s" DESCRIBE WASM PROCESSOR "counting_guest" on the leader node contains
      """
      state reset: READY, branch, generation 2
      """
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":3}
      """
    Then within "10s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "note":"even"
      """
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":2}
      """
    Then within "10s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"beta"} | "tenant":"beta" | "note":"even"
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  @wasm_reset_publication_failure @deloxide_stress
  Scenario Outline: A genuine reset publication failure retains its failed command outcome
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has state-counting WASM processor fixture resource directory "wasm_processor"
    And WASM reset generation publications for domain "{{domain}}" fail
    And a parametrized state-counting WASM reset graph is running
    Then domain "{{domain}}" has WASM reset publication failure state pending
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":1}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":1}
      """
    When this Plexus command request with execution reference "failed-reset-{{test_id}}" is executed on the leader node
      """
      RESET WASM PROCESSOR counting_guest STATE FOR BRANCH KEY { tenant = 'alpha' };
      """
    Then the last command error contains
      """
      failed to publish a new guest-state generation for WASM processor 'counting_guest'
      """
    And the last command request has a known failed outcome
    And domain "{{domain}}" has WASM reset publication failure state delivered
    When the WASM reset publication failure for domain "{{domain}}" is cleared
    Then domain "{{domain}}" has WASM reset publication failure state disabled
    When this Plexus command request with execution reference "failed-reset-{{test_id}}" is executed on the leader node
      """
      RESET WASM PROCESSOR counting_guest STATE FOR BRANCH KEY { tenant = 'alpha' };
      """
    Then the last command error contains
      """
      failed to publish a new guest-state generation for WASM processor 'counting_guest'
      """
    And the last command request has a known failed outcome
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

  Scenario Outline: Retrying a Plexus reset keeps the selected branch's new lifetime
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has state-counting WASM processor fixture resource directory "wasm_processor"
    And a parametrized state-counting WASM reset graph is running
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":1}
      """
    And this Plexus command request with execution reference "retry-reset-{{test_id}}" is executed on the leader node
      """
      RESET WASM PROCESSOR counting_guest STATE FOR BRANCH KEY { tenant = 'alpha' };
      """
    Then the last command request succeeded
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":2}
      """
    And this Plexus command request with execution reference "retry-reset-{{test_id}}" is executed on the leader node
      """
      RESET WASM PROCESSOR counting_guest STATE FOR BRANCH KEY { tenant = 'alpha' };
      """
    Then the last command request succeeded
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

  Scenario: A reset reply lost across a leader change keeps its command identity
    Given runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And a 3 node nervix cluster is started
    And node "node-1" has state-counting WASM processor fixture resource directory "wasm_processor"
    And a parametrized state-counting WASM reset graph is running
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":1}
      """
    Then the current leader node is saved as placeholder "old_leader"
    And a node other than placeholder "old_leader" is saved as placeholder "new_leader"
    Given command response delivery on node "{{old_leader}}" pauses after execution
    When the active session begins this Plexus command request with execution reference "lost-reset-{{test_id}}" in the background
      """
      RESET WASM PROCESSOR counting_guest STATE FOR BRANCH KEY { tenant = 'alpha' };
      """
    Then the command response delivery pause on node "{{old_leader}}" is reached
    When the background command request connection is dropped
    And the command response delivery pause on node "{{old_leader}}" is released
    And leadership is transferred from node "{{old_leader}}" to node "{{new_leader}}"
    Then node "{{new_leader}}" eventually reports leader "{{new_leader}}"
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":2}
      """
    And this Plexus command request with execution reference "lost-reset-{{test_id}}" is executed on the leader node
      """
      RESET WASM PROCESSOR counting_guest STATE FOR BRANCH KEY { tenant = 'alpha' };
      """
    Then the last command request succeeded
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION counted_events_subscription TO counted_events;
      """
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":3}
      """
    Then within "10s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "note":"even"
      """

  Scenario Outline: An expired reset identity cannot start a guest-state lifetime
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has state-counting WASM processor fixture resource directory "wasm_processor"
    And a parametrized state-counting WASM reset graph is running
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":1}
      """
    And this Plexus command request with an execution reference created "1h" before now is executed on the leader node
      """
      RESET WASM PROCESSOR counting_guest STATE FOR BRANCH KEY { tenant = 'alpha' };
      """
    Then the last command error contains
      """
      has expired
      """
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":2}
      """
    Then within "10s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "note":"even"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Invalid Plexus reset selections leave the active branch unchanged
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has state-counting WASM processor fixture resource directory "wasm_processor"
    And a <placement> parametrized state-counting WASM reset graph is running
    And node "node-1" eventually reports leader "node-1"
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":1}
      """
    And this Plexus command request is executed on the leader node
      """
      <command>
      """
    Then the last command error contains
      """
      <error>
      """
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":2}
      """
    Then within "10s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "note":"even"
      """

    Examples:
      | cluster_size | replica_count | placement        | command                                                                         | error                                                            |
      | 1            | 0             | node-1-owned     | RESET WASM PROCESSOR missing_guest STATE FOR BRANCH KEY { tenant = 'alpha' };   | does not exist                                                   |
      | 3            | 1             | non-node-1-owned | RESET WASM PROCESSOR missing_guest STATE FOR BRANCH KEY { tenant = 'alpha' };   | does not exist                                                   |
      | 1            | 0             | node-1-owned     | RESET WASM PROCESSOR counting_guest STATE FOR UNPARAMETRIZED;                   | invalid branch scope                                             |
      | 3            | 1             | non-node-1-owned | RESET WASM PROCESSOR counting_guest STATE FOR UNPARAMETRIZED;                   | invalid branch scope                                             |
      | 1            | 0             | node-1-owned     | RESET WASM PROCESSOR counting_guest STATE FOR BRANCH KEY { tenant = 7 };        | state branch key field 'tenant' requires an exact STRING literal |
      | 3            | 1             | non-node-1-owned | RESET WASM PROCESSOR counting_guest STATE FOR BRANCH KEY { tenant = 7 };        | state branch key field 'tenant' requires an exact STRING literal |
      | 1            | 0             | node-1-owned     | RESET WASM PROCESSOR counting_guest STATE FOR BRANCH KEY { absent = 'alpha' };  | state branch key fields do not match the declared branch schema  |
      | 3            | 1             | non-node-1-owned | RESET WASM PROCESSOR counting_guest STATE FOR BRANCH KEY { absent = 'alpha' };  | state branch key fields do not match the declared branch schema  |
      | 1            | 0             | node-1-owned     | RESET WASM PROCESSOR counting_guest STATE FOR BRANCH KEY { tenant = 'unseen' }; | no active execution for the selected branch                      |
      | 3            | 1             | non-node-1-owned | RESET WASM PROCESSOR counting_guest STATE FOR BRANCH KEY { tenant = 'unseen' }; | no active execution for the selected branch                      |

  Scenario Outline: A reset acts on the active domain and leaves the same processor of another domain counting
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has state-counting WASM processor fixture resource directory "wasm_processor"
    And a parametrized state-counting WASM reset graph is running on host "wasm-kept-{{test_id}}.example.com"
    And the active domain is saved as placeholder "kept_domain"
    And client "operator" is connected to the leader node
    And the active domain is "{{kept_domain}}_reset"
    And a parametrized state-counting WASM reset graph is running
    And the active domain is saved as placeholder "reset_domain"
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":1}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":1}
      """
    And http payload is posted to host "wasm-kept-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":1}
      """
    Then the relay subscription does not receive a payload within "1500ms"
    When client "operator" executes these Plexus commands
      """
      USE {{reset_domain}};
      RESET WASM PROCESSOR counting_guest STATE FOR BRANCH KEY { tenant = 'alpha' };
      """
    Then client "operator" active domain is "{{reset_domain}}"
    And within "10s" DESCRIBE WASM PROCESSOR "counting_guest" on the leader node contains
      """
      state reset: READY, branch, generation 2
      state reset reason: TRANSACTION
      state reset readiness: READY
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
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":2}
      """
    Then within "10s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"beta"} | "tenant":"beta" | "note":"even"
      """
    When this Plexus command request with execution reference "domain-reset-{{test_id}}" is executed on the leader node
      """
      RESET WASM PROCESSOR counting_guest STATE FOR BRANCH KEY { tenant = 'beta' };
      """
    Then the last command request succeeded
    Given the active domain is "{{kept_domain}}"
    When this Plexus command request with execution reference "domain-reset-{{test_id}}" is executed on the leader node
      """
      RESET WASM PROCESSOR counting_guest STATE FOR BRANCH KEY { tenant = 'beta' };
      """
    Then the last command error contains
      """
      conflicts by domain
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION counted_events_subscription TO counted_events;
      """
    And http payload is posted to host "wasm-kept-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":2}
      """
    Then within "10s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "note":"even"
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  Scenario Outline: A reset without an active domain is refused and plans nothing
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has state-counting WASM processor fixture resource directory "wasm_processor"
    And a parametrized state-counting WASM reset graph is running
    And the active domain is saved as placeholder "reset_domain"
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":1}
      """
    Given client "operator" is connected to the leader node
    When client "operator" executes these Plexus commands
      """
      BEGIN;
      """
    And client "operator" selects domain ""
    And client "operator" fails to execute these Plexus commands
      """
      RESET WASM PROCESSOR counting_guest STATE FOR BRANCH KEY { tenant = 'alpha' };
      """
    Then the last command error contains
      """
      no active domain selected
      """
    When client "operator" selects domain "{{reset_domain}}"
    And client "operator" executes these Plexus commands
      """
      REVERT;
      """
    Given the active domain is ""
    When these Plexus commands fail with "no active domain selected"
      """
      RESET WASM PROCESSOR counting_guest STATE FOR BRANCH KEY { tenant = 'alpha' };
      """
    Given the active domain is "{{reset_domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION counted_events_subscription TO counted_events;
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":2}
      """
    Then within "10s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "note":"even"
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  Scenario Outline: Plexus all-branch reset replaces each active branch together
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
    When these Plexus commands are executed through the client on the leader node
      """
      RESET WASM PROCESSOR counting_guest STATE FOR ALL BRANCHES;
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

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  Scenario Outline: Plexus unparametrized reset starts one fresh guest lifetime
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has state-counting WASM processor fixture resource directory "wasm_processor"
    And an unparametrized state-counting WASM reset graph is running
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"root","sequence":1}
      """
    When these Plexus commands are executed through the client on the leader node
      """
      RESET WASM PROCESSOR counting_guest STATE FOR UNPARAMETRIZED;
      """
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

  Scenario Outline: An ordered transaction reports and applies its WASM reset effect
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has state-counting WASM processor fixture resource directory "wasm_processor"
    And a parametrized state-counting WASM reset graph is running
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":1}
      """
    Given client "owner" is connected to the leader node
    When client "owner" executes these Plexus commands
      """
      BEGIN;
      RESET WASM PROCESSOR counting_guest STATE FOR BRANCH KEY { tenant = 'alpha' };
      """
    Then client "owner" transaction id is saved as placeholder "transaction_id"
    When client "owner" executes these Plexus commands
      """
      COMMIT;
      """
    Then transaction "{{transaction_id}}" eventually has state "COMMITTED"
    When client "owner" executes these Plexus commands
      """
      DESCRIBE TRANSACTION '{{transaction_id}}' FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /report/operations/0/operation/kind = "RESET_WASM_STATE"
      /report/execution_steps/0/actual/outcome/status = "APPLIED"
      """
    When client "owner" executes these Plexus commands
      """
      DESCRIBE TRANSACTION '{{transaction_id}}';
      """
    Then the last command output contains
      """
      processor=counting_guest
      """
    And the last command output contains
      """
      WASM_STATE_RESET
      """
    When client "owner" executes these Plexus commands
      """
      SHOW WASM PROCESSOR counting_guest STATE header;
      """
    Then the last client outcome reports WASM reset phase "READY" at generation 2
    And the last command output does not contain
      """
      {"tenant":"alpha"}
      """
    When client "owner" executes these Plexus commands
      """
      SHOW WASM PROCESSOR counting_guest STATE header FORMAT JSON;
      """
    Then the last command output contains
      """
      "outcome": "table"
      """
    And the last command output contains
      """
      "table": "header"
      """
    And the last command output does not contain
      """
      {"tenant":"alpha"}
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
      state reset reason: OPERATOR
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

  @retained_task_handles
  Scenario Outline: Resetting every WASM branch replaces two interleaved branch lifetimes together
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
    When WASM processor "counting_guest" state is reset for all branches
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

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  # Eight partitions move beta from partition 1 to 5 and leave gamma in 1. Beta's next record makes
  # partition 5 take beta's guest state over. The scenario holds that takeover once partition 1 gave
  # the state away and before partition 5 has it, so beta runs in neither for the whole reset.
  # The guest notes every second record of a branch as even. Beta's records 2 and 3 wait for the
  # takeover when the reset begins and record 4 joins them after it: counted afresh only record 3
  # is even, and on top of the old count 2 and 4 would be. An ingestor may put records that reach it
  # together into one batch, and the guest counts a batch once, so the scenario sends a record only
  # after the one before it has left the ingestor.
  @wasm_reset_moving_branch
  Scenario Outline: A reset of every WASM branch also starts the branch afresh that is still moving when the reset ends
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has state-counting WASM processor fixture resource directory "wasm_processor"
    And a state-counting WASM reset graph with 4 parametrizer partitions is running
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":1}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","sequence":1}
      """
    Then within "30s" the 2 branches of WASM PROCESSOR "counting_guest" have revision 1 on disk and on <replica_count> replicas
    When the next partition install of WASM processor "counting_guest" is held
    And these Plexus commands are executed through the client on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":2}
      """
    Then within "60s" the partition install of WASM processor "counting_guest" reaches its hold
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":3}
      """
    Then cluster observability metric "nervix_messages_total" with labels eventually totals 1
      """
      domain="{{domain}}"
      target_kind="RELAY"
      target="counted_input_events"
      direction="received"
      partition="5"
      """
    And within "30s" cluster observability metric "nervix_held_memory_by_holder_bytes" with labels eventually totals at least 1
      """
      holder="waiting_for_room"
      """
    When these Plexus commands are executed through the client on the leader node
      """
      RESET WASM PROCESSOR counting_guest STATE FOR ALL BRANCHES;
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":4}
      """
    And the held partition install of WASM processor "counting_guest" is released
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"beta"} | "tenant":"beta" | "note":"even"
      """
    And the relay subscription does not receive a payload within "1500ms"
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":5}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","sequence":2}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"beta"} | "tenant":"beta" | "note":"even"
      """
    And the relay subscription does not receive a payload within "1500ms"
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","sequence":3}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"gamma"} | "tenant":"gamma" | "note":"even"
      """
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" reports no partition transition

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  # Four partitions move beta from partition 5 to 1, where gamma stays. The scenario holds beta's
  # takeover and then the reset where it stopped gamma's guest, so beta's old state arrives in
  # partition 1 after the reset began to replace the guests there and before it publishes the new
  # lifetime. Beta's waiting record 2 runs only after the reset, as the first of the new count, so
  # record 3 is even. On top of the old count record 2 would be.
  @wasm_reset_moving_branch
  Scenario Outline: A reset of every WASM branch also starts the branch afresh whose move ends while the reset is prepared
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has state-counting WASM processor fixture resource directory "wasm_processor"
    And a state-counting WASM reset graph with 8 parametrizer partitions is running
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":1}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","sequence":1}
      """
    Then within "30s" the 2 branches of WASM PROCESSOR "counting_guest" have revision 1 on disk and on <replica_count> replicas
    When the next partition install of WASM processor "counting_guest" is held
    And these Plexus commands are executed through the client on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 4;
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":2}
      """
    Then within "60s" the partition install of WASM processor "counting_guest" reaches its hold
    When the next reset preparation of WASM processor "counting_guest" is held
    And these Plexus commands begin executing in the background
      """
      RESET WASM PROCESSOR counting_guest STATE FOR ALL BRANCHES;
      """
    Then within "60s" the reset preparation of WASM processor "counting_guest" reaches its hold
    When the held partition install of WASM processor "counting_guest" is released
    Then the relay subscription does not receive a payload within "1500ms"
    When the held reset preparation of WASM processor "counting_guest" is released
    Then within "60s" the background Plexus execution reaches a successful outcome
    And the relay subscription does not receive a payload within "1500ms"
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":3}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","sequence":2}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"beta"} | "tenant":"beta" | "note":"even"
      """
    And the relay subscription does not receive a payload within "1500ms"
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","sequence":3}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"gamma"} | "tenant":"gamma" | "note":"even"
      """
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" reports no partition transition

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  # Each partition counts the lifetimes of its guest state for itself, so after a reset the old
  # partitions are one lifetime ahead of those that a later partition change adds. Eight partitions
  # move beta from partition 1 to the new partition 5, and four move it back. Gamma stays in 1. The
  # first record after the growth is each branch's second since the reset, and the first one after the
  # shrink its fourth. So each note says that the guest went on with its count. The second growth moves
  # beta with what it counted in partition 1 since it came back, so its next record is the fifth, which
  # gets no note, and the one after that the sixth.
  @wasm_reset_then_partitions
  Scenario Outline: A branch keeps its count since a WASM reset when the partition count grows, shrinks and grows again
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has state-counting WASM processor fixture resource directory "wasm_processor"
    And a state-counting WASM reset graph with 4 parametrizer partitions is running
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":1}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","sequence":1}
      """
    Then within "30s" the 2 branches of WASM PROCESSOR "counting_guest" have revision 1 on disk and on <replica_count> replicas
    When these Plexus commands are executed through the client on the leader node
      """
      RESET WASM PROCESSOR counting_guest STATE FOR ALL BRANCHES;
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":2}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","sequence":2}
      """
    Then the relay subscription does not receive a payload within "1500ms"
    When these Plexus commands are executed through the client on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":3}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","sequence":3}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"beta"} | "tenant":"beta" | "note":"even"
      key={"tenant":"gamma"} | "tenant":"gamma" | "note":"even"
      """
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" reports no partition transition
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":4}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","sequence":4}
      """
    Then the relay subscription does not receive a payload within "1500ms"
    When these Plexus commands are executed through the client on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 4;
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":5}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","sequence":5}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"beta"} | "tenant":"beta" | "note":"even"
      key={"tenant":"gamma"} | "tenant":"gamma" | "note":"even"
      """
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" reports no partition transition
    When these Plexus commands are executed through the client on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":6}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","sequence":6}
      """
    Then the relay subscription does not receive a payload within "1500ms"
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":7}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","sequence":7}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"beta"} | "tenant":"beta" | "note":"even"
      key={"tenant":"gamma"} | "tenant":"gamma" | "note":"even"
      """
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" reports no partition transition

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  # Beta is first seen after the reset and after the count grew, in the new partition 5. Four
  # partitions move it to partition 1, which is one lifetime ahead of 5 because the reset reached it.
  # Beta's count comes along although its lifetime has the lower number.
  @wasm_reset_then_partitions
  Scenario Outline: A branch that began in a partition added after a WASM reset keeps its count when that partition goes away
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has state-counting WASM processor fixture resource directory "wasm_processor"
    And a state-counting WASM reset graph with 4 parametrizer partitions is running
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","sequence":1}
      """
    Then within "30s" the 1 branches of WASM PROCESSOR "counting_guest" have revision 1 on disk and on <replica_count> replicas
    When these Plexus commands are executed through the client on the leader node
      """
      RESET WASM PROCESSOR counting_guest STATE FOR ALL BRANCHES;
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;
      """
    Then within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" reports no partition transition
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":1}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","sequence":2}
      """
    Then the relay subscription does not receive a payload within "1500ms"
    When these Plexus commands are executed through the client on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 4;
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":2}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","sequence":3}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"beta"} | "tenant":"beta" | "note":"even"
      key={"tenant":"gamma"} | "tenant":"gamma" | "note":"even"
      """
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" reports no partition transition

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  # The relay accepted alpha's record 2 before the reset began and hands it to the processor while
  # the reset replaces alpha's guest. Its source sends it once. The record waits for the fresh guest
  # and is the first of the new count, so record 3 is even. Were it refused, record 3 would be first.
  @wasm_reset_accepted_record
  Scenario Outline: A record its relay accepted before a WASM reset runs once in the fresh branch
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
    Given relay owner fan-out for domain "{{domain}}" is paused before dispatch
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":2}
      """
    Then the relay owner fan-out pause for domain "{{domain}}" is reached
    When the next reset preparation of WASM processor "counting_guest" is held
    And these Plexus commands begin executing in the background
      """
      RESET WASM PROCESSOR counting_guest STATE FOR ALL BRANCHES;
      """
    Then within "60s" the reset preparation of WASM processor "counting_guest" reaches its hold
    When the relay owner fan-out pause for domain "{{domain}}" is released
    And the relay subscription does not receive a payload within "1500ms"
    When the held reset preparation of WASM processor "counting_guest" is released
    Then within "60s" the background Plexus execution reaches a successful outcome
    And relay owner fan-out for domain "{{domain}}" has finished
    And the relay subscription does not receive a payload within "1500ms"
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":3}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":2}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "note":"even"
      """
    And the relay subscription does not receive a payload within "1500ms"
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":3}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"beta"} | "tenant":"beta" | "note":"even"
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  # A server learns of a committed change a moment after the leader. Here the processor's server
  # applies the reset late, while alpha's record 2 waits on it for the reset. The gate of the reset
  # stays closed until that server knows how the reset went on, so the record waits as well, and runs
  # as the first of the new count. Were the gate opened earlier, the record would be refused, and
  # record 3 would be the first. A single server is never behind its own log, so this takes three.
  @wasm_reset_accepted_record @wasm_reset_late_node
  Scenario Outline: A record that waits for a WASM reset runs once although its node applies the reset's <entry> late
    Given runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And entity gate deadline is configured as "120s"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And node "node-1" has state-counting WASM processor fixture resource directory "wasm_processor"
    And a non-node-1-owned parametrized state-counting WASM reset graph is running
    When leadership is transferred to node "node-1"
    And these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "wasm_processor" "counting_guest" is saved as placeholder "processor_owner"
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":1}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":1}
      """
    Then within "30s" the 2 branches of WASM PROCESSOR "counting_guest" have revision 1 on disk and on 1 replicas
    Given relay owner fan-out for domain "{{domain}}" is paused before dispatch
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":2}
      """
    Then the relay owner fan-out pause for domain "{{domain}}" is reached
    Given node "{{processor_owner}}" holds back its application of the "WASM reset <entry>" of execution reference "late-reset-{{test_id}}"
    When the next reset preparation of WASM processor "counting_guest" is held
    And this Plexus command request with execution reference "late-reset-{{test_id}}" begins executing in the background on the leader node
      """
      RESET WASM PROCESSOR counting_guest STATE FOR ALL BRANCHES;
      """
    Then within "60s" the reset preparation of WASM processor "counting_guest" reaches its hold
    When the relay owner fan-out pause for domain "{{domain}}" is released
    And the relay subscription does not receive a payload within "1500ms"
    When the held reset preparation of WASM processor "counting_guest" is released
    Then node "{{processor_owner}}" holds back its application of the committed "WASM reset <entry>" of execution reference "late-reset-{{test_id}}"
    And the background command request has not completed within "1500ms"
    When node "{{processor_owner}}" applies the entries it held back
    Then the background command request succeeds
    And relay owner fan-out for domain "{{domain}}" has finished
    And the relay subscription does not receive a payload within "1500ms"
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":3}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":2}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "note":"even"
      """
    And the relay subscription does not receive a payload within "1500ms"
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":3}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"beta"} | "tenant":"beta" | "note":"even"
      """

    Examples:
      | entry       |
      | publication |
      | readiness   |

  # The gate of a reset opens by itself at its deadline. Here the processor's server has not learned
  # of the reset by then. The leader still records the reset as ready, so the server carries it out as
  # soon as it has caught up, and both branches count from the start. Were the reset given up at the
  # deadline instead, the processor would refuse every record from then on.
  @wasm_reset_late_node
  Scenario: A WASM reset ends although its gate opens before the owner's node applies it
    Given runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And entity gate deadline is configured as "20s"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And node "node-1" has state-counting WASM processor fixture resource directory "wasm_processor"
    And a non-node-1-owned parametrized state-counting WASM reset graph is running
    When leadership is transferred to node "node-1"
    And these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "wasm_processor" "counting_guest" is saved as placeholder "processor_owner"
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":1}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":1}
      """
    Then within "30s" the 2 branches of WASM PROCESSOR "counting_guest" have revision 1 on disk and on 1 replicas
    Given node "{{processor_owner}}" holds back its application of the "WASM reset publication" of execution reference "overtaken-reset-{{test_id}}"
    And node "node-1" holds back its application of the "WASM reset readiness" of execution reference "overtaken-reset-{{test_id}}"
    When this Plexus command request with execution reference "overtaken-reset-{{test_id}}" begins executing in the background on the leader node
      """
      RESET WASM PROCESSOR counting_guest STATE FOR ALL BRANCHES;
      """
    Then node "{{processor_owner}}" holds back its application of the committed "WASM reset publication" of execution reference "overtaken-reset-{{test_id}}"
    And node "node-1" holds back its application of the committed "WASM reset readiness" of execution reference "overtaken-reset-{{test_id}}"
    When node "node-1" applies the entries it held back
    And node "{{processor_owner}}" applies the entries it held back
    Then the background command request succeeds
    # Every node has carried the reset out before it applies a later change of the graph.
    When these Plexus commands are executed on the leader node
      """
      CREATE RELAY settled_events SCHEMA counted_output_event UNPARAMETRIZED;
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
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "note":"even"
      """
    And the relay subscription does not receive a payload within "1500ms"
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":3}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"beta"} | "tenant":"beta" | "note":"even"
      """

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

  # Only the runs that hold a reset's gate can activate it. A node that restarted holds it no longer,
  # so publishing the reset would leave its branch without a usable lifetime.
  Scenario: A reset whose gate a restarted node no longer holds preserves the current lifetime
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And entity gate deadline is configured as "120s"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And node "node-1" has state-counting WASM processor fixture resource directory "wasm_processor"
    And a node-1-owned parametrized state-counting WASM reset graph is running
    When leadership is transferred to node "node-1"
    And http payload is posted to node "node-1" with host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":1}
      """
    Then the relay subscription does not receive a payload within "1500ms"
    Given the entity gate for domain "{{domain}}" pauses after engagement
    When these Plexus commands begin executing in the background
      """
      RESET WASM PROCESSOR counting_guest STATE FOR BRANCH KEY { tenant = 'alpha' };
      """
    Then the entity gate pause for domain "{{domain}}" is reached
    When node "node-3" is stopped
    And node "node-3" is started
    Then node "node-1" eventually reports interconnect to "node-3" as "connected"
    And within "60s" node "node-1" eventually describes the current run of node "node-3" as recorded
    When the entity gate pause for domain "{{domain}}" is released
    Then the background Plexus execution fails with "run of node 'node-3' changed: the change counts on it"
    When http payload is posted to node "node-1" with host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":2}
      """
    Then within "20s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "note":"even"
      """
    When these Plexus commands are executed on the leader node
      """
      RESET WASM PROCESSOR counting_guest STATE FOR BRANCH KEY { tenant = 'alpha' };
      """
    And http payload is posted to node "node-1" with host "wasm-reset-{{test_id}}.example.com" path "/events"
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
    And WASM processor "counting_guest" state reset for branch fails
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
    And these Plexus commands begin executing in the background
      """
      RESET WASM PROCESSOR counting_guest STATE FOR BRANCH KEY { tenant = 'alpha' };
      """
    Then within "10s" the background Plexus execution reaches a successful outcome
    And within "10s" DESCRIBE WASM PROCESSOR "counting_guest" on the leader node contains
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
    Then within "30s" the 2 branches of WASM PROCESSOR "counting_guest" have revision 1 on disk and on 1 replicas
    When runtime state replica installations fail on every node
    And these Plexus commands begin executing in the background
      """
      RESET WASM PROCESSOR counting_guest STATE FOR ALL BRANCHES;
      """
    Then within "10s" the background Plexus execution reaches a successful outcome
    And within "10s" DESCRIBE WASM PROCESSOR "counting_guest" on the leader node contains
      """
      state reset: READY, all branches, generation 2
      """
    When node "{{lost_owner}}" is stopped
    Then node "{{promoted_replica}}" eventually observes a stable leader
    And within "60s" node "{{promoted_replica}}" eventually reports scheduled "wasm_processor" "counting_guest" owner equals placeholder "promoted_replica"
    When runtime state replica installations succeed again on every node
    And http payload is posted to node "{{promoted_replica}}" with host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":2}
      """
    And http payload is posted to node "{{promoted_replica}}" with host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":2}
      """
    Then the relay subscription does not receive a payload within "1500ms"
    When http payload is posted to node "{{promoted_replica}}" with host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":3}
      """
    And http payload is posted to node "{{promoted_replica}}" with host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":3}
      """
    Then within "10s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "note":"even"
      key={"tenant":"beta"} | "tenant":"beta" | "note":"even"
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
    And http payload is posted to node "{{lost_owner}}" with host "wasm-reset-{{test_id}}.example.com" path "/events"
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

  # Every server installs a committed reset as soon as it can. The replica's server is still busy with
  # a change of another domain here, so the owner begins alpha's new lifetime first, and tells the
  # replica a single time what changed. Beta's copy shows that the replica has asked for the changes
  # before its server installs the reset. Alpha gets no further message.
  Scenario: A replica that installs a reset later than its owner still copies the new lifetime
    Given runtime replication is configured with replica count 1 and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And node "node-1" has state-counting WASM processor fixture resource directory "wasm_processor"
    And a non-node-1-owned parametrized state-counting WASM reset graph is running
    And the active domain is saved as placeholder "reset_domain"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN other_{{test_id}};
      """
    And the active domain is "other_{{test_id}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE SCHEMA item ( id I64 );
      CREATE RELAY items SCHEMA item UNPARAMETRIZED;
      START;
      """
    And the active domain is "{{reset_domain}}"
    When these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "wasm_processor" "counting_guest" is saved as placeholder "owner"
    And the first replica for scheduled "wasm_processor" "counting_guest" in the last cluster status is saved as placeholder "replica"
    When leadership is transferred to node "{{owner}}"
    And http payload is posted to node "{{owner}}" with host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":1}
      """
    And http payload is posted to node "{{owner}}" with host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":1}
      """
    Then within "30s" the 2 branches of WASM PROCESSOR "counting_guest" have revision 1 on disk and on 1 replicas
    When the next reset preparation of WASM processor "counting_guest" is held
    And these Plexus commands begin executing in the background as "reset"
      """
      RESET WASM PROCESSOR counting_guest STATE FOR BRANCH KEY { tenant = 'alpha' };
      """
    Then within "60s" the reset preparation of WASM processor "counting_guest" reaches its hold
    When runtime installation on node "{{replica}}" is paused after its first changed domain
    Given the active domain is "other_{{test_id}}"
    When these Plexus commands begin executing in the background as "other change"
      """
      CREATE RELAY more_items SCHEMA item UNPARAMETRIZED;
      """
    Then within "30s" node "{{replica}}" reaches its runtime installation pause after its first changed domain
    Given the active domain is "{{reset_domain}}"
    When the held reset preparation of WASM processor "counting_guest" is released
    # Alpha's new lifetime has begun at the owner, and the replica has no copy of it.
    Then within "30s" DESCRIBE WASM PROCESSOR "counting_guest" on the leader node contains
      """
      checkpoints awaiting replicas: 1
      """
    When http payload is posted to node "{{owner}}" with host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":2}
      """
    Then within "30s" branch "{ tenant = 'beta' }" of WASM PROCESSOR "counting_guest" has revision 2 on disk and on 1 replicas
    And within "10s" DESCRIBE WASM PROCESSOR "counting_guest" on the leader node contains
      """
      state reset: PUBLISHING, branch, generation 2
      """
    And within "10s" DESCRIBE WASM PROCESSOR "counting_guest" on the leader node contains
      """
      checkpoints awaiting replicas: 1
      """
    When runtime installation on node "{{replica}}" is released after its first changed domain
    Then within "60s" background Plexus execution "other change" reaches a successful outcome
    And within "60s" background Plexus execution "reset" reaches a successful outcome
    And within "30s" branch "{ tenant = 'alpha' }" of WASM PROCESSOR "counting_guest" has revision 1 on disk and on 1 replicas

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
    When WASM processor "counting_guest" state is reset for all branches
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":3}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":3}
      """
    Then the relay subscription does not receive a payload within "1500ms"
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":4}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":4}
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
