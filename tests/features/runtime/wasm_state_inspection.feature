Feature: Unified WASM processor state tables (header and paging)
  SHOW WASM PROCESSOR <name> STATE <table> reads the built-in read-only header table and any table
  declared by the guest through the same flat state-table reply, WHERE filtering, LIMIT/AFTER
  paging, and FORMAT TEXT | JSON projections as every other stateful processor.

  @wasm_state_inspection
  Scenario Outline: Built-in header table reports lifetime, revisions, and reset facts in TEXT and JSON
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
    When these Plexus commands are executed on the leader node
      """
      SHOW WASM PROCESSOR counting_guest STATE header FORMAT JSON;
      """
    Then the last WASM state table contains these facts
      """
      /entity/name = "counting_guest"
      /outcome = "table"
      /table = "header"
      /rows = 2
      /continuation = null
      """
    And the last WASM state table has 2 rows
    And the last WASM state table has 0 branch failures
    When these Plexus commands are executed on the leader node
      """
      SHOW WASM PROCESSOR counting_guest STATE header WHERE branch.tenant = 'alpha';
      """
    Then the last command output contains
      """
      kind: WASM PROCESSOR
      entity: counting_guest
      """
    And the last command output contains
      """
      table: header
      rows: 1
      """
    And the last command output contains
      """
      "branch.tenant":"alpha"
      """
    And the last command output contains
      """
      "state.generation":1,"state.published_revision":1,"state.persisted_revision":1
      """
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE WASM PROCESSOR counting_guest;
      """
    Then the last command output contains
      """
      resource: wasm_reset_guest
      resource version: 1
      file: processors/filter_even.wasm
      """
    And the last command output contains
      """
      state default generation: 1
      state structures: 2
      checkpoints awaiting local storage: 0
      checkpoints awaiting replicas: 0
      failed checkpoints: 0
      published revision: 1
      persisted revision: 1
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  @wasm_state_inspection
  Scenario Outline: Built-in header table pages across branches and reflects coordinated resets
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
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","sequence":1}
      """
    Then within "30s" the 3 branches of WASM PROCESSOR "counting_guest" have revision 1 on disk and on <replica_count> replicas
    When these Plexus commands are executed on the leader node
      """
      SHOW WASM PROCESSOR counting_guest STATE header LIMIT 2 FORMAT JSON;
      """
    Then the last WASM state table has 2 rows
    And the last WASM state table branch values are saved as placeholder "first_page"
    And the last command output JSON value at "/continuation" is saved as placeholder "continuation"
    When these Plexus commands are executed on the leader node
      """
      SHOW WASM PROCESSOR counting_guest STATE header LIMIT 2 AFTER '{{continuation}}' FORMAT JSON;
      """
    Then the last WASM state table has 1 rows
    And the last WASM state table contains these facts
      """
      /continuation = null
      """
    And the last WASM state table branch values are disjoint from placeholder "first_page"
    When WASM processor "counting_guest" state is reset for branch
      """
      {"tenant":"alpha"}
      """
    Then within "10s" SHOW WASM PROCESSOR "counting_guest" STATE header on the leader node contains
      """
      "branch.tenant":"alpha","state.branch_fingerprint":"40238306d5ebf339fe640ae723e4705c5bb1743e39d0ec207ed8de19fead54b1","state.generation":2
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW WASM PROCESSOR counting_guest STATE header WHERE branch.tenant = 'alpha' AND state.generation = 2;
      """
    Then the last command output contains
      """
      table: header
      rows: 1
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  @wasm_state_inspection
  Scenario Outline: Unparametrized and partitioned processors read header and declared tables across owners
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has state-counting WASM processor fixture resource directory "wasm_processor"
    And a state-counting WASM reset graph with 2 parametrizer partitions is running
    When these Plexus commands are executed through the client on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status lists 2 partitions of wasm_processor "counting_guest" on <owners> distinct owners
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"eta","sequence":1}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","sequence":1}
      """
    Then within "30s" branch "{ tenant = 'eta' }" of WASM PROCESSOR "counting_guest" has revision 1 on disk and on <replica_count> replicas
    And within "30s" branch "{ tenant = 'acme' }" of WASM PROCESSOR "counting_guest" has revision 1 on disk and on <replica_count> replicas
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","sequence":2}
      """
    Then within "30s" branch "{ tenant = 'acme' }" of WASM PROCESSOR "counting_guest" has revision 2 on disk and on <replica_count> replicas
    When these Plexus commands are executed on the leader node
      """
      SHOW WASM PROCESSOR counting_guest STATE counters FORMAT JSON;
      """
    Then the last WASM state table has 2 rows
    And the last WASM state table contains these facts
      """
      /table = "counters"
      /continuation = null
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW WASM PROCESSOR counting_guest STATE counters WHERE state.count = 2;
      """
    Then the last command output contains
      """
      rows: 1
      """
    And the last command output contains
      """
      "branch.tenant":"acme","state.count":2
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW WASM PROCESSOR counting_guest STATE counters LIMIT 1 FORMAT JSON;
      """
    Then the last WASM state table has 1 rows
    And the last WASM state table branch values are saved as placeholder "first_page"
    And the last command output JSON value at "/continuation" is saved as placeholder "continuation"
    When these Plexus commands are executed on the leader node
      """
      SHOW WASM PROCESSOR counting_guest STATE counters LIMIT 1 AFTER '{{continuation}}' FORMAT JSON;
      """
    Then the last WASM state table has 1 rows
    And the last WASM state table branch values are disjoint from placeholder "first_page"
    When these Plexus commands are executed on the leader node
      """
      SHOW WASM PROCESSOR counting_guest STATE counters LIMIT 3 FORMAT JSON;
      """
    Then the last WASM state table has 2 rows
    And the last WASM state table contains these facts
      """
      /continuation = null
      """

    Examples:
      | cluster_size | replica_count | owners |
      | 1            | 0             | 1      |
      | 3            | 1             | 2      |

  @wasm_state_inspection
  Scenario Outline: State table refusals are typed outcomes of the envelope
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has state-counting WASM processor fixture resource directory "wasm_processor"
    And a parametrized state-counting WASM reset graph is running
    Given client "reader" is connected to node "node-1"
    When client "reader" submits this Plexus command request
      """
      SHOW WASM PROCESSOR absent_guest STATE header FORMAT JSON;
      """
    Then the typed WASM state table read refuses with "unknown_entity"
    When client "reader" submits this Plexus command request
      """
      SHOW WASM PROCESSOR counting_guest STATE bogus FORMAT JSON;
      """
    Then the typed WASM state table read refuses with "unknown_table" containing "counters"
    When client "reader" submits this Plexus command request
      """
      SHOW WASM PROCESSOR counting_guest STATE counters WHERE state.missing = 1 FORMAT JSON;
      """
    Then the typed WASM state table read refuses with "unknown_column"
    When client "reader" submits this Plexus command request
      """
      SHOW WASM PROCESSOR counting_guest STATE header LIMIT 18446744073709551615 FORMAT JSON;
      """
    Then the typed WASM state table read refuses with "invalid_limit"
    When client "reader" submits this Plexus command request
      """
      SHOW WASM PROCESSOR counting_guest STATE header LIMIT 1 AFTER 'not-a-continuation' FORMAT JSON;
      """
    Then the typed WASM state table read refuses with "stale_continuation"

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |
