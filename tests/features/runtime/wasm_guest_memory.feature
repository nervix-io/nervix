@wasm_guest_memory
Feature: A WASM guest's memory waits for room in its node's memory
  Every byte a WASM guest's linear memory and table hold is charged to its node's state-read memory
  for as long as the guest lives. A branch whose guest needs room the node does not have waits for
  it and holds its input back, while guests that already hold their memory keep running. Once room
  returns, the waiting branch continues and loses nothing.

  Scenario Outline: A new branch's guest waits for memory while a running branch keeps going
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has state-counting WASM processor fixture resource directory "wasm_processor"
    And a parametrized state-counting WASM reset graph is running
    # The guest counts batches. Wait for each pair's first record to leave in its own batch.
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":1}
      """
    Then within "30s" DESCRIBE DOMAIN section "input_output" metric "batches_total" "sent" relay "counted_input_events" across physical nodes totals 1
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":2}
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "note":"even"
      """
    When state-read memory on every node keeps only "0" bytes free
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":1}
      """
    Then within "30s" DESCRIBE DOMAIN section "input_output" metric "batches_total" "sent" relay "counted_input_events" across physical nodes totals 3
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":2}
      """
    Then the relay subscription does not receive a payload containing fragments within "3s"
      """
      key={"tenant":"beta"}
      """
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":3}
      """
    Then within "30s" DESCRIBE DOMAIN section "input_output" metric "batches_total" "sent" relay "counted_input_events" across physical nodes totals 5
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":4}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "note":"even"
      """
    When state-read memory on every node is released
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"beta"} | "tenant":"beta" | "note":"even"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A guest that grows its memory shows the growth in its description and in its server's total until its branch ends
    # The guest starts with two pages, 128 KiB, and grows its linear memory by 1 MiB at the start of
    # every batch. The parametrizer keeps one branch, so the second tenant's branch takes the place
    # of the first, whose guest ends with it.
    Given the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has memory-growing WASM processor fixture growing 1 MiB a batch in resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE growing_guest;
      UPLOAD RESOURCE growing_guest VERSION '{{wasm_processor}}';
      CREATE SCHEMA counted_input_event ( tenant STRING, sequence I32 );
      CREATE SCHEMA counted_output_event ( tenant STRING OPTIONAL, note STRING OPTIONAL );
      CREATE WIRE JSON SCHEMA counted_input_wire MODE STRICT ( tenant string, sequence integer );
      CREATE WIRE JSON CODEC counted_input_codec FROM WIRE SCHEMA counted_input_wire TO SCHEMA counted_input_event;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1 EVICT LRU;
      CREATE RELAY counted_input_events SCHEMA counted_input_event PARAMETRIZED BY by_tenant;
      CREATE RELAY counted_events SCHEMA counted_output_event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge wasm-growth-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR counted_source
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING counted_input_codec
        TO counted_input_events
        INHERIT ALL
        PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WASM PROCESSOR growing_guest FROM counted_input_events
        USING RESOURCE growing_guest VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        PARAMETRIZED BY by_tenant
        TO counted_events
        SET tenant = branch.tenant,
            note = coalesce(note, "even");
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION counted TO counted_events;
      START;
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "wasm_processor" "growing_guest" is saved as placeholder "guest_owner"
    And within "60s" every node describes wasm processor "growing_guest" with 0 guests holding from 0 to 0 bytes
    When http payload is posted to node "node-1" with host "wasm-growth-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":1}
      """
    Then within "30s" every node describes wasm processor "growing_guest" with 1 guests holding from 1179648 to 1245184 bytes
    When http payload is posted to node "node-1" with host "wasm-growth-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":2}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "note":"even"
      """
    And within "30s" every node describes wasm processor "growing_guest" with 1 guests holding from 2228224 to 2293760 bytes
    And node "{{guest_owner}}" eventually reports held memory "guests" between 2228224 and 2293760 bytes
    And node "node-1" eventually describes node "{{guest_owner}}" holding "guests" between 2228224 and 2293760 bytes
    When http payload is posted to node "node-1" with host "wasm-growth-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":1}
      """
    Then within "30s" every node describes wasm processor "growing_guest" with 1 guests holding from 1179648 to 1245184 bytes
    And node "{{guest_owner}}" eventually reports held memory "guests" between 1179648 and 1245184 bytes
    When these Plexus commands are executed on the leader node
      """
      STOP;
      """
    Then node "{{guest_owner}}" eventually reports held memory "guests" between 0 and 0 bytes

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
