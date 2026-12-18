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
