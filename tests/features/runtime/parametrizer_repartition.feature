@parametrizer_repartition
Feature: Changing a running parametrizer's partition count
  ALTER PARAMETRIZER SET PARTITIONS on a running domain begins a new partition epoch without pausing the
  domain. New partitions start at once, and a key that lands in another partition under the new
  count keeps its state: the first record that reaches its new partition claims the key from the
  partition that holds it, which finishes the key's pending work and hands over every state
  component the key has. A key still in use whose records never reach a processor is handed over
  without a record, one TTL after the change. A key that never reappears expires in its old
  partition, and the epoch retires once no partition holds a key outside its place. Under four partitions eta and gamma
  lie in partition 0 and 1 and stay there under eight; beta, lambda, xi and kappa lie in
  partitions 1, 2, 0 and 3 and move to 5, 6, 4 and 7. Under eight they lie in 5, 6, 4 and 7 and
  move back under four.

  Scenario Outline: Growing a running branch keeps each moved key's deduplicator keys, materialized row and order to an emitter
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    And ZeroMQ emission endpoint "{{zeromq_emit_addr}}" is observed
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA profile ( tenant STRING, tier STRING );
      CREATE WIRE JSON SCHEMA profile_wire MODE STRICT ( tenant string, tier string );
      CREATE WIRE JSON CODEC profile_codec FROM WIRE SCHEMA profile_wire TO SCHEMA profile;
      CREATE SCHEMA enriched_event ( tenant STRING, seq I64, tier STRING );
      CREATE WIRE JSON SCHEMA enriched_wire MODE STRICT ( tenant string, seq integer, tier string );
      CREATE WIRE JSON CODEC enriched_codec FROM WIRE SCHEMA enriched_wire TO SCHEMA enriched_event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY profiles SCHEMA profile PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY unique_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY enriched_events SCHEMA enriched_event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge repartition-{{test_id}}.example.com;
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
      CREATE IF NOT EXISTS SCHEMA distinct_events_key (seq I64);
      CREATE DEDUPLICATOR distinct_events FROM events
        DEDUPLICATE ON SCHEMA distinct_events_key INHERIT seq MAX TIME 10m PARAMETRIZED BY by_tenant
        TO unique_events INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION enrich FROM unique_events PARAMETRIZED BY by_tenant
        USING MATERIALIZED STATE profiles REQUIRED SKIP
        TO enriched_events INHERIT ALL SET tier = relay_state.profiles.tier
        FLUSH IMMEDIATE;
      CREATE ZEROMQ CLIENT repartition_out
        CONFIG {
          addr = '{{zeromq_emit_addr}}',
          bind = 'false',
          max_message_size = '16777216'
        };
      CREATE ZEROMQ PUSH EMITTER enriched_out
        FROM enriched_events TO repartition_out MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s
        ENCODE USING enriched_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    And http payload is posted to node "node-1" with host "repartition-{{test_id}}.example.com" path "/profiles"
      """
      {"tenant":"eta","tier":"gold"}
      """
    And http payload is posted to node "node-1" with host "repartition-{{test_id}}.example.com" path "/profiles"
      """
      {"tenant":"gamma","tier":"silver"}
      """
    And http payload is posted to node "node-1" with host "repartition-{{test_id}}.example.com" path "/profiles"
      """
      {"tenant":"beta","tier":"bronze"}
      """
    And http payload is posted to node "node-1" with host "repartition-{{test_id}}.example.com" path "/profiles"
      """
      {"tenant":"lambda","tier":"gold"}
      """
    And http payload is posted to node "node-1" with host "repartition-{{test_id}}.example.com" path "/profiles"
      """
      {"tenant":"xi","tier":"silver"}
      """
    And http payload is posted to node "node-1" with host "repartition-{{test_id}}.example.com" path "/profiles"
      """
      {"tenant":"kappa","tier":"bronze"}
      """
    # The enriching junction drops an event whose profile the relay does not hold yet, and the
    # profiles of different tenants arrive in any order, so the events wait for all six.
    Then within "30s" node "<reader>" eventually reports materialized state for relay "profiles" containing
      """
      {"branch":{"tenant":"eta"},"fields":{"tenant":"eta","tier":"gold"}}
      {"branch":{"tenant":"gamma"},"fields":{"tenant":"gamma","tier":"silver"}}
      {"branch":{"tenant":"beta"},"fields":{"tenant":"beta","tier":"bronze"}}
      {"branch":{"tenant":"lambda"},"fields":{"tenant":"lambda","tier":"gold"}}
      {"branch":{"tenant":"xi"},"fields":{"tenant":"xi","tier":"silver"}}
      {"branch":{"tenant":"kappa"},"fields":{"tenant":"kappa","tier":"bronze"}}
      """
    When http payload is posted to node "node-1" with host "repartition-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"eta","seq":1}
      """
    And http payload is posted to node "node-1" with host "repartition-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","seq":1}
      """
    And http payload is posted to node "node-1" with host "repartition-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":1}
      """
    And http payload is posted to node "node-1" with host "repartition-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"lambda","seq":1}
      """
    And http payload is posted to node "node-1" with host "repartition-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"xi","seq":1}
      """
    And http payload is posted to node "node-1" with host "repartition-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"kappa","seq":1}
      """
    Then within "30s" the observed broker receives payloads keeping the order of each key
      """
      "tenant":"eta" | "seq":1 | "tier":"gold"
      "tenant":"gamma" | "seq":1 | "tier":"silver"
      "tenant":"beta" | "seq":1 | "tier":"bronze"
      "tenant":"lambda" | "seq":1 | "tier":"gold"
      "tenant":"xi" | "seq":1 | "tier":"silver"
      "tenant":"kappa" | "seq":1 | "tier":"bronze"
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;
      """
    Then within "30s" DESCRIBE PARAMETRIZER "by_tenant" on node "<reader>" contains
      """
      partitions: 8
      partition epoch: 2
      previous partitions: 4
      """
    When these Plexus commands are executed through the client on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status lists 8 partitions of relay "events"
    When http payload is posted to node "node-1" with host "repartition-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"eta","seq":1}
      """
    And http payload is posted to node "node-1" with host "repartition-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":1}
      """
    And http payload is posted to node "node-1" with host "repartition-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"lambda","seq":1}
      """
    And http payload is posted to node "node-1" with host "repartition-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"xi","seq":1}
      """
    And http payload is posted to node "node-1" with host "repartition-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"kappa","seq":1}
      """
    And http payload is posted to node "node-1" with host "repartition-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"eta","seq":2}
      """
    And http payload is posted to node "node-1" with host "repartition-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","seq":2}
      """
    And http payload is posted to node "node-1" with host "repartition-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":2}
      """
    And http payload is posted to node "node-1" with host "repartition-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"lambda","seq":2}
      """
    And http payload is posted to node "node-1" with host "repartition-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"xi","seq":2}
      """
    And http payload is posted to node "node-1" with host "repartition-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"kappa","seq":2}
      """
    And http payload is posted to node "node-1" with host "repartition-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":3}
      """
    And http payload is posted to node "node-1" with host "repartition-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"xi","seq":3}
      """
    Then within "30s" the observed broker receives payloads keeping the order of each key
      """
      "tenant":"eta" | "seq":2 | "tier":"gold"
      "tenant":"gamma" | "seq":2 | "tier":"silver"
      "tenant":"beta" | "seq":2 | "tier":"bronze"
      "tenant":"beta" | "seq":3 | "tier":"bronze"
      "tenant":"lambda" | "seq":2 | "tier":"gold"
      "tenant":"xi" | "seq":2 | "tier":"silver"
      "tenant":"xi" | "seq":3 | "tier":"silver"
      "tenant":"kappa" | "seq":2 | "tier":"bronze"
      """
    And the observed broker does not receive a payload within "2s"
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "<reader>" reports no partition transition
    And within "30s" DESCRIBE PARAMETRIZER "by_tenant" on node "<reader>" contains
      """
      partitions: 8
      partition epoch: 2
      """
    When http payload is posted to node "node-1" with host "repartition-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":3}
      """
    And http payload is posted to node "node-1" with host "repartition-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":4}
      """
    And http payload is posted to node "node-1" with host "repartition-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"xi","seq":4}
      """
    Then within "30s" the observed broker receives payloads keeping the order of each key
      """
      "tenant":"beta" | "seq":4 | "tier":"bronze"
      "tenant":"xi" | "seq":4 | "tier":"silver"
      """
    And the observed broker does not receive a payload within "2s"

    Examples:
      | cluster_size | replica_count | reader |
      | 1            | 0             | node-1 |
      | 3            | 0             | node-2 |
      | 3            | 1             | node-3 |

  Scenario Outline: Growing a running branch continues each moved key's window and WASM guest state
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has WASM processor fixture resource directory "wasm_processor"
    And the active domain is "{{domain}}"
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE wasm_counter;
      UPLOAD RESOURCE wasm_counter VERSION '{{wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA metric ( value I32, tenant STRING );
      CREATE WIRE JSON SCHEMA metric_wire MODE STRICT ( value integer, tenant string );
      CREATE WIRE JSON CODEC metric_codec FROM WIRE SCHEMA metric_wire TO SCHEMA metric;
      CREATE SCHEMA counted ( tenant STRING OPTIONAL, note STRING OPTIONAL );
      CREATE SCHEMA summary (
        tenant STRING,
        samples I64,
        first_value I32 OPTIONAL,
        last_value I32 OPTIONAL
      );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY metrics SCHEMA metric PARAMETRIZED BY by_tenant;
      CREATE RELAY counted_metrics SCHEMA counted PARAMETRIZED BY by_tenant;
      CREATE RELAY summaries SCHEMA summary PARAMETRIZED BY by_tenant;
      CREATE VHOST edge repartition-state-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT metric_ingress ON edge PATH '/metrics';
      CREATE HTTP ENDPOINT INGESTOR metric_ingestor FROM metric_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING metric_codec
        TO metrics INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR pair_window FROM metrics
        WIDTH 2 MESSAGES
        STEP 2 MESSAGES
        PARAMETRIZED BY by_tenant
        TO summaries
          SET tenant = FIRST(input.tenant), samples = COUNT(input.value),
              first_value = FIRST(input.value), last_value = LAST(input.value);
      CREATE WASM PROCESSOR even_rows FROM metrics
        USING RESOURCE wasm_counter VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        PARAMETRIZED BY by_tenant
        TO counted_metrics
        SET tenant = branch.tenant, note = coalesce(note, "even");
      START;
      """
    And these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION summaries_seen TO summaries;
      CREATE SUBSCRIPTION counted_seen TO counted_metrics;
      """
    And http payload is posted to node "node-1" with host "repartition-state-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"eta","value":10}
      """
    And http payload is posted to node "node-1" with host "repartition-state-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"beta","value":11}
      """
    And http payload is posted to node "node-1" with host "repartition-state-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"lambda","value":12}
      """
    And http payload is posted to node "node-1" with host "repartition-state-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"kappa","value":13}
      """
    Then the relay subscription does not receive a payload within "3s"
    When these Plexus commands are executed on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;
      """
    # The change may run in another node's session than the subscriptions, which replaces theirs.
    And these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION summaries_after_change TO summaries;
      CREATE SUBSCRIPTION counted_after_change TO counted_metrics;
      """
    And http payload is posted to node "node-1" with host "repartition-state-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"eta","value":70}
      """
    And http payload is posted to node "node-1" with host "repartition-state-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"beta","value":71}
      """
    And http payload is posted to node "node-1" with host "repartition-state-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"lambda","value":72}
      """
    And http payload is posted to node "node-1" with host "repartition-state-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"kappa","value":73}
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "tenant":"eta" | "samples":2 | "first_value":10 | "last_value":70
      "tenant":"beta" | "samples":2 | "first_value":11 | "last_value":71
      "tenant":"lambda" | "samples":2 | "first_value":12 | "last_value":72
      "tenant":"kappa" | "samples":2 | "first_value":13 | "last_value":73
      "tenant":"eta" | "note":"even"
      "tenant":"beta" | "note":"even"
      "tenant":"lambda" | "note":"even"
      "tenant":"kappa" | "note":"even"
      """
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" reports no partition transition

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Shrinking a running parametrizer claims every moved key from the partitions it drops and then removes them
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 8 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY unique_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge repartition-shrink-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT event_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM event_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA distinct_events_key (seq I64);
      CREATE DEDUPLICATOR distinct_events FROM events
        DEDUPLICATE ON SCHEMA distinct_events_key INHERIT seq MAX TIME 10m PARAMETRIZED BY by_tenant
        TO unique_events INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION unique_seen TO unique_events;
      """
    And http payload is posted to node "node-1" with host "repartition-shrink-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"eta","seq":1}
      """
    And http payload is posted to node "node-1" with host "repartition-shrink-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":1}
      """
    And http payload is posted to node "node-1" with host "repartition-shrink-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"lambda","seq":1}
      """
    And http payload is posted to node "node-1" with host "repartition-shrink-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"xi","seq":1}
      """
    And http payload is posted to node "node-1" with host "repartition-shrink-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"kappa","seq":1}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"eta" | "seq":1
      "tenant":"beta" | "seq":1
      "tenant":"lambda" | "seq":1
      "tenant":"xi" | "seq":1
      "tenant":"kappa" | "seq":1
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 4;
      """
    Then within "30s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" contains
      """
      partitions: 4
      partition epoch: 2
      previous partitions: 8
      """
    When these Plexus commands are executed through the client on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status lists 4 partitions of relay "events"
    And the last cluster status schedules 8 partitions of deduplicator "distinct_events"
    # The status ran through its own client session, which replaced the subscription's.
    When these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION unique_after_shrink TO unique_events;
      """
    And http payload is posted to node "node-1" with host "repartition-shrink-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":1}
      """
    And http payload is posted to node "node-1" with host "repartition-shrink-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"lambda","seq":1}
      """
    And http payload is posted to node "node-1" with host "repartition-shrink-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"xi","seq":1}
      """
    And http payload is posted to node "node-1" with host "repartition-shrink-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"kappa","seq":1}
      """
    And http payload is posted to node "node-1" with host "repartition-shrink-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":2}
      """
    And http payload is posted to node "node-1" with host "repartition-shrink-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"lambda","seq":2}
      """
    And http payload is posted to node "node-1" with host "repartition-shrink-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"xi","seq":2}
      """
    And http payload is posted to node "node-1" with host "repartition-shrink-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"kappa","seq":2}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"beta" | "seq":2
      "tenant":"lambda" | "seq":2
      "tenant":"xi" | "seq":2
      "tenant":"kappa" | "seq":2
      """
    And the relay subscription does not receive a payload within "2s"
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" reports no partition transition
    When these Plexus commands are executed through the client on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status lists 4 partitions of relay "events"
    And the last cluster status schedules 4 partitions of deduplicator "distinct_events"
    When these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION unique_after_retirement TO unique_events;
      """
    And http payload is posted to node "node-1" with host "repartition-shrink-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":2}
      """
    And http payload is posted to node "node-1" with host "repartition-shrink-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":3}
      """
    And http payload is posted to node "node-1" with host "repartition-shrink-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"kappa","seq":3}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"beta" | "seq":3
      "tenant":"kappa" | "seq":3
      """
    And the relay subscription does not receive a payload within "2s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # Beta lies in partition 1 under four partitions and in the added partition 5 under eight. Gamma
  # stays in partition 1. The guest answers every second record of its branch with a note. When beta
  # comes back, its state was saved last by a partition that is newer than the one it comes back
  # to. What beta counts there goes along when beta leaves once more, so its fourth record gets a
  # note.
  Scenario Outline: A branch keeps its count when the partition count grows, shrinks and grows again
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
    Then the relay subscription does not receive a payload within "1500ms"
    When these Plexus commands are executed through the client on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":2}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","sequence":2}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"beta"} | "tenant":"beta" | "note":"even"
      key={"tenant":"gamma"} | "tenant":"gamma" | "note":"even"
      """
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" reports no partition transition
    When these Plexus commands are executed through the client on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 4;
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":3}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","sequence":3}
      """
    Then the relay subscription does not receive a payload within "1500ms"
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" reports no partition transition
    When these Plexus commands are executed through the client on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":4}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","sequence":4}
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

  # As above, beta comes back to partition 1 from a newer partition and counts its third record there.
  # The restarted nodes go on from that count, not from the state beta came back with.
  Scenario Outline: A branch that came back to its first partition keeps its count when the cluster restarts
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
    Then the relay subscription does not receive a payload within "1500ms"
    When these Plexus commands are executed through the client on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":2}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","sequence":2}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"beta"} | "tenant":"beta" | "note":"even"
      key={"tenant":"gamma"} | "tenant":"gamma" | "note":"even"
      """
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" reports no partition transition
    When these Plexus commands are executed through the client on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 4;
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":3}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","sequence":3}
      """
    Then the relay subscription does not receive a payload within "1500ms"
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" reports no partition transition
    When the cluster is restarted
    Then node "node-1" eventually observes a stable leader
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION counted_events_subscription TO counted_events;
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":4}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","sequence":4}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"beta"} | "tenant":"beta" | "note":"even"
      key={"tenant":"gamma"} | "tenant":"gamma" | "note":"even"
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  # Neither count divides the other, so keys trade places between the same two partitions. Under four
  # partitions xi lies in partition 0 and tau in 2, and under six xi lies in 2 and tau in 0. Stark
  # and kappa trade partitions 1 and 3 the same way, and lambda stays in partition 2. Each partition
  # claims its keys as soon as the change starts, with no record asking for them, so two partitions
  # ask each other at the same moment, and each has to answer while it waits. No record of xi would
  # arrive otherwise. The deduplicator's part of a key follows with the key's next record, so the
  # change ends once every key had one.
  Scenario Outline: A count change that trades keys between two partitions takes every key over from <from> to <to> partitions on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS <from> MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY unique_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge repartition-trade-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT event_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM event_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE SCHEMA distinct_events_key (seq I64);
      CREATE DEDUPLICATOR distinct_events FROM events
        DEDUPLICATE ON SCHEMA distinct_events_key INHERIT seq MAX TIME 10m PARAMETRIZED BY by_tenant
        TO unique_events INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION unique_seen TO unique_events;
      """
    And http payload is posted to node "node-1" with host "repartition-trade-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"xi","seq":1}
      """
    And http payload is posted to node "node-1" with host "repartition-trade-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"tau","seq":1}
      """
    And http payload is posted to node "node-1" with host "repartition-trade-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"stark","seq":1}
      """
    And http payload is posted to node "node-1" with host "repartition-trade-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"kappa","seq":1}
      """
    And http payload is posted to node "node-1" with host "repartition-trade-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"lambda","seq":1}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"xi" | "seq":1
      "tenant":"tau" | "seq":1
      "tenant":"stark" | "seq":1
      "tenant":"kappa" | "seq":1
      "tenant":"lambda" | "seq":1
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS <to>;
      """
    Then within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" contains
      """
      partitions: <to>
      partition epoch: 2
      """
    When these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION unique_after_change TO unique_events;
      """
    And http payload is posted to node "node-1" with host "repartition-trade-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"xi","seq":1}
      """
    And http payload is posted to node "node-1" with host "repartition-trade-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"xi","seq":2}
      """
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"xi" | "seq":2
      """
    When http payload is posted to node "node-1" with host "repartition-trade-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"tau","seq":1}
      """
    And http payload is posted to node "node-1" with host "repartition-trade-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"stark","seq":1}
      """
    And http payload is posted to node "node-1" with host "repartition-trade-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"kappa","seq":1}
      """
    And http payload is posted to node "node-1" with host "repartition-trade-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"lambda","seq":1}
      """
    And http payload is posted to node "node-1" with host "repartition-trade-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"tau","seq":2}
      """
    And http payload is posted to node "node-1" with host "repartition-trade-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"stark","seq":2}
      """
    And http payload is posted to node "node-1" with host "repartition-trade-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"kappa","seq":2}
      """
    And http payload is posted to node "node-1" with host "repartition-trade-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"lambda","seq":2}
      """
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"tau" | "seq":2
      "tenant":"stark" | "seq":2
      "tenant":"kappa" | "seq":2
      "tenant":"lambda" | "seq":2
      """
    And the relay subscription does not receive a payload within "2s"
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" reports no partition transition
    And within "30s" node "node-1" eventually reports materialized state for relay "events" containing
      """
      {"branch":{"tenant":"xi"},"fields":{"tenant":"xi","seq":2}}
      """
    And within "30s" node "node-1" eventually reports materialized state for relay "events" containing
      """
      {"branch":{"tenant":"tau"},"fields":{"tenant":"tau","seq":2}}
      """

    Examples:
      | cluster_size | from | to |
      | 1            | 4    | 6  |
      | 3            | 4    | 6  |
      | 1            | 6    | 4  |
      | 3            | 6    | 4  |

  # The first server holds every tenant, and the new partitions start on the second one. So 48
  # partitions of each processor fetch what the first server keeps for their tenants, more than one
  # connection has streams for such requests.
  #
  # The window gives one result for each row: once three more rows followed it, or 25 seconds after
  # it. Three rows of every tenant still wait for that when the count changes, and their results fall
  # due after it. They go to the new partitions of the relay between the processors. Those take one
  # batch at a time and are held until every tenant's window has been asked for. A window is handed
  # over only once its last result found room there, and only the deduplicator makes room. The
  # deduplicator in turn takes no further result until it fetched what it keeps for a tenant. So it
  # has to get its answer however many windows are still on their way.
  #
  # A result is missing if a window got lost on the way. Sequence 1 comes again after the change, and
  # its result arrives a second time if the deduplicator forgot the first. The result of sequence 5
  # follows it in every tenant, so it would have come by then.
  @slots_5
  Scenario: A count change ends while two processors in a row fetch their tenants through a full relay
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a 2 node nervix cluster is started
    And Kafka topic "repartition_row_input_{{test_id}}" exists with 4 partitions
    And Kafka topic "repartition_row_output_{{test_id}}" exists with 1 partitions
    And Kafka topic "repartition_row_output_{{test_id}}" is observed
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE PLACEMENT first_server DOMAIN WIDE PREFER NODES WHERE node.name = 'node-1';
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h PARTITIONS 1 MAX BRANCHES 65536 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY results SCHEMA event PARAMETRIZED BY by_tenant CAPACITY 1;
      CREATE RELAY unique_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR reader
        FROM broker TOPIC 'repartition_row_input_{{test_id}}'
        OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
        MODE NO ACK
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR recent_events FROM events
        WIDTH 4 MESSAGES 25s DURATION
        STEP 1 MESSAGES
        PARAMETRIZED BY by_tenant
        TO results
        SET tenant = FIRST(input.tenant), seq = FIRST(input.seq);
      CREATE SCHEMA distinct_events_key ( seq I64 );
      CREATE DEDUPLICATOR distinct_events FROM results
        DEDUPLICATE ON SCHEMA distinct_events_key INHERIT seq MAX TIME 1h PARAMETRIZED BY by_tenant
        TO unique_events INHERIT ALL FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER writer FROM unique_events
        TO broker TOPIC 'repartition_row_output_{{test_id}}'
        MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 5s
        ENCODE USING event_codec INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    And 192 Kafka messages with distinct tenants and sequence 1 are published evenly to the 4 partitions of topic "repartition_row_input_{{test_id}}"
    And 192 Kafka messages with distinct tenants and sequence 2 are published evenly to the 4 partitions of topic "repartition_row_input_{{test_id}}"
    And 192 Kafka messages with distinct tenants and sequence 3 are published evenly to the 4 partitions of topic "repartition_row_input_{{test_id}}"
    And 192 Kafka messages with distinct tenants and sequence 4 are published evenly to the 4 partitions of topic "repartition_row_input_{{test_id}}"
    Then cluster observability metric "nervix_messages_total" with labels eventually totals 192
      """
      domain="{{domain}}"
      target="distinct_events"
      direction="received"
      relay="results"
      """
    When relay owner fan-out of partitions 0 to 47 of relay "results" in domain "{{domain}}" is paused before dispatch
    And these Plexus commands are executed on the leader node
      """
      CREATE PLACEMENT second_server FOR recent_events, distinct_events PREFER NODES WHERE node.name = 'node-2' RANK 1;
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 48;
      """
    Then within "30s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" contains
      """
      partitions: 48
      previous partitions: 1
      """
    And within "30s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-2" contains
      """
      partitions: 48
      previous partitions: 1
      """
    # Every new partition of the relay between the processors holds a result, and the others wait.
    And within "60s" cluster observability metric "nervix_messages_total" with labels eventually totals at least 48
      """
      domain="{{domain}}"
      target="results"
      direction="received"
      relay="results"
      """
    When 192 Kafka messages with distinct tenants and sequence 1 are published evenly to the 4 partitions of topic "repartition_row_input_{{test_id}}"
    Then within "60s" cluster observability metric "nervix_interconnect_pending_operations" with labels eventually totals at least 40
      """
      direction="outbound"
      operation="state_claim"
      """
    When the relay owner fan-out pauses of partitions 0 to 47 of relay "results" in domain "{{domain}}" are released
    Then within "120s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" reports no partition transition
    When 192 Kafka messages with distinct tenants and sequence 5 are published evenly to the 4 partitions of topic "repartition_row_input_{{test_id}}"
    And 192 Kafka messages with distinct tenants and sequence 1 are published evenly to the 4 partitions of topic "repartition_row_input_{{test_id}}"
    And 192 Kafka messages with distinct tenants and sequence 1 are published evenly to the 4 partitions of topic "repartition_row_input_{{test_id}}"
    And 192 Kafka messages with distinct tenants and sequence 1 are published evenly to the 4 partitions of topic "repartition_row_input_{{test_id}}"
    Then within "60s" the observed broker receives every generated payload exactly once

  # An old partition counts a key that moved until its replica has a list of branches without the key.
  # The regular save of that list is an hour away here, and a node offers its replicas each change at
  # once. So the offer that the end of the key's branch asks for goes out before the list without the
  # key is saved, and names the list from before. The change ends in time only if the old partition
  # has its replica told of the new list too, once that one is saved.
  Scenario: A count change ends long before the next regular save when the end of a moved key's branch is offered at once
    Given runtime replication is configured with replica count 1 and snapshot interval "1h"
    And every node starts with runtime-state-publication-interval = 10ms
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 30m PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY unique_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge repartition-saved-list-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT event_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM event_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE SCHEMA distinct_events_key ( seq I64 );
      CREATE DEDUPLICATOR distinct_events FROM events
        DEDUPLICATE ON SCHEMA distinct_events_key INHERIT seq MAX TIME 30m PARAMETRIZED BY by_tenant
        TO unique_events INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION unique_seen TO unique_events;
      """
    And http payload is posted to node "node-1" with host "repartition-saved-list-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":1}
      """
    And http payload is posted to node "node-1" with host "repartition-saved-list-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"lambda","seq":1}
      """
    And http payload is posted to node "node-1" with host "repartition-saved-list-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"xi","seq":1}
      """
    And http payload is posted to node "node-1" with host "repartition-saved-list-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"kappa","seq":1}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"beta" | "seq":1
      "tenant":"lambda" | "seq":1
      "tenant":"xi" | "seq":1
      "tenant":"kappa" | "seq":1
      """
    # Each of the four keys moves to a partition of its own, 4 to 7, with its next record.
    When these Plexus commands are executed on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;
      """
    And http payload is posted to node "node-1" with host "repartition-saved-list-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":2}
      """
    And http payload is posted to node "node-1" with host "repartition-saved-list-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"lambda","seq":2}
      """
    And http payload is posted to node "node-1" with host "repartition-saved-list-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"xi","seq":2}
      """
    And http payload is posted to node "node-1" with host "repartition-saved-list-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"kappa","seq":2}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"beta" | "seq":2
      "tenant":"lambda" | "seq":2
      "tenant":"xi" | "seq":2
      "tenant":"kappa" | "seq":2
      """
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" reports no partition transition

  Scenario Outline: A moved key that never reappears expires in its old partition and the epoch retires
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5s PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY unique_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge repartition-expiry-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT event_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM event_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA distinct_events_key (seq I64);
      CREATE DEDUPLICATOR distinct_events FROM events
        DEDUPLICATE ON SCHEMA distinct_events_key INHERIT seq MAX TIME 10m PARAMETRIZED BY by_tenant
        TO unique_events INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION unique_seen TO unique_events;
      """
    And http payload is posted to node "node-1" with host "repartition-expiry-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"xi","seq":1}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"xi" | "seq":1
      """
    When this Plexus command request is executed on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;
      """
    Then within "30s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" contains
      """
      previous partitions: 4
      """
    And within "90s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" reports no partition transition
    When http payload is posted to node "node-1" with host "repartition-expiry-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"xi","seq":1}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"xi" | "seq":1
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # The junction drops every record the keys send after the change, so none of them reaches the
  # deduplicator to make a new partition claim its key. The keys stay in use all the same: their
  # records keep them in the parametrizer partition's table, so they never expire either.
  Scenario Outline: Keys in use whose records a filter drops move with their deduplicator keys and let the change end
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And branch expiration scan interval is configured as "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 20s PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY accepted SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY unique_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge in-use-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT event_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM event_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE JUNCTION positive FROM events FILTER WHERE input.seq > 0 PARAMETRIZED BY by_tenant
        TO accepted INHERIT ALL FLUSH IMMEDIATE;
      CREATE SCHEMA distinct_events_key (seq I64);
      CREATE DEDUPLICATOR distinct_events FROM accepted
        DEDUPLICATE ON SCHEMA distinct_events_key INHERIT seq MAX TIME 10m PARAMETRIZED BY by_tenant
        TO unique_events INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION unique_seen TO unique_events;
      """
    And http payload is posted to node "node-1" with host "in-use-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"xi","seq":1}
      """
    And http payload is posted to node "node-1" with host "in-use-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":1}
      """
    And http payload is posted to node "node-1" with host "in-use-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"lambda","seq":1}
      """
    And http payload is posted to node "node-1" with host "in-use-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"kappa","seq":1}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"xi" | "seq":1
      "tenant":"beta" | "seq":1
      "tenant":"lambda" | "seq":1
      "tenant":"kappa" | "seq":1
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;
      """
    Then within "30s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" contains
      """
      previous partitions: 4
      """
    # The change may run in another node's session than the subscription, which replaces its own.
    When these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION unique_after_change TO unique_events;
      """
    Then within "90s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" reports no partition transition while the node keeps receiving these http payloads with host "in-use-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"xi","seq":-1}
      {"tenant":"beta","seq":-1}
      {"tenant":"lambda","seq":-1}
      {"tenant":"kappa","seq":-1}
      """
    # Each key is in its new partition now, and its deduplicator still knows sequence 1.
    When http payload is posted to node "node-1" with host "in-use-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"xi","seq":1}
      """
    And http payload is posted to node "node-1" with host "in-use-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":1}
      """
    And http payload is posted to node "node-1" with host "in-use-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"lambda","seq":1}
      """
    And http payload is posted to node "node-1" with host "in-use-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"kappa","seq":1}
      """
    And http payload is posted to node "node-1" with host "in-use-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"xi","seq":2}
      """
    And http payload is posted to node "node-1" with host "in-use-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":2}
      """
    And http payload is posted to node "node-1" with host "in-use-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"lambda","seq":2}
      """
    And http payload is posted to node "node-1" with host "in-use-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"kappa","seq":2}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"xi" | "seq":2
      "tenant":"beta" | "seq":2
      "tenant":"lambda" | "seq":2
      "tenant":"kappa" | "seq":2
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  Scenario Outline: Keys in use whose records a filter drops move with their window rows and let the change end
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And branch expiration scan interval is configured as "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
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
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 20s PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY metrics SCHEMA metric PARAMETRIZED BY by_tenant;
      CREATE RELAY accepted SCHEMA metric PARAMETRIZED BY by_tenant;
      CREATE RELAY summaries SCHEMA summary PARAMETRIZED BY by_tenant;
      CREATE VHOST edge in-use-window-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT metric_ingress ON edge PATH '/metrics';
      CREATE HTTP ENDPOINT INGESTOR metric_ingestor FROM metric_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING metric_codec
        TO metrics INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE JUNCTION positive FROM metrics FILTER WHERE input.value > 0 PARAMETRIZED BY by_tenant
        TO accepted INHERIT ALL FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR pair_window FROM accepted
        WIDTH 2 MESSAGES
        STEP 2 MESSAGES
        PARAMETRIZED BY by_tenant
        TO summaries
          SET tenant = FIRST(input.tenant), samples = COUNT(input.value),
              first_value = FIRST(input.value), last_value = LAST(input.value);
      START;
      """
    And http payload is posted to node "node-1" with host "in-use-window-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"xi","value":10}
      """
    And http payload is posted to node "node-1" with host "in-use-window-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"beta","value":11}
      """
    And http payload is posted to node "node-1" with host "in-use-window-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"lambda","value":12}
      """
    And http payload is posted to node "node-1" with host "in-use-window-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"kappa","value":13}
      """
    Given client "reader" is connected to node "node-1"
    Then within "30s" client "reader" sees window "pair_window" hold 4 rows
    When these Plexus commands are executed on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;
      """
    Then within "30s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" contains
      """
      previous partitions: 4
      """
    # The change may run in another node's session than the subscription, which replaces its own.
    When these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION summaries_after_change TO summaries;
      """
    Then within "90s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" reports no partition transition while the node keeps receiving these http payloads with host "in-use-window-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"xi","value":0}
      {"tenant":"beta","value":0}
      {"tenant":"lambda","value":0}
      {"tenant":"kappa","value":0}
      """
    # Each window is in its new partition now with the row it held, so one more row fills it.
    When http payload is posted to node "node-1" with host "in-use-window-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"xi","value":70}
      """
    And http payload is posted to node "node-1" with host "in-use-window-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"beta","value":71}
      """
    And http payload is posted to node "node-1" with host "in-use-window-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"lambda","value":72}
      """
    And http payload is posted to node "node-1" with host "in-use-window-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"kappa","value":73}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"xi" | "samples":2 | "first_value":10 | "last_value":70
      "tenant":"beta" | "samples":2 | "first_value":11 | "last_value":71
      "tenant":"lambda" | "samples":2 | "first_value":12 | "last_value":72
      "tenant":"kappa" | "samples":2 | "first_value":13 | "last_value":73
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  Scenario: A second partition count change waits until the previous change has moved its keys
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a 1 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY unique_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge repartition-twice-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT event_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM event_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA distinct_events_key (seq I64);
      CREATE DEDUPLICATOR distinct_events FROM events
        DEDUPLICATE ON SCHEMA distinct_events_key INHERIT seq MAX TIME 10m PARAMETRIZED BY by_tenant
        TO unique_events INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION unique_seen TO unique_events;
      """
    And http payload is posted to node "node-1" with host "repartition-twice-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"kappa","seq":1}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"kappa" | "seq":1
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;
      """
    And these Plexus commands fail with "is still moving keys placed under its previous partition count"
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 16;
      """
    When these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION unique_after_refusal TO unique_events;
      """
    And http payload is posted to node "node-1" with host "repartition-twice-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"kappa","seq":2}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"kappa" | "seq":2
      """
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" reports no partition transition
    When these Plexus commands are executed on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 16;
      """
    Then within "30s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" contains
      """
      partitions: 16
      partition epoch: 3
      """

  Scenario: A claim whose holding partition lost its owner follows forced recovery and keeps the key's replicated state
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
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY unique_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge repartition-recovery-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT event_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM event_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA distinct_events_key (seq I64);
      CREATE DEDUPLICATOR distinct_events FROM events
        DEDUPLICATE ON SCHEMA distinct_events_key INHERIT seq MAX TIME 10m PARAMETRIZED BY by_tenant
        TO unique_events INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    Then the current leader node is saved as placeholder "leader"
    When these Plexus commands are executed on node "{{leader}}"
      """
      CREATE SUBSCRIPTION unique_seen TO unique_events;
      """
    And http payload is posted to node "{{leader}}" with host "repartition-recovery-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":1}
      """
    And http payload is posted to node "{{leader}}" with host "repartition-recovery-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"lambda","seq":1}
      """
    And http payload is posted to node "{{leader}}" with host "repartition-recovery-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"xi","seq":1}
      """
    And http payload is posted to node "{{leader}}" with host "repartition-recovery-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"kappa","seq":1}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"beta" | "seq":1
      "tenant":"lambda" | "seq":1
      "tenant":"xi" | "seq":1
      "tenant":"kappa" | "seq":1
      """
    When these Plexus commands are executed on the leader node
      """
      SYNC IN MEMORY TO 1 REPLICAS CANCEL AFTER 60s;
      """
    And these Plexus commands are executed on node "{{leader}}"
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;
      """
    And these Plexus commands are executed through the client on node "{{leader}}"
      """
      SHOW CLUSTER STATUS;
      """
    Then the owner of every partition of deduplicator "distinct_events" is saved with placeholder prefix "owner_before"
    And a partition owner of deduplicator "distinct_events" other than placeholder "leader" is saved as placeholder "lost_owner"
    When node "{{lost_owner}}" is stopped
    Then within "90s" node "{{leader}}" eventually reports deduplicator "distinct_events" partitions moved from node "{{lost_owner}}" and all other owners unchanged from placeholder prefix "owner_before"
    # The status ran through its own client session, which replaced the subscription's.
    When these Plexus commands are executed on node "{{leader}}"
      """
      CREATE SUBSCRIPTION unique_after_recovery TO unique_events;
      """
    And http payload is posted to node "{{leader}}" with host "repartition-recovery-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":1}
      """
    And http payload is posted to node "{{leader}}" with host "repartition-recovery-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"lambda","seq":1}
      """
    And http payload is posted to node "{{leader}}" with host "repartition-recovery-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"xi","seq":1}
      """
    And http payload is posted to node "{{leader}}" with host "repartition-recovery-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"kappa","seq":1}
      """
    And http payload is posted to node "{{leader}}" with host "repartition-recovery-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":2}
      """
    And http payload is posted to node "{{leader}}" with host "repartition-recovery-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"lambda","seq":2}
      """
    And http payload is posted to node "{{leader}}" with host "repartition-recovery-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"xi","seq":2}
      """
    And http payload is posted to node "{{leader}}" with host "repartition-recovery-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"kappa","seq":2}
      """
    Then within "90s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"beta" | "seq":2
      "tenant":"lambda" | "seq":2
      "tenant":"xi" | "seq":2
      "tenant":"kappa" | "seq":2
      """
    And the relay subscription does not receive a payload within "2s"
    And within "90s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{leader}}" reports no partition transition

  Scenario: A surviving server resumes a moved branch whose input waits for the failed holder
    Given runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And entity gate deadline is configured as "1h"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And node "node-1" has state-counting WASM processor fixture resource directory "wasm_processor"
    And a state-counting WASM reset graph with 4 parametrizer partitions is running
    # Partition 1 holds beta's guest state. Partition 0 has no saved guest to recover. Giving it
    # a fresh guest changes its state generation, so the schedule also replaces the other units.
    # Recovering the downstream relay makes the swap drain the old processor before it starts
    # the new one.
    When these Plexus commands are executed on the leader node
      """
      ALTER RELAY counted_input_events SET CAPACITY 2;
      CREATE RELAY tenant_activity SCHEMA counted_input_event PARAMETRIZED BY by_tenant;
      CREATE HTTP ENDPOINT tenant_activity_ingress ON edge PATH '/tenant-activity';
      CREATE HTTP ENDPOINT INGESTOR tenant_activity_source FROM tenant_activity_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING counted_input_codec
        TO tenant_activity INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      RELOCATE WASM PROCESSOR counting_guest PARTITION 0, WASM PROCESSOR counting_guest PARTITION 1
        ONTO NODE node-3 IGNORE PREFERENCES;
      RELOCATE RELAY counted_events PARTITION 1 ONTO NODE node-3 IGNORE PREFERENCES;
      """
    And http payload is posted to node "node-2" with host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":1}
      """
    Then within "30s" the 1 branches of WASM PROCESSOR "counting_guest" have revision 1 on disk and on 1 replicas
    When these Plexus commands are executed on the leader node
      """
      CORDON NODE node-3;
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;
      RELOCATE RELAY counted_input_events PARTITION 5, WASM PROCESSOR counting_guest PARTITION 5
        ONTO NODE node-2 IGNORE PREFERENCES;
      """
    # This separate stream moves beta's entry in the parametrizer's table while the old server
    # is up. It sends nothing to the WASM processor, which still keeps beta's guest state there.
    And http payload is posted to node "node-2" with host "wasm-reset-{{test_id}}.example.com" path "/tenant-activity"
      """
      {"tenant":"beta","sequence":0}
      """
    Then cluster observability metric "nervix_messages_total" with labels eventually totals 1
      """
      domain="{{domain}}"
      target_kind="RELAY"
      direction="received"
      relay="tenant_activity"
      partition="5"
      """
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" contains
      """
      previous partitions: 4
      wasm_processor counting_guest partition 1: owner=node-3 held=1 claiming=0 waiting=0 claimed=0
      """
    When these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION after_takeover TO counted_events;
      """
    Given the first forced recovery publication is paused
    When node "node-3" is stopped
    # The holding partition is gone. The two records reach the claimant while its server is still
    # on the preceding plan, so they cannot use the recovered state until the next plan applies.
    And http payload is posted to node "node-2" with host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":2}
      """
    Then within "30s" node "node-2" observability metric "nervix_messages_total" with labels eventually reaches at least 1
      """
      domain="{{domain}}"
      target_kind="RELAY"
      direction="received"
      relay="counted_input_events"
      partition="5"
      """
    When http payload is posted to node "node-2" with host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":3}
      """
    Then within "30s" node "node-2" observability metric "nervix_messages_total" with labels eventually reaches at least 2
      """
      domain="{{domain}}"
      target_kind="RELAY"
      direction="received"
      relay="counted_input_events"
      partition="5"
      """
    And the first forced recovery publication reaches its pause
    When the first forced recovery publication is released
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"beta"} | "tenant":"beta" | "note":"even"
      """
    And the relay subscription does not receive a payload within "2s"
    And within "30s" the 1 branches of WASM PROCESSOR "counting_guest" have published revision 3
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" reports no partition transition

  Scenario: Every key that moved to a new partition keeps its replicated state when the partition's only owner is lost for good
    # The branch lists are never saved on a cadence here: what a replica holds of a moved key reached
    # it because the key moved.
    Given runtime replication is configured with replica count 1 and snapshot interval "1h"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 30m PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY unique_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge repartition-promotion-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT event_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM event_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE SCHEMA distinct_events_key (seq I64);
      CREATE DEDUPLICATOR distinct_events FROM events
        DEDUPLICATE ON SCHEMA distinct_events_key INHERIT seq MAX TIME 30m PARAMETRIZED BY by_tenant
        TO unique_events INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    Then the current leader node is saved as placeholder "leader"
    When these Plexus commands are executed on node "{{leader}}"
      """
      CREATE SUBSCRIPTION unique_seen TO unique_events;
      """
    And http payload is posted to node "{{leader}}" with host "repartition-promotion-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":1}
      """
    And http payload is posted to node "{{leader}}" with host "repartition-promotion-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"lambda","seq":1}
      """
    And http payload is posted to node "{{leader}}" with host "repartition-promotion-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"xi","seq":1}
      """
    And http payload is posted to node "{{leader}}" with host "repartition-promotion-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"kappa","seq":1}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"beta" | "seq":1
      "tenant":"lambda" | "seq":1
      "tenant":"xi" | "seq":1
      "tenant":"kappa" | "seq":1
      """
    When these Plexus commands are executed through the client on node "{{leader}}"
      """
      SHOW CLUSTER STATUS;
      """
    Then a partition owner of deduplicator "distinct_events" other than placeholder "leader" is saved as placeholder "claimant"
    # Each of the four keys moves to a partition of its own, 4 to 7, and all four go to one server.
    When these Plexus commands are executed on node "{{leader}}"
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;
      RELOCATE DEDUPLICATOR distinct_events PARTITION 4 ONTO NODE {{claimant}} IGNORE PREFERENCES;
      RELOCATE DEDUPLICATOR distinct_events PARTITION 5 ONTO NODE {{claimant}} IGNORE PREFERENCES;
      RELOCATE DEDUPLICATOR distinct_events PARTITION 6 ONTO NODE {{claimant}} IGNORE PREFERENCES;
      RELOCATE DEDUPLICATOR distinct_events PARTITION 7 ONTO NODE {{claimant}} IGNORE PREFERENCES;
      CREATE SUBSCRIPTION unique_after_move TO unique_events;
      """
    And http payload is posted to node "{{leader}}" with host "repartition-promotion-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":1}
      """
    And http payload is posted to node "{{leader}}" with host "repartition-promotion-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"lambda","seq":1}
      """
    And http payload is posted to node "{{leader}}" with host "repartition-promotion-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"xi","seq":1}
      """
    And http payload is posted to node "{{leader}}" with host "repartition-promotion-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"kappa","seq":1}
      """
    And http payload is posted to node "{{leader}}" with host "repartition-promotion-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":2}
      """
    And http payload is posted to node "{{leader}}" with host "repartition-promotion-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"lambda","seq":2}
      """
    And http payload is posted to node "{{leader}}" with host "repartition-promotion-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"xi","seq":2}
      """
    And http payload is posted to node "{{leader}}" with host "repartition-promotion-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"kappa","seq":2}
      """
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"beta" | "seq":2
      "tenant":"lambda" | "seq":2
      "tenant":"xi" | "seq":2
      "tenant":"kappa" | "seq":2
      """
    # Every partition the keys left has forgotten them: only the claimant and its replicas know them.
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{leader}}" reports no partition transition
    When these Plexus commands are executed on the leader node
      """
      SYNC IN MEMORY TO 1 REPLICAS CANCEL AFTER 60s;
      """
    And these Plexus commands are executed through the client on node "{{leader}}"
      """
      SHOW CLUSTER STATUS;
      """
    Then the owner of every partition of deduplicator "distinct_events" is saved with placeholder prefix "owner_before"
    When node "{{claimant}}" is stopped
    Then within "90s" node "{{leader}}" eventually reports deduplicator "distinct_events" partitions moved from node "{{claimant}}" and all other owners unchanged from placeholder prefix "owner_before"
    # The status ran through its own client session, which replaced the subscription's.
    When these Plexus commands are executed on node "{{leader}}"
      """
      CREATE SUBSCRIPTION unique_after_loss TO unique_events;
      """
    And http payload is posted to node "{{leader}}" with host "repartition-promotion-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":1}
      """
    And http payload is posted to node "{{leader}}" with host "repartition-promotion-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"lambda","seq":1}
      """
    And http payload is posted to node "{{leader}}" with host "repartition-promotion-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"xi","seq":1}
      """
    And http payload is posted to node "{{leader}}" with host "repartition-promotion-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"kappa","seq":1}
      """
    And http payload is posted to node "{{leader}}" with host "repartition-promotion-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":2}
      """
    And http payload is posted to node "{{leader}}" with host "repartition-promotion-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"lambda","seq":2}
      """
    And http payload is posted to node "{{leader}}" with host "repartition-promotion-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"xi","seq":2}
      """
    And http payload is posted to node "{{leader}}" with host "repartition-promotion-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"kappa","seq":2}
      """
    And http payload is posted to node "{{leader}}" with host "repartition-promotion-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":3}
      """
    And http payload is posted to node "{{leader}}" with host "repartition-promotion-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"lambda","seq":3}
      """
    And http payload is posted to node "{{leader}}" with host "repartition-promotion-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"xi","seq":3}
      """
    And http payload is posted to node "{{leader}}" with host "repartition-promotion-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"kappa","seq":3}
      """
    Then within "90s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"beta" | "seq":3
      "tenant":"lambda" | "seq":3
      "tenant":"xi" | "seq":3
      "tenant":"kappa" | "seq":3
      """
    And the relay subscription does not receive a payload within "2s"

  # With four partitions beta, zeta and upsilon lie in partition 1, and eight place them in partition
  # 5. Partition 1 drops their rows once partition 5 has saved them and its replica said that it has
  # them. Then the server of partition 5 is lost for good, and the replica goes on from what is on
  # its disk. Its own regular save is an hour away, so the rows are there only if it stored them
  # before it said that it has them. The three send nothing after the change, so no new record can
  # hide a row that is gone.
  Scenario: Every materialized row that moved to a new partition is still there when the partition's only owner is lost for good
    Given runtime replication is configured with replica count 1 and snapshot interval "1h"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    Then node "node-1" eventually observes a stable leader
    And node "node-1" eventually reports interconnect to "node-2" as "connected"
    And node "node-1" eventually reports interconnect to "node-3" as "connected"
    And node "node-2" eventually reports interconnect to "node-3" as "connected"
    When leadership is transferred to node "node-1"
    # node-1 runs every partition of the first count and stays up.
    And these Plexus commands are executed through the client on node "node-1"
      """
      CORDON NODE node-2;
      CORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 30m PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE VHOST edge repartition-row-loss-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT event_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM event_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec TIMESTAMP NOW
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      START;
      """
    And http payload is posted to node "node-1" with host "repartition-row-loss-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":1}
      """
    And http payload is posted to node "node-1" with host "repartition-row-loss-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"zeta","seq":2}
      """
    And http payload is posted to node "node-1" with host "repartition-row-loss-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"upsilon","seq":3}
      """
    Then within "30s" node "node-1" eventually reports materialized state for relay "events" containing
      """
      {"branch":{"tenant":"beta"},"fields":{"seq":1,"tenant":"beta"}}
      {"branch":{"tenant":"zeta"},"fields":{"seq":2,"tenant":"zeta"}}
      {"branch":{"tenant":"upsilon"},"fields":{"seq":3,"tenant":"upsilon"}}
      """
    When these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      CORDON NODE node-1;
      """
    And these Plexus commands are executed on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;
      """
    # Partition 5 takes the rows over without a record. Partition 1 keeps its copies until then.
    Then within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" reports these moves, whatever their owners
      """
      relay events partition 5: held=0 claiming=0 waiting=0 claimed=3
      """
    # The owners save now instead of in an hour, and offer what they saved to their replicas.
    When these Plexus commands are executed on the leader node
      """
      SYNC DURABLE TO OWNER;
      """
    Then within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" reports no partition transition
    When these Plexus commands are executed through the client on node "node-1"
      """
      SHOW CLUSTER STATUS;
      """
    Then the owner of every partition of relay "events" in the last cluster status is saved with placeholder prefix "owner_after_change"
    When node "{{owner_after_change_5}}" is stopped
    Then within "90s" node "node-1" eventually reports no partition of relay "events" owned by node "{{owner_after_change_5}}"
    And within "60s" node "node-1" eventually reports materialized state for relay "events" containing
      """
      {"branch":{"tenant":"beta"},"fields":{"seq":1,"tenant":"beta"}}
      {"branch":{"tenant":"zeta"},"fields":{"seq":2,"tenant":"zeta"}}
      {"branch":{"tenant":"upsilon"},"fields":{"seq":3,"tenant":"upsilon"}}
      """

  # With four partitions beta, zeta and upsilon lie in partition 1, and eight place them in partition
  # 5. No replica takes any copy here. So once the three branches moved, the server that runs
  # partition 5 is the only one with what they did there, and it is lost for good. upsilon sends
  # nothing between the change and the loss. Partition 1 must still have what each branch had when it
  # moved, and the partition's new owner goes on from there. What beta and zeta sent after the change
  # is lost with the server, so nothing repeats that here.
  Scenario: A key whose new partition is lost for good before a replica has the key goes on from its former partition
    Given runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And runtime state replicas skip their first synchronization
    And runtime state replicas decline every offer
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    Then node "node-1" eventually observes a stable leader
    And node "node-1" eventually reports interconnect to "node-2" as "connected"
    And node "node-1" eventually reports interconnect to "node-3" as "connected"
    And node "node-2" eventually reports interconnect to "node-3" as "connected"
    When leadership is transferred to node "node-1"
    # node-1 runs every partition of the first count and stays up.
    And these Plexus commands are executed through the client on node "node-1"
      """
      CORDON NODE node-2;
      CORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 30m PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY unique_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge repartition-loss-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT event_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM event_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec TIMESTAMP NOW
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE SCHEMA distinct_events_key (seq I64);
      CREATE DEDUPLICATOR distinct_events FROM events
        DEDUPLICATE ON SCHEMA distinct_events_key INHERIT seq MAX TIME 30m PARAMETRIZED BY by_tenant
        TO unique_events INHERIT ALL FLUSH IMMEDIATE;
      START;
      CREATE SUBSCRIPTION unique_before_change TO unique_events;
      """
    And http payload is posted to node "node-1" with host "repartition-loss-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":1}
      """
    And http payload is posted to node "node-1" with host "repartition-loss-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"zeta","seq":1}
      """
    And http payload is posted to node "node-1" with host "repartition-loss-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"upsilon","seq":1}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"beta" | "seq":1
      "tenant":"zeta" | "seq":1
      "tenant":"upsilon" | "seq":1
      """
    When these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      CORDON NODE node-1;
      """
    And these Plexus commands are executed on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;
      """
    # The branches and their rows move without a record.
    Then within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" reports these moves, whatever their owners
      """
      parametrizer by_tenant partition 5: held=0 claiming=0 waiting=0 claimed=3
      relay events partition 5: held=0 claiming=0 waiting=0 claimed=3
      """
    And the owner of partition 5 of parametrizer "by_tenant" in the last command output is saved as placeholder "lost"
    # That server runs the relay's and the deduplicator's partition 5 as well. The deduplicator takes
    # the keys it has seen of beta and zeta over with their next record.
    When these Plexus commands are executed on the leader node
      """
      RELOCATE RELAY events PARTITION 5, DEDUPLICATOR distinct_events PARTITION 5
        ONTO NODE {{lost}} IGNORE PREFERENCES;
      CREATE SUBSCRIPTION unique_after_change TO unique_events;
      """
    And http payload is posted to node "node-1" with host "repartition-loss-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":1}
      """
    And http payload is posted to node "node-1" with host "repartition-loss-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"zeta","seq":1}
      """
    And http payload is posted to node "node-1" with host "repartition-loss-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":2}
      """
    And http payload is posted to node "node-1" with host "repartition-loss-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"zeta","seq":2}
      """
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"beta" | "seq":2
      "tenant":"zeta" | "seq":2
      """
    # Partition 1 keeps its copies, since no replica of partition 5 has any. The time that passes is
    # more than it takes to drop them once nothing holds that back.
    When physical time passes for "3s"
    Then within "30s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" reports these moves, whatever their owners
      """
      parametrizer by_tenant partition 1: held=3 claiming=0 waiting=0 claimed=0
      relay events partition 1: held=3 claiming=0 waiting=0 claimed=0
      deduplicator distinct_events partition 1: held=3 claiming=0 waiting=0 claimed=0
      """
    When these Plexus commands are executed through the client on node "node-1"
      """
      SHOW CLUSTER STATUS;
      """
    Then the owner of every partition of deduplicator "distinct_events" is saved with placeholder prefix "owner_before"
    When node "{{lost}}" is stopped
    Then within "90s" node "node-1" eventually reports deduplicator "distinct_events" partitions moved from node "{{lost}}" and all other owners unchanged from placeholder prefix "owner_before"
    And within "60s" node "node-1" eventually reports materialized state for relay "events" containing
      """
      {"branch":{"tenant":"upsilon"},"fields":{"seq":1,"tenant":"upsilon"}}
      """
    # The status ran through its own client session, which replaced the subscription's.
    When these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION unique_after_loss TO unique_events;
      """
    And http payload is posted to node "node-1" with host "repartition-loss-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":1}
      """
    And http payload is posted to node "node-1" with host "repartition-loss-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"zeta","seq":1}
      """
    And http payload is posted to node "node-1" with host "repartition-loss-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"upsilon","seq":1}
      """
    And http payload is posted to node "node-1" with host "repartition-loss-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":3}
      """
    And http payload is posted to node "node-1" with host "repartition-loss-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"zeta","seq":3}
      """
    And http payload is posted to node "node-1" with host "repartition-loss-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"upsilon","seq":2}
      """
    Then within "90s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"beta" | "seq":3
      "tenant":"zeta" | "seq":3
      "tenant":"upsilon" | "seq":2
      """
    And the relay subscription does not receive a payload within "2s"
    # The former holder keeps its saved removal pending while its assigned replica declines it.
    # Once that replica takes offers again, the change can finish.
    When runtime state replicas take offers again
    Then within "90s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" reports no partition transition

  # As above, eight partitions place beta, zeta and upsilon in partition 5, and no replica takes any
  # copy. Here the server that runs the parametrizer's partition 5 runs no other partition 5, so only
  # its list of these branches is lost with it. The partition's new owner starts without them. Until
  # it has taken them over from partition 1 again, no list but that partition's names them. The
  # deduplicator goes on all the while, and must still know what it has seen of beta and zeta since
  # the change.
  Scenario: A key keeps its state when only the server that lists it is lost for good before a replica has the list
    Given runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And branch expiration scan interval is configured as "100ms"
    And runtime state replicas skip their first synchronization
    And runtime state replicas decline every offer
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    Then node "node-1" eventually observes a stable leader
    And node "node-1" eventually reports interconnect to "node-2" as "connected"
    And node "node-1" eventually reports interconnect to "node-3" as "connected"
    And node "node-2" eventually reports interconnect to "node-3" as "connected"
    When leadership is transferred to node "node-1"
    # node-1 runs every partition of the first count and stays up.
    And these Plexus commands are executed through the client on node "node-1"
      """
      CORDON NODE node-2;
      CORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 30m PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY unique_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge repartition-list-loss-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT event_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM event_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec TIMESTAMP NOW
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE SCHEMA distinct_events_key (seq I64);
      CREATE DEDUPLICATOR distinct_events FROM events
        DEDUPLICATE ON SCHEMA distinct_events_key INHERIT seq MAX TIME 30m PARAMETRIZED BY by_tenant
        TO unique_events INHERIT ALL FLUSH IMMEDIATE;
      START;
      CREATE SUBSCRIPTION unique_before_change TO unique_events;
      """
    And http payload is posted to node "node-1" with host "repartition-list-loss-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":1}
      """
    And http payload is posted to node "node-1" with host "repartition-list-loss-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"zeta","seq":1}
      """
    And http payload is posted to node "node-1" with host "repartition-list-loss-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"upsilon","seq":1}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"beta" | "seq":1
      "tenant":"zeta" | "seq":1
      "tenant":"upsilon" | "seq":1
      """
    When these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      CORDON NODE node-1;
      """
    And these Plexus commands are executed on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;
      """
    # The branches and their rows move without a record.
    Then within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" reports these moves, whatever their owners
      """
      parametrizer by_tenant partition 5: held=0 claiming=0 waiting=0 claimed=3
      relay events partition 5: held=0 claiming=0 waiting=0 claimed=3
      """
    And the owner of partition 5 of parametrizer "by_tenant" in the last command output is saved as placeholder "lost"
    # The new partitions run on two servers in turn, so partition 4 names the other one. The relay's
    # and the deduplicator's partition 5 go there. The deduplicator takes the keys it has seen of beta
    # and zeta over with their next record.
    And the owner of partition 4 of parametrizer "by_tenant" in the last command output is saved as placeholder "kept"
    When these Plexus commands are executed on the leader node
      """
      RELOCATE RELAY events PARTITION 5, DEDUPLICATOR distinct_events PARTITION 5
        ONTO NODE {{kept}} IGNORE PREFERENCES;
      CREATE SUBSCRIPTION unique_after_change TO unique_events;
      """
    And http payload is posted to node "node-1" with host "repartition-list-loss-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":1}
      """
    And http payload is posted to node "node-1" with host "repartition-list-loss-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"zeta","seq":1}
      """
    And http payload is posted to node "node-1" with host "repartition-list-loss-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":2}
      """
    And http payload is posted to node "node-1" with host "repartition-list-loss-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"zeta","seq":2}
      """
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"beta" | "seq":2
      "tenant":"zeta" | "seq":2
      """
    When these Plexus commands are executed through the client on node "node-1"
      """
      SHOW CLUSTER STATUS;
      """
    Then the owner of every partition of deduplicator "distinct_events" is saved with placeholder prefix "owner_before"
    Given the takeovers of moved keys by parametrizer "by_tenant" are held back
    When node "{{lost}}" is stopped
    Then within "90s" node "node-1" eventually reports deduplicator "distinct_events" partitions moved from node "{{lost}}" and all other owners unchanged from placeholder prefix "owner_before"
    # The same schedule gave the parametrizer's partition 5 its new owner, whose list lacks the
    # branches. The deduplicator compares its branches with that list at every scan. This leaves a busy
    # host ample time for one.
    When physical time passes for "2s"
    And the takeovers of moved keys by parametrizer "by_tenant" go on
    Then within "60s" node "node-1" eventually reports materialized state for relay "events" containing
      """
      {"branch":{"tenant":"upsilon"},"fields":{"seq":1,"tenant":"upsilon"}}
      """
    # The status ran through its own client session, which replaced the subscription's.
    When these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION unique_after_loss TO unique_events;
      """
    And http payload is posted to node "node-1" with host "repartition-list-loss-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":1}
      """
    And http payload is posted to node "node-1" with host "repartition-list-loss-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"zeta","seq":1}
      """
    And http payload is posted to node "node-1" with host "repartition-list-loss-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":2}
      """
    And http payload is posted to node "node-1" with host "repartition-list-loss-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"zeta","seq":2}
      """
    And http payload is posted to node "node-1" with host "repartition-list-loss-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"upsilon","seq":1}
      """
    And http payload is posted to node "node-1" with host "repartition-list-loss-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":3}
      """
    And http payload is posted to node "node-1" with host "repartition-list-loss-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"zeta","seq":3}
      """
    And http payload is posted to node "node-1" with host "repartition-list-loss-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"upsilon","seq":2}
      """
    Then within "90s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"beta" | "seq":3
      "tenant":"zeta" | "seq":3
      "tenant":"upsilon" | "seq":2
      """
    And the relay subscription does not receive a payload within "2s"
    # The former holder keeps its saved removal pending while its assigned replica declines it.
    # Once that replica takes offers again, the change can finish.
    When runtime state replicas take offers again
    Then within "90s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" reports no partition transition

  Scenario Outline: A promoted holder keeps its own window state after another branch has moved to a claimant on <claimant_node>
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
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE SCHEMA summary ( tenant STRING, first_seq I64 OPTIONAL, last_seq I64 OPTIONAL );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 30m PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY summaries SCHEMA summary PARAMETRIZED BY by_tenant;
      CREATE VHOST edge repartition-settled-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR source FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR remembered FROM events
        WIDTH 3 MESSAGES STEP 3 MESSAGES PARAMETRIZED BY by_tenant
        TO summaries SET tenant = FIRST(input.tenant), first_seq = FIRST(input.seq), last_seq = LAST(input.seq);
      START;
      RELOCATE WINDOW PROCESSOR remembered PARTITION 1 ONTO NODE node-3 IGNORE PREFERENCES;
      RELOCATE WINDOW PROCESSOR remembered PARTITION 2 ONTO NODE node-1 IGNORE PREFERENCES;
      """
    And http payload is posted to node "node-1" with host "repartition-settled-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":11}
      """
    And http payload is posted to node "node-1" with host "repartition-settled-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","seq":21}
      """
    And http payload is posted to node "node-1" with host "repartition-settled-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"lambda","seq":31}
      """
    Then within "30s" a client of every node sees window "remembered" hold 3 rows
    When these Plexus commands are executed on node "node-1"
      """
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      kind=window_processor name=remembered unit=partition:1 owner=node-3
      """
    Given window processor "remembered" partition 1 has complete checkpoints for both branches on its replica
    # The replica holds both open windows. A settled claim must reach it before the holder
    # reports zero held keys. Lambda keeps the transition open when beta alone finishes moving.
    When these Plexus commands are executed on the leader node
      """
      ALTER CLUSTER SET RUNTIME_STATE_SNAPSHOT_INTERVAL = 30s;
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;
      RELOCATE WINDOW PROCESSOR remembered PARTITION 5 ONTO NODE <claimant_node> IGNORE PREFERENCES;
      """
    Then within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" contains
      """
      previous partitions: 4
      window_processor remembered partition 1: owner=node-3 held=1 claiming=0 waiting=0 claimed=0
      """
    When http payload is posted to node "node-1" with host "repartition-settled-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":12}
      """
    Then within "30s" a client of every node sees window "remembered" hold 4 rows
    And within "90s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" contains
      """
      window_processor remembered partition 1: owner=node-3 held=0 claiming=0 waiting=0 claimed=0
      window_processor remembered partition 5: owner=<claimant_node> held=0 claiming=0 waiting=0 claimed=1
      """
    # The stopping process may write a final checkpoint. The test promotes the copy that was
    # already on the replica when the holder reported zero held keys.
    When runtime state replica installations fail on every node
    And node "node-3" is stopped
    Then node "node-1" eventually observes a stable leader
    When runtime state replica installations succeed again on every node
    Then within "90s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" reports these moves, whatever their owners
      """
      previous partitions: 4
      window_processor remembered partition 1: held=0 claiming=0 waiting=0 claimed=0
      window_processor remembered partition 2: held=1 claiming=0 waiting=0 claimed=0
      """
    When these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION after_promotion TO summaries;
      """
    # A claimant on node-3 must also recover. Its first output starts with the row the holder
    # transferred, regardless of whether its replica had caught up to the row that began the move.
    And http payload is posted to node "node-1" with host "repartition-settled-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":13}
      """
    And http payload is posted to node "node-1" with host "repartition-settled-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":14}
      """
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"beta" | "first_seq":11
      """
    When http payload is posted to node "node-1" with host "repartition-settled-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","seq":22}
      """
    And http payload is posted to node "node-1" with host "repartition-settled-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","seq":23}
      """
    And http payload is posted to node "node-1" with host "repartition-settled-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"lambda","seq":32}
      """
    And http payload is posted to node "node-1" with host "repartition-settled-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"lambda","seq":33}
      """
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"gamma" | "first_seq":21 | "last_seq":23
      "tenant":"lambda" | "first_seq":31 | "last_seq":33
      """
    And within "90s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" reports no partition transition

    Examples:
      | claimant_node |
      | node-2        |
      | node-3        |

  @long_running
  Scenario Outline: A backup cut while keys are still moving restores every key into its partition under the new count
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA metric ( tenant STRING, latency I64 );
      CREATE WIRE JSON SCHEMA metric_wire MODE STRICT ( tenant string, latency integer );
      CREATE WIRE JSON CODEC metric_codec FROM WIRE SCHEMA metric_wire TO SCHEMA metric;
      CREATE SCHEMA summary (
        tenant STRING,
        samples I64,
        first_latency I64 OPTIONAL,
        last_latency I64 OPTIONAL
      );
      CREATE SCHEMA profile ( tenant STRING, tier STRING );
      CREATE WIRE JSON SCHEMA profile_wire MODE STRICT ( tenant string, tier string );
      CREATE WIRE JSON CODEC profile_codec FROM WIRE SCHEMA profile_wire TO SCHEMA profile;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 30m PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY profiles SCHEMA profile PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY unique_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY metrics SCHEMA metric PARAMETRIZED BY by_tenant;
      CREATE RELAY summaries SCHEMA summary PARAMETRIZED BY by_tenant;
      CREATE VHOST edge repartition-backup-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT event_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT metric_ingress ON edge PATH '/metrics';
      CREATE HTTP ENDPOINT profile_ingress ON edge PATH '/profiles';
      CREATE HTTP ENDPOINT INGESTOR profile_ingestor FROM profile_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING profile_codec TIMESTAMP NOW
        TO profiles INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM event_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR metric_ingestor FROM metric_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING metric_codec
        TO metrics INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA distinct_events_key (seq I64);
      CREATE DEDUPLICATOR distinct_events FROM events
        DEDUPLICATE ON SCHEMA distinct_events_key INHERIT seq MAX TIME 30m PARAMETRIZED BY by_tenant
        TO unique_events INHERIT ALL FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR pair_window FROM metrics
        WIDTH 2 MESSAGES
        STEP 2 MESSAGES
        PARAMETRIZED BY by_tenant
        TO summaries
          SET tenant = FIRST(input.tenant), samples = COUNT(input.latency),
              first_latency = FIRST(input.latency), last_latency = LAST(input.latency);
      START;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION source_unique TO unique_events;
      """
    And http payload is posted to host "repartition-backup-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"eta","seq":1}
      """
    And http payload is posted to host "repartition-backup-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":1}
      """
    And http payload is posted to host "repartition-backup-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"lambda","seq":1}
      """
    And http payload is posted to host "repartition-backup-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"xi","seq":1}
      """
    And http payload is posted to host "repartition-backup-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"kappa","seq":1}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"eta" | "seq":1
      "tenant":"beta" | "seq":1
      "tenant":"lambda" | "seq":1
      "tenant":"xi" | "seq":1
      "tenant":"kappa" | "seq":1
      """
    When http payload is posted to host "repartition-backup-{{test_id}}.example.com" path "/profiles"
      """
      {"tenant":"eta","tier":"gold"}
      """
    And http payload is posted to host "repartition-backup-{{test_id}}.example.com" path "/profiles"
      """
      {"tenant":"beta","tier":"bronze"}
      """
    And http payload is posted to host "repartition-backup-{{test_id}}.example.com" path "/profiles"
      """
      {"tenant":"kappa","tier":"silver"}
      """
    Then within "30s" node "node-1" eventually reports materialized state for relay "profiles" containing
      """
      {"branch":{"tenant":"eta"},"fields":{"tenant":"eta","tier":"gold"}}
      {"branch":{"tenant":"beta"},"fields":{"tenant":"beta","tier":"bronze"}}
      {"branch":{"tenant":"kappa"},"fields":{"tenant":"kappa","tier":"silver"}}
      """
    When http payload is posted to host "repartition-backup-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"beta","latency":10}
      """
    And http payload is posted to host "repartition-backup-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"kappa","latency":20}
      """
    And these Plexus commands are executed on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;
      """
    Then within "30s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" contains
      """
      partitions: 8
      previous partitions: 4
      """
    Then the current leader node is saved as placeholder "leader"
    When the CLI backs up "domain {{domain}}" from node "{{leader}}" into "repartition.nvxb" reporting JSON
    Then the CLI backup succeeded with a JSON report naming domain "{{domain}}"
    Given the cluster is replaced by a fresh <cluster_size> node cluster whose nodes are named "restored"
    Then the current leader node is saved as placeholder "leader"
    Given the restore coordinator uses remote placement in a multi-node cluster
    When the CLI restores "domain {{domain}} --resume" from "repartition.nvxb" on node "{{leader}}" reporting JSON
    Then the CLI restore succeeded, restoring domain "{{domain}}" with 0 resource versions and 27 models
    And the CLI restore reports domain "{{domain}}" as "RUNNING" at start version 1
    And the CLI restore reports no warnings
    And within "30s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{leader}}" contains
      """
      partitions: 8
      partition epoch: 1
      """
    And within "30s" node "restored-1" eventually reports materialized state for relay "profiles" containing
      """
      {"branch":{"tenant":"eta"},"fields":{"tenant":"eta","tier":"gold"}}
      {"branch":{"tenant":"beta"},"fields":{"tenant":"beta","tier":"bronze"}}
      {"branch":{"tenant":"kappa"},"fields":{"tenant":"kappa","tier":"silver"}}
      """
    And within "60s" node "restored-1" accepts http payload for host "repartition-backup-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"probe","seq":1}
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION restored_unique TO unique_events;
      """
    And http payload is posted to node "restored-1" with host "repartition-backup-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":1}
      """
    And http payload is posted to node "restored-1" with host "repartition-backup-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"lambda","seq":1}
      """
    And http payload is posted to node "restored-1" with host "repartition-backup-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"xi","seq":1}
      """
    And http payload is posted to node "restored-1" with host "repartition-backup-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"kappa","seq":1}
      """
    And http payload is posted to node "restored-1" with host "repartition-backup-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":2}
      """
    And http payload is posted to node "restored-1" with host "repartition-backup-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"kappa","seq":2}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"beta" | "seq":2
      "tenant":"kappa" | "seq":2
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION restored_summaries TO summaries;
      """
    And http payload is posted to node "restored-1" with host "repartition-backup-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"beta","latency":70}
      """
    And http payload is posted to node "restored-1" with host "repartition-backup-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"kappa","latency":80}
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "tenant":"beta" | "samples":2 | "first_latency":10 | "last_latency":70
      "tenant":"kappa" | "samples":2 | "first_latency":20 | "last_latency":80
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  Scenario Outline: Growing a running branch continues each moved key's inference state
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has ONNX fixture resource directory "onnx_model"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE inference;
      UPLOAD RESOURCE inference VERSION '{{onnx_model}}';
      CREATE SCHEMA features ( tenant STRING, vector <input_type> );
      CREATE SCHEMA scored ( score <output_type> );
      CREATE WIRE JSON SCHEMA features_wire MODE STRICT ( tenant string, vector array );
      CREATE WIRE JSON CODEC features_codec FROM WIRE SCHEMA features_wire TO SCHEMA features;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY features SCHEMA features PARAMETRIZED BY by_tenant;
      CREATE RELAY scored SCHEMA scored PARAMETRIZED BY by_tenant;
      CREATE VHOST edge repartition-infer-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/features';
      CREATE HTTP ENDPOINT INGESTOR feature_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING features_codec
        TO features INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE SCHEMA running_state ( total <state_type> );
      CREATE INFERENCER running FROM features
        USING RESOURCE inference VERSION 1 FILE 'models/running_sum.onnx' WORKING MEMORY RELEASED
        INPUTS { 'features' <tensor_type>[2] = input.vector, 'state_in' <tensor_type>[2] = state.total }
        STATE SCHEMA running_state INITIALIZE { total = ZEROS } SAVE { total = 'state_out' <tensor_type>[2] }
        OUTPUT SCHEMA { 'score' <tensor_type>[1] }
        PARAMETRIZED BY by_tenant
        TO scored SET score = score FLUSH IMMEDIATE;
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION scores TO scored;
      START;
      """
    And http payload is posted to node "node-1" with host "repartition-infer-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"beta","vector":[1.0,10.0]}
      """
    And http payload is posted to node "node-1" with host "repartition-infer-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"eta","vector":[100.0,1000.0]}
      """
    And http payload is posted to node "node-1" with host "repartition-infer-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"beta","vector":[2.0,20.0]}
      """
    And http payload is posted to node "node-1" with host "repartition-infer-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"eta","vector":[200.0,2000.0]}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"beta"} | "score":[11.0]
      key={"tenant":"eta"} | "score":[1100.0]
      key={"tenant":"beta"} | "score":[33.0]
      key={"tenant":"eta"} | "score":[3300.0]
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;
      """
    Then within "30s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" contains
      """
      partitions: 8
      partition epoch: 2
      previous partitions: 4
      """
    # The leader's session keeps the subscription, since the change ran through it.
    When http payload is posted to node "node-1" with host "repartition-infer-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"beta","vector":[3.0,30.0]}
      """
    And http payload is posted to node "node-1" with host "repartition-infer-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"eta","vector":[300.0,3000.0]}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"beta"} | "score":[66.0]
      key={"tenant":"eta"} | "score":[6600.0]
      """
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" reports no partition transition
    When http payload is posted to node "node-1" with host "repartition-infer-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"beta","vector":[4.0,40.0]}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"beta"} | "score":[110.0]
      """

    Examples:
      | cluster_size | replica_count | input_type    | output_type   | tensor_type       | state_type    |
      | 1            | 0             | ARRAY<F32, 2> | ARRAY<F32, 1> | DENSE TENSOR<F32> | ARRAY<F32, 2> |
      | 3            | 1             | ARRAY<F32, 2> | ARRAY<F32, 1> | DENSE TENSOR<F32> | ARRAY<F32, 2> |

  # Beta and gamma lie in partition 1 under four partitions, and each partition may hold one branch at
  # first, so gamma ends beta. Under eight partitions beta begins anew in partition 5. It comes back
  # with a state that was saved fewer times than the one partition 1 still keeps of it. Its sum goes on
  # from what it began anew with.
  Scenario Outline: A branch that began anew in another partition keeps its inference state when it comes back
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has ONNX fixture resource directory "onnx_model"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE inference;
      UPLOAD RESOURCE inference VERSION '{{onnx_model}}';
      CREATE SCHEMA features ( tenant STRING, vector <vector_type> );
      CREATE SCHEMA scored ( score <score_type> );
      CREATE WIRE JSON SCHEMA features_wire MODE STRICT ( tenant string, vector array );
      CREATE WIRE JSON CODEC features_codec FROM WIRE SCHEMA features_wire TO SCHEMA features;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 1h PARTITIONS 4 MAX BRANCHES 4 EVICT LRU;
      CREATE RELAY features SCHEMA features PARAMETRIZED BY by_tenant;
      CREATE RELAY scored SCHEMA scored PARAMETRIZED BY by_tenant;
      CREATE VHOST edge repartition-infer-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/features';
      CREATE HTTP ENDPOINT INGESTOR feature_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING features_codec
        TO features INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE SCHEMA running_state ( total <vector_type> );
      CREATE INFERENCER running FROM features
        USING RESOURCE inference VERSION 1 FILE 'models/running_sum.onnx' WORKING MEMORY RELEASED
        INPUTS { 'features' <tensor_type>[2] = input.vector, 'state_in' <tensor_type>[2] = state.total }
        STATE SCHEMA running_state INITIALIZE { total = ZEROS } SAVE { total = 'state_out' <tensor_type>[2] }
        OUTPUT SCHEMA { 'score' <tensor_type>[1] }
        PARAMETRIZED BY by_tenant
        TO scored SET score = score FLUSH IMMEDIATE;
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION scores TO scored;
      START;
      """
    And http payload is posted to node "node-1" with host "repartition-infer-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"beta","vector":[1.0,10.0]}
      """
    And http payload is posted to node "node-1" with host "repartition-infer-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"beta","vector":[2.0,20.0]}
      """
    And http payload is posted to node "node-1" with host "repartition-infer-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"beta","vector":[3.0,30.0]}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"beta"} | "score":[11.0]
      key={"tenant":"beta"} | "score":[33.0]
      key={"tenant":"beta"} | "score":[66.0]
      """
    When http payload is posted to node "node-1" with host "repartition-infer-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"gamma","vector":[100.0,1000.0]}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"gamma"} | "score":[1100.0]
      """
    And within "30s" node "node-1" eventually reports describe relay as "not exists"
      """
      DESCRIBE RELAY features WHERE (tenant = 'beta');
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET MAX BRANCHES 1024;
      """
    And these Plexus commands are executed on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;
      """
    And http payload is posted to node "node-1" with host "repartition-infer-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"beta","vector":[4.0,40.0]}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"beta"} | "score":[44.0]
      """
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" reports no partition transition
    When these Plexus commands are executed on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 4;
      """
    And http payload is posted to node "node-1" with host "repartition-infer-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"beta","vector":[5.0,50.0]}
      """
    And http payload is posted to node "node-1" with host "repartition-infer-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"gamma","vector":[200.0,2000.0]}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"beta"} | "score":[99.0]
      key={"tenant":"gamma"} | "score":[3300.0]
      """
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" reports no partition transition

    Examples:
      | cluster_size | replica_count | vector_type   | score_type    | tensor_type       |
      | 1            | 0             | ARRAY<F32, 2> | ARRAY<F32, 1> | DENSE TENSOR<F32> |
      | 3            | 1             | ARRAY<F32, 2> | ARRAY<F32, 1> | DENSE TENSOR<F32> |

  # beta lies in partition 1 of four and 5 of eight, and eta in partition 0 of both. No record of
  # beta reaches its new partition before the cut, so the archive holds beta's inference state in
  # the partition the previous count gave it: under four for a grow, in a holding partition the new
  # count drops for a shrink.
  @long_running
  Scenario Outline: A backup cut before a moved key's inference state is claimed restores the state in the key's partition under the new count
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And node "node-1" has ONNX fixture resource directory "onnx_model"
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE inference;
      UPLOAD RESOURCE inference VERSION '{{onnx_model}}';
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA features ( tenant STRING, vector <input_type> );
      CREATE SCHEMA scored ( score <output_type> );
      CREATE WIRE JSON SCHEMA features_wire MODE STRICT ( tenant string, vector array );
      CREATE WIRE JSON CODEC features_codec FROM WIRE SCHEMA features_wire TO SCHEMA features;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 30m PARTITIONS <from> MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY features SCHEMA features PARAMETRIZED BY by_tenant;
      CREATE RELAY scored SCHEMA scored PARAMETRIZED BY by_tenant;
      CREATE VHOST edge repartition-infer-backup-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/features';
      CREATE HTTP ENDPOINT INGESTOR feature_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING features_codec
        TO features INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE SCHEMA running_state ( total <state_type> );
      CREATE INFERENCER running FROM features
        USING RESOURCE inference VERSION 1 FILE 'models/running_sum.onnx' WORKING MEMORY RELEASED
        INPUTS { 'features' <tensor_type>[2] = input.vector, 'state_in' <tensor_type>[2] = state.total }
        STATE SCHEMA running_state INITIALIZE { total = ZEROS } SAVE { total = 'state_out' <tensor_type>[2] }
        OUTPUT SCHEMA { 'score' <tensor_type>[1] }
        PARAMETRIZED BY by_tenant
        TO scored SET score = score FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION scores_before TO scored;
      START;
      """
    And http payload is posted to node "node-1" with host "repartition-infer-backup-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"beta","vector":[1.0,10.0]}
      """
    And http payload is posted to node "node-1" with host "repartition-infer-backup-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"eta","vector":[100.0,1000.0]}
      """
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"beta"} | "score":[11.0]
      key={"tenant":"eta"} | "score":[1100.0]
      """
    When these Plexus commands are executed on the leader node
      """
      DELETE SUBSCRIPTION scores_before;
      ALTER PARAMETRIZER by_tenant SET PARTITIONS <to>;
      """
    Then within "30s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" contains
      """
      partitions: <to>
      previous partitions: <from>
      """
    Then the current leader node is saved as placeholder "leader"
    When the CLI backs up "domain {{domain}}" from node "{{leader}}" into "repartition-inference.nvxb" reporting JSON
    Then the CLI backup succeeded with a JSON report naming domain "{{domain}}"
    When the CLI describes backup archive "repartition-inference.nvxb" as json
    Then the described backup has exactly 2 "inferencer" state sections
    Given the cluster is replaced by a fresh <cluster_size> node cluster whose nodes are named "restored"
    And the restore coordinator uses remote placement in a multi-node cluster
    Then the current leader node is saved as placeholder "leader"
    When the CLI restores "domain {{domain}} --resume" from "repartition-inference.nvxb" on node "{{leader}}" reporting JSON
    Then the CLI restore succeeded, restoring domain "{{domain}}" with 1 resource versions and 13 models
    And the CLI restore reports domain "{{domain}}" as "RUNNING" at start version 1
    And the CLI restore reports no warnings
    And within "30s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{leader}}" contains
      """
      partitions: <to>
      partition epoch: 1
      """
    And within "60s" node "restored-1" accepts http payload for host "repartition-infer-backup-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"probe","vector":[0.0,0.0]}
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION scores_after TO scored;
      """
    And http payload is posted to node "restored-1" with host "repartition-infer-backup-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"beta","vector":[2.0,20.0]}
      """
    And http payload is posted to node "restored-1" with host "repartition-infer-backup-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"eta","vector":[200.0,2000.0]}
      """
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"beta"} | "score":[33.0]
      key={"tenant":"eta"} | "score":[3300.0]
      """

    Examples:
      | cluster_size | replica_count | from | to | input_type    | output_type   | tensor_type       | state_type    |
      | 1            | 0             | 4    | 8  | ARRAY<F32, 2> | ARRAY<F32, 1> | DENSE TENSOR<F32> | ARRAY<F32, 2> |
      | 3            | 1             | 4    | 8  | ARRAY<F32, 2> | ARRAY<F32, 1> | DENSE TENSOR<F32> | ARRAY<F32, 2> |
      | 1            | 0             | 8    | 4  | ARRAY<F32, 2> | ARRAY<F32, 1> | DENSE TENSOR<F32> | ARRAY<F32, 2> |
      | 3            | 1             | 8    | 4  | ARRAY<F32, 2> | ARRAY<F32, 1> | DENSE TENSOR<F32> | ARRAY<F32, 2> |

  # Under four partitions beta lies in partition 1, and under eight in partition 5. Partition 1 moves
  # to another node only after the change retired, and an owner that starts then knows nothing of the
  # change. Partition 5 stays where it is and has to know that nobody holds beta for it any more.
  # gamma lies in partition 1 under both counts, so its arrival shows that the moved partition and
  # the subscription work before beta asks partition 5 for a place.
  Scenario: A new key is placed after a change retired though the partition its previous count names has moved
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge repartition-moved-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT event_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM event_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      START;
      """
    And these Plexus commands are executed on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;
      """
    Then the current leader node is saved as placeholder "leader"
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{leader}}" contains
      """
      partitions: 8
      partition epoch: 2
      """
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{leader}}" reports no partition transition
    When these Plexus commands are executed on node "{{leader}}"
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status places partitions 1 and 5 of relay "events" on different owners
    And the owner of every partition of relay "events" is saved with placeholder prefix "owner_before"
    When these Plexus commands are executed on the leader node
      """
      DRAIN NODE {{owner_before_1}};
      """
    Then within "90s" node "{{leader}}" eventually reports relay "events" partitions moved from node "{{owner_before_1}}" and all other owners unchanged from placeholder prefix "owner_before"
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION seen TO events;
      """
    And http payload is posted to node "{{owner_before_5}}" with host "repartition-moved-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","seq":1}
      """
    Then within "60s" the relay subscription receives payloads keeping the order of each key
      """
      "tenant":"gamma" | "seq":1
      """
    When http payload is posted to node "{{owner_before_5}}" with host "repartition-moved-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":1}
      """
    Then within "60s" the relay subscription receives payloads keeping the order of each key
      """
      "tenant":"beta" | "seq":1
      """

  # The snapshot interval is set far beyond the bounds below: a transition retires when its units
  # announce that they hold nothing outside their partition, never on a check paced by that
  # interval. Two parametrizers change at once, so two transitions finish together.
  Scenario Outline: Two finished transitions retire as soon as their units hold nothing outside their partition on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "10m"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event (tenant STRING, seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (tenant string, seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE SCHEMA seen_key (seq I64);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;
      CREATE PARAMETRIZER by_account SCHEMA tenant_key TTL 1h PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY tenant_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY unique_tenant_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY account_events SCHEMA event PARAMETRIZED BY by_account;
      CREATE RELAY unique_account_events SCHEMA event PARAMETRIZED BY by_account;
      CREATE VHOST edge retire-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR events FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO tenant_events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE
        TO account_events INHERIT ALL PARAMETRIZED BY by_account SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE DEDUPLICATOR tenant_seen FROM tenant_events
        DEDUPLICATE ON SCHEMA seen_key INHERIT seq MAX TIME 1h PARAMETRIZED BY by_tenant
        TO unique_tenant_events INHERIT ALL FLUSH IMMEDIATE;
      CREATE DEDUPLICATOR account_seen FROM account_events
        DEDUPLICATE ON SCHEMA seen_key INHERIT seq MAX TIME 1h PARAMETRIZED BY by_account
        TO unique_account_events INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And http payload is posted to node "node-1" with host "retire-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":1}
      """
    And http payload is posted to node "node-1" with host "retire-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"xi","seq":1}
      """
    And http payload is posted to node "node-1" with host "retire-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"eta","seq":1}
      """
    Given client "reader" is connected to node "node-1"
    Then within "30s" client "reader" sees deduplicator "tenant_seen" hold 3 rows
    And within "30s" client "reader" sees deduplicator "account_seen" hold 3 rows
    When these Plexus commands are executed on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;
      ALTER PARAMETRIZER by_account SET PARTITIONS 8;
      """
    Then within "30s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" contains
      """
      partitions: 8
      partition epoch: 2
      previous partitions: 4
      """
    And within "30s" DESCRIBE PARAMETRIZER "by_account" on node "node-1" contains
      """
      partitions: 8
      partition epoch: 2
      previous partitions: 4
      """
    When http payload is posted to node "node-1" with host "retire-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":2}
      """
    And http payload is posted to node "node-1" with host "retire-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"xi","seq":2}
      """
    And http payload is posted to node "node-1" with host "retire-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":3}
      """
    And http payload is posted to node "node-1" with host "retire-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"xi","seq":3}
      """
    Then within "30s" client "reader" sees deduplicator "tenant_seen" hold 7 rows
    And within "30s" client "reader" sees deduplicator "account_seen" hold 7 rows
    And within "30s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" reports no partition transition
    And within "30s" DESCRIBE PARAMETRIZER "by_account" on node "node-1" reports no partition transition

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # xi, beta, lambda and kappa move from partitions 0 to 3 into 4 to 7. The leader runs the partitions
  # they leave, a second node the ones the change adds, and only the third node may run the windows.
  # A partition's owner follows its relays, so the third node takes nothing until they have a rule that
  # keeps them off it. The leader goes on hearing both others, so no unit moves to another node while
  # the second one has lost the third. chi, zeta, tau and omega are new, and each belongs to another
  # added partition. Their windows show that the third node knows the branches of all eight partitions,
  # so it ends a window whose branch none of them names. The added partitions take the moved keys over
  # without a record of them.
  Scenario: Windows go on when their node misses which partitions took their keys over
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And branch expiration scan interval is configured as "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    Then the current leader node is saved as placeholder "former"
    And a node other than placeholder "former" is saved as placeholder "added"
    And a node other than placeholders "former" and "added" is saved as placeholder "windows"
    And node "{{former}}" eventually reports interconnect to "{{added}}" as "connected"
    And node "{{former}}" eventually reports interconnect to "{{windows}}" as "connected"
    And node "{{added}}" eventually reports interconnect to "{{windows}}" as "connected"
    When these Plexus commands are executed on the leader node
      """
      CORDON NODE {{added}};
      CORDON NODE {{windows}};
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA metric ( tenant STRING, value I32 );
      CREATE WIRE JSON SCHEMA metric_wire MODE STRICT ( tenant string, value integer );
      CREATE WIRE JSON CODEC metric_codec FROM WIRE SCHEMA metric_wire TO SCHEMA metric;
      CREATE SCHEMA summary (
        tenant STRING,
        samples I64,
        first_value I32 OPTIONAL,
        last_value I32 OPTIONAL
      );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 30m PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY metrics SCHEMA metric PARAMETRIZED BY by_tenant;
      CREATE RELAY summaries SCHEMA summary PARAMETRIZED BY by_tenant;
      CREATE VHOST edge missed-move-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT metric_ingress ON edge PATH '/metrics';
      CREATE HTTP ENDPOINT INGESTOR metric_ingestor FROM metric_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING metric_codec
        TO metrics INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE PLACEMENT relays_elsewhere FOR metrics, summaries
        REQUIRE NODES WHERE node.name IN ('{{former}}', '{{added}}');
      UNCORDON NODE {{windows}};
      CREATE WINDOW PROCESSOR pair_window FROM metrics
        WIDTH 2 MESSAGES
        STEP 2 MESSAGES
        PARAMETRIZED BY by_tenant
        TO summaries
          SET tenant = FIRST(input.tenant), samples = COUNT(input.value),
              first_value = FIRST(input.value), last_value = LAST(input.value);
      CREATE PLACEMENT windows_alone FOR pair_window
        REQUIRE NODES WHERE node.name = '{{windows}}';
      START;
      """
    And http payload is posted to node "{{former}}" with host "missed-move-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"xi","value":10}
      """
    And http payload is posted to node "{{former}}" with host "missed-move-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"beta","value":11}
      """
    And http payload is posted to node "{{former}}" with host "missed-move-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"lambda","value":12}
      """
    And http payload is posted to node "{{former}}" with host "missed-move-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"kappa","value":13}
      """
    Given client "reader" is connected to node "{{former}}"
    Then within "30s" client "reader" sees window "pair_window" hold 4 rows
    Given the takeovers of moved keys by parametrizer "by_tenant" are held back
    When these Plexus commands are executed on the leader node
      """
      UNCORDON NODE {{added}};
      CORDON NODE {{former}};
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;
      CREATE SUBSCRIPTION summaries_seen TO summaries;
      """
    And http payload is posted to node "{{former}}" with host "missed-move-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"chi","value":20}
      """
    And http payload is posted to node "{{former}}" with host "missed-move-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"zeta","value":21}
      """
    And http payload is posted to node "{{former}}" with host "missed-move-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"tau","value":22}
      """
    And http payload is posted to node "{{former}}" with host "missed-move-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"omega","value":23}
      """
    And http payload is posted to node "{{former}}" with host "missed-move-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"chi","value":80}
      """
    And http payload is posted to node "{{former}}" with host "missed-move-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"zeta","value":81}
      """
    And http payload is posted to node "{{former}}" with host "missed-move-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"tau","value":82}
      """
    And http payload is posted to node "{{former}}" with host "missed-move-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"omega","value":83}
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "tenant":"chi" | "samples":2 | "first_value":20 | "last_value":80
      "tenant":"zeta" | "samples":2 | "first_value":21 | "last_value":81
      "tenant":"tau" | "samples":2 | "first_value":22 | "last_value":82
      "tenant":"omega" | "samples":2 | "first_value":23 | "last_value":83
      """
    And within "30s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{former}}" contains
      """
      parametrizer by_tenant partition 0: owner={{former}} held=1 claiming=0 waiting=0 claimed=0
      parametrizer by_tenant partition 1: owner={{former}} held=1 claiming=0 waiting=0 claimed=0
      parametrizer by_tenant partition 2: owner={{former}} held=1 claiming=0 waiting=0 claimed=0
      parametrizer by_tenant partition 3: owner={{former}} held=1 claiming=0 waiting=0 claimed=0
      parametrizer by_tenant partition 4: owner={{added}} held=0 claiming=0 waiting=0 claimed=0
      parametrizer by_tenant partition 5: owner={{added}} held=0 claiming=0 waiting=0 claimed=0
      parametrizer by_tenant partition 6: owner={{added}} held=0 claiming=0 waiting=0 claimed=0
      parametrizer by_tenant partition 7: owner={{added}} held=0 claiming=0 waiting=0 claimed=0
      """
    When application health probes from node "{{added}}" to node "{{windows}}" fail
    And gossip exchanges involving node "{{windows}}" are blocked with a "30s" send delay
    Then within "60s" node "{{added}}" omits node "{{windows}}" from its live interconnect targets
    When the takeovers of moved keys by parametrizer "by_tenant" go on
    Then within "30s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{former}}" contains
      """
      parametrizer by_tenant partition 4: owner={{added}} held=0 claiming=0 waiting=0 claimed=1
      parametrizer by_tenant partition 5: owner={{added}} held=0 claiming=0 waiting=0 claimed=1
      parametrizer by_tenant partition 6: owner={{added}} held=0 claiming=0 waiting=0 claimed=1
      parametrizer by_tenant partition 7: owner={{added}} held=0 claiming=0 waiting=0 claimed=1
      """
    # The leader still keeps the four keys it gave away, and each of the eight counts once.
    And cluster observability metric "nervix_branches" with labels eventually totals 8
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      """
    When gossip exchanges involving node "{{windows}}" are restored
    And application health probes from node "{{added}}" to node "{{windows}}" are restored
    Then node "{{added}}" eventually reports interconnect to "{{windows}}" as "connected"
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION summaries_after_return TO summaries;
      """
    And http payload is posted to node "{{former}}" with host "missed-move-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"xi","value":70}
      """
    And http payload is posted to node "{{former}}" with host "missed-move-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"beta","value":71}
      """
    And http payload is posted to node "{{former}}" with host "missed-move-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"lambda","value":72}
      """
    And http payload is posted to node "{{former}}" with host "missed-move-{{test_id}}.example.com" path "/metrics"
      """
      {"tenant":"kappa","value":73}
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "tenant":"xi" | "samples":2 | "first_value":10 | "last_value":70
      "tenant":"beta" | "samples":2 | "first_value":11 | "last_value":71
      "tenant":"lambda" | "samples":2 | "first_value":12 | "last_value":72
      "tenant":"kappa" | "samples":2 | "first_value":13 | "last_value":73
      """
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{former}}" reports no partition transition

  Scenario Outline: A running domain with a generator changes its partition count
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY samples SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge repartition-gen-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/ingest';
      CREATE HTTP ENDPOINT INGESTOR http_events
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE JUNCTION feeder FROM incoming PARAMETRIZED BY by_tenant
        TO events INHERIT ALL FLUSH IMMEDIATE;
      CREATE GENERATOR sampler USING MATERIALIZED STATE events EACH 200ms
        PARAMETRIZED BY by_tenant
        TO samples SET tenant = relay_state.events.tenant, seq = relay_state.events.seq
        FLUSH EACH 500ms MAX BATCH SIZE 1MiB;
      CREATE SUBSCRIPTION observed TO samples;
      START;
      """
    And http payload is posted to node "node-1" with host "repartition-gen-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"eta","seq":1}
      """
    And http payload is posted to node "node-1" with host "repartition-gen-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"beta","seq":1}
      """
    Then within "15s" the relay subscription receives payloads containing all fragments
      """
      "tenant":"eta" | "seq":1
      "tenant":"beta" | "seq":1
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;
      """
    Then within "30s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" contains
      """
      partitions: 8
      partition epoch: 2
      """
    When http payload is posted to node "node-1" with host "repartition-gen-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"beta","seq":2}
      """
    And http payload is posted to node "node-1" with host "repartition-gen-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"lambda","seq":1}
      """
    And http payload is posted to node "node-1" with host "repartition-gen-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"eta","seq":2}
      """
    Then within "15s" the relay subscription receives payloads containing all fragments
      """
      "tenant":"beta" | "seq":2
      "tenant":"lambda" | "seq":1
      "tenant":"eta" | "seq":2
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @failed_swap_keeps_moved_key
  Scenario: A moved customer keeps its window when the claimant node's partition-count swap fails and retries
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    And ZeroMQ emission endpoint "{{zeromq_emit_addr}}" is observed
    When these Plexus commands are executed on the leader node
      """
      CORDON NODE node-1;
      CORDON NODE node-2;
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA reading ( tenant STRING, amount I64 );
      CREATE SCHEMA summary ( tenant STRING, total I64 );
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT ( tenant string, amount integer );
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE WIRE JSON SCHEMA summary_wire MODE STRICT ( tenant string, total integer );
      CREATE WIRE JSON CODEC summary_codec FROM WIRE SCHEMA summary_wire TO SCHEMA summary;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE RELAY summaries SCHEMA summary PARAMETRIZED BY by_tenant;
      CREATE VHOST edge failed-swap-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR readings_http FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TO readings INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR totals FROM readings
        WIDTH 3 MESSAGES STEP 3 MESSAGES PARAMETRIZED BY by_tenant
        TO summaries SET tenant = FIRST(input.tenant), total = SUM(input.amount);
      CREATE ZEROMQ CLIENT summary_zmq
        CONFIG {
          addr = '{{zeromq_emit_addr}}',
          bind = 'false',
          max_message_size = '16777216'
        };
      CREATE ZEROMQ PUSH EMITTER summary_out
        FROM summaries TO summary_zmq MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s
        ENCODE USING summary_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      UNCORDON NODE node-2;
      CORDON NODE node-3;
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;
      UNCORDON NODE node-1;
      UNCORDON NODE node-3;
      """
    Then within "30s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" reports no partition transition
    Given client "reader" is connected to node "node-1"
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION output TO summaries;
      """
    # Under 8 partitions, beta (partition 5) and xi (partition 4) live on node-2 and move to
    # partitions 1 and 0 on node-3 when shrinking to 4; gamma (partition 1) stays on node-3.
    And http payload is posted to node "node-2" with host "failed-swap-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","amount":100}
      """
    And http payload is posted to node "node-2" with host "failed-swap-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"xi","amount":100}
      """
    And http payload is posted to node "node-3" with host "failed-swap-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"gamma","amount":100}
      """
    Then within "30s" client "reader" sees window "totals" hold 3 rows
    Given every entity swap in domain "{{domain}}" on node "node-3" fails while replacing emitter "summary_out"
    And the entity swap in domain "{{domain}}" on node "node-3" pauses while replacing emitter "summary_out"
    When these Plexus commands begin executing in the background
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 4;
      """
    Then the entity swap in domain "{{domain}}" on node "node-3" reaches its replacement pause
    And within "15s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-2" contains
      """
      partition epoch: 3
      previous partitions: 8
      """
    When physical time passes for "1s"
    And the entity swap in domain "{{domain}}" on node "node-3" is released from its replacement pause
    Then the background Plexus execution fails with "injected entity-level schedule apply failure"
    When entity swaps in domain "{{domain}}" on node "node-3" stop failing
    Then within "60s" every node finishes the failed runtime installation reported by node "node-3"
    When http payload is posted to node "node-3" with host "failed-swap-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","amount":20}
      """
    And http payload is posted to node "node-3" with host "failed-swap-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","amount":3}
      """
    And http payload is posted to node "node-3" with host "failed-swap-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"xi","amount":20}
      """
    And http payload is posted to node "node-3" with host "failed-swap-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"xi","amount":3}
      """
    And http payload is posted to node "node-3" with host "failed-swap-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"gamma","amount":20}
      """
    And http payload is posted to node "node-3" with host "failed-swap-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"gamma","amount":3}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"beta"} | payload={"tenant":"beta","total":123}
      key={"tenant":"xi"} | payload={"tenant":"xi","total":123}
      key={"tenant":"gamma"} | payload={"tenant":"gamma","total":123}
      """
    And within "30s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" reports no partition transition
