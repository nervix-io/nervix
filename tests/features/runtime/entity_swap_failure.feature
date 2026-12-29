@entity_swap_failure
Feature: A failed entity swap keeps the running domain
  A planned change replaces only the entities it changes on each node. When that replacement fails
  on a node, the node keeps the entities it was replacing running with their state and what they
  hold, the change reports its failure with its cause, and no record is negatively acknowledged,
  dropped or sent again. The node applies the committed change once its swap can succeed.

  Scenario Outline: Retrying a failed window swap delivers both sources' waiting records on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA reading ( tenant STRING, value I64 );
      CREATE SCHEMA summary ( tenant STRING, samples I64, last_value I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE JAQ JSON CODEC readings_codec TO SCHEMA reading WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_tenant CAPACITY 8;
      CREATE RELAY readings_without_receipts SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE RELAY summaries SCHEMA summary PARAMETRIZED BY by_tenant;
      CREATE VHOST edge swap-window-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ack_endpoint ON edge PATH '/ack';
      CREATE HTTP ENDPOINT no_ack_endpoint ON edge PATH '/no-ack';
      CREATE HTTP ENDPOINT INGESTOR acknowledged FROM ack_endpoint MODE ACK MAX 8 ACK TIMEOUT 2m
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING readings_codec
        TO readings INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR unacknowledged FROM no_ack_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING readings_codec
        TO readings_without_receipts INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR reading_window FROM readings, readings_without_receipts
        WIDTH 2 MESSAGES STEP 2 MESSAGES
        PARAMETRIZED BY by_tenant
        TO summaries SET tenant = LAST(input.tenant), samples = COUNT(input.value), last_value = LAST(input.value);
      CREATE SUBSCRIPTION summary_subscription TO summaries;
      START;
      DESCRIBE WINDOW PROCESSOR reading_window;
      """
    Then the last command output owner is saved as placeholder "window_owner"
    # The HTTP ingestors listen on every node. Put all relays on the window owner's node and send
    # the requests there. Each input relay has room to queue its own batch for the restoring window.
    When these Plexus commands are executed on the leader node
      """
      RELOCATE RELAY readings, RELAY readings_without_receipts, RELAY summaries
        ONTO NODE {{window_owner}} IGNORE PREFERENCES;
      """
    And http payload is posted to node "{{window_owner}}" with host "swap-window-{{test_id}}.example.com" path "/no-ack"
      """
      [{"tenant":"alpha","value":10},{"tenant":"beta","value":100},
       {"tenant":"alpha","value":11},{"tenant":"beta","value":101},
       {"tenant":"alpha","value":12},{"tenant":"beta","value":102}]
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"alpha" | "samples":2 | "last_value":11
      "tenant":"beta" | "samples":2 | "last_value":101
      """
    # Restart from sealed windows. The first replacement fails before the old task can reopen
    # them. Hold State Read so the reopened windows wait while the node can still accept input.
    When the next branch restore of window processor "reading_window" is held
    And the cluster is restarted
    Then within "60s" the branch restore of window processor "reading_window" reaches its hold
    When state-read memory on node "{{window_owner}}" keeps only "1" bytes free
    And the held branch restore of window processor "reading_window" is released
    Then within "60s" a charge waits for state-read memory on node "{{window_owner}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION summaries_after_restart TO summaries;
      """
    Given the capacity change of relay "readings" in domain "{{domain}}" on node "{{window_owner}}" replaces window processor "reading_window"
    And every entity swap in domain "{{domain}}" on node "{{window_owner}}" fails while replacing window_processor "reading_window"
    And the entity swap in domain "{{domain}}" on node "{{window_owner}}" pauses while replacing window_processor "reading_window"
    When these Plexus commands begin executing in the background
      """
      ALTER RELAY readings SET CAPACITY 16;
      """
    Then the entity swap in domain "{{domain}}" on node "{{window_owner}}" reaches its replacement pause
    When runtime installation on node "{{window_owner}}" is paused
    And the next branch restore of window processor "reading_window" is held
    And the entity swap in domain "{{domain}}" on node "{{window_owner}}" is released from its replacement pause
    # The rollback starts the old processor under its saved state. Hold the node's next attempt
    # to install the change until both ingestors have delivered a record.
    Then within "60s" the branch restore of window processor "reading_window" reaches its hold
    And node "{{window_owner}}" reaches its runtime installation pause
    When the held branch restore of window processor "reading_window" is released
    Then within "60s" a charge waits for state-read memory on node "{{window_owner}}"
    And the background Plexus execution is discarded
    # Those batches must reach the old processor's receive queue before the local retry fences it.
    Given relay owner fan-out for domain "{{domain}}" is paused before dispatch
    When one http payload begins posting in the background with a completed graph acknowledgement to node "{{window_owner}}" host "swap-window-{{test_id}}.example.com" path "/ack"
      """
      [{"tenant":"alpha","value":20}]
      """
    Then the relay owner fan-out pause for domain "{{domain}}" is reached
    When the relay owner fan-out pause for domain "{{domain}}" is released
    Then relay owner fan-out for domain "{{domain}}" has finished
    Given relay owner fan-out for domain "{{domain}}" is paused before dispatch
    When http payload is posted to node "{{window_owner}}" with host "swap-window-{{test_id}}.example.com" path "/no-ack"
      """
      [{"tenant":"beta","value":200}]
      """
    Then the relay owner fan-out pause for domain "{{domain}}" is reached
    When the relay owner fan-out pause for domain "{{domain}}" is released
    Then relay owner fan-out for domain "{{domain}}" has finished
    Given the next input drain during the restore of window processor "reading_window" is observed
    And the entity swap in domain "{{domain}}" on node "{{window_owner}}" pauses while replacing window_processor "reading_window"
    When entity swaps in domain "{{domain}}" on node "{{window_owner}}" stop failing
    And runtime installation on node "{{window_owner}}" is released
    Then within "60s" the handover reaches queued input while window processor "reading_window" is restoring
    When state-read memory on node "{{window_owner}}" is released
    Then the entity swap in domain "{{domain}}" on node "{{window_owner}}" reaches its replacement pause
    When the entity swap in domain "{{domain}}" on node "{{window_owner}}" is released from its replacement pause
    Then the background http publish succeeds
    And within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"alpha" | "samples":2 | "last_value":20
      "tenant":"beta" | "samples":2 | "last_value":200
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @entity_swap_failure_alteration
  Scenario Outline: An alteration whose swap fails keeps the previous deduplicator and loses no record
    Given Kafka is running
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "swap_acked_{{test_id}}" exists with 1 partitions
    And Kafka topic "swap_unacked_{{test_id}}" exists with 1 partitions
    And Kafka topic "swap_output_{{test_id}}" exists with 1 partitions
    And Kafka topic "swap_output_{{test_id}}" is observed
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA swap_event ( event_id STRING, tenant STRING, content STRING );
      CREATE WIRE JSON SCHEMA swap_event_wire MODE STRICT (
        event_id string,
        tenant string,
        content string
      );
      CREATE WIRE JSON CODEC swap_event_codec
        FROM WIRE SCHEMA swap_event_wire
        TO SCHEMA swap_event;
      CREATE SCHEMA swap_tenant ( tenant STRING );
      CREATE PARAMETRIZER by_swap_tenant SCHEMA swap_tenant TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY swap_events SCHEMA swap_event PARAMETRIZED BY by_swap_tenant;
      CREATE RELAY swap_unique_events SCHEMA swap_event PARAMETRIZED BY by_swap_tenant;
      CREATE KAFKA CLIENT swap_kafka CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR swap_acked
        FROM swap_kafka TOPIC 'swap_acked_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'swap_acked_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m
          RETRY POLICY BACKOFF 200ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING swap_event_codec
        TO swap_events
          INHERIT ALL
          PARAMETRIZED BY by_swap_tenant
          SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC INGESTOR swap_unacked
        FROM swap_kafka TOPIC 'swap_unacked_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'swap_unacked_{{test_id}}' START AT EARLIEST
          MODE NO ACK
        ON QUIESCE SUSPEND DECODE USING swap_event_codec
        TO swap_events
          INHERIT ALL
          PARAMETRIZED BY by_swap_tenant
          SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA swap_dedup_key (event_id STRING);
      CREATE DEDUPLICATOR swap_dedup FROM swap_events
        DEDUPLICATE ON SCHEMA swap_dedup_key INHERIT event_id
        MAX TIME 10m
        PARAMETRIZED BY by_swap_tenant
        TO swap_unique_events INHERIT ALL FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER swap_output
        FROM swap_unique_events
        ATTACHED
        TO swap_kafka TOPIC 'swap_output_{{test_id}}'
          MODE ACK PARALLEL MAX 16 ACK TIMEOUT 5m
          RETRY POLICY BACKOFF 200ms MAX 5s
          ENCODE USING swap_event_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "deduplicator" "swap_dedup" is saved as placeholder "dedup_owner"
    # Every entity runs on the deduplicator's node, so no record reaches it as a routed delivery
    # from another node. A routed delivery into a single partition that meets a swap there is still
    # refused, which loses a MODE NO ACK record; Relay Capacity 02
    # (https://app.clickup.com/t/86bd1z226) removes that refusal, and this scenario regains a
    # cross-node placement there.
    When these Plexus commands are executed on the leader node
      """
      RELOCATE INGESTOR swap_acked, INGESTOR swap_unacked, RELAY swap_events, RELAY swap_unique_events, EMITTER swap_output ONTO NODE {{dedup_owner}} IGNORE PREFERENCES;
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "ingestor" "swap_acked" is saved as placeholder "acked_owner"
    And the last cluster status owner for scheduled "ingestor" "swap_unacked" is saved as placeholder "unacked_owner"
    And the last cluster status owner for scheduled "relay" "swap_events" is saved as placeholder "input_relay_owner"
    And the last cluster status owner for scheduled "relay" "swap_unique_events" is saved as placeholder "output_relay_owner"
    And the last cluster status owner for scheduled "emitter" "swap_output" is saved as placeholder "emitter_owner"
    And placeholder "acked_owner" equals placeholder "dedup_owner"
    And placeholder "unacked_owner" equals placeholder "dedup_owner"
    And placeholder "input_relay_owner" equals placeholder "dedup_owner"
    And placeholder "output_relay_owner" equals placeholder "dedup_owner"
    And placeholder "emitter_owner" equals placeholder "dedup_owner"
    When these Kafka messages are rapidly published to topic "swap_acked_{{test_id}}"
      """
      {"event_id":"a-1","tenant":"acme","content":"c-a-1"}
      {"event_id":"a-2","tenant":"beta","content":"c-a-2"}
      {"event_id":"a-3","tenant":"acme","content":"c-a-3"}
      {"event_id":"a-4","tenant":"beta","content":"c-a-4"}
      """
    And these Kafka messages are rapidly published to topic "swap_unacked_{{test_id}}"
      """
      {"event_id":"u-1","tenant":"beta","content":"c-u-1"}
      {"event_id":"u-2","tenant":"acme","content":"c-u-2"}
      {"event_id":"u-3","tenant":"beta","content":"c-u-3"}
      {"event_id":"u-4","tenant":"acme","content":"c-u-4"}
      """
    Then within "30s" the observed broker receives exactly these payloads
      """
      {"event_id":"a-1","tenant":"acme","content":"c-a-1"}
      {"event_id":"a-2","tenant":"beta","content":"c-a-2"}
      {"event_id":"a-3","tenant":"acme","content":"c-a-3"}
      {"event_id":"a-4","tenant":"beta","content":"c-a-4"}
      {"event_id":"u-1","tenant":"beta","content":"c-u-1"}
      {"event_id":"u-2","tenant":"acme","content":"c-u-2"}
      {"event_id":"u-3","tenant":"beta","content":"c-u-3"}
      {"event_id":"u-4","tenant":"acme","content":"c-u-4"}
      """
    # The swap on the deduplicator's node fails once the deduplicator has handed its branches over,
    # before its replacement starts, and keeps failing until the fault is cleared. Records arrive
    # while the swap holds there.
    Given every entity swap in domain "{{domain}}" on node "{{dedup_owner}}" fails while replacing deduplicator "swap_dedup"
    And the entity swap in domain "{{domain}}" on node "{{dedup_owner}}" pauses while replacing deduplicator "swap_dedup"
    When these Plexus commands begin executing in the background
      """
      ALTER DEDUPLICATOR swap_dedup SET DEDUPLICATE ON SCHEMA swap_dedup_key SET event_id = input.content;
      """
    Then the entity swap in domain "{{domain}}" on node "{{dedup_owner}}" reaches its replacement pause
    When these Kafka messages are rapidly published to topic "swap_acked_{{test_id}}"
      """
      {"event_id":"a-5","tenant":"acme","content":"c-a-5"}
      {"event_id":"a-6","tenant":"beta","content":"c-a-6"}
      """
    And these Kafka messages are rapidly published to topic "swap_unacked_{{test_id}}"
      """
      {"event_id":"u-5","tenant":"beta","content":"c-u-5"}
      {"event_id":"u-6","tenant":"acme","content":"c-u-6"}
      """
    And the entity swap in domain "{{domain}}" on node "{{dedup_owner}}" is released from its replacement pause
    Then the background Plexus execution fails with "injected entity-level schedule apply failure"
    And within "30s" the observed broker receives exactly these payloads
      """
      {"event_id":"a-5","tenant":"acme","content":"c-a-5"}
      {"event_id":"a-6","tenant":"beta","content":"c-a-6"}
      {"event_id":"u-5","tenant":"beta","content":"c-u-5"}
      {"event_id":"u-6","tenant":"acme","content":"c-u-6"}
      """
    # The previous deduplicator still runs with its state: it keys on event_id, remembers what each
    # branch saw before the change, and keeps the branches apart.
    When these Kafka messages are rapidly published to topic "swap_acked_{{test_id}}"
      """
      {"event_id":"a-1","tenant":"acme","content":"c-repeat-a-1"}
      {"event_id":"a-1","tenant":"beta","content":"c-a-1-beta"}
      {"event_id":"a-7","tenant":"beta","content":"c-a-2"}
      """
    And these Kafka messages are rapidly published to topic "swap_unacked_{{test_id}}"
      """
      {"event_id":"u-1","tenant":"beta","content":"c-repeat-u-1"}
      {"event_id":"u-7","tenant":"acme","content":"c-u-2"}
      """
    Then within "30s" the observed broker receives exactly these payloads
      """
      {"event_id":"a-1","tenant":"beta","content":"c-a-1-beta"}
      {"event_id":"a-7","tenant":"beta","content":"c-a-2"}
      {"event_id":"u-7","tenant":"acme","content":"c-u-2"}
      """
    # Once its swap can succeed, the node applies the committed change. A later change completes
    # only when every node runs the newest revision, which includes the earlier one.
    When entity swaps in domain "{{domain}}" on node "{{dedup_owner}}" stop failing
    And these Plexus commands are executed on the leader node
      """
      ALTER DEDUPLICATOR swap_dedup SET MAX TIME 9m;
      """
    And these Kafka messages are rapidly published to topic "swap_acked_{{test_id}}"
      """
      {"event_id":"a-8","tenant":"acme","content":"c-after"}
      {"event_id":"a-9","tenant":"acme","content":"c-after"}
      """
    And these Kafka messages are rapidly published to topic "swap_unacked_{{test_id}}"
      """
      {"event_id":"u-8","tenant":"beta","content":"c-after"}
      """
    Then within "30s" the observed broker receives exactly these payloads
      """
      {"event_id":"a-8","tenant":"acme","content":"c-after"}
      {"event_id":"u-8","tenant":"beta","content":"c-after"}
      """
    And cluster observability metric "nervix_ingestor_ack_outcomes_total" with labels eventually totals 11
      """
      domain="{{domain}}"
      ingestor="swap_acked"
      outcome="acknowledged"
      """
    And cluster observability metric "nervix_ingestor_ack_outcomes_total" with labels eventually totals 0
      """
      domain="{{domain}}"
      ingestor="swap_acked"
      outcome="failed"
      """
    And cluster observability metric "nervix_ingestor_ack_outcomes_total" with labels eventually totals 0
      """
      domain="{{domain}}"
      ingestor="swap_acked"
      outcome="timed_out"
      """
    And cluster observability metric "nervix_ingestor_ack_outcomes_total" with labels eventually totals 0
      """
      domain="{{domain}}"
      ingestor="swap_acked"
      outcome="shutdown"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @entity_swap_failure_retry_full_relay
  Scenario Outline: A node's retry of a failed swap keeps every record while producers wait for room in a full relay
    Given Kafka is running
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "swap_acked_{{test_id}}" exists with 1 partitions
    And Kafka topic "swap_unacked_{{test_id}}" exists with 1 partitions
    And Kafka topic "swap_output_{{test_id}}" exists with 1 partitions
    And Kafka topic "swap_output_{{test_id}}" is observed
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA swap_event ( event_id STRING, tenant STRING, content STRING );
      CREATE WIRE JSON SCHEMA swap_event_wire MODE STRICT (
        event_id string,
        tenant string,
        content string
      );
      CREATE WIRE JSON CODEC swap_event_codec
        FROM WIRE SCHEMA swap_event_wire
        TO SCHEMA swap_event;
      CREATE SCHEMA swap_tenant ( tenant STRING );
      CREATE PARAMETRIZER by_swap_tenant SCHEMA swap_tenant TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY swap_events SCHEMA swap_event PARAMETRIZED BY by_swap_tenant;
      CREATE RELAY swap_unique_events SCHEMA swap_event PARAMETRIZED BY by_swap_tenant;
      CREATE KAFKA CLIENT swap_kafka CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR swap_acked
        FROM swap_kafka TOPIC 'swap_acked_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'swap_acked_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m
          RETRY POLICY BACKOFF 200ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING swap_event_codec
        TO swap_events
          INHERIT ALL
          PARAMETRIZED BY by_swap_tenant
          SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC INGESTOR swap_unacked
        FROM swap_kafka TOPIC 'swap_unacked_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'swap_unacked_{{test_id}}' START AT EARLIEST
          MODE NO ACK
        ON QUIESCE SUSPEND DECODE USING swap_event_codec
        TO swap_events
          INHERIT ALL
          PARAMETRIZED BY by_swap_tenant
          SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA swap_dedup_key (event_id STRING);
      CREATE DEDUPLICATOR swap_dedup FROM swap_events
        DEDUPLICATE ON SCHEMA swap_dedup_key INHERIT event_id
        MAX TIME 10m
        PARAMETRIZED BY by_swap_tenant
        TO swap_unique_events INHERIT ALL FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER swap_output
        FROM swap_unique_events
        ATTACHED
        TO swap_kafka TOPIC 'swap_output_{{test_id}}'
          MODE ACK PARALLEL MAX 16 ACK TIMEOUT 5m
          RETRY POLICY BACKOFF 200ms MAX 5s
          ENCODE USING swap_event_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "deduplicator" "swap_dedup" is saved as placeholder "dedup_owner"
    # Every entity runs on the deduplicator's node, so no record reaches it as a routed delivery
    # from another node. A routed delivery into a single partition that meets a swap there is still
    # refused, which loses a MODE NO ACK record; Relay Capacity 02
    # (https://app.clickup.com/t/86bd1z226) removes that refusal, and this scenario regains a
    # cross-node placement there.
    When these Plexus commands are executed on the leader node
      """
      RELOCATE INGESTOR swap_acked, INGESTOR swap_unacked, RELAY swap_events, RELAY swap_unique_events, EMITTER swap_output ONTO NODE {{dedup_owner}} IGNORE PREFERENCES;
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "ingestor" "swap_acked" is saved as placeholder "acked_owner"
    And the last cluster status owner for scheduled "ingestor" "swap_unacked" is saved as placeholder "unacked_owner"
    And the last cluster status owner for scheduled "relay" "swap_events" is saved as placeholder "input_relay_owner"
    And the last cluster status owner for scheduled "relay" "swap_unique_events" is saved as placeholder "output_relay_owner"
    And the last cluster status owner for scheduled "emitter" "swap_output" is saved as placeholder "emitter_owner"
    And placeholder "acked_owner" equals placeholder "dedup_owner"
    And placeholder "unacked_owner" equals placeholder "dedup_owner"
    And placeholder "input_relay_owner" equals placeholder "dedup_owner"
    And placeholder "output_relay_owner" equals placeholder "dedup_owner"
    And placeholder "emitter_owner" equals placeholder "dedup_owner"
    When these Kafka messages are rapidly published to topic "swap_acked_{{test_id}}"
      """
      {"event_id":"a-1","tenant":"acme","content":"c-a-1"}
      {"event_id":"a-2","tenant":"beta","content":"c-a-2"}
      {"event_id":"a-3","tenant":"acme","content":"c-a-3"}
      {"event_id":"a-4","tenant":"beta","content":"c-a-4"}
      """
    And these Kafka messages are rapidly published to topic "swap_unacked_{{test_id}}"
      """
      {"event_id":"u-1","tenant":"beta","content":"c-u-1"}
      {"event_id":"u-2","tenant":"acme","content":"c-u-2"}
      {"event_id":"u-3","tenant":"beta","content":"c-u-3"}
      {"event_id":"u-4","tenant":"acme","content":"c-u-4"}
      """
    Then within "30s" the observed broker receives exactly these payloads
      """
      {"event_id":"a-1","tenant":"acme","content":"c-a-1"}
      {"event_id":"a-2","tenant":"beta","content":"c-a-2"}
      {"event_id":"a-3","tenant":"acme","content":"c-a-3"}
      {"event_id":"a-4","tenant":"beta","content":"c-a-4"}
      {"event_id":"u-1","tenant":"beta","content":"c-u-1"}
      {"event_id":"u-2","tenant":"acme","content":"c-u-2"}
      {"event_id":"u-3","tenant":"beta","content":"c-u-3"}
      {"event_id":"u-4","tenant":"acme","content":"c-u-4"}
      """
    # Each relay owner of the domain waits before it hands on a batch, so the records that arrive
    # while the swap holds are still in motion through the one-batch relay when the node tries
    # the committed change again: its owner holds a batch it cannot hand on while that retry
    # holds the relay, the owner's buffer is full, and a producer waits for room. The retry
    # still reaches its swap at once, and no record waits for the retry's hold to time out.
    Given relay owner fan-out for domain "{{domain}}" waits "2s" before each batch
    # The swap on the deduplicator's node fails once the deduplicator has handed its branches over,
    # before its replacement starts, and keeps failing until the fault is cleared. Records arrive
    # while the swap holds there.
    And every entity swap in domain "{{domain}}" on node "{{dedup_owner}}" fails while replacing deduplicator "swap_dedup"
    And the entity swap in domain "{{domain}}" on node "{{dedup_owner}}" pauses while replacing deduplicator "swap_dedup"
    When these Plexus commands begin executing in the background
      """
      ALTER DEDUPLICATOR swap_dedup SET DEDUPLICATE ON SCHEMA swap_dedup_key SET event_id = input.content;
      """
    Then the entity swap in domain "{{domain}}" on node "{{dedup_owner}}" reaches its replacement pause
    When these Kafka messages are rapidly published to topic "swap_acked_{{test_id}}"
      """
      {"event_id":"a-5","tenant":"acme","content":"c-a-5"}
      {"event_id":"a-6","tenant":"beta","content":"c-a-6"}
      """
    And these Kafka messages are rapidly published to topic "swap_unacked_{{test_id}}"
      """
      {"event_id":"u-5","tenant":"beta","content":"c-u-5"}
      {"event_id":"u-6","tenant":"acme","content":"c-u-6"}
      """
    And the entity swap in domain "{{domain}}" on node "{{dedup_owner}}" is released from its replacement pause
    Then the background Plexus execution fails with "injected entity-level schedule apply failure"
    And within "30s" the observed broker receives exactly these payloads
      """
      {"event_id":"a-5","tenant":"acme","content":"c-a-5"}
      {"event_id":"a-6","tenant":"beta","content":"c-a-6"}
      {"event_id":"u-5","tenant":"beta","content":"c-u-5"}
      {"event_id":"u-6","tenant":"acme","content":"c-u-6"}
      """
    # The previous deduplicator still runs with its state: it keys on event_id, remembers what each
    # branch saw before the change, and keeps the branches apart.
    When these Kafka messages are rapidly published to topic "swap_acked_{{test_id}}"
      """
      {"event_id":"a-1","tenant":"acme","content":"c-repeat-a-1"}
      {"event_id":"a-1","tenant":"beta","content":"c-a-1-beta"}
      {"event_id":"a-7","tenant":"beta","content":"c-a-2"}
      """
    And these Kafka messages are rapidly published to topic "swap_unacked_{{test_id}}"
      """
      {"event_id":"u-1","tenant":"beta","content":"c-repeat-u-1"}
      {"event_id":"u-7","tenant":"acme","content":"c-u-2"}
      """
    Then within "30s" the observed broker receives exactly these payloads
      """
      {"event_id":"a-1","tenant":"beta","content":"c-a-1-beta"}
      {"event_id":"a-7","tenant":"beta","content":"c-a-2"}
      {"event_id":"u-7","tenant":"acme","content":"c-u-2"}
      """
    # Once its swap can succeed, the node applies the committed change. A later change completes
    # only when every node runs the newest revision, which includes the earlier one.
    When entity swaps in domain "{{domain}}" on node "{{dedup_owner}}" stop failing
    And these Plexus commands are executed on the leader node
      """
      ALTER DEDUPLICATOR swap_dedup SET MAX TIME 9m;
      """
    And these Kafka messages are rapidly published to topic "swap_acked_{{test_id}}"
      """
      {"event_id":"a-8","tenant":"acme","content":"c-after"}
      {"event_id":"a-9","tenant":"acme","content":"c-after"}
      """
    And these Kafka messages are rapidly published to topic "swap_unacked_{{test_id}}"
      """
      {"event_id":"u-8","tenant":"beta","content":"c-after"}
      """
    Then within "30s" the observed broker receives exactly these payloads
      """
      {"event_id":"a-8","tenant":"acme","content":"c-after"}
      {"event_id":"u-8","tenant":"beta","content":"c-after"}
      """
    And cluster observability metric "nervix_ingestor_ack_outcomes_total" with labels eventually totals 11
      """
      domain="{{domain}}"
      ingestor="swap_acked"
      outcome="acknowledged"
      """
    And cluster observability metric "nervix_ingestor_ack_outcomes_total" with labels eventually totals 0
      """
      domain="{{domain}}"
      ingestor="swap_acked"
      outcome="failed"
      """
    And cluster observability metric "nervix_ingestor_ack_outcomes_total" with labels eventually totals 0
      """
      domain="{{domain}}"
      ingestor="swap_acked"
      outcome="timed_out"
      """
    And cluster observability metric "nervix_ingestor_ack_outcomes_total" with labels eventually totals 0
      """
      domain="{{domain}}"
      ingestor="swap_acked"
      outcome="shutdown"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
