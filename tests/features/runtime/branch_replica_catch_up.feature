Feature: Replica catch-up of branch-keyed state
  A replica keeps the branch lifecycle and the state of every branch of a branch-keyed entity
  current through catch-up rounds: one when it starts, and one whenever the owner offers a
  checkpoint or what changed among the entity's branches, which learns only what changed in the
  owner's catalog of the entity's branch checkpoints since the previous round. A replica that cannot
  take an offer tells the owner it is not ready, and the owner offers it nothing until it says it is
  ready again, which has the owner offer it the entity's changes then.

  Scenario: A replica that declines a WASM guest's saves holds up no answer and catches up once it is ready again
    Given Kafka is running
    And runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And runtime state replicas decline every offer
    And a 3 node nervix cluster is started
    And node "node-1" has WASM processor fixture resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "wasm_catch_up_in_{{test_id}}" exists with 1 partitions
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE wasm_catch_up_filter;
      UPLOAD RESOURCE wasm_catch_up_filter VERSION '{{wasm_processor}}';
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
      CREATE KAFKA CLIENT kafka_ingress CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR metric_ingestor
        FROM kafka_ingress TOPIC 'wasm_catch_up_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'wasm_catch_up_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s
            RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING metric_codec
        TO raw_metrics
          INHERIT ALL
          PARAMETRIZED BY by_tenant
          SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE WASM PROCESSOR filter_even_rows FROM raw_metrics
        USING RESOURCE wasm_catch_up_filter VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        PARAMETRIZED BY by_tenant
        TO filtered_metrics
        SET value = value, tenant = tenant;
      CREATE SUBSCRIPTION filtered_metrics_subscription TO filtered_metrics;
      START;
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      kind=wasm_processor name=filter_even_rows owner=
      """
    And Kafka consumer group "wasm_catch_up_group_{{test_id}}" eventually has 1 consumers
    # A step answers its message once the guest's state is saved in the owner's memory. The replica
    # declines every offer until it takes offers again, so it holds no copy of either branch.
    When Kafka message is published to topic "wasm_catch_up_in_{{test_id}}"
      """
      {"value":1,"tenant":"alpha"}
      """
    And Kafka message is published to topic "wasm_catch_up_in_{{test_id}}"
      """
      {"value":11,"tenant":"beta"}
      """
    And Kafka message is published to topic "wasm_catch_up_in_{{test_id}}"
      """
      {"value":2,"tenant":"alpha"}
      """
    And Kafka message is published to topic "wasm_catch_up_in_{{test_id}}"
      """
      {"value":12,"tenant":"beta"}
      """
    Then within "30s" Kafka consumer group "wasm_catch_up_group_{{test_id}}" next offset for topic "wasm_catch_up_in_{{test_id}}" partition 0 is "at least 4"
    And within "10s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "value":2
      key={"tenant":"beta"} | "tenant":"beta" | "value":12
      """
    And within "30s" the 2 branches of WASM PROCESSOR "filter_even_rows" have published revision 2 and 1 replicas without a copy
    When runtime state replicas take offers again
    Then within "90s" the 2 branches of WASM PROCESSOR "filter_even_rows" have revision 2 on disk and on 1 replicas

  Scenario: A promoted replica suppresses the duplicates of every branch it caught up once it took offers again
    Given runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And runtime state replicas decline every offer
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    When these Plexus commands are executed through the client on node "node-1"
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA transaction ( tenant STRING, transaction_id STRING, amount I64 );
      CREATE WIRE JSON SCHEMA transaction_wire MODE STRICT (
        tenant string,
        transaction_id string,
        amount integer
      );
      CREATE WIRE JSON CODEC transaction_codec
        FROM WIRE SCHEMA transaction_wire
        TO SCHEMA transaction;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY inbound SCHEMA transaction PARAMETRIZED BY by_tenant;
      CREATE RELAY deduped SCHEMA transaction PARAMETRIZED BY by_tenant;
      CREATE VHOST edge dedup-catch-up-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/dedup';
      CREATE HTTP ENDPOINT INGESTOR ingestor_txns
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING transaction_codec
        TO inbound INHERIT ALL PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA dedup_txns_key (transaction_id STRING);
      CREATE DEDUPLICATOR dedup_txns FROM inbound
        DEDUPLICATE ON SCHEMA dedup_txns_key INHERIT transaction_id
        MAX TIME 10m
        PARAMETRIZED BY by_tenant
        TO deduped
        INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      DESCRIBE DEDUPLICATOR dedup_txns;
      """
    Then the last command output owner is saved as placeholder "failed_owner"
    And the first replica in the last command output is saved as placeholder "promoted_replica"
    When these Plexus commands are executed on node "{{promoted_replica}}"
      """
      CREATE SUBSCRIPTION before_failover TO deduped;
      """
    And http payload is posted to node "{{promoted_replica}}" with host "dedup-catch-up-{{test_id}}.example.com" path "/dedup"
      """
      {"tenant":"acme","transaction_id":"txn-1","amount":10}
      """
    And http payload is posted to node "{{promoted_replica}}" with host "dedup-catch-up-{{test_id}}.example.com" path "/dedup"
      """
      {"tenant":"beta","transaction_id":"txn-1","amount":20}
      """
    And http payload is posted to node "{{promoted_replica}}" with host "dedup-catch-up-{{test_id}}.example.com" path "/dedup"
      """
      {"tenant":"acme","transaction_id":"txn-2","amount":30}
      """
    And http payload is posted to node "{{promoted_replica}}" with host "dedup-catch-up-{{test_id}}.example.com" path "/dedup"
      """
      {"tenant":"beta","transaction_id":"txn-2","amount":40}
      """
    Then within "20s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"acme"} | "transaction_id":"txn-1"
      key={"tenant":"beta"} | "transaction_id":"txn-1"
      key={"tenant":"acme"} | "transaction_id":"txn-2"
      key={"tenant":"beta"} | "transaction_id":"txn-2"
      """
    # Once the replica takes offers again, it tells the owner so, and the owner offers it the
    # entity's changes, which its next round catches up.
    When runtime state replicas take offers again
    And physical time passes for "3s"
    And node "{{failed_owner}}" is stopped
    Then node "{{promoted_replica}}" eventually observes a stable leader
    And within "60s" node "{{promoted_replica}}" eventually reports scheduled "deduplicator" "dedup_txns" owner equals placeholder "promoted_replica"
    When these Plexus commands are executed on node "{{promoted_replica}}"
      """
      CREATE SUBSCRIPTION after_failover TO deduped;
      """
    # Each branch's duplicate is posted before its new record, so a duplicate the promoted replica let
    # through would reach the subscription before that branch's new record does.
    Then node "{{promoted_replica}}" eventually accepts http traffic for host "dedup-catch-up-{{test_id}}.example.com" path "/dedup"
      """
      {"tenant":"acme","transaction_id":"txn-2","amount":30}
      """
    When http payload is posted to node "{{promoted_replica}}" with host "dedup-catch-up-{{test_id}}.example.com" path "/dedup"
      """
      {"tenant":"beta","transaction_id":"txn-1","amount":20}
      """
    And http payload is posted to node "{{promoted_replica}}" with host "dedup-catch-up-{{test_id}}.example.com" path "/dedup"
      """
      {"tenant":"acme","transaction_id":"txn-3","amount":50}
      """
    And http payload is posted to node "{{promoted_replica}}" with host "dedup-catch-up-{{test_id}}.example.com" path "/dedup"
      """
      {"tenant":"beta","transaction_id":"txn-3","amount":60}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "transaction_id":"txn-3"
      key={"tenant":"beta"} | "transaction_id":"txn-3"
      """

  # Two branches may live at once, so the third and the fourth key evict alpha and beta while no
  # replica holds a copy of them. Guest state outlives its branch, because a key that returns
  # continues it, so the replica has to fetch the saves of both, which only the owner's disk still
  # holds.
  Scenario: A promoted replica continues the evicted branches of a WASM guest it caught up once it took offers again
    Given runtime replication is configured with replica count 1 and snapshot interval "10m"
    And runtime state replicas decline every offer
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And node "node-1" has state-counting WASM processor fixture resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE wasm_evicted_counter;
      UPLOAD RESOURCE wasm_evicted_counter VERSION '{{wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA counted_input_event ( tenant STRING, sequence I32 );
      CREATE SCHEMA counted_output_event ( tenant STRING OPTIONAL, note STRING OPTIONAL );
      CREATE WIRE JSON SCHEMA counted_input_wire MODE STRICT ( tenant string, sequence integer );
      CREATE WIRE JSON CODEC counted_input_codec
        FROM WIRE SCHEMA counted_input_wire
        TO SCHEMA counted_input_event;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 2 EVICT LRU;
      CREATE RELAY counted_input_events SCHEMA counted_input_event PARAMETRIZED BY by_tenant;
      CREATE RELAY counted_events SCHEMA counted_output_event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge guest-evicted-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR counted_source
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING counted_input_codec
        TO counted_input_events INHERIT ALL PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WASM PROCESSOR counting_guest FROM counted_input_events
        USING RESOURCE wasm_evicted_counter VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        PARAMETRIZED BY by_tenant
        TO counted_events
        SET tenant = branch.tenant,
            note = coalesce(note, "even");
      START;
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "wasm_processor" "counting_guest" is saved as placeholder "failed_owner"
    And the first replica for scheduled "wasm_processor" "counting_guest" in the last cluster status is saved as placeholder "promoted_replica"
    When these Plexus commands are executed on node "{{promoted_replica}}"
      """
      CREATE SUBSCRIPTION before_failover TO counted_events;
      """
    And http payload is posted to node "{{promoted_replica}}" with host "guest-evicted-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":1}
      """
    And http payload is posted to node "{{promoted_replica}}" with host "guest-evicted-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":1}
      """
    And http payload is posted to node "{{promoted_replica}}" with host "guest-evicted-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":2}
      """
    And http payload is posted to node "{{promoted_replica}}" with host "guest-evicted-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":2}
      """
    Then within "20s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "note":"even"
      key={"tenant":"beta"} | "tenant":"beta" | "note":"even"
      """
    When http payload is posted to node "{{promoted_replica}}" with host "guest-evicted-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":3}
      """
    And http payload is posted to node "{{promoted_replica}}" with host "guest-evicted-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":3}
      """
    Then within "30s" the 2 branches of WASM PROCESSOR "counting_guest" have published revision 3 and 1 replicas without a copy
    When http payload is posted to node "{{promoted_replica}}" with host "guest-evicted-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","sequence":1}
      """
    And http payload is posted to node "{{promoted_replica}}" with host "guest-evicted-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"delta","sequence":1}
      """
    Then cluster observability metric "nervix_branch_evictions_total" with labels eventually totals 2
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      reason="lru"
      """
    # The replica's next round reads everything it missed, the saves of the evicted branches
    # included. The second saves of gamma and delta come after that round began, so they are copied
    # only once every copy of it arrived.
    When runtime state replicas take offers again
    Then within "90s" the 2 branches of WASM PROCESSOR "counting_guest" have revision 1 on disk and on 1 replicas
    When http payload is posted to node "{{promoted_replica}}" with host "guest-evicted-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","sequence":2}
      """
    And http payload is posted to node "{{promoted_replica}}" with host "guest-evicted-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"delta","sequence":2}
      """
    Then within "30s" the 2 branches of WASM PROCESSOR "counting_guest" have revision 2 on disk and on 1 replicas
    When node "{{failed_owner}}" is stopped
    Then node "{{promoted_replica}}" eventually observes a stable leader
    And within "60s" node "{{promoted_replica}}" eventually reports scheduled "wasm_processor" "counting_guest" owner equals placeholder "promoted_replica"
    When these Plexus commands are executed on node "{{promoted_replica}}"
      """
      CREATE SUBSCRIPTION after_failover TO counted_events;
      """
    # The guest answers only its even-numbered batches, so the fourth message of a key is answered
    # and its fifth is not only when the key continues from its third.
    And http payload is posted to node "{{promoted_replica}}" with host "guest-evicted-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":4}
      """
    And http payload is posted to node "{{promoted_replica}}" with host "guest-evicted-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":4}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "note":"even"
      key={"tenant":"beta"} | "tenant":"beta" | "note":"even"
      """
    When http payload is posted to node "{{promoted_replica}}" with host "guest-evicted-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":5}
      """
    And http payload is posted to node "{{promoted_replica}}" with host "guest-evicted-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":5}
      """
    Then the relay subscription does not receive a payload within "1500ms"

  Scenario: A promoted replica suppresses the duplicates its owner published but never saved
    Given runtime replication is configured with replica count 1 and snapshot interval "1s"
    And node-1 starts with runtime-replication-poll = 1h
    And node-2 starts with runtime-replication-poll = 1h
    And node-3 starts with runtime-replication-poll = 1h
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    When these Plexus commands are executed through the client on node "node-1"
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA transaction ( tenant STRING, transaction_id STRING, amount I64 );
      CREATE WIRE JSON SCHEMA transaction_wire MODE STRICT (
        tenant string,
        transaction_id string,
        amount integer
      );
      CREATE WIRE JSON CODEC transaction_codec
        FROM WIRE SCHEMA transaction_wire
        TO SCHEMA transaction;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY inbound SCHEMA transaction PARAMETRIZED BY by_tenant;
      CREATE RELAY deduped SCHEMA transaction PARAMETRIZED BY by_tenant;
      CREATE VHOST edge dedup-fresh-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/dedup';
      CREATE HTTP ENDPOINT INGESTOR ingestor_txns
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING transaction_codec
        TO inbound INHERIT ALL PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA dedup_txns_key (transaction_id STRING);
      CREATE DEDUPLICATOR dedup_txns FROM inbound
        DEDUPLICATE ON SCHEMA dedup_txns_key INHERIT transaction_id
        MAX TIME 10m
        PARAMETRIZED BY by_tenant
        TO deduped
        INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      DESCRIBE DEDUPLICATOR dedup_txns;
      """
    Then the last command output owner is saved as placeholder "failed_owner"
    And the first replica in the last command output is saved as placeholder "promoted_replica"
    When these Plexus commands are executed on node "{{promoted_replica}}"
      """
      CREATE SUBSCRIPTION before_failover TO deduped;
      """
    And http payload is posted to node "{{promoted_replica}}" with host "dedup-fresh-{{test_id}}.example.com" path "/dedup"
      """
      {"tenant":"acme","transaction_id":"txn-1","amount":10}
      """
    And http payload is posted to node "{{promoted_replica}}" with host "dedup-fresh-{{test_id}}.example.com" path "/dedup"
      """
      {"tenant":"beta","transaction_id":"txn-1","amount":20}
      """
    Then within "20s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"acme"} | "transaction_id":"txn-1"
      key={"tenant":"beta"} | "transaction_id":"txn-1"
      """
    # The one-second snapshot saves both branches and the lifecycle that names them, which reach the
    # replica as checkpoints. From then on nothing is saved for ten minutes and no replica asks its
    # owner for an hour, so the replica holds the second keys only once the owner offers what its
    # branches published.
    When physical time passes for "3s"
    And these Plexus statements are executed on the leader node
      """
      ALTER CLUSTER SET RUNTIME_STATE_SNAPSHOT_INTERVAL = 10m;
      """
    Then node "{{failed_owner}}" eventually reports status containing "node={{failed_owner}} runtime-state-snapshot-interval running=10m"
    When these Plexus commands are executed on node "{{promoted_replica}}"
      """
      CREATE SUBSCRIPTION after_slower_saves TO deduped;
      """
    And http payload is posted to node "{{promoted_replica}}" with host "dedup-fresh-{{test_id}}.example.com" path "/dedup"
      """
      {"tenant":"acme","transaction_id":"txn-2","amount":30}
      """
    And http payload is posted to node "{{promoted_replica}}" with host "dedup-fresh-{{test_id}}.example.com" path "/dedup"
      """
      {"tenant":"beta","transaction_id":"txn-2","amount":40}
      """
    Then within "20s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"acme"} | "transaction_id":"txn-2"
      key={"tenant":"beta"} | "transaction_id":"txn-2"
      """
    # From here the replica keeps the copy it holds, so the owner's last write as it stops never
    # reaches it.
    When physical time passes for "5s"
    And runtime state replicas stop following their owners
    And node "{{failed_owner}}" is stopped
    Then node "{{promoted_replica}}" eventually observes a stable leader
    And within "60s" node "{{promoted_replica}}" eventually reports scheduled "deduplicator" "dedup_txns" owner equals placeholder "promoted_replica"
    When these Plexus commands are executed on node "{{promoted_replica}}"
      """
      CREATE SUBSCRIPTION after_failover TO deduped;
      """
    # Each branch's duplicate is posted before its new record, so a duplicate the promoted replica let
    # through would reach the subscription before that branch's new record does.
    Then node "{{promoted_replica}}" eventually accepts http traffic for host "dedup-fresh-{{test_id}}.example.com" path "/dedup"
      """
      {"tenant":"acme","transaction_id":"txn-2","amount":30}
      """
    When http payload is posted to node "{{promoted_replica}}" with host "dedup-fresh-{{test_id}}.example.com" path "/dedup"
      """
      {"tenant":"beta","transaction_id":"txn-2","amount":40}
      """
    And http payload is posted to node "{{promoted_replica}}" with host "dedup-fresh-{{test_id}}.example.com" path "/dedup"
      """
      {"tenant":"acme","transaction_id":"txn-3","amount":50}
      """
    And http payload is posted to node "{{promoted_replica}}" with host "dedup-fresh-{{test_id}}.example.com" path "/dedup"
      """
      {"tenant":"beta","transaction_id":"txn-3","amount":60}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "transaction_id":"txn-3"
      key={"tenant":"beta"} | "transaction_id":"txn-3"
      """

  Scenario: A promoted replica suppresses the duplicates of branches that appeared since the last lifecycle snapshot
    Given runtime replication is configured with replica count 1 and snapshot interval "10m"
    And node-1 starts with runtime-replication-poll = 1h
    And node-2 starts with runtime-replication-poll = 1h
    And node-3 starts with runtime-replication-poll = 1h
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    When these Plexus commands are executed through the client on node "node-1"
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA transaction ( tenant STRING, transaction_id STRING, amount I64 );
      CREATE WIRE JSON SCHEMA transaction_wire MODE STRICT (
        tenant string,
        transaction_id string,
        amount integer
      );
      CREATE WIRE JSON CODEC transaction_codec
        FROM WIRE SCHEMA transaction_wire
        TO SCHEMA transaction;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY inbound SCHEMA transaction PARAMETRIZED BY by_tenant;
      CREATE RELAY deduped SCHEMA transaction PARAMETRIZED BY by_tenant;
      CREATE VHOST edge dedup-appeared-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/dedup';
      CREATE HTTP ENDPOINT INGESTOR ingestor_txns
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING transaction_codec
        TO inbound INHERIT ALL PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA dedup_txns_key (transaction_id STRING);
      CREATE DEDUPLICATOR dedup_txns FROM inbound
        DEDUPLICATE ON SCHEMA dedup_txns_key INHERIT transaction_id
        MAX TIME 10m
        PARAMETRIZED BY by_tenant
        TO deduped
        INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      DESCRIBE DEDUPLICATOR dedup_txns;
      """
    Then the last command output owner is saved as placeholder "failed_owner"
    And the first replica in the last command output is saved as placeholder "promoted_replica"
    When these Plexus commands are executed on node "{{promoted_replica}}"
      """
      CREATE SUBSCRIPTION before_failover TO deduped;
      """
    And http payload is posted to node "{{promoted_replica}}" with host "dedup-appeared-{{test_id}}.example.com" path "/dedup"
      """
      {"tenant":"acme","transaction_id":"txn-1","amount":10}
      """
    And http payload is posted to node "{{promoted_replica}}" with host "dedup-appeared-{{test_id}}.example.com" path "/dedup"
      """
      {"tenant":"beta","transaction_id":"txn-1","amount":20}
      """
    Then within "20s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"acme"} | "transaction_id":"txn-1"
      key={"tenant":"beta"} | "transaction_id":"txn-1"
      """
    # The owner's first lifecycle snapshot is ten minutes away. A replica installs a branch's state
    # only once a lifecycle names the branch, so the replica holds these keys only if the owner
    # offered it the lifecycle as the branches appeared.
    When physical time passes for "5s"
    # From here the replica keeps the copy it holds, so the owner's last write as it stops never
    # reaches it.
    And runtime state replicas stop following their owners
    And node "{{failed_owner}}" is stopped
    Then node "{{promoted_replica}}" eventually observes a stable leader
    And within "60s" node "{{promoted_replica}}" eventually reports scheduled "deduplicator" "dedup_txns" owner equals placeholder "promoted_replica"
    When these Plexus commands are executed on node "{{promoted_replica}}"
      """
      CREATE SUBSCRIPTION after_failover TO deduped;
      """
    # Each branch's duplicate is posted before its new record, so a duplicate the promoted replica let
    # through would reach the subscription before that branch's new record does.
    Then node "{{promoted_replica}}" eventually accepts http traffic for host "dedup-appeared-{{test_id}}.example.com" path "/dedup"
      """
      {"tenant":"acme","transaction_id":"txn-1","amount":10}
      """
    When http payload is posted to node "{{promoted_replica}}" with host "dedup-appeared-{{test_id}}.example.com" path "/dedup"
      """
      {"tenant":"beta","transaction_id":"txn-1","amount":20}
      """
    And http payload is posted to node "{{promoted_replica}}" with host "dedup-appeared-{{test_id}}.example.com" path "/dedup"
      """
      {"tenant":"acme","transaction_id":"txn-2","amount":30}
      """
    And http payload is posted to node "{{promoted_replica}}" with host "dedup-appeared-{{test_id}}.example.com" path "/dedup"
      """
      {"tenant":"beta","transaction_id":"txn-2","amount":40}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "transaction_id":"txn-2"
      key={"tenant":"beta"} | "transaction_id":"txn-2"
      """

  # A cluster of one node assigns no replica, so nobody takes the lifecycle a new branch asks for.
  # What the node itself keeps must not depend on that offer.
  Scenario: A node without replicas keeps the branches that appeared since its last lifecycle snapshot
    Given runtime replication is configured with replica count 1 and snapshot interval "10m"
    And a 1 node nervix cluster is started
    When these Plexus commands are executed through the client on node "node-1"
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA transaction ( tenant STRING, transaction_id STRING, amount I64 );
      CREATE WIRE JSON SCHEMA transaction_wire MODE STRICT (
        tenant string,
        transaction_id string,
        amount integer
      );
      CREATE WIRE JSON CODEC transaction_codec
        FROM WIRE SCHEMA transaction_wire
        TO SCHEMA transaction;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY inbound SCHEMA transaction PARAMETRIZED BY by_tenant;
      CREATE RELAY deduped SCHEMA transaction PARAMETRIZED BY by_tenant;
      CREATE VHOST edge dedup-alone-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/dedup';
      CREATE HTTP ENDPOINT INGESTOR ingestor_txns
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING transaction_codec
        TO inbound INHERIT ALL PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA dedup_txns_key (transaction_id STRING);
      CREATE DEDUPLICATOR dedup_txns FROM inbound
        DEDUPLICATE ON SCHEMA dedup_txns_key INHERIT transaction_id
        MAX TIME 10m
        PARAMETRIZED BY by_tenant
        TO deduped
        INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    And these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION before_restart TO deduped;
      """
    And http payload is posted to node "node-1" with host "dedup-alone-{{test_id}}.example.com" path "/dedup"
      """
      {"tenant":"acme","transaction_id":"txn-1","amount":10}
      """
    And http payload is posted to node "node-1" with host "dedup-alone-{{test_id}}.example.com" path "/dedup"
      """
      {"tenant":"beta","transaction_id":"txn-1","amount":20}
      """
    Then within "20s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"acme"} | "transaction_id":"txn-1"
      key={"tenant":"beta"} | "transaction_id":"txn-1"
      """
    When the cluster is restarted
    And these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION after_restart TO deduped;
      """
    # Each branch's duplicate is posted before its new record, so a duplicate the node let through
    # would reach the subscription before that branch's new record does.
    Then node "node-1" eventually accepts http traffic for host "dedup-alone-{{test_id}}.example.com" path "/dedup"
      """
      {"tenant":"acme","transaction_id":"txn-1","amount":10}
      """
    When http payload is posted to node "node-1" with host "dedup-alone-{{test_id}}.example.com" path "/dedup"
      """
      {"tenant":"beta","transaction_id":"txn-1","amount":20}
      """
    And http payload is posted to node "node-1" with host "dedup-alone-{{test_id}}.example.com" path "/dedup"
      """
      {"tenant":"acme","transaction_id":"txn-2","amount":30}
      """
    And http payload is posted to node "node-1" with host "dedup-alone-{{test_id}}.example.com" path "/dedup"
      """
      {"tenant":"beta","transaction_id":"txn-2","amount":40}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "transaction_id":"txn-2"
      key={"tenant":"beta"} | "transaction_id":"txn-2"
      """
