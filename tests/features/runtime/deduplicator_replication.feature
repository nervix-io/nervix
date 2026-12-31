@shutdown_qualification
Feature: Deduplicator state replication
  Scenario Outline: Deduplicator suppression survives a cluster restart from persisted snapshots
    Given Kafka is running
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "notifications_out_{{test_id}}" is observed
    Then node "node-1" eventually observes a stable leader
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA transaction (
        tenant STRING,
        transaction_id STRING,
        amount I64
      );
        CREATE WIRE JSON SCHEMA transaction_wire MODE STRICT (
        tenant string,
        transaction_id string,
        amount integer
      );
        CREATE WIRE JSON CODEC transaction_codec
        FROM WIRE SCHEMA transaction_wire
        TO SCHEMA transaction;
        CREATE IF NOT EXISTS SCHEMA tenant_branch ( tenant STRING );
        CREATE IF NOT EXISTS PARAMETRIZER by_source_txns SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
        CREATE RELAY ss1 SCHEMA transaction PARAMETRIZED BY by_source_txns;
        CREATE RELAY ss2 SCHEMA transaction PARAMETRIZED BY by_source_txns;
        CREATE VHOST edge http-{{test_id}}.example.com;
        CREATE HTTP ENDPOINT ingress
        ON edge
        PATH '/dedup';
        CREATE HTTP ENDPOINT INGESTOR ingestor_txns
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING transaction_codec
        TO ss1
        INHERIT ALL
        PARAMETRIZED BY by_source_txns
        SET tenant = message.tenant
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE IF NOT EXISTS SCHEMA dedup_txns_key (transaction_id STRING);
        CREATE DEDUPLICATOR dedup_txns FROM ss1
        DEDUPLICATE ON SCHEMA dedup_txns_key INHERIT transaction_id
        MAX TIME 10m
        PARAMETRIZED BY by_source_txns
        TO ss2
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        CREATE KAFKA CLIENT kafka_main
        CONFIG {
          'bootstrap.servers' = '{{kafka_addr}}'
        };
        CREATE KAFKA TOPIC EMITTER kafka_notifications FROM ss2 TO kafka_main TOPIC 'notifications_out_{{test_id}}' MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING transaction_codec
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
        START;
      """
    Then within "10s" repeatedly posting http payload to node "node-1" with host "http-{{test_id}}.example.com" path "/dedup" yields an observed broker payload
      """
      {"tenant":"acme","transaction_id":"warmup","amount":1}
      """
    And within "10s" repeatedly posting http payload to node "node-1" with host "http-{{test_id}}.example.com" path "/dedup" yields an observed broker payload
      """
      {"tenant":"acme","transaction_id":"txn-1","amount":10}
      """
    And within "10s" repeatedly posting http payload to node "node-1" with host "http-{{test_id}}.example.com" path "/dedup" yields an observed broker payload
      """
      {"tenant":"beta","transaction_id":"txn-1","amount":20}
      """
    And within "10s" repeatedly posting http payload to node "node-1" with host "http-{{test_id}}.example.com" path "/dedup" yields an observed broker payload
      """
      {"tenant":"acme","transaction_id":"txn-2","amount":30}
      """
    And within "10s" repeatedly posting http payload to node "node-1" with host "http-{{test_id}}.example.com" path "/dedup" yields an observed broker payload
      """
      {"tenant":"beta","transaction_id":"txn-2","amount":40}
      """
    And the observed broker does not receive a payload within "300ms"
    When the cluster is restarted
    Then node "node-1" eventually observes a stable leader
    And node "node-1" eventually accepts http traffic for host "http-{{test_id}}.example.com" path "/dedup"
      """
      {"tenant":"acme","transaction_id":"txn-1","amount":10}
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/dedup"
      """
      {"tenant":"beta","transaction_id":"txn-1","amount":20}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/dedup"
      """
      {"tenant":"acme","transaction_id":"txn-2","amount":30}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/dedup"
      """
      {"tenant":"beta","transaction_id":"txn-2","amount":40}
      """
    Then the observed broker does not receive a payload within "1s"
    And within "10s" repeatedly posting http payload to node "node-1" with host "http-{{test_id}}.example.com" path "/dedup" yields an observed broker payload
      """
      {"tenant":"beta","transaction_id":"txn-3","amount":50}
      """
    And within "10s" repeatedly posting http payload to node "node-1" with host "http-{{test_id}}.example.com" path "/dedup" yields an observed broker payload
      """
      {"tenant":"acme","transaction_id":"txn-3","amount":60}
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  # The partition evicts acme for gamma and keeps beta. What the node saved has to say the same after
  # a restart: acme's deduplicator ended with its branch, so its old record flows when it returns,
  # while beta's, which lived on, still drops the repeat of a key it saw before the restart.
  @branch_deduplicator_history
  Scenario Outline: After a restart an evicted branch's keys stay gone and a living branch's are kept on <cluster_size> nodes with <replica_count> replicas
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA visit ( tenant STRING, user_id I64, visit I64 );
      CREATE WIRE JSON SCHEMA visit_wire MODE STRICT (
        tenant string, user_id integer, visit integer
      );
      CREATE WIRE JSON CODEC visit_codec FROM WIRE SCHEMA visit_wire TO SCHEMA visit;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 1h MAX BRANCHES 2 EVICT LRU;
      CREATE RELAY visits SCHEMA visit PARAMETRIZED BY by_tenant;
      CREATE RELAY first_visits SCHEMA visit PARAMETRIZED BY by_tenant;
      CREATE VHOST edge evicted-restart-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/visits';
      CREATE HTTP ENDPOINT INGESTOR visit_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING visit_codec
        TO visits INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA remember_users_key (user_id I64);
      CREATE DEDUPLICATOR remember_users FROM visits
        DEDUPLICATE ON SCHEMA remember_users_key INHERIT user_id MAX TIME 10m PARAMETRIZED BY by_tenant
        TO first_visits INHERIT ALL FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION before_restart TO first_visits;
      START;
      """
    When http payload is posted to node "node-1" with host "evicted-restart-{{test_id}}.example.com" path "/visits"
      """
      {"tenant":"acme","user_id":10,"visit":1}
      """
    And http payload is posted to node "node-1" with host "evicted-restart-{{test_id}}.example.com" path "/visits"
      """
      {"tenant":"beta","user_id":10,"visit":1}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"acme" | "visit":1
      "tenant":"beta" | "visit":1
      """
    # beta's repeat is dropped, and leaves acme the least recently used branch.
    When http payload is posted to node "node-1" with host "evicted-restart-{{test_id}}.example.com" path "/visits"
      """
      {"tenant":"beta","user_id":10,"visit":2}
      """
    And http payload is posted to node "node-1" with host "evicted-restart-{{test_id}}.example.com" path "/visits"
      """
      {"tenant":"gamma","user_id":10,"visit":1}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"gamma" | "visit":1
      """
    And within "30s" node "node-1" eventually reports describe relay as "not exists"
      """
      DESCRIBE RELAY visits WHERE (tenant = 'acme');
      """
    When the cluster is restarted
    Then node "node-1" eventually observes a stable leader
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION after_restart TO first_visits;
      """
    Then node "node-1" eventually accepts http traffic for host "evicted-restart-{{test_id}}.example.com" path "/visits"
      """
      {"tenant":"beta","user_id":10,"visit":3}
      """
    When http payload is posted to node "node-1" with host "evicted-restart-{{test_id}}.example.com" path "/visits"
      """
      {"tenant":"acme","user_id":10,"visit":2}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"acme" | "visit":2
      """
    When http payload is posted to node "node-1" with host "evicted-restart-{{test_id}}.example.com" path "/visits"
      """
      {"tenant":"beta","user_id":10,"visit":4}
      """
    And http payload is posted to node "node-1" with host "evicted-restart-{{test_id}}.example.com" path "/visits"
      """
      {"tenant":"beta","user_id":11,"visit":5}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"beta" | "visit":5
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  # Promotion needs a lost owner and a surviving replica, so this runs on three nodes only. The
  # replica once copied both branches' keys. It recovers only the branches that still live, each in the
  # lifetime its copy names, so beta's keys continue and acme, when it returns, starts without any.
  @branch_deduplicator_history
  Scenario: A promoted replica continues a living branch's keys and none of an evicted branch's
    Given runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA visit ( tenant STRING, user_id I64, visit I64 );
      CREATE WIRE JSON SCHEMA visit_wire MODE STRICT (
        tenant string, user_id integer, visit integer
      );
      CREATE WIRE JSON CODEC visit_codec FROM WIRE SCHEMA visit_wire TO SCHEMA visit;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 1h MAX BRANCHES 2 EVICT LRU;
      CREATE RELAY visits SCHEMA visit PARAMETRIZED BY by_tenant;
      CREATE RELAY first_visits SCHEMA visit PARAMETRIZED BY by_tenant;
      CREATE VHOST edge evicted-failover-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/visits';
      CREATE HTTP ENDPOINT INGESTOR visit_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING visit_codec
        TO visits INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA remember_users_key (user_id I64);
      CREATE DEDUPLICATOR remember_users FROM visits
        DEDUPLICATE ON SCHEMA remember_users_key INHERIT user_id MAX TIME 10m PARAMETRIZED BY by_tenant
        TO first_visits INHERIT ALL FLUSH IMMEDIATE;
      START;
      DESCRIBE DEDUPLICATOR remember_users;
      """
    Then the last command output owner is saved as placeholder "failed_owner"
    And the first replica in the last command output is saved as placeholder "promoted_replica"
    When these Plexus commands are executed on node "{{promoted_replica}}"
      """
      CREATE SUBSCRIPTION before_failover TO first_visits;
      """
    And http payload is posted to node "{{promoted_replica}}" with host "evicted-failover-{{test_id}}.example.com" path "/visits"
      """
      {"tenant":"acme","user_id":10,"visit":1}
      """
    And http payload is posted to node "{{promoted_replica}}" with host "evicted-failover-{{test_id}}.example.com" path "/visits"
      """
      {"tenant":"beta","user_id":10,"visit":1}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"acme" | "visit":1
      "tenant":"beta" | "visit":1
      """
    # Save both branches on the replica before acme is evicted.
    Given client "checkpoint" is connected to the leader node
    When client "checkpoint" executes these Plexus commands
      """
      SYNC IN MEMORY TO 1 REPLICAS CANCEL AFTER 60s;
      """
    And http payload is posted to node "{{promoted_replica}}" with host "evicted-failover-{{test_id}}.example.com" path "/visits"
      """
      {"tenant":"beta","user_id":10,"visit":2}
      """
    And http payload is posted to node "{{promoted_replica}}" with host "evicted-failover-{{test_id}}.example.com" path "/visits"
      """
      {"tenant":"gamma","user_id":10,"visit":1}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"gamma" | "visit":1
      """
    And within "30s" node "node-1" eventually reports describe relay as "not exists"
      """
      DESCRIBE RELAY visits WHERE (tenant = 'acme');
      """
    When client "checkpoint" executes these Plexus commands
      """
      SYNC IN MEMORY TO 1 REPLICAS CANCEL AFTER 60s;
      """
    And node "{{failed_owner}}" is stopped
    Then node "{{promoted_replica}}" eventually observes a stable leader
    And within "60s" node "{{promoted_replica}}" eventually reports scheduled "deduplicator" "remember_users" owner equals placeholder "promoted_replica"
    When these Plexus commands are executed on node "{{promoted_replica}}"
      """
      CREATE SUBSCRIPTION after_failover TO first_visits;
      """
    Then node "{{promoted_replica}}" eventually accepts http traffic for host "evicted-failover-{{test_id}}.example.com" path "/visits"
      """
      {"tenant":"beta","user_id":10,"visit":3}
      """
    When http payload is posted to node "{{promoted_replica}}" with host "evicted-failover-{{test_id}}.example.com" path "/visits"
      """
      {"tenant":"acme","user_id":10,"visit":2}
      """
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"acme" | "visit":2
      """
    When http payload is posted to node "{{promoted_replica}}" with host "evicted-failover-{{test_id}}.example.com" path "/visits"
      """
      {"tenant":"beta","user_id":10,"visit":4}
      """
    And http payload is posted to node "{{promoted_replica}}" with host "evicted-failover-{{test_id}}.example.com" path "/visits"
      """
      {"tenant":"beta","user_id":11,"visit":5}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"beta" | "visit":5
      """
