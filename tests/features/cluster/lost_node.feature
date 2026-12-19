@lost_node
Feature: A node is lost only by the leader's recorded verdict
  The leader judges a member from its own probes of the run the member's record names. Once they
  have failed for the whole node-unavailability timeout it records that this run is lost, and
  failover follows that record. It withdraws the verdict when the run answers again, and a newer run
  that records itself ends it. Gossip decides none of this.

  Scenario Outline: A cluster of <cluster_size> whose nodes answer reports none of them lost
    Given the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    Then within "60s" node "node-1" reports node "node-<cluster_size>" not lost
    When these Plexus commands are executed on the leader node
      """
      SHOW NODES;
      """
    Then the last command output contains
      """
      cordoned=false terminating=false lost=false
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      raft.lost_nodes: (none)
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # Gossip reaches node-3 neither from the leader nor from anyone else, while every probe of it is
  # answered. Its deduplicator must keep the keys of both branches.
  @slots_2
  Scenario: Gossip that stops reaching a node that answers its probes neither records it lost nor moves its work
    Given runtime replication is configured with replica count 0 and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And node "node-1" eventually reports leader "node-1"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on node "node-1"
      """
      CORDON NODE node-2;
      CORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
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
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/orders';
      CREATE HTTP ENDPOINT INGESTOR ingestor_txns
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING transaction_codec
        TO inbound INHERIT ALL PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA dedup_txns_key (transaction_id STRING);
      CREATE DEDUPLICATOR dedup_txns FROM inbound
        DEDUPLICATE ON SCHEMA dedup_txns_key INHERIT transaction_id MAX TIME 10m
        PARAMETRIZED BY by_tenant
        TO deduped INHERIT ALL FLUSH IMMEDIATE;
      START;
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      RELOCATE DEDUPLICATOR dedup_txns ONTO NODE node-3 IGNORE PREFERENCES;
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status work on healthy nodes "node-1,node-3" is saved
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION deduped_seen TO deduped;
      """
    Then node "node-1" eventually accepts http traffic for host "http-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"acme","transaction_id":"txn-warmup","amount":1}
      """
    And within "20s" the relay subscription receives a payload
      """
      "transaction_id":"txn-warmup"
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"acme","transaction_id":"txn-1","amount":10}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"beta","transaction_id":"txn-1","amount":20}
      """
    Then within "10s" the relay subscription receives payloads containing all fragments
      """
      {"amount":10,"tenant":"acme","transaction_id":"txn-1"} | key={"tenant":"acme"}
      {"amount":20,"tenant":"beta","transaction_id":"txn-1"} | key={"tenant":"beta"}
      """
    When gossip exchanges involving node "node-3" are blocked with a "0s" send delay
    Then for "30s" node "node-1" reports no node lost and every saved placement on its saved owner
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"acme","transaction_id":"txn-1","amount":10}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"beta","transaction_id":"txn-1","amount":20}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"beta","transaction_id":"txn-2","amount":21}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"acme","transaction_id":"txn-2","amount":11}
      """
    Then within "15s" the relay subscription receives payloads
      """
      {"amount":21,"tenant":"beta","transaction_id":"txn-2"}
      {"amount":11,"tenant":"acme","transaction_id":"txn-2"}
      """
    And the relay subscription does not receive a payload within "5s"
    When gossip exchanges involving node "node-3" are restored
    Then node "node-1" sees node "node-3" live

  # node-2 starts while gossip reaches node-3 from nowhere, so its gossip never lists node-3 live,
  # and then it leads. It must reach node-3 by the endpoint the membership records.
  @slots_2
  Scenario: A leader that gossip never introduced to a node that answers it keeps the node's work
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And node "node-1" eventually reports leader "node-1"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA met_event ( id I64 );
      CREATE RELAY met_events_1 SCHEMA met_event UNPARAMETRIZED;
      CREATE RELAY met_events_2 SCHEMA met_event UNPARAMETRIZED;
      CREATE RELAY met_events_3 SCHEMA met_event UNPARAMETRIZED;
      CREATE RELAY met_events_4 SCHEMA met_event UNPARAMETRIZED;
      CREATE RELAY met_events_5 SCHEMA met_event UNPARAMETRIZED;
      CREATE RELAY met_events_6 SCHEMA met_event UNPARAMETRIZED;
      CREATE RELAY met_events_7 SCHEMA met_event UNPARAMETRIZED;
      CREATE RELAY met_events_8 SCHEMA met_event UNPARAMETRIZED;
      CREATE RELAY met_events_9 SCHEMA met_event UNPARAMETRIZED;
      CREATE RELAY met_events_10 SCHEMA met_event UNPARAMETRIZED;
      CREATE RELAY met_events_11 SCHEMA met_event UNPARAMETRIZED;
      CREATE RELAY met_events_12 SCHEMA met_event UNPARAMETRIZED;
      START;
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status schedules nodes on at least 3 distinct owners
    And the last cluster status work on healthy nodes "node-1,node-2,node-3" is saved
    When gossip exchanges involving node "node-3" are blocked with a "0s" send delay
    And node "node-2" is stopped
    And node "node-2" is started
    And leadership is transferred from node "node-1" to node "node-2"
    Then node "node-2" eventually reports leader "node-2"
    And for "40s" node "node-2" reports no node lost and every saved placement on its saved owner
    And within "10s" node "node-2" reports node "node-3" live
    And within "60s" these Plexus commands complete on node "node-2"
      """
      CREATE RELAY met_canary SCHEMA met_event UNPARAMETRIZED;
      """
    And within "60s" node "node-3" eventually reports status containing "name=met_canary"
    When gossip exchanges involving node "node-3" are restored
    Then node "node-2" sees node "node-3" live

  @slots_2
  Scenario: A node that stops answering is recorded lost after the timeout, its work fails over, and its next run is not lost
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And node "node-1" eventually reports leader "node-1"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on node "node-1"
      """
      CORDON NODE node-2;
      CORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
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
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/orders';
      CREATE HTTP ENDPOINT INGESTOR ingestor_txns
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING transaction_codec
        TO inbound INHERIT ALL PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA dedup_txns_key (transaction_id STRING);
      CREATE DEDUPLICATOR dedup_txns FROM inbound
        DEDUPLICATE ON SCHEMA dedup_txns_key INHERIT transaction_id MAX TIME 10m
        PARAMETRIZED BY by_tenant
        TO deduped INHERIT ALL FLUSH IMMEDIATE;
      START;
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      RELOCATE DEDUPLICATOR dedup_txns ONTO NODE node-3 IGNORE PREFERENCES;
      CREATE SUBSCRIPTION deduped_seen TO deduped;
      """
    Then node "node-1" eventually accepts http traffic for host "http-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"acme","transaction_id":"txn-warmup","amount":1}
      """
    And within "20s" the relay subscription receives a payload
      """
      "transaction_id":"txn-warmup"
      """
    When node "node-3" is stopped
    Then within "60s" node "node-1" reports node "node-3" lost
    And within "30s" node "node-2" reports the same loss of node "node-3"
    And node "node-1" shows the loss of node "node-3" in every node status
    And within "30s" node "node-1" reports no scheduled work on "node-3"
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"acme","transaction_id":"txn-1","amount":10}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"beta","transaction_id":"txn-1","amount":20}
      """
    Then within "30s" the relay subscription receives payloads
      """
      {"amount":10,"tenant":"acme","transaction_id":"txn-1"}
      {"amount":20,"tenant":"beta","transaction_id":"txn-1"}
      """
    And for "5s" node "node-1" keeps reporting the same loss of node "node-3"
    When node "node-3" is started
    Then within "60s" node "node-1" reports node "node-3" not lost
    And within "30s" node "node-3" reports node "node-3" not lost

  # The first failover is held back once node-1 has prepared the deduplicator's recovery, so the
  # verdict stands with the deduplicator still on node-3, and the same run answers again before it
  # moved.
  @slots_2
  Scenario: A lost run that answers again before its work moved keeps it and is no longer lost
    Given runtime replication is configured with replica count 0 and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And node "node-1" eventually reports leader "node-1"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on node "node-1"
      """
      CORDON NODE node-2;
      CORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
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
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/orders';
      CREATE HTTP ENDPOINT INGESTOR ingestor_txns
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING transaction_codec
        TO inbound INHERIT ALL PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA dedup_txns_key (transaction_id STRING);
      CREATE DEDUPLICATOR dedup_txns FROM inbound
        DEDUPLICATE ON SCHEMA dedup_txns_key INHERIT transaction_id MAX TIME 10m
        PARAMETRIZED BY by_tenant
        TO deduped INHERIT ALL FLUSH IMMEDIATE;
      START;
      UNCORDON NODE node-3;
      RELOCATE DEDUPLICATOR dedup_txns ONTO NODE node-3 IGNORE PREFERENCES;
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status work on healthy nodes "node-1,node-3" is saved
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION deduped_seen TO deduped;
      """
    Then node "node-1" eventually accepts http traffic for host "http-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"acme","transaction_id":"txn-warmup","amount":1}
      """
    And within "20s" the relay subscription receives a payload
      """
      "transaction_id":"txn-warmup"
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"acme","transaction_id":"txn-1","amount":10}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"beta","transaction_id":"txn-1","amount":20}
      """
    Then within "10s" the relay subscription receives payloads containing all fragments
      """
      {"amount":10,"tenant":"acme","transaction_id":"txn-1"} | key={"tenant":"acme"}
      {"amount":20,"tenant":"beta","transaction_id":"txn-1"} | key={"tenant":"beta"}
      """
    Given the first forced recovery publication is paused
    When application health probes from node "node-1" to node "node-3" fail
    Then within "60s" node "node-1" reports node "node-3" lost
    And node "node-3" was recorded lost no sooner than "10s" after its health probes failed
    And the first forced recovery publication reaches its pause
    And for "5s" node "node-1" reports every saved placement on its saved owner
    When application health probes from node "node-1" to node "node-3" are restored
    Then within "30s" node "node-1" reports node "node-3" not lost
    When the first forced recovery publication is released
    Then the destination discards the rejected forced recovery preparation
    And for "15s" node "node-1" reports no node lost and every saved placement on its saved owner
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"acme","transaction_id":"txn-1","amount":10}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"beta","transaction_id":"txn-1","amount":20}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"beta","transaction_id":"txn-2","amount":21}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"acme","transaction_id":"txn-2","amount":11}
      """
    Then within "15s" the relay subscription receives payloads
      """
      {"amount":21,"tenant":"beta","transaction_id":"txn-2"}
      {"amount":11,"tenant":"acme","transaction_id":"txn-2"}
      """
    And the relay subscription does not receive a payload within "5s"

  Scenario: A new leader keeps the verdict about a node that is still down
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And node "node-1" eventually reports leader "node-1"
    When node "node-3" is stopped
    Then within "60s" node "node-1" reports node "node-3" lost
    When leadership is transferred from node "node-1" to node "node-2"
    Then node "node-2" eventually reports leader "node-2"
    And for "15s" node "node-2" keeps reporting the same loss of node "node-3"
    And within "10s" node "node-1" reports the same loss of node "node-3"

  # Only node-1 cannot reach node-3, so the verdict it recorded while it led is refuted by the probes
  # of the leader that follows it.
  Scenario: A new leader withdraws the verdict about a node that answers it
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And node "node-1" eventually reports leader "node-1"
    When application health probes from node "node-1" to node "node-3" fail
    Then within "60s" node "node-1" reports node "node-3" lost
    When leadership is transferred from node "node-1" to node "node-2"
    Then node "node-2" eventually reports leader "node-2"
    And within "30s" node "node-2" reports node "node-3" not lost
    And within "30s" node "node-1" reports node "node-3" not lost
    When application health probes from node "node-1" to node "node-3" are restored
    Then node "node-1" eventually reports interconnect to "node-3" as "connected"

  # Node-1 still leads but cannot confirm its lease, so consensus refuses every write it proposes,
  # while node-3 stops answering its probes. Each probe round changes what the judge judges by and
  # none can let the write through: the judge proposes the verdict once, and again only once a
  # majority confirms its lease.
  Scenario: A leader that cannot write proposes a verdict once and again only once it can write
    Given a 3 node nervix cluster is started
    And node "node-1" eventually reports leader "node-1"
    And on three nodes, node "node-1" stops receiving fresh majority confirmation
    When application health probes from node "node-1" to node "node-3" fail
    Then within "60s" node "node-1" counts 1 refused node loss proposal
    And node "node-1" sends no node loss proposal over 5 rounds of its health probes
    When on three nodes, majority replies to node "node-1" resume in the same term
    Then within "30s" node "node-1" reports node "node-3" lost
    And within "10s" node "node-1" counts 1 applied node loss proposal
    And within "10s" node "node-1" counts 1 refused node loss proposal

  @placement_input_waits
  Scenario: A cordoned node gets its new transport claim and the new leader judges without another probe
    Given node-1 starts with node-unavailability-timeout = 25s
    And node-2 starts with control-plane-runtime-state-retry-interval = 1m
    And node-2 starts with control-plane-health-probe-interval = 7s
    And node-3 starts with interconnect-relay-batch-bytes = 4MiB
    And a 3 node nervix cluster is started
    And node "node-1" eventually reports leader "node-1"
    When application health probes from node "node-1" to node "node-3" fail
    Then within "60s" node "node-1" reports node "node-3" lost
    And within "10s" node "node-2" reports the same loss of node "node-3"
    And node "node-2" eventually reports interconnect to "node-3" as "connected"
    Given the next health round of node "node-2" is held
    Then the held health round of node "node-2" is reached
    When these Plexus commands are executed through the client on node "node-1"
      """
      CORDON NODE node-3;
      """
    Then node "node-2" withdraws the loss of node "node-3" within "3s" of taking leadership from node "node-1"
    And within "3s" node "node-2" describes node "node-3" accepting relay bodies of "4MiB"
    When the held health round of node "node-2" is released
    And application health probes from node "node-1" to node "node-3" are restored
    And node "node-3" is stopped
    Given node-3 starts with interconnect-relay-batch-bytes = 6MiB
    When node "node-3" is started
    Then within "15s" node "node-2" describes node "node-3" accepting relay bodies of "6MiB"
