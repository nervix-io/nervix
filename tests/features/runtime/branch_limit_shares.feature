Feature: MAX BRANCHES is a parametrizer's total, and each partition holds its share of it

  A parametrizer's MAX BRANCHES limits its live branches across all its partitions. Partition i of
  P holds floor(N / P) branches, plus one when i < N mod P, so the shares add up to N. A full
  partition evicts its own least recently used branch, at the ingestor's route, at the relay's
  partition owners and in every processor's partition alike, and never a branch of another
  partition.

  # With PARTITIONS 2, the tenants eta, theta and lambda land in partition 0, and acme and beta in
  # partition 1, as relay_partitions.feature and restore_memory.feature document. Under PARTITIONS 4,
  # eta and theta land in partition 0.

  @branch_limit_shares
  Scenario Outline: A full partition evicts only its own least recently used branch on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant
        SCHEMA tenant_branch TTL 5m PARTITIONS 2 MAX BRANCHES 2 EVICT LRU;
      CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_tenant;
      CREATE RELAY first_notifications SCHEMA notification PARAMETRIZED BY by_tenant;
      CREATE VHOST edge shares-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/ingest';
      CREATE HTTP ENDPOINT INGESTOR http_notifications
        FROM ingress MODE ACK MAX 1 ACK TIMEOUT 30s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING notification_codec
        TO notifications INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE DEDUPLICATOR first_seen FROM notifications
        DEDUPLICATE ON input.seq MAX TIME 10m PARAMETRIZED BY by_tenant
        TO first_notifications INHERIT ALL FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observed TO first_notifications;
      START;
      """
    Then within "30s" DESCRIBE PARAMETRIZER "by_tenant" on node "<reader>" contains
      """
      max branches: 2
      partition shares: 1 in partitions 0-1
      """
    # Every post waits for the graph's acknowledgement, so each record has passed the route before
    # the next one is posted.
    When http payload is acknowledged within "60s" by node "node-1" with host "shares-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"acme","seq":1}
      """
    And http payload is acknowledged within "60s" by node "node-1" with host "shares-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"eta","seq":1}
      """
    Then within "30s" the relay subscription receives payloads
      """
      key={"tenant":"acme"} payload={"seq":1,"tenant":"acme"}
      key={"tenant":"eta"} payload={"seq":1,"tenant":"eta"}
      """
    # theta is the second key of partition 0, which holds one branch: eta's branch leaves. acme's
    # branch belongs to partition 1, which theta does not fill, so its second record finds it.
    When http payload is acknowledged within "60s" by node "node-1" with host "shares-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"theta","seq":1}
      """
    And http payload is acknowledged within "60s" by node "node-1" with host "shares-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"acme","seq":2}
      """
    Then within "30s" the relay subscription receives payloads
      """
      key={"tenant":"theta"} payload={"seq":1,"tenant":"theta"}
      key={"tenant":"acme"} payload={"seq":2,"tenant":"acme"}
      """
    And within "30s" node "<reader>" eventually reports describe relay as "not exists"
      """
      DESCRIBE RELAY notifications WHERE (tenant = 'eta');
      """
    And within "30s" node "<reader>" eventually reports describe relay as "exists"
      """
      DESCRIBE RELAY notifications WHERE (tenant = 'theta');
      """
    And within "30s" node "<reader>" eventually reports describe relay as "exists"
      """
      DESCRIBE RELAY notifications WHERE (tenant = 'acme');
      """
    # The ingestor's route on node-1 evicted eta alone: acme stayed, so its second record created
    # nothing and evicted nothing.
    And node "node-1" observability metric "nervix_branch_evictions_total" with labels eventually equals 1
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      physical_node_id="node-1"
      reason="lru"
      """
    And node "node-1" observability metric "nervix_branches" with labels eventually equals 2
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      physical_node_id="node-1"
      """
    # eta's deduplicator branch left with its state, so its first record passes again.
    When http payload is acknowledged within "60s" by node "node-1" with host "shares-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"eta","seq":1}
      """
    Then within "30s" the relay subscription receives payloads
      """
      key={"tenant":"eta"} payload={"seq":1,"tenant":"eta"}
      """

    Examples:
      | cluster_size | reader |
      | 1            | node-1 |
      | 3            | node-3 |

  @branch_limit_shares
  Scenario Outline: MAX BRANCHES 3 over two partitions keeps two branches in partition 0 and one in partition 1 on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant
        SCHEMA tenant_branch TTL 5m PARTITIONS 2 MAX BRANCHES 3 EVICT LRU;
      CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_tenant;
      CREATE VHOST edge uneven-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/ingest';
      CREATE HTTP ENDPOINT INGESTOR http_notifications
        FROM ingress MODE ACK MAX 1 ACK TIMEOUT 30s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING notification_codec
        TO notifications INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    Then within "30s" DESCRIBE PARAMETRIZER "by_tenant" on node "<reader>" contains
      """
      max branches: 3
      partition shares: 2 in partition 0, 1 in partition 1
      """
    When http payload is acknowledged within "60s" by node "node-1" with host "uneven-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"eta","seq":1}
      """
    And http payload is acknowledged within "60s" by node "node-1" with host "uneven-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"theta","seq":1}
      """
    And http payload is acknowledged within "60s" by node "node-1" with host "uneven-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"acme","seq":1}
      """
    And http payload is acknowledged within "60s" by node "node-1" with host "uneven-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"beta","seq":1}
      """
    And http payload is acknowledged within "60s" by node "node-1" with host "uneven-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"lambda","seq":1}
      """
    # Partition 0 keeps its two most recent keys, theta and lambda; partition 1 keeps beta.
    Then within "30s" node "<reader>" eventually reports describe relay as "not exists"
      """
      DESCRIBE RELAY notifications WHERE (tenant = 'eta');
      """
    And within "30s" node "<reader>" eventually reports describe relay as "not exists"
      """
      DESCRIBE RELAY notifications WHERE (tenant = 'acme');
      """
    And within "30s" node "<reader>" eventually reports describe relay as "exists"
      """
      DESCRIBE RELAY notifications WHERE (tenant = 'theta');
      """
    And within "30s" node "<reader>" eventually reports describe relay as "exists"
      """
      DESCRIBE RELAY notifications WHERE (tenant = 'lambda');
      """
    And within "30s" node "<reader>" eventually reports describe relay as "exists"
      """
      DESCRIBE RELAY notifications WHERE (tenant = 'beta');
      """
    And node "node-1" observability metric "nervix_branches" with labels eventually equals 3
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      physical_node_id="node-1"
      """

    Examples:
      | cluster_size | reader |
      | 1            | node-1 |
      | 3            | node-3 |

  @branch_limit_shares
  Scenario: A MAX BRANCHES below the partition count is refused by CREATE PARAMETRIZER and both ALTER PARAMETRIZER forms
    Given a 1 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_pair SCHEMA tenant_branch TTL 5m PARTITIONS 2 MAX BRANCHES 2 EVICT LRU;
      """
    Then these Plexus commands fail with "declares MAX BRANCHES 3 for 4 partitions"
      """
      CREATE PARAMETRIZER by_four SCHEMA tenant_branch TTL 5m PARTITIONS 4 MAX BRANCHES 3 EVICT LRU;
      """
    And these Plexus commands fail with "declares MAX BRANCHES 3 for 4 partitions"
      """
      CREATE PARAMETRIZER by_four_groups
        SCHEMA tenant_branch TTL 5m PARTITIONS 4 INHERITED MAX BRANCHES 3 EVICT LRU;
      """
    And these Plexus commands fail with "declares MAX BRANCHES 2 for 3 partitions"
      """
      ALTER PARAMETRIZER by_pair SET PARTITIONS 3;
      """
    And these Plexus commands fail with "declares MAX BRANCHES 1 for 2 partitions"
      """
      ALTER PARAMETRIZER by_pair SET MAX BRANCHES 1;
      """
    And these Plexus commands fail with "MAX BRANCHES must be greater than 0"
      """
      ALTER PARAMETRIZER by_pair SET MAX BRANCHES 0;
      """
    # An inherited count comes from the topic after the commit, so no statement can refuse it.
    When these Plexus commands are executed on the leader node
      """
      ALTER PARAMETRIZER by_pair SET MAX BRANCHES 5;
      CREATE PARAMETRIZER by_topic
        SCHEMA tenant_branch TTL 5m PARTITIONS INHERITED MAX BRANCHES 1 EVICT LRU;
      SHOW CREATE PARAMETRIZER by_pair;
      """
    Then the last command output contains
      """
      CREATE PARAMETRIZER by_pair SCHEMA tenant_branch TTL 5m PARTITIONS 2 MAX BRANCHES 5 EVICT LRU;
      """
    And within "30s" DESCRIBE PARAMETRIZER "by_pair" on node "node-1" contains
      """
      max branches: 5
      partition shares: 3 in partition 0, 2 in partition 1
      """
    And within "30s" DESCRIBE PARAMETRIZER "by_topic" on node "node-1" contains
      """
      max branches: 1
      partitions: awaiting topology
      partition shares: awaiting topology
      """

  @branch_limit_shares
  Scenario Outline: ALTER PARAMETRIZER on a running domain gives every partition its recomputed share on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant
        SCHEMA tenant_branch TTL 5m PARTITIONS 2 MAX BRANCHES 4 EVICT LRU;
      CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_tenant;
      CREATE VHOST edge recount-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/ingest';
      CREATE HTTP ENDPOINT INGESTOR http_notifications
        FROM ingress MODE ACK MAX 1 ACK TIMEOUT 30s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING notification_codec
        TO notifications INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    Then within "30s" DESCRIBE PARAMETRIZER "by_tenant" on node "<reader>" contains
      """
      max branches: 4
      partition shares: 2 in partitions 0-1
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 4;
      """
    Then within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "<reader>" contains
      """
      max branches: 4
      partitions: 4
      partition shares: 1 in partitions 0-3
      """
    # Under four partitions eta and theta share partition 0, which now holds one branch.
    When http payload is acknowledged within "60s" by node "node-1" with host "recount-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"eta","seq":1}
      """
    And http payload is acknowledged within "60s" by node "node-1" with host "recount-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"theta","seq":1}
      """
    Then within "30s" node "<reader>" eventually reports describe relay as "not exists"
      """
      DESCRIBE RELAY notifications WHERE (tenant = 'eta');
      """
    And within "30s" node "<reader>" eventually reports describe relay as "exists"
      """
      DESCRIBE RELAY notifications WHERE (tenant = 'theta');
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET MAX BRANCHES 8;
      """
    Then within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "<reader>" contains
      """
      max branches: 8
      partition shares: 2 in partitions 0-3
      """
    # Partition 0 now holds two branches, so eta's return evicts nothing.
    When http payload is acknowledged within "60s" by node "node-1" with host "recount-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"eta","seq":2}
      """
    Then within "30s" node "<reader>" eventually reports describe relay as "exists"
      """
      DESCRIBE RELAY notifications WHERE (tenant = 'eta');
      """
    And within "30s" node "<reader>" eventually reports describe relay as "exists"
      """
      DESCRIBE RELAY notifications WHERE (tenant = 'theta');
      """

    Examples:
      | cluster_size | reader |
      | 1            | node-1 |
      | 3            | node-3 |

  @branch_limit_shares
  Scenario Outline: A topic with more partitions than MAX BRANCHES gives every partition room for one branch on <cluster_size> nodes
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "shares_input_{{test_id}}" exists with 4 partitions
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant
        SCHEMA tenant_key TTL 5m PARTITIONS INHERITED MAX BRANCHES 2 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT broker
        CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR inherited_reader
        FROM broker TOPIC 'shares_input_{{test_id}}'
        OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    Then within "60s" every instance of ingestor "inherited_reader" reports running and ready on its scheduled owner
    And the current leader node is saved as placeholder "topology_reader"
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{topology_reader}}" contains
      """
      max branches: 2
      partitions: 4
      partition shares: 1 in partitions 0-3
      effective max branches: 4 (the transport's 4 partitions exceed max branches 2; each holds one branch)
      """
    When Kafka message is published to topic "shares_input_{{test_id}}" partition 0
      """
      {"tenant":"alpha","seq":1}
      """
    And Kafka message is published to topic "shares_input_{{test_id}}" partition 1
      """
      {"tenant":"beta","seq":1}
      """
    And Kafka message is published to topic "shares_input_{{test_id}}" partition 2
      """
      {"tenant":"gamma","seq":1}
      """
    And Kafka message is published to topic "shares_input_{{test_id}}" partition 3
      """
      {"tenant":"delta","seq":1}
      """
    Then cluster observability metric "nervix_branches" with labels eventually totals 4
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      """
    # A second key of partition 0 evicts that partition's first: every partition holds one branch.
    When Kafka message is published to topic "shares_input_{{test_id}}" partition 0
      """
      {"tenant":"epsilon","seq":2}
      """
    Then cluster observability metric "nervix_branch_evictions_total" with labels eventually totals 1
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      reason="lru"
      """
    And cluster observability metric "nervix_branches" with labels eventually totals 4
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
