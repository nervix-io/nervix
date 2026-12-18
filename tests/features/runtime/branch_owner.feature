Feature: One decision for the branches of a parametrizer partition

  # A single HTTP payload can already contain several source records. A cold A waits for its
  # owner before the route advances its remaining input. The relay may deliver different branches
  # in either order, so this public check covers complete delivery; the route test checks that
  # only the first record enters the placement wait while later rows stay in their existing batch.
  @branch_owner
  Scenario Outline: A grouped input with new branches delivers every unfolded record
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event (tenant STRING, seq I64);
      CREATE JAQ JSON CODEC event_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER tenants SCHEMA tenant_key TTL 1h MAX BRANCHES 2 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY tenants;
      CREATE VHOST edge branch-batch-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY tenants SET tenant = message.tenant
        FLUSH IMMEDIATE ON ANY ERROR LOG;
      CREATE SUBSCRIPTION observed TO events;
      START;
      """
    And http payload is posted to node "node-1" with host "branch-batch-{{test_id}}.example.com" path "/events"
      """
      [{"tenant":"A","seq":1},{"tenant":"B","seq":2},{"tenant":"A","seq":3}]
      """
    Then within "10s" the relay subscription receives exactly one payload for each fragment set
      """
      "seq":1,"tenant":"A"
      "seq":2,"tenant":"B"
      "seq":3,"tenant":"A"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # The first processor sees the repeated A record but does not forward it. Its local activity
  # order therefore differs from the second processor's until a partition owner shares the one
  # decision. B's branch must end in both processors when C needs room, with its deduplicator in
  # each: B's old record passes both when B returns, and B's new branch drops its repeat again.
  @branch_owner
  Scenario Outline: An upstream filter cannot leave a downstream branch alive after eviction
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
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
      CREATE PARAMETRIZER tenants SCHEMA tenant_key TTL 1h MAX BRANCHES 2 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY tenants;
      CREATE RELAY first_events SCHEMA event PARAMETRIZED BY tenants;
      CREATE RELAY second_events SCHEMA event PARAMETRIZED BY tenants;
      CREATE VHOST edge branch-owner-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY tenants SET tenant = message.tenant
        FLUSH IMMEDIATE ON ANY ERROR LOG;
      CREATE IF NOT EXISTS SCHEMA first_filter_key (seq I64);
      CREATE DEDUPLICATOR first_filter FROM events
        DEDUPLICATE ON SCHEMA first_filter_key INHERIT seq MAX TIME 10m PARAMETRIZED BY tenants
        TO first_events INHERIT ALL FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA second_filter_key (seq I64);
      CREATE DEDUPLICATOR second_filter FROM first_events
        DEDUPLICATE ON SCHEMA second_filter_key INHERIT seq MAX TIME 10m PARAMETRIZED BY tenants
        TO second_events INHERIT ALL FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observed TO second_events;
      START;
      """
    When http payload is posted to node "node-1" with host "branch-owner-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"A","seq":1}
      """
    Then the relay subscription receives a payload
      """
      "seq":1,"tenant":"A"
      """
    When http payload is posted to node "node-1" with host "branch-owner-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"B","seq":1}
      """
    Then the relay subscription receives a payload
      """
      "seq":1,"tenant":"B"
      """
    When http payload is posted to node "node-1" with host "branch-owner-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"A","seq":1}
      """
    Then the relay subscription does not receive a payload within "500ms"
    When http payload is posted to node "node-1" with host "branch-owner-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"C","seq":1}
      """
    Then the relay subscription receives a payload
      """
      "seq":1,"tenant":"C"
      """
    When http payload is posted to node "node-1" with host "branch-owner-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"B","seq":1}
      """
    Then the relay subscription receives a payload
      """
      "seq":1,"tenant":"B"
      """
    When http payload is posted to node "node-1" with host "branch-owner-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"B","seq":1}
      """
    And http payload is posted to node "node-1" with host "branch-owner-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"B","seq":2}
      """
    Then within "10s" the relay subscription receives exactly one payload for each fragment set
      """
      "seq":2,"tenant":"B"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # The route and deduplicator must stop the same live branch at a limit of one branch. The evicted
  # branch's deduplicator ends with it: the one living branch is reported, and acme's old record flows
  # when a new branch starts for acme.
  @branch_owner
  Scenario Outline: A route eviction removes its downstream deduplicator branch on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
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
      CREATE PARAMETRIZER tenants SCHEMA tenant_key TTL 1h MAX BRANCHES 1 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY tenants;
      CREATE RELAY unique_events SCHEMA event PARAMETRIZED BY tenants;
      CREATE VHOST edge branch-one-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY tenants SET tenant = message.tenant
        FLUSH IMMEDIATE ON ANY ERROR LOG;
      CREATE IF NOT EXISTS SCHEMA first_seen_key (seq I64);
      CREATE DEDUPLICATOR first_seen FROM events
        DEDUPLICATE ON SCHEMA first_seen_key INHERIT seq MAX TIME 10m PARAMETRIZED BY tenants
        TO unique_events INHERIT ALL FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observed TO unique_events;
      START;
      """
    When http payload is posted to node "node-1" with host "branch-one-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","seq":1}
      """
    Then the relay subscription receives a payload
      """
      "seq":1,"tenant":"acme"
      """
    When http payload is posted to node "node-1" with host "branch-one-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":1}
      """
    Then the relay subscription receives a payload
      """
      "seq":1,"tenant":"beta"
      """
    And cluster observability metric "nervix_branch_evictions_total" with labels eventually totals 1
      """
      domain="{{domain}}"
      parametrizer="tenants"
      reason="lru"
      """
    And cluster observability metric "nervix_branches" with labels eventually totals 1
      """
      domain="{{domain}}"
      parametrizer="tenants"
      """
    Then the relay subscription does not receive a payload within "1s"
    When these Plexus commands are attempted on node "node-1"
      """
      DESCRIBE DEDUPLICATOR first_seen;
      """
    Then the last command output contains
      """
      branches: 1
      """
    When http payload is posted to node "node-1" with host "branch-one-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","seq":1}
      """
    Then the relay subscription receives a payload
      """
      "seq":1,"tenant":"acme"
      """
    When http payload is posted to node "node-1" with host "branch-one-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","seq":1}
      """
    And http payload is posted to node "node-1" with host "branch-one-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","seq":2}
      """
    Then within "10s" the relay subscription receives exactly one payload for each fragment set
      """
      "seq":2,"tenant":"acme"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # With two partitions, eta, theta and lambda land in partition 0; beta and gamma land in
  # partition 1. MAX BRANCHES 4 gives each partition two places. The first filter sees a repeat of
  # eta, but the second does not. The owner must remove theta from every step in partition 0, while
  # partition 1 keeps beta and still drops its repeat. theta's keys went with its branch, so its old
  # record flows when it returns.
  @branch_owner
  Scenario Outline: A full partition removes only one of its own branches
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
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
      CREATE PARAMETRIZER tenants SCHEMA tenant_key TTL 1h PARTITIONS 2 MAX BRANCHES 4 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY tenants;
      CREATE RELAY first_events SCHEMA event PARAMETRIZED BY tenants;
      CREATE RELAY filtered_events SCHEMA event PARAMETRIZED BY tenants;
      CREATE VHOST edge branch-partitions-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY tenants SET tenant = message.tenant
        FLUSH IMMEDIATE ON ANY ERROR LOG;
      CREATE IF NOT EXISTS SCHEMA first_filter_key (seq I64);
      CREATE DEDUPLICATOR first_filter FROM events
        DEDUPLICATE ON SCHEMA first_filter_key INHERIT seq MAX TIME 10m PARAMETRIZED BY tenants
        TO first_events INHERIT ALL FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA second_filter_key (seq I64);
      CREATE DEDUPLICATOR second_filter FROM first_events
        DEDUPLICATE ON SCHEMA second_filter_key INHERIT seq MAX TIME 10m PARAMETRIZED BY tenants
        TO filtered_events INHERIT ALL FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observed TO filtered_events;
      START;
      """
    When http payload is posted to node "node-1" with host "branch-partitions-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"eta","seq":1}
      """
    Then the relay subscription receives a payload
      """
      "seq":1,"tenant":"eta"
      """
    When http payload is posted to node "node-1" with host "branch-partitions-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"theta","seq":1}
      """
    Then the relay subscription receives a payload
      """
      "seq":1,"tenant":"theta"
      """
    When http payload is posted to node "node-1" with host "branch-partitions-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":1}
      """
    Then the relay subscription receives a payload
      """
      "seq":1,"tenant":"beta"
      """
    When http payload is posted to node "node-1" with host "branch-partitions-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"eta","seq":1}
      """
    Then the relay subscription does not receive a payload within "500ms"
    When http payload is posted to node "node-1" with host "branch-partitions-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"lambda","seq":1}
      """
    Then the relay subscription receives a payload
      """
      "seq":1,"tenant":"lambda"
      """
    When http payload is posted to node "node-1" with host "branch-partitions-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":1}
      """
    Then the relay subscription does not receive a payload within "500ms"
    When http payload is posted to node "node-1" with host "branch-partitions-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","seq":1}
      """
    Then the relay subscription receives a payload
      """
      "seq":1,"tenant":"gamma"
      """
    When http payload is posted to node "node-1" with host "branch-partitions-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"theta","seq":1}
      """
    Then the relay subscription receives a payload
      """
      "seq":1,"tenant":"theta"
      """
    When http payload is posted to node "node-1" with host "branch-partitions-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"theta","seq":1}
      """
    And http payload is posted to node "node-1" with host "branch-partitions-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"theta","seq":2}
      """
    Then within "10s" the relay subscription receives exactly one payload for each fragment set
      """
      "seq":2,"tenant":"theta"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
