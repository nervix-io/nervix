Feature: A parametrizer partition keeps its branches when a cluster node is lost

  # The partition owner has no public status surface. Stop each node in a separate run so the
  # owner is among the failures, then check both retained branch state and the next LRU choice.
  @branch_owner
  Scenario Outline: A lost <failed> leaves the branch limit and existing state with its successor
    Given runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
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
      CREATE VHOST edge branch-owner-failover-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY tenants SET tenant = message.tenant
        FLUSH IMMEDIATE ON ANY ERROR LOG;
      START;
      """
    When these Plexus commands are executed on node "<survivor>"
      """
      CREATE SUBSCRIPTION observed TO events;
      """
    When http payload is posted to node "node-1" with host "branch-owner-failover-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"A","seq":1}
      """
    Then the relay subscription receives a payload
      """
      "seq":1,"tenant":"A"
      """
    When http payload is posted to node "node-1" with host "branch-owner-failover-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"B","seq":1}
      """
    Then the relay subscription receives a payload
      """
      "seq":1,"tenant":"B"
      """
    Given client "checkpoint" is connected to the leader node
    When client "checkpoint" executes these Plexus commands
      """
      SYNC IN MEMORY TO 1 REPLICAS CANCEL AFTER 60s;
      """
    And node "<failed>" is stopped
    Then node "<survivor>" eventually observes a stable leader
    And within "60s" node "<survivor>" eventually reports status containing "raft member '<failed>' is marked unavailable"
    And cluster observability metric "nervix_branches" across nodes except "<failed>" with labels eventually totals 2
      """
      domain="{{domain}}"
      parametrizer="tenants"
      """
    Then node "<survivor>" eventually accepts http traffic for host "branch-owner-failover-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"C","seq":1}
      """
    And the relay subscription receives a payload
      """
      "seq":1,"tenant":"C"
      """
    And cluster observability metric "nervix_branch_evictions_total" across nodes except "<failed>" with labels eventually totals 1
      """
      domain="{{domain}}"
      parametrizer="tenants"
      reason="lru"
      """
    When http payload is posted to node "<survivor>" with host "branch-owner-failover-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"B","seq":1}
      """
    Then the relay subscription receives a payload
      """
      "seq":1,"tenant":"B"
      """
    And cluster observability metric "nervix_branch_evictions_total" across nodes except "<failed>" with labels eventually totals 1
      """
      domain="{{domain}}"
      parametrizer="tenants"
      reason="lru"
      """
    When http payload is posted to node "<survivor>" with host "branch-owner-failover-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"A","seq":1}
      """
    Then the relay subscription receives a payload
      """
      "seq":1,"tenant":"A"
      """
    And cluster observability metric "nervix_branch_evictions_total" across nodes except "<failed>" with labels eventually totals 2
      """
      domain="{{domain}}"
      parametrizer="tenants"
      reason="lru"
      """

    Examples:
      | failed | survivor |
      | node-1 | node-2   |
      | node-2 | node-1   |
      | node-3 | node-1   |
