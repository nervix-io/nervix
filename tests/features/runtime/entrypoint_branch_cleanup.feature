@entrypoint_branch_cleanup
Feature: Parametrized entry points release branches that their parametrizer partitions end
  When a parametrizer divides keys across partitions, each partition owns the lifetime of its
  branches. Every ingestor and reingestor route that feeds a parametrized relay releases a
  branch's runtime entry as soon as the branch's partition removes it, and both Prometheus
  (`nervix_entrypoint_branches`) and `DESCRIBE INGESTOR` / `DESCRIBE REINGESTOR` report the count.

  Scenario Outline: Ingestor and reingestor routes release expired branches across eight partitions on <nodes> nodes
    Given branch expiration scan interval is configured as "200ms"
    And a <nodes> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event (tenant STRING, seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (tenant string, seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 2s PARTITIONS 8 MAX BRANCHES 64 EVICT LRU;
      CREATE PARAMETRIZER by_tenant_copy SCHEMA tenant_key TTL 2s PARTITIONS 8 MAX BRANCHES 64 EVICT LRU;
      CREATE RELAY raw_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY copied_events SCHEMA event PARAMETRIZED BY by_tenant_copy;
      CREATE VHOST edge entrypoint-cleanup-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO raw_events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE ON ANY ERROR LOG;
      CREATE REINGESTOR copy_events FROM raw_events
        TO copied_events INHERIT ALL PARAMETRIZED BY by_tenant_copy SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observed TO copied_events;
      START;
      """
    When http payload is posted to node "node-1" with host "entrypoint-cleanup-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","seq":1}
      """
    And http payload is posted to node "node-1" with host "entrypoint-cleanup-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":2}
      """
    And http payload is posted to node "node-1" with host "entrypoint-cleanup-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","seq":3}
      """
    And http payload is posted to node "node-1" with host "entrypoint-cleanup-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"delta","seq":4}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "seq":1,"tenant":"alpha"
      "seq":2,"tenant":"beta"
      "seq":3,"tenant":"gamma"
      "seq":4,"tenant":"delta"
      """
    And cluster observability metric "nervix_branches" with labels eventually totals 0
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      """
    And cluster observability metric "nervix_branches" with labels eventually totals 0
      """
      domain="{{domain}}"
      parametrizer="by_tenant_copy"
      """
    And cluster observability metric "nervix_entrypoint_branches" with labels eventually totals 0
      """
      domain="{{domain}}"
      target_kind="INGESTOR"
      target="event_ingestor"
      relay="raw_events"
      """
    And cluster observability metric "nervix_entrypoint_branches" with labels eventually totals 0
      """
      domain="{{domain}}"
      target_kind="REINGESTOR"
      target="copy_events"
      relay="copied_events"
      """
    When these Plexus commands are executed on node "node-1"
      """
      DESCRIBE INGESTOR event_ingestor;
      """
    Then the last command output contains
      """
      nervix_entrypoint_branches relay=raw_events retained_branches=0
      """
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE REINGESTOR copy_events;
      """
    Then the last command output contains
      """
      nervix_entrypoint_branches relay=copied_events retained_branches=0
      """

    Examples:
      | nodes |
      | 1     |
      | 3     |

  Scenario: Entry-point route still releases expired branches after a partition owner fails over on 3 nodes
    Given branch expiration scan interval is configured as "200ms"
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event (tenant STRING, seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (tenant string, seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 2s PARTITIONS 8 MAX BRANCHES 64 EVICT LRU;
      CREATE RELAY raw_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge entrypoint-failover-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO raw_events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE ON ANY ERROR LOG;
      CREATE SUBSCRIPTION observed TO raw_events;
      START;
      """
    When http payload is posted to node "node-1" with host "entrypoint-failover-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","seq":1}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "seq":1,"tenant":"alpha"
      """
    When node "node-3" is stopped
    And http payload is posted to node "node-1" with host "entrypoint-failover-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":2}
      """
    And http payload is posted to node "node-1" with host "entrypoint-failover-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"gamma","seq":3}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "seq":2,"tenant":"beta"
      "seq":3,"tenant":"gamma"
      """
    And node "node-1" observability metric "nervix_branches" with labels eventually equals 0
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      """
    And node "node-2" observability metric "nervix_branches" with labels eventually equals 0
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      """
    And node "node-1" observability metric "nervix_entrypoint_branches" with labels eventually equals 0
      """
      domain="{{domain}}"
      target_kind="INGESTOR"
      target="event_ingestor"
      relay="raw_events"
      """
    When these Plexus commands are executed on node "node-1"
      """
      DESCRIBE INGESTOR event_ingestor;
      """
    Then the last command output contains
      """
      nervix_entrypoint_branches relay=raw_events retained_branches=0
      """
