Feature: A branch runs its whole subgraph from the moment its partition creates it

  The parametrizer partition's decision creates a branch whole: every processor of the branch has its
  part at once, empty, whether or not the branch's rows ever reach it. The partition's removal ends
  every part the same way. Here a junction lets only positive events through, so a tenant whose
  events are all negative has a branch whose deduplicator never receives a row.

  @branch_parts
  Scenario Outline: A deduplicator lists a branch whose rows never reach it, and drops it with the branch, on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event (tenant STRING, event_id I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (tenant string, event_id integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 2 EVICT LRU;
      CREATE RELAY incoming SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY positive_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY unique_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge branch-parts-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR events FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE JUNCTION keep_positive FROM incoming FILTER WHERE input.event_id > 0
        PARAMETRIZED BY by_tenant
        TO positive_events INHERIT ALL FLUSH IMMEDIATE;
      CREATE DEDUPLICATOR remembered FROM positive_events
        DEDUPLICATE ON input.event_id MAX TIME 1h PARAMETRIZED BY by_tenant
        TO unique_events INHERIT ALL FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION incoming_evidence TO incoming;
      START;
      """
    And http payload is posted to node "node-1" with host "branch-parts-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"west","event_id":-1}
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"west"} | "event_id":-1
      """
    When http payload is posted to node "node-1" with host "branch-parts-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"east","event_id":1}
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"east"} | "event_id":1
      """
    Given client "reader" is connected to node "node-1"
    Then within "30s" client "reader" sees deduplicator "remembered" hold 1 rows in 2 branches
    And the last processor state section "keys" rows match
      """
      {"branch":{"tenant":"east"},"fields":{"key_1":1}}
      """
    # north needs a place, so the partition removes west, its least recently active branch. The
    # deduplicator's part of west goes with it, though it never received a row, and north's is
    # there at once.
    When http payload is posted to node "node-1" with host "branch-parts-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"north","event_id":-2}
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"north"} | "event_id":-2
      """
    And within "30s" client "reader" sees deduplicator "remembered" for branch key "{ tenant = 'west' }" hold 0 rows in 0 branches
    And within "30s" client "reader" sees deduplicator "remembered" for branch key "{ tenant = 'north' }" hold 0 rows in 1 branches
    And within "30s" client "reader" sees deduplicator "remembered" hold 1 rows in 2 branches

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
