@ownership-state-handoff @shutdown_qualification
Feature: Releasing a planned move's hold after a participant becomes unreachable

  Background:
    Given node-1 starts with node-unavailability-timeout = 5s
    And runtime replication is configured with replica count 0 and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And node "node-1" eventually reports leader "node-1"
    When these Plexus commands are executed on the leader node
      """
      CORDON NODE node-2;
      CORDON NODE node-3;
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( tenant STRING, id I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, id integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY inbound SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY deduped SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR intake
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO inbound INHERIT ALL PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA dedup_key (id I64);
      CREATE DEDUPLICATOR dedup FROM inbound
        DEDUPLICATE ON SCHEMA dedup_key INHERIT id MAX TIME 10m
        PARAMETRIZED BY by_tenant
        TO deduped INHERIT ALL FLUSH IMMEDIATE;
      START;
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      RELOCATE DEDUPLICATOR dedup ONTO NODE node-3 IGNORE PREFERENCES;
      CREATE SUBSCRIPTION seen TO deduped;
      """
    Then within "30s" node "node-1" eventually reports scheduled "deduplicator" "dedup" owner "node-3"
    And node "node-1" eventually accepts http traffic for host "http-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"north","id":1}
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"south","id":1}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      {"id":1,"tenant":"north"} | key={"tenant":"north"}
      {"id":1,"tenant":"south"} | key={"tenant":"south"}
      """
    Given ownership handoff releases on node "node-3" are observed
    And ownership handoff for domain "{{domain}}" pauses before releasing its holds
    When these Plexus commands begin executing in the background
      """
      RELOCATE DEDUPLICATOR dedup ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the ownership handoff release pause for domain "{{domain}}" is reached
    And within "30s" node "node-1" eventually reports scheduled "deduplicator" "dedup" owner "node-2"
    # The former owner still runs. Losing its gossip and health replies takes it out of the
    # coordinator's transport targets while its taken-up hold remains in that process.
    When gossip exchanges involving node "node-3" are blocked with a "0s" send delay
    And application health probes from node "node-1" to node "node-3" fail
    Then within "60s" node "node-1" reports node "node-3" lost
    And within "60s" node "node-1" omits node "node-3" from its live interconnect targets
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"south","id":2}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"north","id":2}
      """
    Then the relay subscription does not receive a payload within "1s"
    When the ownership handoff release pause for domain "{{domain}}" is released
    Then within "60s" the background Plexus execution reaches a successful outcome
    And within "30s" the ownership handoff release on node "node-3" shows "an unanswered retry"
    And within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      {"id":2,"tenant":"south"} | key={"tenant":"south"}
      {"id":2,"tenant":"north"} | key={"tenant":"north"}
      """

  Scenario: A committed move releases the hold when its former owner answers again
    When application health probes from node "node-1" to node "node-3" are restored
    And gossip exchanges involving node "node-3" are restored
    Then within "60s" node "node-1" reports node "node-3" not lost
    And within "60s" the ownership handoff release on node "node-3" shows "the hold ended"
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"north","id":1}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"south","id":3}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"south","id":1}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"north","id":3}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      {"id":3,"tenant":"south"} | key={"tenant":"south"}
      {"id":3,"tenant":"north"} | key={"tenant":"north"}
      """
    And the relay subscription does not receive a payload within "5s"

  Scenario: A committed move stops retrying a release after its former owner is dropped
    When this Plexus command request is executed on the leader node
      """
      DROP NODE node-3;
      """
    Then node "node-1" eventually reports raft voters "node-1,node-2"
    And within "30s" the ownership handoff release on node "node-3" shows "the participant left"
    And the relay subscription does not receive a payload within "5s"
