Feature: Forced recovery onto a destination lagging behind an unrelated graph change

  Scenario: A lagging destination takes over an unchanged relay after an unrelated graph change failed to install
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on node "node-2"
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA rec ( k STRING );
      CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( k string );
      CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
      CREATE RELAY incoming SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY between SCHEMA rec UNPARAMETRIZED;
      CREATE RELAY result SCHEMA rec UNPARAMETRIZED;
      CREATE PLACEMENT prefer_between FOR between PREFER NODES WHERE node.name = 'node-1';
      CREATE VHOST edge lagging-relay-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/in';
      CREATE HTTP ENDPOINT INGESTOR source FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING rec_codec
        TO incoming INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE JUNCTION a_first FROM incoming UNPARAMETRIZED TO between INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION z_later FROM between UNPARAMETRIZED TO result INHERIT ALL FLUSH IMMEDIATE;
      START;
      RELOCATE JUNCTION a_first, JUNCTION z_later, RELAY incoming, RELAY result ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY between ONTO NODE node-3 IGNORE PREFERENCES;
      """
    Then node "node-2" eventually reports status containing "kind=relay name=between owner=node-3"
    And node "node-2" eventually reports status containing "name=a_first owner=node-1"
    And node "node-2" eventually reports status containing "name=z_later owner=node-1"
    Given every entity swap in domain "{{domain}}" on node "node-1" fails while replacing junction "z_later"
    When these Plexus commands begin executing in the background
      """
      BEGIN;
      ALTER JUNCTION a_first SET DETACHED;
      ALTER JUNCTION z_later SET DETACHED;
      COMMIT;
      """
    Then the background Plexus execution fails with "injected entity-level schedule apply failure"
    When runtime installation on node "node-1" is paused
    Then node "node-1" reaches its runtime installation pause
    When node "node-3" is stopped
    Then within "30s" node "node-2" reports no scheduled work on "node-3"
    And within "30s" node "node-2" eventually reports status containing "kind=relay name=between owner=node-1"
    When entity swaps in domain "{{domain}}" on node "node-1" stop failing
    And runtime installation on node "node-1" is released
    When these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION recovered_events TO result;
      """
    And http payload is accepted within "30s" by node "node-1" with host "lagging-relay-{{test_id}}.example.com" path "/in"
      """
      {"k":"after-failover"}
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "k":"after-failover"
      """

  Scenario: A lagging replica takes over an unchanged deduplicator with its confirmed state after an unrelated graph change
    Given runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CORDON NODE node-2;
      CREATE SCHEMA visit ( tenant STRING, visitor I64, sequence I64 );
      CREATE WIRE JSON SCHEMA visit_wire MODE STRICT (
        tenant string, visitor integer, sequence integer
      );
      CREATE WIRE JSON CODEC visit_codec FROM WIRE SCHEMA visit_wire TO SCHEMA visit;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 30m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY visits SCHEMA visit PARAMETRIZED BY by_tenant;
      CREATE RELAY first_visits SCHEMA visit PARAMETRIZED BY by_tenant;
      CREATE RELAY result SCHEMA visit PARAMETRIZED BY by_tenant;
      CREATE VHOST edge lagging-dedup-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/visits';
      CREATE HTTP ENDPOINT INGESTOR visit_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING visit_codec
        TO visits INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE SCHEMA seen_key ( seen I64 );
      CREATE DEDUPLICATOR remembered FROM visits
        DEDUPLICATE ON SCHEMA seen_key SET seen = input.visitor MAX TIME 10m
        PARAMETRIZED BY by_tenant
        TO first_visits INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION z_later FROM first_visits PARAMETRIZED BY by_tenant TO result INHERIT ALL FLUSH IMMEDIATE;
      START;
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "deduplicator" "remembered" is saved as placeholder "owner"
    And the first replica for scheduled "deduplicator" "remembered" in the last cluster status is saved as placeholder "replica"
    When these Plexus commands are executed on the leader node
      """
      UNCORDON NODE node-2;
      RELOCATE JUNCTION z_later ONTO NODE {{replica}} IGNORE PREFERENCES;
      """
    Then node "node-2" eventually reports status containing "kind=junction name=z_later owner={{replica}}"
    When these Plexus commands are executed on node "{{replica}}"
      """
      CREATE SUBSCRIPTION before_loss TO result;
      """
    And http payloads are posted in order to node "{{replica}}" with host "lagging-dedup-{{test_id}}.example.com" path "/visits"
      """
      {"tenant":"acme","visitor":1,"sequence":1}
      {"tenant":"beta","visitor":1,"sequence":2}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "sequence":1
      key={"tenant":"beta"} | "sequence":2
      """
    Given deduplicator "remembered" has complete checkpoints for both branches on replica "{{replica}}" of owner "{{owner}}"
    Given every entity swap in domain "{{domain}}" on node "{{replica}}" fails while replacing junction "z_later"
    When these Plexus commands begin executing in the background
      """
      ALTER JUNCTION z_later SET DETACHED;
      """
    Then the background Plexus execution fails with "injected entity-level schedule apply failure"
    When runtime installation on node "{{replica}}" is paused
    Then node "{{replica}}" reaches its runtime installation pause
    When node "{{owner}}" is stopped
    Then within "30s" node "node-2" reports no scheduled work on "{{owner}}"
    And within "30s" node "node-2" eventually reports scheduled "deduplicator" "remembered" owner equals placeholder "replica"
    And within "30s" node "node-2" eventually reports scheduled "deduplicator" "remembered" taken over from "{{owner}}" without resetting
    When entity swaps in domain "{{domain}}" on node "{{replica}}" stop failing
    And runtime installation on node "{{replica}}" is released
    When these Plexus commands are executed on node "{{replica}}"
      """
      CREATE SUBSCRIPTION after_loss TO result;
      """
    And http payloads are posted in order to node "{{replica}}" with host "lagging-dedup-{{test_id}}.example.com" path "/visits"
      """
      {"tenant":"acme","visitor":1,"sequence":3}
      {"tenant":"beta","visitor":1,"sequence":4}
      {"tenant":"acme","visitor":2,"sequence":5}
      {"tenant":"beta","visitor":2,"sequence":6}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "sequence":5
      key={"tenant":"beta"} | "sequence":6
      """
    And the relay subscription does not receive a payload within "2s"
