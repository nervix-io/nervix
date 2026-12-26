Feature: Relays and materialized state follow the parametrizer partition

  The parametrizer partition alone decides which branches exist. A relay owner and a materialized
  relay keep no list, TTL or limit of their own: when the partition removes a branch, the branch
  disappears from the relay and from the relay's remembered values in the same decision as from the
  processors. Here the deduplicator's input refreshes a branch in the partition without reaching the
  materialized relay, so the relay's own view of which branch is least recently used would differ
  from the partition's.

  # With PARTITIONS 2, the tenants eta, theta and lambda land in partition 0, and acme in partition
  # 1, as relay_partitions.feature and branch_limit_shares.feature document.

  @relay_branch_following
  Scenario Outline: A relay and its materialized state remove the branch the partition evicts on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification ( tenant STRING, user_id I64, source STRING );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        tenant string, user_id integer, source string
      );
      CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 2 EVICT LRU;
      CREATE RELAY tenant_state SCHEMA notification PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY incoming_notifications SCHEMA notification PARAMETRIZED BY by_tenant;
      CREATE RELAY enriched_notifications SCHEMA notification PARAMETRIZED BY by_tenant;
      CREATE VHOST edge following-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT state_ingress ON edge PATH '/state';
      CREATE HTTP ENDPOINT ingress ON edge PATH '/ingest';
      CREATE HTTP ENDPOINT INGESTOR state_notifications
        FROM state_ingress MODE ACK MAX 1 ACK TIMEOUT 30s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING notification_codec
        TO tenant_state INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR http_notifications
        FROM ingress MODE ACK MAX 1 ACK TIMEOUT 30s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING notification_codec
        TO incoming_notifications INHERIT ALL PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA enrich_notifications_key (user_id I64);
      CREATE DEDUPLICATOR enrich_notifications
        FROM incoming_notifications
        DEDUPLICATE ON SCHEMA enrich_notifications_key INHERIT user_id
        MAX TIME 10m
        PARAMETRIZED BY by_tenant
        USING MATERIALIZED STATE tenant_state REQUIRED WAIT
        TO enriched_notifications
          INHERIT ALL
          SET source = relay_state.tenant_state.source
          FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION enriched_notifications_subscription TO enriched_notifications;
      START;
      """
    When http payload is acknowledged within "60s" by node "node-1" with host "following-{{test_id}}.example.com" path "/state"
      """
      {"tenant":"acme","user_id":1,"source":"acme-first"}
      """
    And http payload is acknowledged within "60s" by node "node-1" with host "following-{{test_id}}.example.com" path "/state"
      """
      {"tenant":"beta","user_id":2,"source":"beta-first"}
      """
    Then within "30s" node "<reader>" eventually reports describe relay as "exists"
      """
      DESCRIBE RELAY tenant_state WHERE (tenant = 'acme');
      """
    And within "30s" node "<reader>" eventually reports describe relay as "exists"
      """
      DESCRIBE RELAY tenant_state WHERE (tenant = 'beta');
      """
    # The deduplicator's input refreshes beta and then acme in the partition. Neither record reaches
    # tenant_state, whose own order of writes still names acme as its oldest branch.
    When http payload is acknowledged within "60s" by node "node-1" with host "following-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"beta","user_id":20,"source":"input"}
      """
    Then within "30s" the relay subscription receives a payload
      """
      {"source":"beta-first","tenant":"beta","user_id":20}
      """
    When http payload is acknowledged within "60s" by node "node-1" with host "following-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"acme","user_id":10,"source":"input"}
      """
    Then within "30s" the relay subscription receives a payload
      """
      {"source":"acme-first","tenant":"acme","user_id":10}
      """
    # gamma needs a place: the partition evicts beta, its least recently used branch, and the relay
    # and its remembered value follow that one decision.
    When http payload is acknowledged within "60s" by node "node-1" with host "following-{{test_id}}.example.com" path "/state"
      """
      {"tenant":"gamma","user_id":3,"source":"gamma-first"}
      """
    Then within "30s" node "<reader>" eventually reports describe relay as "not exists"
      """
      DESCRIBE RELAY tenant_state WHERE (tenant = 'beta');
      """
    And within "30s" node "<reader>" eventually reports describe relay as "exists"
      """
      DESCRIBE RELAY tenant_state WHERE (tenant = 'acme');
      """
    And within "30s" node "<reader>" eventually reports describe relay as "exists"
      """
      DESCRIBE RELAY tenant_state WHERE (tenant = 'gamma');
      """
    And within "30s" every node reports the same materialized records for relay "tenant_state" with these rows
      """
      {"branch":{"tenant":"acme"},"fields":{"source":"acme-first","tenant":"acme","user_id":1}}
      {"branch":{"tenant":"gamma"},"fields":{"source":"gamma-first","tenant":"gamma","user_id":3}}
      """
    # acme kept its remembered value, so its next input is enriched from it at once.
    When http payload is acknowledged within "60s" by node "node-1" with host "following-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"acme","user_id":11,"source":"input"}
      """
    Then within "30s" the relay subscription receives a payload
      """
      {"source":"acme-first","tenant":"acme","user_id":11}
      """

    Examples:
      | cluster_size | reader |
      | 1            | node-1 |
      | 3            | node-3 |

  @relay_branch_following
  Scenario Outline: Only the full partition's branch leaves a relay and its materialized state on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification ( tenant STRING, user_id I64, source STRING );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        tenant string, user_id integer, source string
      );
      CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant
        SCHEMA tenant_branch TTL 5m PARTITIONS 2 MAX BRANCHES 4 EVICT LRU;
      CREATE RELAY tenant_state SCHEMA notification PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY incoming_notifications SCHEMA notification PARAMETRIZED BY by_tenant;
      CREATE RELAY enriched_notifications SCHEMA notification PARAMETRIZED BY by_tenant;
      CREATE VHOST edge partitions-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT state_ingress ON edge PATH '/state';
      CREATE HTTP ENDPOINT ingress ON edge PATH '/ingest';
      CREATE HTTP ENDPOINT INGESTOR state_notifications
        FROM state_ingress MODE ACK MAX 1 ACK TIMEOUT 30s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING notification_codec
        TO tenant_state INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR http_notifications
        FROM ingress MODE ACK MAX 1 ACK TIMEOUT 30s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING notification_codec
        TO incoming_notifications INHERIT ALL PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA enrich_notifications_key (user_id I64);
      CREATE DEDUPLICATOR enrich_notifications
        FROM incoming_notifications
        DEDUPLICATE ON SCHEMA enrich_notifications_key INHERIT user_id
        MAX TIME 10m
        PARAMETRIZED BY by_tenant
        USING MATERIALIZED STATE tenant_state REQUIRED WAIT
        TO enriched_notifications
          INHERIT ALL
          SET source = relay_state.tenant_state.source
          FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION enriched_notifications_subscription TO enriched_notifications;
      START;
      """
    Then within "30s" DESCRIBE PARAMETRIZER "by_tenant" on node "<reader>" contains
      """
      max branches: 4
      partition shares: 2 in partitions 0-1
      """
    # Partition 0 holds two busy branches, eta and theta, and partition 1 holds acme.
    When http payload is acknowledged within "60s" by node "node-1" with host "partitions-{{test_id}}.example.com" path "/state"
      """
      {"tenant":"eta","user_id":1,"source":"eta-first"}
      """
    And http payload is acknowledged within "60s" by node "node-1" with host "partitions-{{test_id}}.example.com" path "/state"
      """
      {"tenant":"theta","user_id":2,"source":"theta-first"}
      """
    And http payload is acknowledged within "60s" by node "node-1" with host "partitions-{{test_id}}.example.com" path "/state"
      """
      {"tenant":"acme","user_id":3,"source":"acme-first"}
      """
    # The deduplicator's input refreshes eta in partition 0 without reaching tenant_state.
    And http payload is acknowledged within "60s" by node "node-1" with host "partitions-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"eta","user_id":10,"source":"input"}
      """
    Then within "30s" the relay subscription receives a payload
      """
      {"source":"eta-first","tenant":"eta","user_id":10}
      """
    # lambda is a new key of partition 0, which is full: it evicts theta, its least recently used
    # branch. Partition 1's acme is neither counted nor touched.
    When http payload is acknowledged within "60s" by node "node-1" with host "partitions-{{test_id}}.example.com" path "/state"
      """
      {"tenant":"lambda","user_id":4,"source":"lambda-first"}
      """
    Then within "30s" node "<reader>" eventually reports describe relay as "not exists"
      """
      DESCRIBE RELAY tenant_state WHERE (tenant = 'theta');
      """
    And within "30s" node "<reader>" eventually reports describe relay as "exists"
      """
      DESCRIBE RELAY tenant_state WHERE (tenant = 'eta');
      """
    And within "30s" node "<reader>" eventually reports describe relay as "exists"
      """
      DESCRIBE RELAY tenant_state WHERE (tenant = 'lambda');
      """
    And within "30s" node "<reader>" eventually reports describe relay as "exists"
      """
      DESCRIBE RELAY tenant_state WHERE (tenant = 'acme');
      """
    And within "30s" every node reports the same materialized records for relay "tenant_state" with these rows
      """
      {"branch":{"tenant":"eta"},"fields":{"source":"eta-first","tenant":"eta","user_id":1}}
      {"branch":{"tenant":"lambda"},"fields":{"source":"lambda-first","tenant":"lambda","user_id":4}}
      {"branch":{"tenant":"acme"},"fields":{"source":"acme-first","tenant":"acme","user_id":3}}
      """
    And cluster observability metric "nervix_branch_evictions_total" with labels eventually totals 1
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      reason="lru"
      """

    Examples:
      | cluster_size | reader |
      | 1            | node-1 |
      | 3            | node-3 |

  @relay_branch_following
  Scenario Outline: A living branch keeps its relay's remembered value past the relay's last row, and its expiry removes both at once on <cluster_size> nodes
    Given branch expiration scan interval is configured as "100ms"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification ( tenant STRING, user_id I64, source STRING );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        tenant string, user_id integer, source string
      );
      CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 10s MAX BRANCHES 8 EVICT LRU;
      CREATE RELAY tenant_state SCHEMA notification PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY incoming_notifications SCHEMA notification PARAMETRIZED BY by_tenant;
      CREATE RELAY enriched_notifications SCHEMA notification PARAMETRIZED BY by_tenant;
      CREATE VHOST edge expiry-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT state_ingress ON edge PATH '/state';
      CREATE HTTP ENDPOINT ingress ON edge PATH '/ingest';
      CREATE HTTP ENDPOINT INGESTOR state_notifications
        FROM state_ingress MODE ACK MAX 1 ACK TIMEOUT 30s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING notification_codec
        TO tenant_state INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR http_notifications
        FROM ingress MODE ACK MAX 1 ACK TIMEOUT 30s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING notification_codec
        TO incoming_notifications INHERIT ALL PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA enrich_notifications_key (user_id I64);
      CREATE DEDUPLICATOR enrich_notifications
        FROM incoming_notifications
        DEDUPLICATE ON SCHEMA enrich_notifications_key INHERIT user_id
        MAX TIME 10m
        PARAMETRIZED BY by_tenant
        USING MATERIALIZED STATE tenant_state DEFAULT { tenant = "none", user_id = 0, source = "none" }
        TO enriched_notifications
          INHERIT ALL
          SET source = relay_state.tenant_state.source
          FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION enriched_notifications_subscription TO enriched_notifications;
      START;
      """
    When http payload is acknowledged within "60s" by node "node-1" with host "expiry-{{test_id}}.example.com" path "/state"
      """
      {"tenant":"acme","user_id":1,"source":"acme-first"}
      """
    # The acknowledgement does not cover the remembered value: the relay stores it on its own, and
    # an input that arrives before it reads the default.
    Then within "30s" node "<reader>" eventually reports materialized state for relay "tenant_state" containing
      """
      {"branch":{"tenant":"acme"},"fields":{"tenant":"acme","user_id":1,"source":"acme-first"}}
      """
    When http payload is acknowledged within "60s" by node "node-1" with host "expiry-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"acme","user_id":10,"source":"input"}
      """
    Then within "30s" the relay subscription receives a payload
      """
      {"source":"acme-first","tenant":"acme","user_id":10}
      """
    # acme's input keeps arriving more often than its TTL, so the partition keeps the branch alive
    # past the TTL counted from the materialized relay's last row, which the relay therefore keeps.
    # Every user_id is new, so the deduplicator lets each record through.
    When physical time passes for "2s"
    And http payload is acknowledged within "60s" by node "node-1" with host "expiry-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"acme","user_id":11,"source":"input"}
      """
    And physical time passes for "2s"
    And http payload is acknowledged within "60s" by node "node-1" with host "expiry-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"acme","user_id":12,"source":"input"}
      """
    And physical time passes for "2s"
    And http payload is acknowledged within "60s" by node "node-1" with host "expiry-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"acme","user_id":13,"source":"input"}
      """
    And physical time passes for "2s"
    And http payload is acknowledged within "60s" by node "node-1" with host "expiry-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"acme","user_id":14,"source":"input"}
      """
    And physical time passes for "2s"
    And http payload is acknowledged within "60s" by node "node-1" with host "expiry-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"acme","user_id":15,"source":"input"}
      """
    And physical time passes for "2s"
    And http payload is acknowledged within "60s" by node "node-1" with host "expiry-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"acme","user_id":16,"source":"input"}
      """
    Then within "30s" the relay subscription receives a payload
      """
      {"source":"acme-first","tenant":"acme","user_id":16}
      """
    And within "30s" node "<reader>" eventually reports describe relay as "exists"
      """
      DESCRIBE RELAY tenant_state WHERE (tenant = 'acme');
      """
    # No further input arrives for acme: once its TTL passes, the partition removes the branch, and
    # the relays' parts and the remembered value go with that one decision.
    And within "30s" node "<reader>" eventually reports describe relay as "not exists"
      """
      DESCRIBE RELAY tenant_state WHERE (tenant = 'acme');
      """
    And within "30s" node "<reader>" eventually reports describe relay as "not exists"
      """
      DESCRIBE RELAY incoming_notifications WHERE (tenant = 'acme');
      """
    # The next record of acme starts a new branch, which reads the default.
    When http payload is acknowledged within "60s" by node "node-1" with host "expiry-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"acme","user_id":20,"source":"input"}
      """
    Then within "30s" the relay subscription receives a payload
      """
      {"source":"none","tenant":"acme","user_id":20}
      """

    Examples:
      | cluster_size | reader |
      | 1            | node-1 |
      | 3            | node-3 |
