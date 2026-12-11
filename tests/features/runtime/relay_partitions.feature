Feature: Relay partitions
  A parametrizer declared with `PARTITIONS n` splits the keys of every relay it parametrizes into n
  partitions, partition = the key fingerprint's seed mod n, and every partition has its own owner.
  The keys below are chosen by partition. With PARTITIONS 4: eta and theta land in partition 0,
  beta and gamma in 1, lambda and rho in 2, acme and delta in 3. With PARTITIONS 2: eta, theta,
  lambda and rho land in partition 0, and acme, beta, gamma and delta in 1.

  Scenario Outline: A parametrizer requires a positive maximum on every partition
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA tenant_branch ( tenant STRING );
      """
    And these Plexus commands fail with "MAX BRANCHES must be greater than 0"
      """
      CREATE PARAMETRIZER zero_limit SCHEMA tenant_branch TTL 5m PARTITIONS 2 MAX BRANCHES 0 EVICT LRU;
      """
    And these Plexus commands fail with "MAX BRANCHES"
      """
      CREATE PARAMETRIZER missing_limit SCHEMA tenant_branch TTL 5m PARTITIONS 2;
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A parametrizer declares its partition count and SHOW CREATE PARAMETRIZER renders every count but the default
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA tenant_branch ( tenant STRING );

      CREATE PARAMETRIZER by_tenant
        SCHEMA tenant_branch TTL 5m PARTITIONS 4 MAX BRANCHES 100 EVICT LRU;

      CREATE PARAMETRIZER by_tenant_single
        SCHEMA tenant_branch TTL 5m PARTITIONS 1 MAX BRANCHES 1024 EVICT LRU;

      CREATE PARAMETRIZER by_tenant_default
        SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      """
    And these Plexus commands are executed on node "<reader>"
      """
      SHOW CREATE PARAMETRIZER by_tenant;
      """
    Then the last command output contains
      """
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m PARTITIONS 4 MAX BRANCHES 100 EVICT LRU;
      """
    When these Plexus commands are executed on node "<reader>"
      """
      SHOW CREATE PARAMETRIZER by_tenant_single;
      """
    Then the last command output contains
      """
      CREATE PARAMETRIZER by_tenant_single SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      """
    When these Plexus commands are executed on node "<reader>"
      """
      SHOW CREATE PARAMETRIZER by_tenant_default;
      """
    Then the last command output contains
      """
      CREATE PARAMETRIZER by_tenant_default SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      """
    When the cluster is restarted
    And these Plexus commands are executed on node "<reader>"
      """
      SHOW CREATE PARAMETRIZER by_tenant;
      """
    Then the last command output contains
      """
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m PARTITIONS 4 MAX BRANCHES 100 EVICT LRU;
      """

    Examples:
      | cluster_size | reader |
      | 1            | node-1 |
      | 3            | node-2 |

  Scenario Outline: A partitioned relay delivers every partition to one subscription and keeps each key's order to one emitter
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    And ZeroMQ emission endpoint "{{zeromq_emit_addr}}" is observed
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification (
        tenant STRING,
        seq I64
      );

      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        tenant string,
        seq integer
      );

      CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;

      CREATE SCHEMA tenant_branch ( tenant STRING );

      CREATE PARAMETRIZER by_tenant
        SCHEMA tenant_branch TTL 5m PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;

      CREATE RELAY notifications
        SCHEMA notification
        PARAMETRIZED BY by_tenant;

      CREATE ZEROMQ CLIENT partitioned_out
        CONFIG {
          'addr' = '{{zeromq_emit_addr}}',
          'bind' = 'false',
          'max_message_size' = '16777216'
        };

      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/ingest';

      CREATE HTTP ENDPOINT INGESTOR http_notifications
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;

      CREATE ZEROMQ PUSH EMITTER partitioned_notifications_out
        FROM notifications TO partitioned_out MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s
        ENCODE USING notification_codec
        INHERIT ALL
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;

      START;
      """
    And these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION partitioned_subscription TO notifications;
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"eta","seq":1}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"acme","seq":1}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"beta","seq":1}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"lambda","seq":1}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"eta","seq":2}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"acme","seq":2}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"beta","seq":2}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"lambda","seq":2}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"eta","seq":3}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"acme","seq":3}
      """
    Then within "30s" the relay subscription receives payloads keeping the order of each key
      """
      "tenant":"eta" | "seq":1
      "tenant":"eta" | "seq":2
      "tenant":"eta" | "seq":3
      "tenant":"acme" | "seq":1
      "tenant":"acme" | "seq":2
      "tenant":"acme" | "seq":3
      "tenant":"beta" | "seq":1
      "tenant":"beta" | "seq":2
      "tenant":"lambda" | "seq":1
      "tenant":"lambda" | "seq":2
      """
    And within "30s" the observed broker receives payloads keeping the order of each key
      """
      "tenant":"eta" | "seq":1
      "tenant":"eta" | "seq":2
      "tenant":"eta" | "seq":3
      "tenant":"acme" | "seq":1
      "tenant":"acme" | "seq":2
      "tenant":"acme" | "seq":3
      "tenant":"beta" | "seq":1
      "tenant":"beta" | "seq":2
      "tenant":"lambda" | "seq":1
      "tenant":"lambda" | "seq":2
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A parametrizer's relay partitions are scheduled as units spread over the cluster and DESCRIBE RELAY lists each owner
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification ( tenant STRING, seq I64 );
      CREATE SCHEMA tenant_branch ( tenant STRING );

      CREATE PARAMETRIZER by_tenant
        SCHEMA tenant_branch TTL 5m PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;

      CREATE RELAY notifications
        SCHEMA notification
        PARAMETRIZED BY by_tenant
        CAPACITY 3;

      START;
      """
    And these Plexus commands are executed through the client on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status lists 4 partitions of relay "notifications"
    And the last cluster status places the partitions of relay "notifications" on at least <owners> distinct owners
    And the owner of every partition of relay "notifications" in the last cluster status is saved with placeholder prefix "relay_owner"
    When these Plexus commands are executed on node "<reader>"
      """
      DESCRIBE RELAY notifications;
      """
    Then the last command output contains
      """
      partitions: 4
      partition 0: owner={{relay_owner_0}} replicas=-
      partition 1: owner={{relay_owner_1}} replicas=-
      partition 2: owner={{relay_owner_2}} replicas=-
      partition 3: owner={{relay_owner_3}} replicas=-
      """
    And the last command output contains
      """
      capacity: 3
      """
    When these Plexus commands are executed through the client on the leader node
      """
      RELOCATE RELAY notifications ONTO NODE node-1 IGNORE PREFERENCES;
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status lists 4 partitions of relay "notifications"
    When these Plexus commands are executed on node "<reader>"
      """
      DESCRIBE RELAY notifications;
      """
    Then the last command output contains
      """
      partition 0: owner=node-1 replicas=-
      partition 1: owner=node-1 replicas=-
      partition 2: owner=node-1 replicas=-
      partition 3: owner=node-1 replicas=-
      """

    Examples:
      | cluster_size | owners | reader |
      | 1            | 1      | node-1 |
      | 3            | 2      | node-3 |

  Scenario Outline: A materialized relay keeps each key's latest record in its partition and a generator reads every partition
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification ( tenant STRING, seq I64 );

      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        tenant string,
        seq integer
      );

      CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;

      CREATE SCHEMA tenant_branch ( tenant STRING );

      CREATE PARAMETRIZER by_tenant
        SCHEMA tenant_branch TTL 5m PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;

      CREATE RELAY notifications
        SCHEMA notification
        PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;

      CREATE RELAY generated_notifications
        SCHEMA notification
        PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;

      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/ingest';

      CREATE HTTP ENDPOINT INGESTOR http_notifications
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TIMESTAMP NOW
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;

      CREATE GENERATOR synth_notifications
        USING MATERIALIZED STATE notifications
        EACH 100ms
        PARAMETRIZED BY by_tenant
        TO generated_notifications
          SET tenant = relay_state.notifications.tenant,
              seq = relay_state.notifications.seq
          FLUSH IMMEDIATE;

      START;
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"eta","seq":1}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"beta","seq":1}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"lambda","seq":1}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"acme","seq":1}
      """
    Then within "30s" node "<reader>" eventually reports materialized state for relay "notifications" containing
      """
      {"branch":{"tenant":"eta"},"fields":{"seq":1,"tenant":"eta"}}
      """
    And within "30s" node "<reader>" eventually reports materialized state for relay "notifications" containing
      """
      {"branch":{"tenant":"beta"},"fields":{"seq":1,"tenant":"beta"}}
      """
    And within "30s" node "<reader>" eventually reports materialized state for relay "notifications" containing
      """
      {"branch":{"tenant":"lambda"},"fields":{"seq":1,"tenant":"lambda"}}
      """
    And within "30s" node "<reader>" eventually reports materialized state for relay "notifications" containing
      """
      {"branch":{"tenant":"acme"},"fields":{"seq":1,"tenant":"acme"}}
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"eta","seq":2}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"acme","seq":2}
      """
    Then within "30s" node "<reader>" eventually reports materialized state for relay "notifications" containing
      """
      {"branch":{"tenant":"eta"},"fields":{"seq":2,"tenant":"eta"}}
      """
    And within "30s" node "<reader>" eventually reports materialized state for relay "notifications" containing
      """
      {"branch":{"tenant":"acme"},"fields":{"seq":2,"tenant":"acme"}}
      """
    And within "30s" node "<reader>" eventually reports materialized state for relay "notifications" containing
      """
      {"branch":{"tenant":"beta"},"fields":{"seq":1,"tenant":"beta"}}
      """
    And within "30s" node "<reader>" eventually reports materialized state for relay "generated_notifications" containing
      """
      {"branch":{"tenant":"eta"},"fields":{"seq":2,"tenant":"eta"}}
      """
    And within "30s" node "<reader>" eventually reports materialized state for relay "generated_notifications" containing
      """
      {"branch":{"tenant":"beta"},"fields":{"seq":1,"tenant":"beta"}}
      """
    And within "30s" node "<reader>" eventually reports materialized state for relay "generated_notifications" containing
      """
      {"branch":{"tenant":"lambda"},"fields":{"seq":1,"tenant":"lambda"}}
      """
    And within "30s" node "<reader>" eventually reports materialized state for relay "generated_notifications" containing
      """
      {"branch":{"tenant":"acme"},"fields":{"seq":2,"tenant":"acme"}}
      """

    Examples:
      | cluster_size | replica_count | reader |
      | 1            | 0             | node-1 |
      | 3            | 0             | node-2 |
      | 3            | 1             | node-3 |

  Scenario Outline: DESCRIBE RELAY WHERE is answered by the owner of the key's partition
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

      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        tenant string,
        seq integer
      );

      CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;

      CREATE SCHEMA tenant_branch ( tenant STRING );

      CREATE PARAMETRIZER by_tenant
        SCHEMA tenant_branch TTL 5m PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;

      CREATE RELAY notifications
        SCHEMA notification
        PARAMETRIZED BY by_tenant;

      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/ingest';

      CREATE HTTP ENDPOINT INGESTOR http_notifications
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;

      START;
      """
    And these Plexus commands are executed through the client on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    And the owner of every partition of relay "notifications" in the last cluster status is saved with placeholder prefix "relay_owner"
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"eta","seq":1}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"acme","seq":1}
      """
    Then within "30s" node "<reader>" eventually reports describe relay as "exists"
      """
      DESCRIBE RELAY notifications WHERE (tenant = 'eta');
      """
    And within "30s" node "<reader>" eventually reports describe relay as "exists"
      """
      DESCRIBE RELAY notifications WHERE (tenant = 'acme');
      """
    And within "30s" node "<reader>" eventually reports describe relay as "not exists"
      """
      DESCRIBE RELAY notifications WHERE (tenant = 'theta');
      """
    When these Plexus commands are executed on node "<reader>"
      """
      DESCRIBE RELAY notifications WHERE (tenant = 'eta');
      """
    Then the last command output contains
      """
      exists
      partition: 0
      """
    And the last command output owner equals placeholder "relay_owner_0"
    When these Plexus commands are executed on node "<reader>"
      """
      DESCRIBE RELAY notifications WHERE (tenant = 'acme');
      """
    Then the last command output contains
      """
      exists
      partition: 3
      """
    And the last command output owner equals placeholder "relay_owner_3"

    Examples:
      | cluster_size | reader |
      | 1            | node-1 |
      | 3            | node-2 |

  Scenario Outline: MAX BRANCHES EVICT LRU and the branch TTL are enforced by each partition owner on its own keys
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

      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        tenant string,
        seq integer
      );

      CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;

      CREATE SCHEMA tenant_branch ( tenant STRING );

      CREATE PARAMETRIZER by_tenant
        SCHEMA tenant_branch TTL 5m PARTITIONS 2 MAX BRANCHES 2 EVICT LRU;

      CREATE PARAMETRIZER by_tenant_short
        SCHEMA tenant_branch TTL 3s PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;

      CREATE RELAY notifications
        SCHEMA notification
        PARAMETRIZED BY by_tenant;

      CREATE RELAY short_lived
        SCHEMA notification
        PARAMETRIZED BY by_tenant_short;

      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/ingest';
      CREATE HTTP ENDPOINT short_ingress ON edge PATH '/short';

      CREATE HTTP ENDPOINT INGESTOR http_notifications
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;

      CREATE HTTP ENDPOINT INGESTOR http_short_lived
        FROM short_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO short_lived
        INHERIT ALL
        PARAMETRIZED BY by_tenant_short
        SET tenant = message.tenant
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;

      START;
      """
    Then within "30s" DESCRIBE PARAMETRIZER "by_tenant" on node "<reader>" contains
      """
      max branches: 2
      partition shares: 1 in partitions 0-1
      """
    And node "node-1" observability metric "nervix_branches" with labels eventually equals 0
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      physical_node_id="node-1"
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"eta","seq":1}
      """
    Then node "node-1" observability metric "nervix_branches" with labels eventually equals 1
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      physical_node_id="node-1"
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"acme","seq":1}
      """
    Then within "30s" node "<reader>" eventually reports describe relay as "exists"
      """
      DESCRIBE RELAY notifications WHERE (tenant = 'eta');
      """
    And within "30s" node "<reader>" eventually reports describe relay as "exists"
      """
      DESCRIBE RELAY notifications WHERE (tenant = 'acme');
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"theta","seq":2}
      """
    Then within "30s" node "<reader>" eventually reports describe relay as "exists"
      """
      DESCRIBE RELAY notifications WHERE (tenant = 'theta');
      """
    And within "30s" node "<reader>" eventually reports describe relay as "not exists"
      """
      DESCRIBE RELAY notifications WHERE (tenant = 'eta');
      """
    And within "30s" node "<reader>" eventually reports describe relay as "exists"
      """
      DESCRIBE RELAY notifications WHERE (tenant = 'acme');
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"beta","seq":3}
      """
    Then within "30s" node "<reader>" eventually reports describe relay as "exists"
      """
      DESCRIBE RELAY notifications WHERE (tenant = 'beta');
      """
    And within "30s" node "<reader>" eventually reports describe relay as "not exists"
      """
      DESCRIBE RELAY notifications WHERE (tenant = 'acme');
      """
    And within "30s" node "<reader>" eventually reports describe relay as "exists"
      """
      DESCRIBE RELAY notifications WHERE (tenant = 'theta');
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/short"
      """
      {"tenant":"eta","seq":4}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/short"
      """
      {"tenant":"acme","seq":4}
      """
    Then within "60s" node "<reader>" eventually reports describe relay as "not exists"
      """
      DESCRIBE RELAY short_lived WHERE (tenant = 'eta');
      """
    And within "60s" node "<reader>" eventually reports describe relay as "not exists"
      """
      DESCRIBE RELAY short_lived WHERE (tenant = 'acme');
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/short"
      """
      {"tenant":"acme","seq":5}
      """
    Then within "30s" node "<reader>" eventually reports describe relay as "exists"
      """
      DESCRIBE RELAY short_lived WHERE (tenant = 'acme');
      """

    Examples:
      | cluster_size | reader |
      | 1            | node-1 |
      | 3            | node-3 |

  Scenario Outline: CAPACITY backpressure holds one partition back while another partition keeps flowing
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

      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        tenant string,
        seq integer
      );

      CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;

      CREATE SCHEMA tenant_branch ( tenant STRING );

      CREATE PARAMETRIZER by_tenant
        SCHEMA tenant_branch TTL 5m PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;

      CREATE RELAY notifications
        SCHEMA notification
        PARAMETRIZED BY by_tenant
        CAPACITY 1;

      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT held_ingress ON edge PATH '/held';
      CREATE HTTP ENDPOINT flowing_ingress ON edge PATH '/flowing';

      CREATE HTTP ENDPOINT INGESTOR http_held
        FROM held_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;

      CREATE HTTP ENDPOINT INGESTOR http_flowing
        FROM flowing_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;

      START;
      """
    And these Plexus commands are executed through the client on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    And the owner of every partition of relay "notifications" in the last cluster status is saved with placeholder prefix "relay_owner"
    And these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION capacity_subscription TO notifications;
      """
    And relay owner fan-out of partition 0 of relay "notifications" in domain "{{domain}}" is paused before dispatch
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/held"
      """
      {"tenant":"eta","seq":1}
      """
    Then the relay owner fan-out pause of partition 0 of relay "notifications" in domain "{{domain}}" is reached
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/held"
      """
      {"tenant":"eta","seq":2}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/held"
      """
      {"tenant":"eta","seq":3}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/flowing"
      """
      {"tenant":"acme","seq":1}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/flowing"
      """
      {"tenant":"acme","seq":2}
      """
    Then within "30s" the relay subscription receives payloads keeping the order of each key
      """
      "tenant":"acme" | "seq":1
      "tenant":"acme" | "seq":2
      """
    And node "{{relay_owner_1}}" observability metric "nervix_messages_total" with labels eventually equals 2
      """
      target_kind="RELAY"
      target="notifications"
      direction="received"
      relay="notifications"
      partition="1"
      """
    When the relay owner fan-out pause of partition 0 of relay "notifications" in domain "{{domain}}" is released
    Then within "30s" the relay subscription receives payloads keeping the order of each key
      """
      "tenant":"eta" | "seq":1
      "tenant":"eta" | "seq":2
      "tenant":"eta" | "seq":3
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: ALTER PARAMETRIZER SET PARTITIONS changes the count of a stopped domain's parametrizer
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

      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        tenant string,
        seq integer
      );

      CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;

      CREATE SCHEMA tenant_branch ( tenant STRING );

      CREATE PARAMETRIZER by_tenant
        SCHEMA tenant_branch TTL 5m PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;

      CREATE RELAY notifications
        SCHEMA notification
        PARAMETRIZED BY by_tenant;

      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/ingest';

      CREATE HTTP ENDPOINT INGESTOR http_notifications
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;

      START;
      """
    When these Plexus commands are executed on the leader node
      """
      STOP;
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 2;
      START;
      """
    And these Plexus commands are executed on node "<reader>"
      """
      SHOW CREATE PARAMETRIZER by_tenant;
      """
    Then the last command output contains
      """
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      """
    When these Plexus commands are executed through the client on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status lists 2 partitions of relay "notifications"
    When these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION altered_subscription TO notifications;
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"eta","seq":1}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"acme","seq":1}
      """
    Then within "30s" the relay subscription receives payloads keeping the order of each key
      """
      "tenant":"eta" | "seq":1
      "tenant":"acme" | "seq":1
      """
    When these Plexus commands are executed on the leader node
      """
      STOP;
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 1;
      START;
      """
    And these Plexus commands are executed on node "<reader>"
      """
      SHOW CREATE PARAMETRIZER by_tenant;
      """
    Then the last command output contains
      """
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      """

    Examples:
      | cluster_size | reader |
      | 1            | node-1 |
      | 3            | node-2 |

  Scenario: DRAIN NODE moves each partition the node owns through a gated handoff and every partition keeps delivering
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification ( tenant STRING, seq I64 );

      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        tenant string,
        seq integer
      );

      CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;

      CREATE SCHEMA tenant_branch ( tenant STRING );

      CREATE PARAMETRIZER by_tenant
        SCHEMA tenant_branch TTL 5m PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;

      CREATE RELAY notifications
        SCHEMA notification
        PARAMETRIZED BY by_tenant;

      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/ingest';

      CREATE HTTP ENDPOINT INGESTOR http_notifications
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;

      START;
      """
    Then the current leader node is saved as placeholder "leader"
    When these Plexus commands are executed through the client on node "{{leader}}"
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status places the partitions of relay "notifications" on at least 2 distinct owners
    And a node other than placeholder "leader" that owns a partition of relay "notifications" in the last cluster status is saved as placeholder "drained_owner"
    When these Plexus commands are executed on node "{{leader}}"
      """
      DRAIN NODE {{drained_owner}};
      """
    Then the last command output contains
      """
      drained node '{{drained_owner}}'
      """
    And within "90s" node "{{leader}}" eventually reports no partition of relay "notifications" owned by node "{{drained_owner}}"
    When these Plexus commands are executed on node "{{leader}}"
      """
      CREATE SUBSCRIPTION drained_subscription TO notifications;
      """
    And http payload is posted to node "{{leader}}" with host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"eta","seq":1}
      """
    And http payload is posted to node "{{leader}}" with host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"beta","seq":1}
      """
    And http payload is posted to node "{{leader}}" with host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"lambda","seq":1}
      """
    And http payload is posted to node "{{leader}}" with host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"acme","seq":1}
      """
    Then within "30s" the relay subscription receives payloads keeping the order of each key
      """
      "tenant":"eta" | "seq":1
      "tenant":"beta" | "seq":1
      "tenant":"lambda" | "seq":1
      "tenant":"acme" | "seq":1
      """
