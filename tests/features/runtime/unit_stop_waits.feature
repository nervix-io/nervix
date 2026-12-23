@unit_stop_waits
Feature: A stop waits for every part of the graph it ends, however long that part takes
  When Nervix stops a part of a running graph, such as a processor's branch or a relay's task, the
  part finishes the work in its hands and ends, however long that takes: no part has a time limit
  of its own. Only the whole operation has one, set by whoever started it, and an enforced stop
  ends every part at once and lists what it cut.

  The deduplicators below publish what they remember only as their branches stop, because their
  snapshot interval is an hour: a branch that its stop cut short would forget every id it passed.

  @unit_stop_waits_stop_then_start
  Scenario Outline: A STOP waits for deduplicator branches that take ten seconds to finish, so START remembers every id on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "1h"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA reading ( tenant STRING, id STRING, value I64 );
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT ( tenant string, id string, value integer );
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE RELAY unique_readings SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE VHOST edge slow-stop-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TO readings INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA unique_ids_key (id STRING);
      CREATE DEDUPLICATOR unique_ids
        FROM readings
        DEDUPLICATE ON SCHEMA unique_ids_key INHERIT id
        MAX TIME 1h
        PARAMETRIZED BY by_tenant
        TO unique_readings INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    # A stopping domain's clock ends its branches on their own a moment before its teardown stops
    # them, so a branch that took only a little longer than two seconds could still finish inside
    # a two-second limit; this one takes ten.
    And every branch of deduplicator "unique_ids" takes "10s" to finish its stop
    And http payload is posted to node "node-1" with host "slow-stop-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","id":"a1","value":10}
      """
    And http payload is posted to node "node-1" with host "slow-stop-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"globex","id":"g1","value":100}
      """
    And http payload is posted to node "node-1" with host "slow-stop-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","id":"a2","value":20}
      """
    And http payload is posted to node "node-1" with host "slow-stop-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"globex","id":"g2","value":200}
      """
    And these Plexus commands are executed on the leader node
      """
      STOP;
      """
    Then the last command output contains
      """
      stopped domain '{{domain}}': every message in motion finished
      """
    When these Plexus commands are executed on the leader node
      """
      START;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION recovered_readings TO unique_readings;
      """
    # Each branch sees an id it passed before the stop ahead of a new one: a branch that forgot
    # what it remembered would pass the repeated id again, ahead of the new one.
    And http payload is posted to node "node-1" with host "slow-stop-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","id":"a1","value":10}
      """
    And http payload is posted to node "node-1" with host "slow-stop-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"globex","id":"g2","value":200}
      """
    And http payload is posted to node "node-1" with host "slow-stop-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","id":"a3","value":30}
      """
    And http payload is posted to node "node-1" with host "slow-stop-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"globex","id":"g3","value":300}
      """
    Then within "90s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "id":"a3"
      key={"tenant":"globex"} | "id":"g3"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @unit_stop_waits_rebuild
  Scenario Outline: A change that rebuilds the domain waits for deduplicator branches that take longer than two seconds to finish, so the rebuilt domain remembers every id on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "1h"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA reading ( tenant STRING, id STRING, value I64 );
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT ( tenant string, id string, value integer );
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE RELAY unique_readings SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE VHOST edge slow-rebuild-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TO readings INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA unique_ids_key (id STRING);
      CREATE DEDUPLICATOR unique_ids
        FROM readings
        DEDUPLICATE ON SCHEMA unique_ids_key INHERIT id
        MAX TIME 1h
        PARAMETRIZED BY by_tenant
        TO unique_readings INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And every branch of deduplicator "unique_ids" takes "3s" to finish its stop
    And these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION first_readings TO unique_readings;
      """
    And http payload is posted to node "node-1" with host "slow-rebuild-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","id":"a1","value":10}
      """
    And http payload is posted to node "node-1" with host "slow-rebuild-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"globex","id":"g1","value":100}
      """
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "id":"a1"
      key={"tenant":"globex"} | "id":"g1"
      """
    # A new processor in a running domain rebuilds the domain's execution, which ends every branch
    # of the deduplicator and starts it again from what it published.
    When these Plexus commands are executed on the leader node
      """
      CREATE RELAY copies SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE JUNCTION copier FROM unique_readings PARAMETRIZED BY by_tenant
        TO copies INHERIT ALL FLUSH IMMEDIATE;
      """
    And http payload is posted to node "node-1" with host "slow-rebuild-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","id":"a1","value":10}
      """
    And http payload is posted to node "node-1" with host "slow-rebuild-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"globex","id":"g1","value":100}
      """
    And http payload is posted to node "node-1" with host "slow-rebuild-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","id":"a2","value":20}
      """
    And http payload is posted to node "node-1" with host "slow-rebuild-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"globex","id":"g2","value":200}
      """
    Then within "90s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "id":"a2"
      key={"tenant":"globex"} | "id":"g2"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @unit_stop_waits_relay_state
  Scenario Outline: A change that rebuilds the domain waits for a materialized relay's state tasks that take longer than two seconds to end, so the rebuilt domain reads every branch's row on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "1h"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA tier ( tenant STRING, tier STRING );
      CREATE WIRE JSON SCHEMA tier_wire MODE STRICT ( tenant string, tier string );
      CREATE WIRE JSON CODEC tier_codec FROM WIRE SCHEMA tier_wire TO SCHEMA tier;
      CREATE SCHEMA order_event ( tenant STRING, id STRING );
      CREATE WIRE JSON SCHEMA order_wire MODE STRICT ( tenant string, id string );
      CREATE WIRE JSON CODEC order_codec FROM WIRE SCHEMA order_wire TO SCHEMA order_event;
      CREATE SCHEMA tiered_order ( tenant STRING, id STRING, tier STRING );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY tiers SCHEMA tier PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY orders SCHEMA order_event PARAMETRIZED BY by_tenant;
      CREATE RELAY tiered_orders SCHEMA tiered_order PARAMETRIZED BY by_tenant;
      CREATE VHOST edge slow-state-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT tier_ingress ON edge PATH '/tiers';
      CREATE HTTP ENDPOINT order_ingress ON edge PATH '/orders';
      CREATE HTTP ENDPOINT INGESTOR tier_ingestor FROM tier_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING tier_codec
        TO tiers INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR order_ingestor FROM order_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING order_codec
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE JUNCTION tier_orders FROM orders PARAMETRIZED BY by_tenant
        USING MATERIALIZED STATE tiers REQUIRED SKIP
        TO tiered_orders INHERIT ALL SET tier = relay_state.tiers.tier
        FLUSH IMMEDIATE;
      START;
      """
    And every state task of relay "tiers" takes "3s" to end its stop
    And these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION seen_orders TO tiered_orders;
      """
    And http payload is posted to node "node-1" with host "slow-state-{{test_id}}.example.com" path "/tiers"
      """
      {"tenant":"acme","tier":"gold"}
      """
    And http payload is posted to node "node-1" with host "slow-state-{{test_id}}.example.com" path "/tiers"
      """
      {"tenant":"globex","tier":"silver"}
      """
    # The orders take another way through the graph than the tiers, and REQUIRED SKIP drops an order
    # that gets there before its tier. The relay holds both tiers before the first order is sent.
    Then within "60s" node "node-1" eventually reports materialized state for relay "tiers" containing
      """
      {"branch":{"tenant":"acme"},"fields":{"tenant":"acme","tier":"gold"}}
      {"branch":{"tenant":"globex"},"fields":{"tenant":"globex","tier":"silver"}}
      """
    When http payload is posted to node "node-1" with host "slow-state-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"acme","id":"a1"}
      """
    And http payload is posted to node "node-1" with host "slow-state-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"globex","id":"g1"}
      """
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "id":"a1" | "tier":"gold"
      key={"tenant":"globex"} | "id":"g1" | "tier":"silver"
      """
    # A new processor in a running domain rebuilds the domain's execution, which ends every state
    # task of the materialized relay and starts it again from the relay's last checkpoint. The
    # orders that follow wait for nothing: the rebuilt domain must hold both tiers on its own, and
    # an order whose tier it lost would be dropped.
    When these Plexus commands are executed on the leader node
      """
      CREATE RELAY copies SCHEMA tiered_order PARAMETRIZED BY by_tenant;
      CREATE JUNCTION copier FROM tiered_orders PARAMETRIZED BY by_tenant
        TO copies INHERIT ALL FLUSH IMMEDIATE;
      """
    And http payload is posted to node "node-1" with host "slow-state-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"acme","id":"a2"}
      """
    And http payload is posted to node "node-1" with host "slow-state-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"globex","id":"g2"}
      """
    Then within "90s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "id":"a2" | "tier":"gold"
      key={"tenant":"globex"} | "id":"g2" | "tier":"silver"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @unit_stop_waits_relocate
  Scenario: A RELOCATE waits for deduplicator branches that take longer than two seconds to hand their state over, so the moved deduplicator remembers every id
    Given runtime replication is configured with replica count 0 and snapshot interval "1h"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed through the client on node "node-1"
      """
      CORDON NODE node-2;
      CORDON NODE node-3;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA reading ( tenant STRING, id STRING, value I64 );
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT ( tenant string, id string, value integer );
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE RELAY unique_readings SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE VHOST edge slow-move-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TO readings INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA unique_ids_key (id STRING);
      CREATE DEDUPLICATOR unique_ids
        FROM readings
        DEDUPLICATE ON SCHEMA unique_ids_key INHERIT id
        MAX TIME 1h
        PARAMETRIZED BY by_tenant
        TO unique_readings INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And these Plexus commands are executed through the client on node "node-1"
      """
      UNCORDON NODE node-2;
      UNCORDON NODE node-3;
      """
    And every branch of deduplicator "unique_ids" takes "3s" to finish its stop
    And these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION first_readings TO unique_readings;
      """
    And http payload is posted to node "node-1" with host "slow-move-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","id":"a1","value":10}
      """
    And http payload is posted to node "node-1" with host "slow-move-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"globex","id":"g1","value":100}
      """
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "id":"a1"
      key={"tenant":"globex"} | "id":"g1"
      """
    When these Plexus commands are executed on the leader node
      """
      RELOCATE DEDUPLICATOR unique_ids ONTO NODE node-2 IGNORE PREFERENCES;
      """
    And http payload is posted to node "node-1" with host "slow-move-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","id":"a1","value":10}
      """
    And http payload is posted to node "node-1" with host "slow-move-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"globex","id":"g1","value":100}
      """
    And http payload is posted to node "node-1" with host "slow-move-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","id":"a2","value":20}
      """
    And http payload is posted to node "node-1" with host "slow-move-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"globex","id":"g2","value":200}
      """
    Then within "90s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "id":"a2"
      key={"tenant":"globex"} | "id":"g2"
      """

  @unit_stop_waits_enforced
  Scenario Outline: STOP ENFORCE AFTER 0s ends deduplicator branches at once, however long they would take to finish, on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA reading ( tenant STRING, id STRING, value I64 );
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT ( tenant string, id string, value integer );
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE RELAY unique_readings SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE VHOST edge enforced-stop-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TO readings INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA unique_ids_key (id STRING);
      CREATE DEDUPLICATOR unique_ids
        FROM readings
        DEDUPLICATE ON SCHEMA unique_ids_key INHERIT id
        MAX TIME 1h
        PARAMETRIZED BY by_tenant
        TO unique_readings INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION seen_readings TO unique_readings;
      """
    And http payload is posted to node "node-1" with host "enforced-stop-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","id":"a1","value":10}
      """
    And http payload is posted to node "node-1" with host "enforced-stop-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"globex","id":"g1","value":100}
      """
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "id":"a1"
      key={"tenant":"globex"} | "id":"g1"
      """
    # The branches would take five minutes to finish, far longer than any grace a task had.
    When every branch of deduplicator "unique_ids" takes "5m" to finish its stop
    When within "20s" these Plexus commands complete on the leader node
      """
      STOP ENFORCE AFTER 0s;
      """
    Then the last command output contains
      """
      enforced
      """
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE DOMAIN;
      """
    Then the last command output contains
      """
      status: stopped
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # Every data-path permit is held for the rest of the scenario, so the polled row can never go on to
  # its route.
  @unit_stop_waits_enforced_source
  Scenario Outline: STOP ENFORCE AFTER ends a polling ingestor whose row waits for a data-path permit that never returns on <cluster_size> nodes
    Given node-1 starts with vm-inline-row-limit = 0
    And node-2 starts with vm-inline-row-limit = 0
    And node-3 starts with vm-inline-row-limit = 0
    And the HTTP mock server is running
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA polled_event ( user_id I64 );
      CREATE WIRE JSON SCHEMA polled_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC polled_codec FROM WIRE SCHEMA polled_wire TO SCHEMA polled_event;
      CREATE RELAY polled_events SCHEMA polled_event UNPARAMETRIZED;
      CREATE HTTP CLIENT polled_http CONFIG {
        'endpoint' = '{{mock_http_addr}}/http/{{test_id}}',
        'timeout_ms' = 5000,
        'idle_timeout_ms' = 5000
      };
      CREATE HTTP REQUEST INGESTOR polled_source
        FROM polled_http METHOD 'GET' ON RESPONSE 2xx OK ON RESPONSE ANY RETRY EVERY 1s
        MODE NO ACK ON QUIESCE SUSPEND DECODE USING polled_codec
        TO polled_events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      """
    When data-path execution is saturated on every node
    And these Plexus commands are executed
      """
      START;
      DESCRIBE INGESTOR polled_source;
      """
    Then the last command output owner is saved as placeholder "row_owner"
    And the HTTP mock eventually answers a poll with its payload
    And within "30s" a data-path job waits for a place on node "{{row_owner}}"
    And node "{{row_owner}}" eventually reports held memory "ingest" between 15 and 64 bytes
    When these Plexus commands begin executing in the background
      """
      STOP ENFORCE AFTER 2s;
      """
    Then within "60s" the background Plexus execution reaches a successful outcome
    And the last command output contains
      """
      ingestor 'polled_source': steps and batches in hand (1)
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # The stop ends the ingestor with the first message in hand. The subject delivers it only once, so
  # nothing brings it back, and the restarted ingestor goes on with the next message.
  @unit_stop_waits_enforced_source
  Scenario Outline: STOP ENFORCE AFTER ends a subscribed ingestor whose row waits for a data-path permit that never returns, and START runs it again on <cluster_size> nodes
    Given node-1 starts with vm-inline-row-limit = 0
    And node-2 starts with vm-inline-row-limit = 0
    And node-3 starts with vm-inline-row-limit = 0
    And NATS is running
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA subject_event ( user_id I64 );
      CREATE WIRE JSON SCHEMA subject_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC subject_codec FROM WIRE SCHEMA subject_wire TO SCHEMA subject_event;
      CREATE RELAY subject_events SCHEMA subject_event UNPARAMETRIZED;
      CREATE NATS CLIENT subject_client CONFIG {
        'addr' = '{{nats_addr}}', 'max_message_size' = 1048576
      };
      CREATE NATS SUBJECT INGESTOR subject_source
        FROM subject_client SUBJECT 'enforced_rows_{{test_id}}'
        QUEUE GROUP 'enforced_rows_{{test_id}}' INSTANCES 1 MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB ON OVERFLOW DROP OLDEST DECODE USING subject_codec
        TO subject_events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION subject_subscription TO subject_events;
      START;
      """
    Then within "30s" DESCRIBE INGESTOR "subject_source" on the leader node contains
      """
      ready: true
      """
    And the last command output owner is saved as placeholder "row_owner"
    When data-path execution is saturated on every node
    And One NATS message is published to subject "enforced_rows_{{test_id}}"
      """
      {"user_id":42}
      """
    Then within "30s" a data-path job waits for a place on node "{{row_owner}}"
    And node "{{row_owner}}" eventually reports held memory "ingest" between 15 and 64 bytes
    When these Plexus commands begin executing in the background
      """
      STOP ENFORCE AFTER 2s;
      """
    Then within "60s" the background Plexus execution reaches a successful outcome
    And the last command output contains
      """
      ingestor 'subject_source': steps and batches in hand (1)
      """
    When data-path execution is released on every node
    And these Plexus commands are executed
      """
      START;
      """
    Then within "30s" DESCRIBE INGESTOR "subject_source" on the leader node contains
      """
      ready: true
      """
    When One NATS message is published to subject "enforced_rows_{{test_id}}"
      """
      {"user_id":43}
      """
    Then within "30s" the relay subscription receives a payload
      """
      "user_id":43
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
