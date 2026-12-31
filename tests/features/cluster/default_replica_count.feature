@default_replica_count
Feature: Default runtime state replica count and under-replicated unit reporting
  A newly bootstrapped cluster keeps one replica of runtime state by default, while existing
  clusters preserve whatever count they already committed. When the committed schedule assigns
  fewer replicas to a unit that keeps replicated state than the cluster asks for, SHOW CLUSTER
  STATUS names the requested count beside its replicas and the per-domain gauge counts those
  under-replicated units.

  Scenario Outline: A cluster bootstrapped without a replica count option commits one replica on <cluster_size> nodes
    Given a <cluster_size> node nervix-server process cluster is started with state snapshot interval "100ms"
    When these Plexus commands are executed on the server process cluster
      """
      DESCRIBE CLUSTER;
      """
    Then the last command output contains
      """
      runtime-state-replica-count committed=1
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario: On a single server with the default replica count, stateful units report the missing copy and stateless relays do not
    Given a 1 node nervix-server process cluster is started with state snapshot interval "100ms"
    And the server process cluster is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA payment (tenant STRING, payment_id STRING);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE SCHEMA payment_key (payment_id STRING);
      CREATE PARAMETRIZER tenants SCHEMA tenant_key TTL 10m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY raw_payments SCHEMA payment PARAMETRIZED BY tenants;
      CREATE RELAY latest_payment SCHEMA payment PARAMETRIZED BY tenants
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY unique_payments SCHEMA payment PARAMETRIZED BY tenants;
      CREATE CLIENT PRODUCER INGESTOR payments_in FROM SCHEMA payment
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO raw_payments INHERIT ALL PARAMETRIZED BY tenants SET tenant = message.tenant
        FLUSH IMMEDIATE
        TO latest_payment INHERIT ALL PARAMETRIZED BY tenants SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE DEDUPLICATOR ledger FROM raw_payments
        DEDUPLICATE ON SCHEMA payment_key INHERIT payment_id
        MAX TIME 10m PARAMETRIZED BY tenants TO unique_payments INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    When these Plexus commands are executed on the server process cluster
      """
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      kind=deduplicator name=ledger owner=node-1 replicas=- requested_replicas=1
      """
    And the last command output contains
      """
      kind=relay name=latest_payment owner=node-1 replicas=- requested_replicas=1
      """
    And the last command output contains
      """
      kind=ingestor name=payments_in owner=node-1 replicas=- requested_replicas=1
      """
    And the last command output does not contain
      """
      kind=relay name=raw_payments owner=node-1 replicas=- requested_replicas=
      """
    And the last command output does not contain
      """
      kind=relay name=unique_payments owner=node-1 replicas=- requested_replicas=
      """

  Scenario: On three nodes without further settings, a deduplicator suppresses repeats after its owner is lost
    Given HTTP receiver "payments" is running
    And a 3 node nervix-server process cluster is started with state snapshot interval "100ms"
    And the server process cluster leader is saved as placeholder "leader"
    And a server process cluster node other than placeholder "leader" is saved as placeholder "owner"
    And the server process cluster is configured with these Plexus commands
      """
      ALTER CLUSTER SET NODE_UNAVAILABILITY_TIMEOUT = 4s;
      CREATE UNPACED DOMAIN {{domain}};
      CREATE PLACEMENT prefer_owner DOMAIN WIDE PREFER NODES WHERE node.name = '{{owner}}';
      CREATE SCHEMA payment (tenant STRING, payment_id STRING, attempt STRING);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE SCHEMA payment_key (payment_id STRING);
      CREATE PARAMETRIZER tenants SCHEMA tenant_key TTL 10m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY payments SCHEMA payment PARAMETRIZED BY tenants;
      CREATE RELAY unique_payments SCHEMA payment PARAMETRIZED BY tenants;
      CREATE CLIENT PRODUCER INGESTOR payments_in FROM SCHEMA payment
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO payments INHERIT ALL PARAMETRIZED BY tenants SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE DEDUPLICATOR ledger FROM payments
        DEDUPLICATE ON SCHEMA payment_key INHERIT payment_id
        MAX TIME 10m PARAMETRIZED BY tenants TO unique_payments INHERIT ALL FLUSH IMMEDIATE;
      CREATE JAQ JSON CODEC payment_body TO SCHEMA payment
        WITH JAQ TRANSFORMATIONS ON EMITTING '{tenant: .tenant, payment_id: .payment_id, attempt: .attempt}';
      CREATE HTTP CLIENT payment_api CONFIG {
        endpoint = '{{http_receiver.payments}}', timeout_ms = 30000
      };
      CREATE HTTP REQUEST EMITTER payments_out FROM unique_payments
        ATTACHED
        TO payment_api METHOD 'POST' PATH '/payments'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING payment_body
        INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    Then within "60s" the server process cluster describes the deduplicator "ledger" with
      """
      owner: {{owner}}
      """
    Given a server process cluster node other than placeholders "leader" and "owner" is saved as placeholder "third"
    And client "payments" is connected to server process node "{{leader}}"
    When within "60s" client "payments" opens producer "payments" on ingestor "payments_in" expecting fields "tenant STRING, payment_id STRING, attempt STRING"
    And producer "payments" submits batch "initial" with rows
      | tenant | payment_id | attempt |
      | alpha  | paid-1     | first   |
      | beta   | paid-1     | first   |
    Then batch "initial" completes
    And HTTP receiver "payments" eventually receives at least 2 requests
    When these Plexus commands are executed on the server process cluster
      """
      SYNC IN MEMORY TO 1 REPLICAS CANCEL AFTER 60s;
      """
    And server process node "{{owner}}" receives SIGKILL
    Then server process node "{{owner}}" is terminated by SIGKILL
    And within "60s" the server process cluster reports status with
      """
      kind=deduplicator | name=ledger | transition_from={{owner}}
      """
    When producer "payments" submits batch "after-loss" with rows
      | tenant | payment_id | attempt  |
      | alpha  | paid-1     | repeated |
      | beta   | paid-1     | repeated |
      | alpha  | paid-2     | fresh    |
      | beta   | paid-2     | fresh    |
    Then batch "after-loss" completes
    And HTTP receiver "payments" eventually receives at least 4 requests
    And HTTP receiver "payments" captured no request whose body contains "repeated"
    And HTTP receiver "payments" has captured exactly 4 requests

  Scenario: A cluster whose committed replica count is zero keeps zero after its servers restart
    Given a 3 node nervix-server process cluster is started with state snapshot interval "100ms"
    When these Plexus commands are executed on the server process cluster
      """
      ALTER CLUSTER SET RUNTIME_STATE_REPLICA_COUNT = 0;
      """
    And all server process cluster nodes are killed by SIGKILL
    And all server process cluster nodes restart from their existing databases
    And these Plexus commands are executed on the server process cluster
      """
      DESCRIBE CLUSTER;
      """
    Then the last command output contains
      """
      runtime-state-replica-count committed=0
      """

  Scenario: With two replicas requested and one cordoned server, stateful units show the missing copy until the server returns
    Given the production sticky scheduler is configured
    And runtime replication is configured with replica count 2 and snapshot interval "100ms"
    And a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    Then the current leader node is saved as placeholder "leader"
    And a node other than placeholder "leader" is saved as placeholder "cordoned"
    # Keep the units in one colocation group so uncordon refills their second replica under the
    # existing scheduler rule (which pins standalone units to their live assignments).
    When these Plexus commands are executed on the leader node
      """
      CORDON NODE {{cordoned}};
      CREATE UNPACED DOMAIN {{domain}};
      CREATE PLACEMENT keep_together DOMAIN WIDE REQUIRE COLOCATION;
      CREATE PLACEMENT prefer_leader DOMAIN WIDE PREFER NODES WHERE node.name = '{{leader}}';
      CREATE SCHEMA payment (tenant STRING, payment_id STRING);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE SCHEMA payment_key (payment_id STRING);
      CREATE PARAMETRIZER tenants SCHEMA tenant_key TTL 10m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY raw_payments SCHEMA payment PARAMETRIZED BY tenants;
      CREATE RELAY latest_payment SCHEMA payment PARAMETRIZED BY tenants
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY unique_payments SCHEMA payment PARAMETRIZED BY tenants;
      CREATE CLIENT PRODUCER INGESTOR payments_in FROM SCHEMA payment
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO raw_payments INHERIT ALL PARAMETRIZED BY tenants SET tenant = message.tenant
        FLUSH IMMEDIATE
        TO latest_payment INHERIT ALL PARAMETRIZED BY tenants SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE DEDUPLICATOR ledger FROM raw_payments
        DEDUPLICATE ON SCHEMA payment_key INHERIT payment_id
        MAX TIME 10m PARAMETRIZED BY tenants TO unique_payments INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    Then within "30s" node "{{leader}}" eventually reports scheduled "deduplicator" "ledger" with "requested_replicas=2"
    And within "30s" node "{{leader}}" eventually reports scheduled "relay" "latest_payment" with "requested_replicas=2"
    And within "30s" node "{{leader}}" eventually reports scheduled "ingestor" "payments_in" with "requested_replicas=2"
    And within "30s" node "{{leader}}" eventually reports scheduled "relay" "raw_payments" owner "{{leader}}"
    And node "{{leader}}" observability metric "nervix_placement_under_replicated_units" with labels eventually equals 3
      """
      domain="{{domain}}"
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last command output does not contain
      """
      kind=relay name=raw_payments owner={{leader}} replicas=- requested_replicas=
      """
    And the last command output does not contain
      """
      kind=relay name=unique_payments owner={{leader}} replicas=- requested_replicas=
      """
    When these Plexus commands are executed on the leader node
      """
      UNCORDON NODE {{cordoned}};
      """
    Then node "{{leader}}" observability metric "nervix_placement_under_replicated_units" with labels eventually equals 0
      """
      domain="{{domain}}"
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last command output does not contain
      """
      requested_replicas=
      """

  # The leader stays cordoned so only two servers host work (owner and sole replica), while Raft
  # keeps quorum after the replica stops and commits a schedule with no replacement replica.
  Scenario: Losing the only replica wakes a waiting Kafka domain-offset commit and keeps messages flowing
    Given Kafka is running
    And the production sticky scheduler is configured
    And runtime replication is configured with replica count 1 and snapshot interval "1h"
    And a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    And Kafka topic "two_node_loss_in_{{test_id}}" exists with 1 partitions
    And Kafka topic "two_node_loss_out_{{test_id}}" is observed
    Then the current leader node is saved as placeholder "leader"
    And a node other than placeholder "leader" is saved as placeholder "owner"
    And a node other than placeholders "leader" and "owner" is saved as placeholder "replica"
    When these Plexus commands are executed on the leader node
      """
      ALTER CLUSTER SET NODE_UNAVAILABILITY_TIMEOUT = 4s;
      CORDON NODE {{leader}};
      CREATE UNPACED DOMAIN {{domain}};
      CREATE PLACEMENT keep_together DOMAIN WIDE REQUIRE COLOCATION;
      CREATE PLACEMENT prefer_owner DOMAIN WIDE PREFER NODES WHERE node.name = '{{owner}}';
      CREATE SCHEMA event (seq I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_main CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR kept_position
        FROM kafka_main TOPIC 'two_node_loss_in_{{test_id}}'
        OFFSET BY DOMAIN MODE ACK SEQUENTIAL ACK TIMEOUT 30s
        RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER published FROM events
        TO kafka_main TOPIC 'two_node_loss_out_{{test_id}}'
        MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING event_codec
        INHERIT ALL FLUSH IMMEDIATE;
      START AT NOW;
      """
    Then within "30s" node "{{leader}}" eventually reports scheduled "ingestor" "kept_position" owner "{{owner}}"
    When Kafka message is published to topic "two_node_loss_in_{{test_id}}"
      """
      {"seq":1}
      """
    Then within "60s" the observed broker receives exactly these payloads
      """
      {"seq":1}
      """
    When every replica acknowledgement node "{{replica}}" returns to node "{{owner}}" is held before it is sent
    And Kafka message is published to topic "two_node_loss_in_{{test_id}}"
      """
      {"seq":2}
      """
    Then a replica acknowledgement node "{{replica}}" returns to node "{{owner}}" waits before it is sent
    When node "{{replica}}" is stopped
    And Kafka message is published to topic "two_node_loss_in_{{test_id}}"
      """
      {"seq":3}
      """
    Then within "60s" node "{{leader}}" eventually reports scheduled "ingestor" "kept_position" with "replicas=-"
    And within "60s" node "{{leader}}" eventually reports scheduled "ingestor" "kept_position" with "requested_replicas=1"
    And within "60s" the observed broker receives exactly these payloads
      """
      {"seq":2}
      {"seq":3}
      """

  Scenario Outline: With one replica configured on a two-server cluster, losing <lost> stops no processor and refuses no message on <surviving>
    Given HTTP receiver "payments" is running
    And the production sticky scheduler is configured
    And runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And a 2 node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE PLACEMENT keep_together DOMAIN WIDE REQUIRE COLOCATION;
      CREATE PLACEMENT prefer_survivor DOMAIN WIDE PREFER NODES WHERE node.name = '<surviving>';
      CREATE SCHEMA payment (tenant STRING, payment_id STRING, attempt STRING);
      CREATE WIRE JSON SCHEMA payment_wire MODE STRICT (tenant string, payment_id string, attempt string);
      CREATE WIRE JSON CODEC payment_codec FROM WIRE SCHEMA payment_wire TO SCHEMA payment;
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE SCHEMA payment_key (payment_id STRING);
      BEGIN;
      CREATE PARAMETRIZER tenants SCHEMA tenant_key TTL 10m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY raw_payments SCHEMA payment PARAMETRIZED BY tenants;
      CREATE RELAY unique_payments SCHEMA payment PARAMETRIZED BY tenants;
      COMMIT;
      CREATE VHOST edge two-node-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/payments';
      CREATE HTTP ENDPOINT INGESTOR payments_in FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING payment_codec
        TO raw_payments INHERIT ALL PARAMETRIZED BY tenants SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE DEDUPLICATOR ledger FROM raw_payments
        DEDUPLICATE ON SCHEMA payment_key INHERIT payment_id
        MAX TIME 10m PARAMETRIZED BY tenants TO unique_payments INHERIT ALL FLUSH IMMEDIATE;
      CREATE JAQ JSON CODEC payment_body TO SCHEMA payment
        WITH JAQ TRANSFORMATIONS ON EMITTING '{tenant: .tenant, payment_id: .payment_id, attempt: .attempt}';
      CREATE HTTP CLIENT payment_api CONFIG {
        endpoint = '{{http_receiver.payments}}', timeout_ms = 30000
      };
      CREATE HTTP REQUEST EMITTER payments_out FROM unique_payments
        ATTACHED
        TO payment_api METHOD 'POST' PATH '/payments'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING payment_body
        INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    Then within "30s" node "<surviving>" eventually reports scheduled "deduplicator" "ledger" owner "<surviving>"
    And within "30s" node "<surviving>" eventually reports scheduled "relay" "raw_payments" owner "<surviving>"
    And within "30s" node "<surviving>" eventually reports scheduled "relay" "unique_payments" owner "<surviving>"
    And within "30s" node "<surviving>" eventually reports scheduled "emitter" "payments_out" owner "<surviving>"
    When http payload is posted to node "<surviving>" with host "two-node-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"alpha","payment_id":"paid-1","attempt":"before-loss"}
      """
    Then HTTP receiver "payments" eventually receives at least 1 requests
    When node "<lost>" is stopped
    And http payload is posted to node "<surviving>" with host "two-node-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"alpha","payment_id":"paid-1","attempt":"repeated"}
      """
    And http payload is posted to node "<surviving>" with host "two-node-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"alpha","payment_id":"paid-2","attempt":"after-loss"}
      """
    Then HTTP receiver "payments" eventually receives at least 2 requests
    And HTTP receiver "payments" captured no request whose body contains "repeated"
    And HTTP receiver "payments" has captured exactly 2 requests

    Examples:
      | surviving | lost   |
      | node-1    | node-2 |
      | node-2    | node-1 |
