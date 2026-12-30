@returned_server_outdated_list
Feature: A returned server takes over with the current list of branches
  A server that was out of reach for a while still knows the list of branches from before. When it
  takes a window over from another server, a branch that began while it was away goes on with its
  rows, and a branch that ended meanwhile ends there too. A state read there waits for the current
  list instead of leaving such a branch out.

  Scenario: A branch that began while a server was away goes on when that server takes over
    # Expiration scans and snapshots an hour apart keep the partition's regular maintenance, which
    # also sends the list of branches, out of this scenario.
    Given a 3 node nervix-server process cluster is started with these command-line options
      | option                           | value |
      | --runtime-branch-expiration-scan | 1h    |
    And the server process cluster leader is saved as placeholder "steady"
    And a server process cluster node other than placeholder "steady" is saved as placeholder "returning"
    And a server process cluster node other than placeholders "steady" and "returning" is saved as placeholder "successor"
    And the server process cluster is configured with these Plexus commands
      """
      ALTER CLUSTER SET RUNTIME_STATE_REPLICA_COUNT = 1, RUNTIME_STATE_SNAPSHOT_INTERVAL = 1h,
        NODE_UNAVAILABILITY_TIMEOUT = 4s;
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA payment (tenant STRING, payment_id STRING);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE SCHEMA payment_pair (tenant STRING, payments I64);
      CREATE PLACEMENT first_home DOMAIN WIDE PREFER NODES WHERE node.name = '{{steady}}';
      """
    And client "app" is connected to server process node "{{steady}}"
    # The parametrizer's partition, which keeps the list of branches, stays on the steady node.
    When client "app" executes these Plexus commands
      """
      BEGIN;
      CREATE PARAMETRIZER tenants SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY payments SCHEMA payment PARAMETRIZED BY tenants;
      CREATE RELAY payment_pairs SCHEMA payment_pair PARAMETRIZED BY tenants;
      COMMIT;
      """
    And these Plexus commands are executed on the server process cluster
      """
      DROP PLACEMENT first_home;
      CREATE CLIENT PRODUCER INGESTOR payments_in FROM SCHEMA payment
        MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO payments INHERIT ALL PARAMETRIZED BY tenants SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR payment_window FROM payments
        WIDTH 2 MESSAGES STEP 2 MESSAGES PARAMETRIZED BY tenants
        TO payment_pairs SET tenant = FIRST(input.tenant), payments = COUNT(input.payment_id);
      CREATE PLACEMENT window_together FROM payment_window TO payment_pairs REQUIRE COLOCATION;
      START;
      RELOCATE INGESTOR payments_in, RELAY payments ONTO NODE {{steady}} IGNORE PREFERENCES;
      RELOCATE WINDOW PROCESSOR payment_window ONTO NODE {{successor}} IGNORE PREFERENCES;
      RELOCATE WINDOW PROCESSOR payment_window ONTO NODE {{returning}} IGNORE PREFERENCES;
      CREATE PLACEMENT window_nodes FOR payment_window, payment_pairs
        REQUIRE NODES WHERE node.name IN ('{{returning}}', '{{successor}}');
      """
    Then within "60s" the server process cluster reports status with
      """
      kind=window_processor | name=payment_window | owner={{returning}} | replicas={{successor}}
      """
    When within "60s" client "app" opens producer "payments" on ingestor "payments_in" expecting fields "tenant STRING, payment_id STRING"
    And producer "payments" submits batch "alpha-pair" with rows
      | tenant | payment_id |
      | alpha  | first      |
      | alpha  | second     |
    Then batch "alpha-pair" completes
    When server process node "{{returning}}" receives SIGSTOP
    Then within "60s" the server process cluster reports status with
      """
      kind=window_processor | name=payment_window | owner={{successor}}
      """
    # The branch of "beta" begins while the returning node is out of reach.
    When producer "payments" submits batch "beta-first" with rows
      | tenant | payment_id |
      | beta   | first      |
    Then batch "beta-first" completes
    And within "60s" client "app" sees window "payment_window" hold 1 rows
    When server process node "{{returning}}" receives SIGCONT
    Then within "120s" the server process cluster reports status with
      """
      kind=window_processor | name=payment_window | owner={{successor}} | replicas={{returning}}
      """
    When these Plexus commands are executed on the server process cluster
      """
      SYNC IN MEMORY TO 1 REPLICAS CANCEL AFTER 60s;
      """
    And server process node "{{successor}}" receives SIGKILL
    Then server process node "{{successor}}" is terminated by SIGKILL
    And within "60s" the server process cluster reports status with
      """
      kind=window_processor | name=payment_window | owner={{returning}}
      """
    # The partition never moved, so its list of branches names "beta" all along.
    And the log of server process node "{{steady}}" does not contain 'node="parametrizer tenants" promoted_replica='
    And within "60s" client "app" sees window "payment_window" hold 1 rows
    And the last processor state counts 1 rows in 1 branches
    When producer "payments" submits batch "beta-second" with rows
      | tenant | payment_id |
      | beta   | second     |
    Then batch "beta-second" completes
    And within "60s" client "app" sees window "payment_window" hold 0 rows

  Scenario: A branch that ended while a server was away ends there when that server takes over
    # As above, the partition's regular maintenance stays out of this scenario.
    Given runtime replication is configured with replica count 1 and snapshot interval "1h"
    And the production sticky scheduler is configured
    And node-1 starts with runtime-branch-expiration-scan = 1h
    And node-2 starts with runtime-branch-expiration-scan = 1h
    And node-3 starts with runtime-branch-expiration-scan = 1h
    And a 3 node nervix cluster is started
    When leadership is transferred to node "node-1"
    # The parametrizer's partition, which keeps the list of branches, stays on node-1.
    And these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE PLACEMENT steady_node DOMAIN WIDE PREFER NODES WHERE node.name = 'node-1';
      CREATE SCHEMA payment (tenant STRING, payment_id STRING);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE SCHEMA payment_pair (tenant STRING, payments I64);
      CREATE PARAMETRIZER tenants SCHEMA tenant_key TTL 1h MAX BRANCHES 2 EVICT LRU;
      CREATE RELAY payments SCHEMA payment PARAMETRIZED BY tenants;
      CREATE RELAY payment_pairs SCHEMA payment_pair PARAMETRIZED BY tenants;
      CREATE CLIENT PRODUCER INGESTOR payments_in FROM SCHEMA payment
        MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO payments INHERIT ALL PARAMETRIZED BY tenants SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR payment_window FROM payments
        WIDTH 2 MESSAGES STEP 2 MESSAGES PARAMETRIZED BY tenants
        TO payment_pairs SET tenant = FIRST(input.tenant), payments = COUNT(input.payment_id);
      CREATE PLACEMENT window_together FROM payment_window TO payment_pairs REQUIRE COLOCATION;
      START;
      RELOCATE WINDOW PROCESSOR payment_window ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE WINDOW PROCESSOR payment_window ONTO NODE node-3 IGNORE PREFERENCES;
      CREATE PLACEMENT window_nodes FOR payment_window, payment_pairs
        REQUIRE NODES WHERE node.name IN ('node-2', 'node-3');
      """
    Then within "60s" node "node-1" eventually reports status containing "kind=window_processor name=payment_window owner=node-3 replicas=node-2"
    Given client "app" is connected to node "node-1" with cluster seeds
    When within "60s" client "app" opens producer "payments" on ingestor "payments_in" expecting fields "tenant STRING, payment_id STRING"
    And producer "payments" submits batch "ending-first" with rows
      | tenant | payment_id |
      | ending | first      |
    Then batch "ending-first" completes
    When producer "payments" submits batch "staying-first" with rows
      | tenant  | payment_id |
      | staying | first      |
    Then batch "staying-first" completes
    And within "60s" client "app" sees window "payment_window" hold 2 rows
    Given window processor "payment_window" has complete checkpoints for both branches on replica "node-2" of owner "node-3"
    # From here every node keeps the copies it holds. So node-3 goes on from its own copies once it
    # takes the window back, and those still hold the row of "ending".
    When runtime state replicas stop following their owners
    And application health probes from node "node-1" to node "node-3" fail
    And application health probes from node "node-3" to node "node-1" fail
    And gossip exchanges involving node "node-3" are blocked with a "0s" send delay
    Then within "60s" node "node-1" omits node "node-3" from its live interconnect targets
    And within "60s" node "node-1" eventually reports status containing "kind=window_processor name=payment_window owner=node-2"
    And within "60s" client "app" sees window "payment_window" hold 2 rows
    # The branch of "beta" takes the place of "ending", the one used least recently, while node-1
    # cannot reach node-3.
    When producer "payments" submits batch "beta-first" with rows
      | tenant | payment_id |
      | beta   | first      |
    Then batch "beta-first" completes
    And within "60s" client "app" sees window "payment_window" hold 2 rows
    When gossip exchanges involving node "node-3" are restored
    And application health probes from node "node-1" to node "node-3" are restored
    And application health probes from node "node-3" to node "node-1" are restored
    Then within "60s" node "node-1" eventually reports status containing "kind=window_processor name=payment_window owner=node-2 replicas=node-3"
    When node "node-2" is stopped
    Then within "90s" node "node-1" eventually reports status containing "kind=window_processor name=payment_window owner=node-3"
    # The branch of "ending" ended on node-3 with its row, and the row of "beta" never reached it.
    And within "60s" client "app" sees window "payment_window" hold 1 rows
    And the last processor state counts 1 rows in 1 branches
    When producer "payments" submits batch "staying-second" with rows
      | tenant  | payment_id |
      | staying | second     |
    Then batch "staying-second" completes
    And within "60s" client "app" sees window "payment_window" hold 0 rows

  # A state read and a delete go by the same list. Here it stays outdated until the scenario lets the
  # server hear of the present one. Both wait for that. Neither may leave "beta" out.
  Scenario: A state read and a delete wait until the server that took over has the current list
    Given runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    # The read waits for the list, and that must not use up its time.
    And node-1 starts with state-inspection-read-timeout = 5m
    And node-2 starts with state-inspection-read-timeout = 5m
    And node-3 starts with state-inspection-read-timeout = 5m
    And a 3 node nervix cluster is started
    When leadership is transferred to node "node-1"
    # The parametrizer's partition, which keeps the list of branches, stays on node-1.
    And these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE PLACEMENT steady_node DOMAIN WIDE PREFER NODES WHERE node.name = 'node-1';
      CREATE SCHEMA payment (tenant STRING, sequence I64);
      CREATE WIRE JSON SCHEMA payment_wire MODE STRICT (tenant string, sequence integer);
      CREATE WIRE JSON CODEC payment_codec FROM WIRE SCHEMA payment_wire TO SCHEMA payment;
      CREATE SCHEMA payment_key (sequence I64);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER tenants SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY payments SCHEMA payment PARAMETRIZED BY tenants;
      CREATE RELAY first_payments SCHEMA payment PARAMETRIZED BY tenants
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE VHOST edge returned-reads-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/payments';
      CREATE HTTP ENDPOINT INGESTOR payments_in FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING payment_codec
        TO payments INHERIT ALL PARAMETRIZED BY tenants SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE DEDUPLICATOR seen_payments FROM payments
        DEDUPLICATE ON SCHEMA payment_key INHERIT sequence MAX TIME 1h
        PARAMETRIZED BY tenants
        TO first_payments INHERIT ALL FLUSH IMMEDIATE;
      CREATE PLACEMENT deduplicator_together FROM seen_payments TO first_payments
        REQUIRE COLOCATION;
      START;
      RELOCATE DEDUPLICATOR seen_payments ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE DEDUPLICATOR seen_payments ONTO NODE node-3 IGNORE PREFERENCES;
      CREATE PLACEMENT deduplicator_nodes FOR seen_payments, first_payments
        REQUIRE NODES WHERE node.name IN ('node-2', 'node-3');
      """
    Then within "60s" node "node-1" eventually reports status containing "kind=deduplicator name=seen_payments owner=node-3 replicas=node-2"
    Given client "reader" is connected to node "node-1" with cluster seeds
    And client "operator" is connected to node "node-1" with cluster seeds
    When http payload is posted to node "node-1" with host "returned-reads-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"alpha","sequence":1}
      """
    Then within "60s" client "reader" sees deduplicator "seen_payments" hold 1 rows
    When these Plexus commands are executed on the leader node
      """
      SYNC IN MEMORY TO 1 REPLICAS CANCEL AFTER 60s;
      """
    And application health probes from node "node-1" to node "node-3" fail
    And application health probes from node "node-3" to node "node-1" fail
    And gossip exchanges involving node "node-3" are blocked with a "0s" send delay
    Then within "60s" node "node-1" omits node "node-3" from its live interconnect targets
    And within "60s" node "node-1" eventually reports status containing "kind=deduplicator name=seen_payments owner=node-2"
    # The branch of "beta" begins while node-1 cannot reach node-3.
    When http payload is posted to node "node-1" with host "returned-reads-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"beta","sequence":2}
      """
    Then within "60s" client "reader" sees deduplicator "seen_payments" hold 2 rows
    # The relay is looked at before the news of the lists stops. For its new replica node-2 starts the
    # relay's unit again, and a read of that unit waits for the present list too.
    And within "60s" node "node-1" eventually reports materialized state for relay "first_payments" containing
      """
      {"branch":{"tenant":"alpha"},"fields":{"tenant":"alpha","sequence":1}}
      {"branch":{"tenant":"beta"},"fields":{"tenant":"beta","sequence":2}}
      """
    When no node hears of a change in a list of branches
    And gossip exchanges involving node "node-3" are restored
    And application health probes from node "node-1" to node "node-3" are restored
    And application health probes from node "node-3" to node "node-1" are restored
    Then within "60s" node "node-1" eventually reports status containing "kind=deduplicator name=seen_payments owner=node-2 replicas=node-3"
    And within "60s" node "node-1" eventually reports status containing "kind=relay name=first_payments owner=node-2 replicas=node-3"
    When these Plexus commands are executed on the leader node
      """
      SYNC IN MEMORY TO 1 REPLICAS CANCEL AFTER 60s;
      """
    # From here node-3 keeps the copy it holds, so nothing node-2 does as it stops reaches it.
    And runtime state replicas stop following their owners
    And node "node-2" is stopped
    Then within "90s" node "node-1" eventually reports status containing "kind=deduplicator name=seen_payments owner=node-3"
    And within "90s" node "node-1" eventually reports status containing "kind=relay name=first_payments owner=node-3"
    # node-3 has the rows of both branches now, and its list still names "alpha" alone.
    When client "reader" begins executing these Plexus commands in the background
      """
      SHOW RELAY first_payments MATERIALIZED STATE record FORMAT JSON;
      """
    And client "operator" begins this state change in the background
      """
      DELETE DEDUPLICATOR seen_payments STATE keys;
      """
    Then the background Plexus execution is still running after "2s"
    And the background state change is still running after "1s"
    When the nodes hear of the lists of branches again
    Then within "60s" the background Plexus execution reaches a successful outcome
    And the last command output is a state table with exactly these rows in this order
      | partition | branch.tenant | state.sequence |
      | 0         | alpha         | 1              |
      | 0         | beta          | 2              |
    And within "60s" the background state change ends
    And the typed state change report is
      """
      delete keys of deduplicator seen_payments
      single unit: applied, examined 2, changed 2, rows 2, in flight 0
      """
    And within "60s" client "reader" sees deduplicator "seen_payments" hold 0 rows

  # node-3 holds the relay's records and node-1 keeps the list of branches. The two lose each other,
  # and node-1 hears of no node by gossip any more, while node-2 still reaches both. So node-1
  # begins the branch of "beta" without telling node-3, and node-2 brings node-3 its first record.
  Scenario: A state read waits for the list that names the branch of a record its server keeps
    Given the production sticky scheduler is configured
    # The read waits for the list, and that must not use up its time.
    And node-1 starts with state-inspection-read-timeout = 5m
    And node-2 starts with state-inspection-read-timeout = 5m
    And node-3 starts with state-inspection-read-timeout = 5m
    And a 3 node nervix cluster is started
    When leadership is transferred to node "node-2"
    And these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE PLACEMENT steady_node DOMAIN WIDE PREFER NODES WHERE node.name = 'node-1';
      CREATE SCHEMA payment (tenant STRING, sequence I64);
      CREATE WIRE JSON SCHEMA payment_wire MODE STRICT (tenant string, sequence integer);
      CREATE WIRE JSON CODEC payment_codec FROM WIRE SCHEMA payment_wire TO SCHEMA payment;
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER tenants SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY payments SCHEMA payment PARAMETRIZED BY tenants
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE VHOST edge kept-record-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/payments';
      CREATE HTTP ENDPOINT INGESTOR payments_in FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING payment_codec
        TO payments INHERIT ALL PARAMETRIZED BY tenants SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE PLACEMENT payments_node FOR payments REQUIRE NODES WHERE node.name = 'node-3';
      START;
      """
    Then within "60s" node "node-2" eventually reports status containing "kind=relay name=payments owner=node-3"
    Given client "reader" is connected to node "node-2" with cluster seeds
    When http payload is posted to node "node-2" with host "kept-record-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"alpha","sequence":1}
      """
    Then within "60s" node "node-2" eventually reports materialized state for relay "payments" containing
      """
      {"branch":{"tenant":"alpha"},"fields":{"tenant":"alpha","sequence":1}}
      """
    When application health probes from node "node-1" to node "node-3" fail
    And application health probes from node "node-3" to node "node-1" fail
    And gossip exchanges involving node "node-1" are blocked with a "0s" send delay
    Then within "60s" node "node-1" omits node "node-3" from its live interconnect targets
    And within "60s" node "node-3" omits node "node-1" from its live interconnect targets
    And node "node-2" lists node "node-3" among its live interconnect targets
    When http payload is posted to node "node-2" with host "kept-record-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"beta","sequence":2}
      """
    Then within "60s" node "node-2" eventually reports describe relay as "rows: 2"
      """
      DESCRIBE RELAY payments;
      """
    When client "reader" begins executing these Plexus commands in the background
      """
      SHOW RELAY payments MATERIALIZED STATE record FORMAT JSON;
      """
    Then the background Plexus execution is still running after "2s"
    When gossip exchanges involving node "node-1" are restored
    And application health probes from node "node-1" to node "node-3" are restored
    And application health probes from node "node-3" to node "node-1" are restored
    Then within "60s" the background Plexus execution reaches a successful outcome
    And the last command output is a state table with exactly these rows in this order
      | partition | branch.tenant | state.sequence |
      | 0         | alpha         | 1              |
      | 0         | beta          | 2              |

  # The rows a reorderer holds wait until the list names their branch, so that the rows of a branch
  # that ended never leave. An outdated list ends their branch in the same way.
  Scenario: A reorderer goes on with the rows of a branch that began while its server was away
    # As above, the partition's regular maintenance stays out of this scenario.
    Given runtime replication is configured with replica count 1 and snapshot interval "1h"
    And the production sticky scheduler is configured
    And node-1 starts with runtime-branch-expiration-scan = 1h
    And node-2 starts with runtime-branch-expiration-scan = 1h
    And node-3 starts with runtime-branch-expiration-scan = 1h
    And a 3 node nervix cluster is started
    When leadership is transferred to node "node-1"
    # The parametrizer's partition, which keeps the list of branches, stays on node-1.
    And these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE PLACEMENT steady_node DOMAIN WIDE PREFER NODES WHERE node.name = 'node-1';
      CREATE SCHEMA payment (tenant STRING, sequence I64);
      CREATE WIRE JSON SCHEMA payment_wire MODE STRICT (tenant string, sequence integer);
      CREATE WIRE JSON CODEC payment_codec FROM WIRE SCHEMA payment_wire TO SCHEMA payment;
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER tenants SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY payments SCHEMA payment PARAMETRIZED BY tenants;
      CREATE RELAY ordered_payments SCHEMA payment PARAMETRIZED BY tenants;
      CREATE VHOST edge returned-held-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/payments';
      CREATE HTTP ENDPOINT INGESTOR payments_in FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING payment_codec
        TO payments INHERIT ALL PARAMETRIZED BY tenants SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE SCHEMA payment_order (sequence I64);
      CREATE REORDERER held_payments
        FROM payments
        BY SCHEMA payment_order INHERIT sequence
        MAX TIME 1h
        PARAMETRIZED BY tenants
        TO ordered_payments INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      CREATE PLACEMENT reorderer_together FROM held_payments TO ordered_payments
        REQUIRE COLOCATION;
      START;
      RELOCATE REORDERER held_payments ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE REORDERER held_payments ONTO NODE node-3 IGNORE PREFERENCES;
      CREATE PLACEMENT reorderer_nodes FOR held_payments, ordered_payments
        REQUIRE NODES WHERE node.name IN ('node-2', 'node-3');
      """
    Then within "60s" node "node-1" eventually reports status containing "kind=reorderer name=held_payments owner=node-3 replicas=node-2"
    Given client "app" is connected to node "node-1" with cluster seeds
    When http payload is posted to node "node-1" with host "returned-held-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"alpha","sequence":1}
      """
    Then within "60s" client "app" sees reorderer "held_payments" hold 1 rows
    When these Plexus commands are executed on the leader node
      """
      SYNC IN MEMORY TO 1 REPLICAS CANCEL AFTER 60s;
      """
    And application health probes from node "node-1" to node "node-3" fail
    And application health probes from node "node-3" to node "node-1" fail
    And gossip exchanges involving node "node-3" are blocked with a "0s" send delay
    Then within "60s" node "node-1" omits node "node-3" from its live interconnect targets
    And within "60s" node "node-1" eventually reports status containing "kind=reorderer name=held_payments owner=node-2"
    # The branch of "beta" begins while node-1 cannot reach node-3.
    When http payload is posted to node "node-1" with host "returned-held-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"beta","sequence":2}
      """
    Then within "60s" client "app" sees reorderer "held_payments" hold 2 rows
    When gossip exchanges involving node "node-3" are restored
    And application health probes from node "node-1" to node "node-3" are restored
    And application health probes from node "node-3" to node "node-1" are restored
    Then within "60s" node "node-1" eventually reports status containing "kind=reorderer name=held_payments owner=node-2 replicas=node-3"
    When these Plexus commands are executed on the leader node
      """
      SYNC IN MEMORY TO 1 REPLICAS CANCEL AFTER 60s;
      """
    # From here node-3 keeps the copy it holds, so nothing node-2 does as it stops reaches it.
    And runtime state replicas stop following their owners
    And node "node-2" is stopped
    Then within "90s" node "node-1" eventually reports status containing "kind=reorderer name=held_payments owner=node-3"
    And within "60s" client "app" sees reorderer "held_payments" hold 2 rows
    And the last processor state counts 2 rows in 2 branches
    When these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION released_payments TO ordered_payments;
      ALTER REORDERER held_payments SET MAX TIME 1ms;
      """
    Then within "60s" the relay subscription receives payloads keeping the order of each key
      """
      key={"tenant":"alpha"} | "sequence":1
      key={"tenant":"beta"} | "sequence":2
      """
