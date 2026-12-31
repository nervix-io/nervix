@domain_sync @domain_sync_servers
Feature: SYNC waits for a server that is down and never claims a safety it did not reach
  A server that keeps copies can be down for a moment. A SYNC that needs it waits, says so, and goes
  on once the server is back. A server that ran a part of the domain and is gone took along what it
  had not saved, so a SYNC that asked for that part fails and names it. While another server is being
  prepared to take a part over, a SYNC calls nothing of that part safe.

  # The server that is down keeps copies and runs nothing, so the graph goes on without it. All of
  # the graph starts while that server takes no work, and it gets its copies once it does.
  @domain_sync_replica_down
  Scenario: A SYNC waits for a replica that is down, ends on request or by its limit, and succeeds once the replica is back
    Given a 3 node nervix-server process cluster is started with state snapshot interval "10h"
    And the server process cluster leader is saved as placeholder "leader"
    And a server process cluster node other than placeholder "leader" is saved as placeholder "replica"
    And the server process cluster is configured with these Plexus commands
      """
      ALTER CLUSTER SET RUNTIME_STATE_REPLICA_COUNT = 2, NODE_UNAVAILABILITY_TIMEOUT = 5m;
      CORDON NODE {{replica}};
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA payment (tenant STRING, payment_id STRING);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE SCHEMA payment_key (payment_id STRING);
      CREATE SCHEMA payment_count (tenant STRING, count I64);
      CREATE PARAMETRIZER tenants SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY payments SCHEMA payment PARAMETRIZED BY tenants
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY unique_payments SCHEMA payment PARAMETRIZED BY tenants;
      CREATE RELAY payment_counts SCHEMA payment_count PARAMETRIZED BY tenants;
      CREATE CLIENT PRODUCER INGESTOR payments_in FROM SCHEMA payment
        MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO payments INHERIT ALL PARAMETRIZED BY tenants SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE DEDUPLICATOR ledger FROM payments
        DEDUPLICATE ON SCHEMA payment_key INHERIT payment_id
        MAX TIME 1h PARAMETRIZED BY tenants TO unique_payments INHERIT ALL FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR payment_window FROM unique_payments
        WIDTH 100 MESSAGES 1h DURATION STEP 100 MESSAGES MAX STATE SIZE 1MiB PARAMETRIZED BY tenants
        TO payment_counts SET tenant = FIRST(input.tenant), count = COUNT(input.payment_id);
      START;
      UNCORDON NODE {{replica}};
      """
    And client "operator" is connected to server process node "{{leader}}"
    And client "observer" is connected to server process node "{{leader}}"
    And client "canceller" is connected to server process node "{{leader}}"
    Then within "60s" the server process cluster reports status with
      """
      kind=relay name=payments | replicas= | {{replica}}
      kind=deduplicator name=ledger | replicas= | {{replica}}
      kind=window_processor name=payment_window | replicas= | {{replica}}
      """
    When within "60s" client "observer" opens producer "payments" on ingestor "payments_in" expecting fields "tenant STRING, payment_id STRING"
    And producer "payments" submits batch "before" with rows
      | tenant | payment_id |
      | alpha  | paid-1     |
      | beta   | paid-1     |
      | alpha  | paid-2     |
    Then batch "before" completes
    When server process node "{{replica}}" receives SIGKILL
    Then server process node "{{replica}}" is terminated by SIGKILL
    When client "operator" submits this Plexus command request
      """
      SYNC DURABLE TO ALL REPLICAS CANCEL AFTER 3s;
      """
    Then the typed sync report is
      """
      domain: {{domain}}
      level: DURABLE TO ALL REPLICAS
      ending: cancelled after 3s
      ingestor payments_in: cancelled, 2 asked, waiting for replicas on {{replica}}
      parametrizer tenants: cancelled, 2 asked, waiting for replicas on {{replica}}
      relay payments: cancelled, 2 asked, waiting for replicas on {{replica}}
      deduplicator ledger: cancelled, 2 asked, waiting for replicas on {{replica}}
      window_processor payment_window: cancelled, 2 asked, waiting for replicas on {{replica}}
      """
    And the last command error contains
      """
      waited for replicas on {{replica}}
      """
    When client "operator" begins this Plexus command request in the background
      """
      SYNC IN MEMORY TO 2 REPLICAS;
      """
    Then the only waiting operation id client "observer" sees is eventually saved as placeholder "operation"
    And within "60s" client "observer" eventually reads "SHOW OPERATIONS;" with
      """
      operation id={{operation}} kind=sync domain={{domain}} since=
      waits_for=replicas on {{replica}}
      """
    # The graph takes its input while the statement waits.
    When producer "payments" submits batch "meanwhile" with rows
      | tenant | payment_id |
      | beta   | paid-2     |
      | alpha  | paid-2     |
    Then batch "meanwhile" completes
    # The SYNC ends at once. The CANCEL itself answers like every durable command, once each server
    # that counts as available knows of it, and the server that is down still counts here.
    When client "canceller" begins this Plexus command request in the background
      """
      CANCEL '{{operation}}';
      """
    Then within "60s" the background command request of client "operator" ends
    And the typed sync report is
      """
      domain: {{domain}}
      level: IN MEMORY TO 2 REPLICAS
      ending: cancelled on request
      ingestor payments_in: cancelled, 2 asked, waiting for replicas on {{replica}}
      parametrizer tenants: cancelled, 2 asked, waiting for replicas on {{replica}}
      relay payments: cancelled, 2 asked, waiting for replicas on {{replica}}
      deduplicator ledger: cancelled, 2 asked, waiting for replicas on {{replica}}
      window_processor payment_window: cancelled, 2 asked, waiting for replicas on {{replica}}
      """
    When client "operator" begins this Plexus command request in the background
      """
      SYNC DURABLE TO ALL REPLICAS;
      """
    Then the only waiting operation id client "observer" sees is eventually saved as placeholder "waiting"
    When server process node "{{replica}}" restarts from its existing database
    Then within "120s" the background command request of client "operator" ends
    And the typed sync report is
      """
      domain: {{domain}}
      level: DURABLE TO ALL REPLICAS
      ending: reached
      ingestor payments_in: reached, 2 asked
      parametrizer tenants: reached, 2 asked
      relay payments: reached, 2 asked
      deduplicator ledger: reached, 2 asked
      window_processor payment_window: reached, 2 asked
      """
    And within "60s" the background command request of client "canceller" ends
    And the last command output contains
      """
      it was waiting for
      """
    And the last command output contains
      """
      replicas on {{replica}}
      """
    And within "60s" client "observer" eventually reads "SHOW OPERATIONS;" with
      """
      no operation waits
      """
    And within "60s" client "observer" sees deduplicator "ledger" hold 4 rows
    And the last processor state counts 4 rows in 2 branches
    And within "60s" client "observer" sees window "payment_window" hold 4 rows
    And the last processor state counts 4 rows in 2 branches

  # Every server runs a part of an endpoint. One that is killed for good takes along what its part
  # had not saved, and nothing else of the domain runs there.
  @domain_sync_server_lost
  Scenario: A SYNC that asked a server for its part of an endpoint fails once that server is lost
    Given a 3 node nervix-server process cluster is started with state snapshot interval "10h"
    And the server process cluster leader is saved as placeholder "leader"
    And a server process cluster node other than placeholder "leader" is saved as placeholder "lost"
    And the server process cluster is configured with these Plexus commands
      """
      ALTER CLUSTER SET NODE_UNAVAILABILITY_TIMEOUT = 5m;
      CORDON NODE {{lost}};
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA payment (tenant STRING, payment_id STRING);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE SCHEMA payment_count (tenant STRING, count I64);
      CREATE WIRE JSON SCHEMA payment_wire MODE STRICT (tenant string, payment_id string);
      CREATE WIRE JSON CODEC payment_codec FROM WIRE SCHEMA payment_wire TO SCHEMA payment;
      CREATE PARAMETRIZER tenants SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY payments SCHEMA payment PARAMETRIZED BY tenants;
      CREATE RELAY payment_counts SCHEMA payment_count PARAMETRIZED BY tenants;
      CREATE VHOST edge sync-servers-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT payment_ingress ON edge PATH '/payments';
      CREATE HTTP ENDPOINT INGESTOR payments_in FROM payment_ingress MODE ACK MAX 8 ACK TIMEOUT 30s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING payment_codec
        TO payments INHERIT ALL PARAMETRIZED BY tenants SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR payment_window FROM payments
        WIDTH 100 MESSAGES 1h DURATION STEP 100 MESSAGES MAX STATE SIZE 1MiB PARAMETRIZED BY tenants
        TO payment_counts SET tenant = FIRST(input.tenant), count = COUNT(input.payment_id);
      START;
      UNCORDON NODE {{lost}};
      """
    And client "operator" is connected to server process node "{{leader}}"
    And client "observer" is connected to server process node "{{leader}}"
    When server process node "{{lost}}" eventually acknowledges http payload with host "sync-servers-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"alpha","payment_id":"paid-1"}
      """
    And server process node "{{lost}}" acknowledges one http payload with host "sync-servers-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"beta","payment_id":"paid-1"}
      """
    And server process node "{{lost}}" receives SIGKILL
    Then server process node "{{lost}}" is terminated by SIGKILL
    When client "operator" begins this Plexus command request in the background
      """
      SYNC DURABLE TO OWNER;
      """
    # The server may still come back, so nothing is decided yet.
    Then within "60s" client "observer" eventually reads "SHOW OPERATIONS;" with
      """
      waits_for=its owner to begin
      """
    When client "observer" executes these Plexus commands
      """
      ALTER CLUSTER SET NODE_UNAVAILABILITY_TIMEOUT = 4s;
      """
    Then within "60s" the background command request of client "operator" ends
    And the typed sync report is
      """
      domain: {{domain}}
      level: DURABLE TO OWNER
      ending: failed
      ingestor payments_in: reached, 0 asked, on 2 servers
      ingestor payments_in: failed, its owner was lost
      parametrizer tenants: reached, 0 asked
      window_processor payment_window: reached, 0 asked
      """
    And the last command error contains
      """
      ingestor 'payments_in' on '{{lost}}': failed, because its owner was lost
      """
    # The servers that are left have the whole domain now, so the same statement succeeds.
    When client "operator" executes these Plexus commands
      """
      SYNC DURABLE TO OWNER;
      """
    Then the typed sync report is
      """
      domain: {{domain}}
      level: DURABLE TO OWNER
      ending: reached
      ingestor payments_in: reached, 0 asked, on 2 servers
      parametrizer tenants: reached, 0 asked
      window_processor payment_window: reached, 0 asked
      """
    And within "60s" client "observer" sees window "payment_window" hold 2 rows

  # The leader counts node-3 as lost and has node-1 choose the copy it will go on from. The schedule
  # that moves the ledger is held back right there. Then node-3 answers again. What it saves and
  # copies from there on is not in the chosen copy, so the second SYNC must not call it safe. If
  # node-3 falls silent once more, the held schedule is applied all the same. If it does not, the
  # schedule is given up and the ledger stays where it is.
  @domain_sync_takeover
  Scenario Outline: A SYNC waits for a partition whose takeover is prepared, and has <ending> once the takeover is <settled>
    Given runtime replication is configured with replica count 1 and snapshot interval "10h"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And node "node-1" eventually reports leader "node-1"
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CORDON NODE node-2;
      CORDON NODE node-3;
      CREATE SCHEMA payment (tenant STRING, payment_id STRING);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE SCHEMA payment_key (payment_id STRING);
      CREATE WIRE JSON SCHEMA payment_wire MODE STRICT (tenant string, payment_id string);
      CREATE WIRE JSON CODEC payment_codec FROM WIRE SCHEMA payment_wire TO SCHEMA payment;
      CREATE PARAMETRIZER tenants SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY payments SCHEMA payment PARAMETRIZED BY tenants;
      CREATE RELAY unique_payments SCHEMA payment PARAMETRIZED BY tenants;
      CREATE VHOST edge sync-takeover-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT payment_ingress ON edge PATH '/payments';
      CREATE HTTP ENDPOINT INGESTOR payments_in FROM payment_ingress MODE ACK MAX 8 ACK TIMEOUT 30s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING payment_codec
        TO payments INHERIT ALL PARAMETRIZED BY tenants SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE DEDUPLICATOR ledger FROM payments
        DEDUPLICATE ON SCHEMA payment_key INHERIT payment_id
        MAX TIME 1h PARAMETRIZED BY tenants TO unique_payments INHERIT ALL FLUSH IMMEDIATE;
      START;
      UNCORDON NODE node-3;
      RELOCATE DEDUPLICATOR ledger ONTO NODE node-3 IGNORE PREFERENCES;
      """
    And client "operator" is connected to the leader node
    When http payload is acknowledged within "30s" by node "node-1" with host "sync-takeover-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"alpha","payment_id":"paid-1"}
      """
    And http payload is acknowledged within "30s" by node "node-1" with host "sync-takeover-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"beta","payment_id":"paid-1"}
      """
    And client "operator" executes these Plexus commands
      """
      SYNC IN MEMORY TO 1 REPLICAS;
      """
    Then the typed sync report says the sync was "reached"
    Given the first forced recovery publication is paused
    When application health probes from node "node-1" to node "node-3" fail
    Then within "60s" node "node-1" reports node "node-3" lost
    And the first forced recovery publication reaches its pause
    When application health probes from node "node-1" to node "node-3" are restored
    Then within "30s" node "node-1" reports node "node-3" not lost
    When http payload is acknowledged within "30s" by node "node-1" with host "sync-takeover-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"alpha","payment_id":"paid-2"}
      """
    And http payload is acknowledged within "30s" by node "node-1" with host "sync-takeover-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"beta","payment_id":"paid-2"}
      """
    And this Plexus command request begins executing in the background on the leader node
      """
      SYNC IN MEMORY TO 1 REPLICAS;
      """
    Then within "60s" client "operator" eventually reads "SHOW OPERATIONS;" with
      """
      waits_for=its owner to begin
      """
    And the background command request has not completed within "2s"
    When application health probes from node "node-1" to node "node-3" <probes>
    Then within "60s" node "node-1" reports node "node-3" <standing>
    When the first forced recovery publication is released
    Then within "60s" the background command request ends
    And the typed sync report says the sync was "<ending>"
    And the typed sync report has deduplicator "ledger" once, on node "node-3"
    # The first SYNC called these safe, so whichever server has the ledger now still knows them.
    And within "60s" client "operator" sees deduplicator "ledger" hold at least "2" rows
    When client "operator" executes these Plexus commands
      """
      SHOW DEDUPLICATOR ledger STATE keys WHERE state.payment_id = 'paid-1' FORMAT JSON;
      """
    Then the last processor state section "keys" rows match
      """
      {"branch":{"tenant":"alpha"},"fields":{"payment_id":"paid-1"}}
      {"branch":{"tenant":"beta"},"fields":{"payment_id":"paid-1"}}
      """

    Examples:
      | probes       | standing | settled  | ending  |
      | fail         | lost     | applied  | failed  |
      | are restored | not lost | given up | reached |

  # Every server runs a part of an endpoint and saves it for itself. The cluster numbers the runs of
  # such an endpoint by its first server alone. When that server starts again, the other servers still
  # have what they had, and the statement asks them for nothing else.
  @domain_sync_first_server_restarted
  Scenario: A SYNC covers the part of an endpoint on every server after the first server started again
    Given a 3 node nervix-server process cluster is started with state snapshot interval "10h"
    And the server process cluster is configured with these Plexus commands
      """
      ALTER CLUSTER SET NODE_UNAVAILABILITY_TIMEOUT = 5m;
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA payment (tenant STRING, payment_id STRING);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE SCHEMA payment_count (tenant STRING, count I64);
      CREATE WIRE JSON SCHEMA payment_wire MODE STRICT (tenant string, payment_id string);
      CREATE WIRE JSON CODEC payment_codec FROM WIRE SCHEMA payment_wire TO SCHEMA payment;
      CREATE PARAMETRIZER tenants SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY payments SCHEMA payment PARAMETRIZED BY tenants;
      CREATE RELAY payment_counts SCHEMA payment_count PARAMETRIZED BY tenants;
      CREATE VHOST edge sync-servers-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT payment_ingress ON edge PATH '/payments';
      CREATE HTTP ENDPOINT INGESTOR payments_in FROM payment_ingress MODE ACK MAX 8 ACK TIMEOUT 30s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING payment_codec
        TO payments INHERIT ALL PARAMETRIZED BY tenants SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR payment_window FROM payments
        WIDTH 100 MESSAGES 1h DURATION STEP 100 MESSAGES MAX STATE SIZE 1MiB PARAMETRIZED BY tenants
        TO payment_counts SET tenant = FIRST(input.tenant), count = COUNT(input.payment_id);
      START;
      """
    When server process node "node-1" eventually acknowledges http payload with host "sync-servers-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"alpha","payment_id":"paid-1"}
      """
    And server process node "node-2" eventually acknowledges http payload with host "sync-servers-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"beta","payment_id":"paid-1"}
      """
    And server process node "node-1" receives SIGKILL
    Then server process node "node-1" is terminated by SIGKILL
    When server process node "node-1" restarts from its existing database
    And server process node "node-1" eventually acknowledges http payload with host "sync-servers-{{test_id}}.example.com" path "/payments"
      """
      {"tenant":"gamma","payment_id":"paid-1"}
      """
    # The server that led the cluster may be the one that was killed.
    Given the server process cluster leader is saved as placeholder "leader"
    And client "operator" is connected to server process node "{{leader}}"
    When client "operator" begins this Plexus command request in the background
      """
      SYNC DURABLE TO OWNER;
      """
    Then within "60s" the background command request of client "operator" ends
    And the typed sync report is
      """
      domain: {{domain}}
      level: DURABLE TO OWNER
      ending: reached
      ingestor payments_in: reached, 0 asked, on 3 servers
      parametrizer tenants: reached, 0 asked
      window_processor payment_window: reached, 0 asked
      """

  # A relay moves twice, and one server keeps a copy of its rows all along. That server then starts
  # again from the copy on its own disk. It takes the owner's next rows like the other replica does,
  # however often each server has set up its part of the relay before.
  @domain_sync_replica_restarted
  Scenario: A SYNC reaches a replica that started again after the relay it copies had moved
    Given a 3 node nervix-server process cluster is started with state snapshot interval "10h"
    And the server process cluster leader is saved as placeholder "leader"
    And a server process cluster node other than placeholder "leader" is saved as placeholder "first"
    And a server process cluster node other than placeholders "leader" and "first" is saved as placeholder "replica"
    And the server process cluster is configured with these Plexus commands
      """
      ALTER CLUSTER SET RUNTIME_STATE_REPLICA_COUNT = 2, NODE_UNAVAILABILITY_TIMEOUT = 5m;
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA payment (tenant STRING, payment_id I64);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER tenants SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY payments SCHEMA payment PARAMETRIZED BY tenants
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE CLIENT PRODUCER INGESTOR payments_in FROM SCHEMA payment
        MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO payments INHERIT ALL PARAMETRIZED BY tenants SET tenant = message.tenant
        FLUSH IMMEDIATE;
      START;
      SYNC DURABLE TO ALL REPLICAS;
      """
    And client "operator" is connected to server process node "{{leader}}"
    When client "operator" executes these Plexus commands
      """
      RELOCATE RELAY payments ONTO NODE {{first}} IGNORE PREFERENCES;
      SYNC DURABLE TO ALL REPLICAS;
      RELOCATE RELAY payments ONTO NODE {{leader}} IGNORE PREFERENCES;
      """
    And within "60s" client "operator" opens producer "payments" on ingestor "payments_in" expecting fields "tenant STRING, payment_id I64"
    And producer "payments" submits batch "before" with rows
      | tenant | payment_id |
      | alpha  | 1          |
      | beta   | 1          |
    Then batch "before" completes
    When client "operator" executes these Plexus commands
      """
      SYNC DURABLE TO ALL REPLICAS;
      """
    And server process node "{{replica}}" receives SIGKILL
    Then server process node "{{replica}}" is terminated by SIGKILL
    When server process node "{{replica}}" restarts from its existing database
    And producer "payments" submits batch "after" with rows
      | tenant | payment_id |
      | beta   | 2          |
      | alpha  | 2          |
    Then batch "after" completes
    When client "operator" submits this Plexus command request
      """
      SYNC DURABLE TO ALL REPLICAS CANCEL AFTER 60s;
      """
    Then the typed sync report is
      """
      domain: {{domain}}
      level: DURABLE TO ALL REPLICAS
      ending: reached
      ingestor payments_in: reached, 2 asked
      parametrizer tenants: reached, 2 asked
      relay payments: reached, 2 asked
      """

  # A disk that failed once can no longer promise anything, so the server that has it stops. The
  # statement must not answer that the state is on that disk.
  @domain_sync_disk_failure
  Scenario: A SYNC whose owner cannot force the state to its disk fails and says that the owner was lost
    Given a 3 node process cluster snapshots runtime state every "300s" and can fail local database operation "node:runtime_state:sync"
    And the server process cluster leader is saved as placeholder "leader"
    And a server process cluster node other than placeholder "leader" is saved as placeholder "owner"
    And a server process cluster node other than placeholders "leader" and "owner" is saved as placeholder "spare"
    And the server process cluster is configured with these Plexus commands
      """
      CORDON NODE {{leader}};
      CORDON NODE {{spare}};
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA payment (tenant STRING, payment_id STRING);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE SCHEMA payment_count (tenant STRING, count I64);
      CREATE PARAMETRIZER tenants SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY payments SCHEMA payment PARAMETRIZED BY tenants;
      CREATE RELAY payment_counts SCHEMA payment_count PARAMETRIZED BY tenants;
      CREATE CLIENT PRODUCER INGESTOR payments_in FROM SCHEMA payment
        MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO payments INHERIT ALL PARAMETRIZED BY tenants SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR payment_window FROM payments
        WIDTH 100 MESSAGES 1h DURATION STEP 100 MESSAGES MAX STATE SIZE 1MiB PARAMETRIZED BY tenants
        TO payment_counts SET tenant = FIRST(input.tenant), count = COUNT(input.payment_id);
      START;
      UNCORDON NODE {{leader}};
      UNCORDON NODE {{spare}};
      """
    And client "operator" is connected to server process node "{{leader}}"
    When within "60s" client "operator" opens producer "payments" on ingestor "payments_in" expecting fields "tenant STRING, payment_id STRING"
    And producer "payments" submits batch "before" with rows
      | tenant | payment_id |
      | alpha  | paid-1     |
      | beta   | paid-1     |
    Then batch "before" completes
    When the next armed local database operation of process node "{{owner}}" fails
    And client "operator" begins this Plexus command request in the background
      """
      SYNC DURABLE TO OWNER;
      """
    Then process node "{{owner}}" exits with failure within "60s" after the database trigger
    And the process log of node "{{owner}}" contains "fatal failure requires immediate process exit: cause=local node database failed to sync runtime state"
    And within "120s" the background command request of client "operator" ends
    And the typed sync report is
      """
      domain: {{domain}}
      level: DURABLE TO OWNER
      ending: failed
      ingestor payments_in: failed, its owner was lost
      parametrizer tenants: failed, its owner was lost
      window_processor payment_window: failed, its owner was lost
      """
    And the last command error contains
      """
      the SYNC DURABLE TO OWNER of domain '{{domain}}' failed; 0 of 3 partitions had reached it, and what was saved stays saved
      """
