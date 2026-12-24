@returning_former_owner
Feature: A former owner's last list of branches belongs to its own time as owner
  A server the cluster takes for lost may still run. Once it is heard again it learns that another
  server owns its work, saves its list of branches a last time and becomes the replica of the new
  owner. That list belongs to the time before the takeover, whatever number it carries. The replica
  therefore takes the new owner's list, and a branch that began there goes on when the new owner is
  lost in its turn.

  Scenario: A branch that began while its former owner was away outlives the new owner
    # Snapshots and expiration scans an hour apart save no list of branches on a cadence. The new
    # owners therefore go on from the lists saved as "alpha" began, while every batch after that
    # numbers the former owner's list one higher.
    Given a 3 node nervix-server process cluster is started with these command-line options
      | option                           | value |
      | --runtime-branch-expiration-scan | 1h    |
    And the server process cluster leader is saved as placeholder "steady"
    And a server process cluster node other than placeholder "steady" is saved as placeholder "owner"
    And a server process cluster node other than placeholders "steady" and "owner" is saved as placeholder "successor"
    And the server process cluster is configured with these Plexus commands
      """
      ALTER CLUSTER SET RUNTIME_STATE_REPLICA_COUNT = 1, RUNTIME_STATE_SNAPSHOT_INTERVAL = 1h,
        NODE_UNAVAILABILITY_TIMEOUT = 2m;
      CORDON NODE {{successor}};
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA payment (tenant STRING, payment_id STRING);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE SCHEMA payment_pair (tenant STRING, payments I64);
      CREATE PLACEMENT first_home DOMAIN WIDE PREFER NODES WHERE node.name = '{{owner}}';
      """
    And client "app" is connected to server process node "{{steady}}"
    # The parametrizer's partition goes to the owner of its relays when one transaction creates them
    # together, and the cordon leaves only the steady node to keep its replica. So the owner's loss
    # moves the partition to the steady node, and the window to the successor. The partition's list
    # there is as old as "alpha", and numbers the window's next branch lower than the former owner's
    # last list.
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
      UNCORDON NODE {{successor}};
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
      RELOCATE WINDOW PROCESSOR payment_window ONTO NODE {{owner}} IGNORE PREFERENCES;
      CREATE PLACEMENT window_nodes FOR payment_window, payment_pairs
        REQUIRE NODES WHERE node.name IN ('{{owner}}', '{{successor}}');
      """
    Then within "60s" the server process cluster reports status with
      """
      kind=window_processor | name=payment_window | owner={{owner}} | replicas={{successor}}
      """
    # Every batch completes a pair, so the window of "alpha" is empty after each of them.
    When within "60s" client "app" opens producer "payments" on ingestor "payments_in" expecting fields "tenant STRING, payment_id STRING"
    And producer "payments" completes 31 batches one after another, each with rows
      | tenant | payment_id |
      | alpha  | first      |
      | alpha  | second     |
    And these Plexus commands are executed on the server process cluster
      """
      ALTER CLUSTER SET NODE_UNAVAILABILITY_TIMEOUT = 4s;
      """
    And server process node "{{owner}}" receives SIGSTOP
    Then within "60s" the server process cluster reports status with
      """
      kind=window_processor | name=payment_window | owner={{successor}}
      """
    And the log of server process node "{{steady}}" eventually contains 'node="parametrizer tenants" promoted_replica=' 1 times
    When producer "payments" submits batch "beta-first" with rows
      | tenant | payment_id |
      | beta   | first      |
    Then batch "beta-first" completes
    And within "60s" client "app" sees window "payment_window" hold 1 rows
    When server process node "{{owner}}" receives SIGCONT
    Then within "120s" the server process cluster reports status with
      """
      kind=window_processor | name=payment_window | owner={{successor}} | replicas={{owner}}
      """
    # A replica takes the newest copy of a window about a second after its owner formed it. No
    # public read shows what a replica holds, so this wait leaves a busy host ample time.
    When physical time passes for "20s"
    And server process node "{{successor}}" receives SIGKILL
    Then server process node "{{successor}}" is terminated by SIGKILL
    And within "60s" the server process cluster reports status with
      """
      kind=window_processor | name=payment_window | owner={{owner}}
      """
    And within "60s" client "app" sees window "payment_window" hold 1 rows
    And the last processor state counts 1 rows in 1 branches
    When producer "payments" submits batch "beta-second" with rows
      | tenant | payment_id |
      | beta   | second     |
    Then batch "beta-second" completes
    And within "60s" client "app" sees window "payment_window" hold 0 rows
