Feature: Restorations that come back when their refusal passes
  A session refuses to restore a consumer, a producer or a subscription for now while its cause
  lasts, such as an endpoint its node has not installed again. Once that cause has passed, the
  restoration opens again promptly, however long the client's own restoration backoff has grown.
  Every scenario configures a backoff far longer than its bound, measures the delay from the
  moment the cause passed and needs the restoration well inside the backoff.

  # The node that executes the emitter restarts with its runtime installation held, so the
  # consumer's restoration, driven by a waiting read, is refused while the endpoint is not running.
  # Releasing the installation is the moment the cause passes; the consumer must be attached again
  # well before the client's sixty-second restoration backoff would send it again.
  @client_restoration_announcement
  Scenario Outline: A consumer refused while its emitter is installed again reads again soon after the emitter runs on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA incoming (id STRING, amount I64);
      CREATE SCHEMA outgoing (id STRING, cents I64);
      CREATE RELAY orders SCHEMA incoming UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR orders_in FROM SCHEMA incoming
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO orders INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE CLIENT CONSUMER EMITTER app_output FROM orders
        TO SCHEMA outgoing
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        INHERIT id SET cents = input.amount * 100
        BATCH MAX MESSAGES 16 MAX SIZE 1MiB FLUSH IMMEDIATE;
      START;
      """
    Then the current leader node is saved as placeholder "entry"
    Given client "app" is connected to node "{{entry}}" with a restoration backoff of "60s" up to "60s"
    When client "app" opens consumer "output" on emitter "app_output" expecting fields "id STRING, cents I64"
    And client "app" opens producer "input" on ingestor "orders_in" expecting fields "id STRING, amount I64"
    And producer "input" submits batch "before restart" with rows
      | id  | amount |
      | o-1 | 1      |
    And consumer "output" reads output batch "first"
    And output batch "first" is acknowledged
    Then batch "before restart" completes
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE EMITTER app_output;
      """
    Then the last command output owner is saved as placeholder "owner"
    When the cluster is restarted while runtime installation on node "{{owner}}" waits
    Then node "{{owner}}" reaches its runtime installation pause
    And consumer "output" reports an attachment interruption
    When consumer "output" starts waiting up to "180s" for output batch "after restart"
    Then client "app" cannot open a consumer on emitter "app_output" expecting fields "id STRING, cents I64" because "endpoint unavailable"
    When runtime installation on node "{{owner}}" is released
    And the current time is saved as timestamp placeholder "emitter installed"
    Then consumer "output" is attached again within "15s" of timestamp placeholder "emitter installed"
    When producer "input" submits batch "after restart" with rows
      | id  | amount |
      | o-2 | 2      |
    And consumer "output" finishes waiting for output batch "after restart"
    Then output batch "after restart" contains id "o-2" and cents 200
    When output batch "after restart" is acknowledged
    Then batch "after restart" completes

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # The same for a producer: the node that executes its ingestor restarts with its runtime
  # installation held, a submitted batch drives the restoration, and releasing the installation
  # is the moment the cause passes.
  @client_restoration_announcement
  Scenario Outline: A producer refused while its ingestor is installed again sends again soon after the ingestor runs on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA order_in (region STRING, order_id STRING);
      CREATE RELAY orders SCHEMA order_in UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR orders_in FROM SCHEMA order_in
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO orders INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      START;
      """
    Then the current leader node is saved as placeholder "entry"
    Given client "app" is connected to node "{{entry}}" with a restoration backoff of "60s" up to "60s"
    When client "app" opens producer "orders" on ingestor "orders_in" expecting fields "region STRING, order_id STRING"
    And producer "orders" submits batch "before restart" with rows
      | region | order_id |
      | eu     | o-1      |
    Then batch "before restart" completes
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE INGESTOR orders_in;
      """
    Then the last command output owner is saved as placeholder "owner"
    When the cluster is restarted while runtime installation on node "{{owner}}" waits
    Then node "{{owner}}" reaches its runtime installation pause
    And producer "orders" is interrupted because "session lost"
    When producer "orders" submits batch "after restart" with rows
      | region | order_id |
      | us     | o-2      |
    Then client "app" cannot open a producer on ingestor "orders_in" expecting fields "region STRING, order_id STRING" because "endpoint unavailable"
    When runtime installation on node "{{owner}}" is released
    And the current time is saved as timestamp placeholder "ingestor installed"
    Then producer "orders" is attached again within "15s" of timestamp placeholder "ingestor installed"
    And batch "after restart" completes

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # The session's node stops; the client reopens its session on another node through its seeds and
  # restores the subscription there. The stop anchors the delay, which includes the cluster noticing
  # the stopped node.
  @client_restoration_announcement
  Scenario: A subscription whose serving node stops is active again on another node soon after
    Given a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA watched_record (value STRING);
      CREATE RELAY watched SCHEMA watched_record UNPARAMETRIZED;
      START;
      """
    Then the current leader node is saved as placeholder "leader"
    And a node other than placeholder "leader" is saved as placeholder "serving"
    Given the gRPC endpoint of node "{{serving}}" is forwarded from fixture address "127.0.0.1"
    And client "subscriber" is connected to "{{forwarded_grpc}}" with cluster seeds and a restoration backoff of "60s" up to "60s"
    When client "subscriber" executes these Plexus commands
      """
      CREATE SUBSCRIPTION watching TO watched;
      """
    Then client "subscriber" subscription "watching" is active
    When node "{{serving}}" is stopped
    And the current time is saved as timestamp placeholder "serving node stopped"
    Then within "60s" client "subscriber" observes subscription "watching" interrupted
    And client "subscriber" subscription "watching" is active again within "30s" of timestamp placeholder "serving node stopped"

  # The forwarder interrupts the session while all three nodes remain live. The slow node cannot
  # report the revision that starts another domain ready until released, so the restoration
  # expires at its readiness deadline. START can wait through it. The client should reopen well
  # before its own sixty-second restoration backoff.
  @client_restoration_announcement
  Scenario: A subscription refused for a slow live node reopens when that node is ready
    Given the production sticky scheduler is configured
    And node-1 starts with runtime-readiness-propagation-bound = 1s
    And a 3 node nervix cluster is started
    And node "node-1" eventually reports leader "node-1"
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA watched_record (value STRING);
      CREATE RELAY watched SCHEMA watched_record UNPARAMETRIZED;
      START;
      """
    And client "operator" is connected to node "node-1"
    And the gRPC endpoint of node "node-1" is forwarded from fixture address "127.0.0.1"
    And client "subscriber" is connected to "{{forwarded_grpc}}" with cluster seeds and a restoration backoff of "60s" up to "60s"
    When client "subscriber" executes these Plexus commands
      """
      CREATE SUBSCRIPTION watching TO watched;
      """
    And client "operator" executes these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}}_slow;
      USE {{domain}}_slow;
      CREATE SCHEMA slow_record (value STRING);
      CREATE RELAY slow_relay SCHEMA slow_record UNPARAMETRIZED;
      """
    And runtime readiness for domain "{{domain}}_slow" on node "node-3" is paused
    And client "operator" begins executing these Plexus commands in the background
      """
      START;
      """
    Then within "60s" node "node-3" reaches its runtime readiness pause for domain "{{domain}}_slow"
    When the TCP forwarder at "127.0.0.1" stops
    Then within "60s" client "subscriber" observes subscription "watching" interrupted
    When client "subscriber" executes these Plexus commands
      """
      DESCRIBE DOMAIN;
      """
    Then within "60s" client "subscriber" observes subscription "watching" refused waiting for runtime readiness on node "node-3"
    When the current time is saved as timestamp placeholder "slow node released"
    And runtime readiness for domain "{{domain}}_slow" on node "node-3" is released
    Then client "subscriber" subscription "watching" is active again within "15s" of timestamp placeholder "slow node released"
    And within "60s" the background Plexus execution reaches a successful outcome

  # The first reopening after the session moves is refused for now, and the client attaches its
  # open transaction to the new session, so the next one is refused because the session holds a
  # transaction. Ending the transaction is the moment that cause passes.
  @client_restoration_announcement
  Scenario Outline: A subscription refused while its client's transaction is open is active again soon after the transaction ends on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA watched_record (value STRING);
      CREATE RELAY watched SCHEMA watched_record UNPARAMETRIZED;
      START;
      """
    Then the current leader node is saved as placeholder "leader"
    Given the gRPC endpoint of node "{{leader}}" is forwarded from fixture address "127.0.0.1"
    And client "subscriber" is connected to "{{forwarded_grpc}}" with cluster seeds and a restoration backoff of "30s" up to "30s"
    When client "subscriber" executes these Plexus commands
      """
      CREATE SUBSCRIPTION watching TO watched;
      """
    And client "subscriber" executes these Plexus commands
      """
      BEGIN;
      """
    And every node refuses the next subscription it is asked to open as unavailable
    And the TCP forwarder at "127.0.0.1" stops
    Then within "30s" client "subscriber" observes subscription "watching" interrupted
    And within "30s" client "subscriber" observes a restoration of subscription "watching" refused as "Unavailable"
    And within "90s" client "subscriber" observes a restoration of subscription "watching" refused as "InTransaction"
    When client "subscriber" executes these Plexus commands
      """
      COMMIT;
      """
    And the current time is saved as timestamp placeholder "transaction ended"
    Then client "subscriber" subscription "watching" is active again within "10s" of timestamp placeholder "transaction ended"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
