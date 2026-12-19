Feature: Client emitters
  Applications receive constructed Arrow batches from domain-owned emitters and explicitly
  acknowledge their processing before an attached producer completes.

  @client_emitter @emitter_payload_observations
  Scenario Outline: A client emitter keeps two source relays and two branches distinct
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA incoming (id STRING, amount I64, tenant STRING);
      CREATE SCHEMA outgoing (id STRING, cents I64);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER tenants SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY orders SCHEMA incoming PARAMETRIZED BY tenants;
      CREATE RELAY invoices SCHEMA incoming PARAMETRIZED BY tenants;
      CREATE CLIENT PRODUCER INGESTOR ingestor_in
        FROM SCHEMA incoming
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO orders INHERIT ALL PARAMETRIZED BY tenants SET tenant = message.tenant
          FLUSH IMMEDIATE
        TO invoices INHERIT ALL PARAMETRIZED BY tenants SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE CLIENT CONSUMER EMITTER app_output FROM orders, invoices
        TO SCHEMA outgoing
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        INHERIT id SET cents = input.amount * 100
        BATCH MAX MESSAGES 16 MAX SIZE 1MiB FLUSH IMMEDIATE;
      START;
      """
    And client "app" is connected to the leader node
    When client "app" opens consumer "output" on emitter "app_output" expecting fields "id STRING, cents I64"
    And client "app" opens producer "input" on ingestor "ingestor_in" expecting fields "id STRING, amount I64, tenant STRING"
    And producer "input" submits batch "two tenants" with rows
      | id  | amount | tenant |
      | o-1 | 1      | acme   |
      | o-2 | 2      | globex |
    And consumer "output" reads output batch "first"
    Then batch "two tenants" remains pending for "200ms"
    When output batch "first" is acknowledged
    And consumer "output" reads output batch "second"
    And output batch "second" is acknowledged
    And consumer "output" reads output batch "third"
    Then batch "two tenants" remains pending for "200ms"
    When output batch "third" is acknowledged
    And consumer "output" reads output batch "fourth"
    Then output batches "first, second, third, fourth" cover both sources and branches
    And batch "two tenants" remains pending for "200ms"
    When output batch "fourth" is acknowledged
    Then batch "two tenants" completes
    And within "30s" DESCRIBE EMITTER "app_output" on the leader node contains
      """
      batch container: Arrow IPC batch
      """
    And within "30s" DESCRIBE EMITTER "app_output" on the leader node contains
      """
      payloads: 4 source_messages=4
      """
    And the last command output owner is saved as placeholder "metrics_owner"
    And node "{{metrics_owner}}" observability metric "nervix_emitter_payload_encoded_bytes_total" with labels eventually reaches at least 1
      """
      emitter="app_output"
      """
    And node "{{metrics_owner}}" observability metric "nervix_emitter_prepared_bytes" with labels eventually equals 0
      """
      emitter="app_output"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @client_emitter
  Scenario Outline: Two client emitters deliver independent copies before attached input completes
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
      CREATE CLIENT CONSUMER EMITTER first_output FROM orders
        TO SCHEMA outgoing
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        INHERIT id SET cents = input.amount * 100
        BATCH MAX MESSAGES 16 MAX SIZE 1MiB FLUSH IMMEDIATE;
      CREATE CLIENT CONSUMER EMITTER second_output FROM orders
        TO SCHEMA outgoing
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        INHERIT id SET cents = input.amount * 100
        BATCH MAX MESSAGES 16 MAX SIZE 1MiB FLUSH IMMEDIATE;
      START;
      """
    And <session> is connected to the leader node
    When <session> opens consumer "first" on emitter "first_output" expecting fields "id STRING, cents I64"
    And <session> opens consumer "second" on emitter "second_output" expecting fields "id STRING, cents I64"
    And <session> opens producer "input" on ingestor "orders_in" expecting fields "id STRING, amount I64"
    And producer "input" submits batch "shared input" with rows
      | id  | amount |
      | o-1 | 12     |
    And consumer "first" reads output batch "first copy"
    And consumer "second" reads output batch "second copy"
    Then output batch "first copy" contains id "o-1" and cents 1200
    And output batch "second copy" contains id "o-1" and cents 1200
    And batch "shared input" remains pending for "200ms"
    When output batch "first copy" is acknowledged
    Then batch "shared input" remains pending for "200ms"
    When output batch "second copy" is acknowledged
    Then batch "shared input" completes

    Examples:
      | cluster_size | session                     |
      | 1            | client "app"                |
      | 3            | WebSocket session "browser" |

  @client_emitter @client_io_03_emitter @client_io_03_consumer_restore @deloxide_stress
  Scenario Outline: A producer and consumer resume their unchanged endpoint after a session restart
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE PACED DOMAIN {{domain}} WITH PERIOD 100ms SKEW 100ms;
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
      START AT '2030-01-01T00:00:00Z' TIME RATE 2.0;
      """
    And client "app" is connected to the leader node
    When client "app" opens consumer "output" on emitter "app_output" expecting fields "id STRING, cents I64"
    And client "app" opens producer "input" on ingestor "orders_in" expecting fields "id STRING, amount I64" with a window of 1 batch and "32MiB"
    Then client "app" cannot open a producer on ingestor "orders_in" expecting fields "id STRING, amount I64" because "session capacity exhausted"
    When client "app" executes these Plexus commands
      """
      ATTACH DOMAIN CLOCK;
      """
    And producer "input" submits batch "before restart" with rows
      | id  | amount |
      | o-1 | 1      |
    And consumer "output" reads output batch "first"
    And output batch "first" is acknowledged
    Then batch "before restart" completes
    When the cluster is restarted
    And producer "input" submits batch "after restart" with rows
      | id  | amount |
      | o-2 | 2      |
    Then consumer "output" reports an attachment interruption
    When consumer "output" reads output batch "second"
    Then output batch "second" contains id "o-2" and cents 200
    And within "10s" client "app" reports an interruption of its attached domain clock
    And within "10s" client "app" receives a tick for its attached domain clock
    When output batch "second" is acknowledged
    Then batch "after restart" completes

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @client_emitter @client_io_03_emitter @client_io_03_generation @deloxide_stress
  Scenario Outline: Stopping and restarting a domain closes the consumer and creates a new endpoint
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
    And <session> is connected to the leader node
    When <session> opens consumer "before stop" on emitter "app_output" expecting fields "id STRING, cents I64"
    And these Plexus commands are executed on the leader node
      """
      STOP;
      """
    Then consumer "before stop" eventually ends
    And <session> cannot open a consumer on emitter "app_output" expecting fields "id STRING, cents I64" because "domain stopped"
    When these Plexus commands are executed on the leader node
      """
      START;
      """
    Then consumer "before stop" requires an explicit new open
    When <session> opens consumer "after start" on emitter "app_output" expecting fields "id STRING, cents I64"
    And <session> opens producer "input" on ingestor "orders_in" expecting fields "id STRING, amount I64"
    And producer "input" submits batch "after start input" with rows
      | id  | amount |
      | o-2 | 2      |
    And consumer "after start" reads output batch "after start output"
    Then output batch "after start output" contains id "o-2" and cents 200
    When output batch "after start output" is acknowledged
    Then batch "after start input" completes

    Examples:
      | cluster_size | session                     |
      | 1            | client "app"                |
      | 3            | WebSocket session "browser" |

  @client_emitter
  Scenario Outline: A client emitter declares its output schema, acknowledgement and batch contract
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA incoming (id STRING, amount I64);
      CREATE SCHEMA outgoing (id STRING, cents I64);
      CREATE RELAY orders SCHEMA incoming UNPARAMETRIZED;
      CREATE CLIENT CONSUMER EMITTER app_output FROM orders
        TO SCHEMA outgoing
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        INHERIT id
        SET cents = input.amount * 100
        BATCH MAX MESSAGES 16 MAX SIZE 1MiB
        FLUSH IMMEDIATE;
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE EMITTER app_output;
      """
    Then the last command output contains
      """
      TO SCHEMA outgoing
      """
    And the last command output contains
      """
      MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
      """
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE EMITTER app_output;
      """
    Then the last command output contains
      """
      body: native Arrow
      """
    And the last command output contains
      """
      to: CLIENT CONSUMER SCHEMA outgoing
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER CLIENT CONSUMER EMITTER app_output SET TO SCHEMA outgoing
        MODE ACK PARALLEL MAX 2 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s;
      SHOW CREATE EMITTER app_output;
      """
    Then the last command output contains
      """
      MODE ACK PARALLEL MAX 2 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
      """
    When these Plexus commands are executed on the leader node
      """
      DROP EMITTER app_output;
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @client_emitter @client_io_03_emitter @client_io_03_emitter_relocation
  Scenario: A consumer follows emitter relocation through a fresh attachment
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA incoming (id STRING, amount I64);
      CREATE SCHEMA outgoing (id STRING, cents I64);
      CREATE RELAY orders SCHEMA incoming UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR orders_in
        FROM SCHEMA incoming
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO orders INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE CLIENT CONSUMER EMITTER app_output FROM orders
        TO SCHEMA outgoing
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        INHERIT id SET cents = input.amount * 100
        BATCH MAX MESSAGES 16 MAX SIZE 1MiB FLUSH IMMEDIATE;
      START;
      """
    Then the current leader node is saved as placeholder "entry"
    And a node other than placeholder "entry" is saved as placeholder "owner"
    When these Plexus commands are executed on the leader node
      """
      RELOCATE EMITTER app_output ONTO NODE {{owner}} IGNORE PREFERENCES;
      """
    Then within "30s" node "{{entry}}" eventually reports scheduled "emitter" "app_output" owner equals placeholder "owner"
    Given client "app" is connected to node "{{entry}}"
    When client "app" opens consumer "remote" on emitter "app_output" expecting fields "id STRING, cents I64"
    Then within "30s" the leader node describes emitter "app_output" with
      """
      consumers: 1
      forwarded consumers: 1
      """
    When client "app" opens producer "input" on ingestor "orders_in" expecting fields "id STRING, amount I64"
    And producer "input" submits batch "before relocation" with rows
      | id  | amount |
      | o-3 | 9      |
    And consumer "remote" reads output batch "remote output"
    Then output batch "remote output" contains id "o-3" and cents 900
    And within "30s" the leader node describes emitter "app_output" with
      """
      retained batches: 1
      forwarded retained batches: 1
      incomplete application batches: 1
      """
    When output batch "remote output" is acknowledged
    Then batch "before relocation" completes
    And within "30s" the leader node describes emitter "app_output" with
      """
      retained batches: 0
      application ACKs: 1
      """
    When these Plexus commands are executed on the leader node
      """
      RELOCATE EMITTER app_output ONTO NODE {{entry}} IGNORE PREFERENCES;
      """
    Then consumer "remote" reports an attachment interruption
    When producer "input" submits batch "after relocation" with rows
      | id  | amount |
      | o-4 | 10     |
    And consumer "remote" reads output batch "relocated output"
    Then output batch "relocated output" contains id "o-4" and cents 1000
    When output batch "relocated output" is acknowledged
    Then batch "after relocation" completes

  @client_emitter
  Scenario: Client output requires explicit leakage of sensitive input
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a 1 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA incoming (id STRING, secret STRING SENSITIVE);
      CREATE SCHEMA outgoing (id STRING, secret STRING);
      CREATE RELAY orders SCHEMA incoming UNPARAMETRIZED;
      """
    And client "app" is connected to the leader node
    When client "app" fails to execute these Plexus commands
      """
      CREATE CLIENT CONSUMER EMITTER app_output FROM orders
        TO SCHEMA outgoing
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        INHERIT id SET secret = input.secret
        BATCH MAX MESSAGES 16 MAX SIZE 1MiB FLUSH IMMEDIATE;
      """
    Then the last command error contains
      """
      sensitive
      """
    When client "app" executes these Plexus commands
      """
      CREATE CLIENT CONSUMER EMITTER app_output FROM orders
        TO SCHEMA outgoing
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        INHERIT id SET secret = leak_sensitive(input.secret)
        BATCH MAX MESSAGES 16 MAX SIZE 1MiB FLUSH IMMEDIATE;
      """

  @client_emitter
  Scenario Outline: An attached producer completes after a consumer acknowledges constructed output
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA incoming (id STRING, amount I64);
      CREATE SCHEMA outgoing (id STRING, cents I64);
      CREATE RELAY orders SCHEMA incoming UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR orders_in
        FROM SCHEMA incoming
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO orders
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE;
      CREATE CLIENT CONSUMER EMITTER app_output FROM orders
        TO SCHEMA outgoing
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        INHERIT id
        SET cents = input.amount * 100
        BATCH MAX MESSAGES 16 MAX SIZE 1MiB
        FLUSH IMMEDIATE;
      START;
      """
    And <session> is connected to the leader node
    When <session> opens consumer "output" on emitter "app_output" expecting fields "id STRING, cents I64"
    And <session> opens producer "input" on ingestor "orders_in" expecting fields "id STRING, amount I64"
    And producer "input" submits batch "first" with rows
      | id  | amount |
      | o-1 | 12     |
    And consumer "output" reads output batch "first output"
    Then output batch "first output" contains id "o-1" and cents 1200
    And batch "first" remains pending for "200ms"
    When output batch "first output" is acknowledged
    And output batch "first output" is acknowledged
    Then batch "first" completes
    When consumer "output" closes
    And producer "input" submits batch "without consumer" with rows
      | id  | amount |
      | o-6 | 6      |
    Then batch "without consumer" remains pending for "200ms"
    When <session> opens consumer "replacement" on emitter "app_output" expecting fields "id STRING, cents I64"
    And consumer "replacement" reads output batch "recovered output"
    Then output batch "recovered output" contains id "o-6" and cents 600
    When output batch "recovered output" is acknowledged
    Then batch "without consumer" completes

    Examples:
      | cluster_size | session                     |
      | 1            | client "app"                |
      | 1            | WebSocket session "browser" |
      | 3            | client "app"                |
      | 3            | WebSocket session "browser" |

  @client_emitter
  Scenario Outline: Retrying an output batch revokes its first attempt before another consumer receives it
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA incoming (id STRING, amount I64);
      CREATE SCHEMA outgoing (id STRING, cents I64);
      CREATE RELAY orders SCHEMA incoming UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR orders_in
        FROM SCHEMA incoming
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO orders
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE;
      CREATE CLIENT CONSUMER EMITTER app_output FROM orders
        TO SCHEMA outgoing
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        INHERIT id
        SET cents = input.amount * 100
        BATCH MAX MESSAGES 16 MAX SIZE 1MiB
        FLUSH IMMEDIATE;
      START;
      """
    And client "app" is connected to the leader node
    When client "app" opens consumer "first" on emitter "app_output" expecting fields "id STRING, cents I64"
    Then client "app" cannot open a consumer on emitter "app_output" expecting fields "id STRING, cents STRING" because "schema mismatch"
    When client "app" opens consumer "second" on emitter "app_output" expecting fields "id STRING, cents I64"
    And client "app" opens producer "input" on ingestor "orders_in" expecting fields "id STRING, amount I64"
    And producer "input" submits batch "first input" with rows
      | id  | amount |
      | o-2 | 7      |
    And consumer "first" reads output batch "first attempt"
    And output batch "first attempt" is retried
    And consumer "second" reads output batch "second attempt"
    Then output batches "first attempt" and "second attempt" retain one identity with distinct attempts
    And output batch "first attempt" has a stale acknowledgement reference
    And batch "first input" remains pending for "200ms"
    When output batch "second attempt" is acknowledged
    Then batch "first input" completes
    When consumer "first" closes
    And consumer "second" closes

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @client_emitter
  Scenario Outline: A detached client emitter releases its source before the application ACK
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
        DETACHED
        TO SCHEMA outgoing
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        INHERIT id SET cents = input.amount * 100
        BATCH MAX MESSAGES 16 MAX SIZE 1MiB FLUSH IMMEDIATE;
      START;
      """
    And client "app" is connected to the leader node
    When client "app" opens consumer "output" on emitter "app_output" expecting fields "id STRING, cents I64"
    And client "app" opens producer "input" on ingestor "orders_in" expecting fields "id STRING, amount I64"
    And producer "input" submits batch "detached input" with rows
      | id  | amount |
      | o-4 | 4      |
    Then batch "detached input" completes
    When consumer "output" reads output batch "detached output"
    Then output batch "detached output" contains id "o-4" and cents 400
    And within "30s" the leader node describes emitter "app_output" with
      """
      retained batches: 1
      """
    When output batch "detached output" is acknowledged
    Then within "30s" the leader node describes emitter "app_output" with
      """
      retained batches: 0
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @client_emitter
  Scenario Outline: An ACK timeout ends the consumer, and its reopened consumer receives the unchanged output again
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
          MODE ACK SEQUENTIAL ACK TIMEOUT 2s RETRY POLICY BACKOFF 100ms MAX 1s
        INHERIT id SET cents = input.amount * 100
        BATCH MAX MESSAGES 16 MAX SIZE 1MiB FLUSH IMMEDIATE;
      START;
      """
    And client "app" is connected to the leader node
    When client "app" opens consumer "output" on emitter "app_output" expecting fields "id STRING, cents I64"
    And client "app" opens producer "input" on ingestor "orders_in" expecting fields "id STRING, amount I64"
    And producer "input" submits batch "timed input" with rows
      | id  | amount |
      | o-5 | 5      |
    And consumer "output" reads output batch "first attempt"
    # The application holds the batch past ACK TIMEOUT, so the emitter takes it back and
    # disconnects the consumer rather than offering the batch to it again.
    Then within "30s" the leader node describes emitter "app_output" with
      """
      retries: 1
      """
    And consumer "output" reports an attachment interruption
    When consumer "output" reads output batch "second attempt"
    Then output batches "first attempt" and "second attempt" retain one identity with distinct attempts
    When output batch "second attempt" is acknowledged
    Then batch "timed input" completes

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @client_emitter
  Scenario: On the emitter's node, an ACK timeout drops the batch waiting in the consumer's line with the consumer
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a 1 node nervix cluster is started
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
          MODE ACK PARALLEL MAX 2 ACK TIMEOUT 2s RETRY POLICY BACKOFF 100ms MAX 1s
        INHERIT id SET cents = input.amount * 100
        BATCH MAX MESSAGES 1 MAX SIZE 1MiB FLUSH IMMEDIATE;
      START;
      """
    And client "app" is connected to the leader node
    When client "app" opens consumer "output" on emitter "app_output" expecting fields "id STRING, cents I64"
    And client "app" opens producer "input" on ingestor "orders_in" expecting fields "id STRING, amount I64"
    And producer "input" submits batch "timed input" with rows
      | id  | amount |
      | o-5 | 5      |
      | o-6 | 6      |
    # Each row is its own batch. The application holds the first past ACK TIMEOUT and never reads
    # the second, which waits in its consumer's line.
    And consumer "output" reads output batch "held attempt"
    Then within "30s" the leader node describes emitter "app_output" with
      """
      retries: 2
      """
    # The emitter disconnected the consumer and took both batches back, so the next read reports
    # the interruption rather than the batch that waited, and a later read reopens the consumer.
    And consumer "output" reports an attachment interruption
    When consumer "output" reads output batch "first again"
    And consumer "output" reads output batch "second again"
    And output batch "first again" is acknowledged
    And output batch "second again" is acknowledged
    Then batch "timed input" completes

  @client_emitter
  Scenario: Through another node, an ACK timeout ends the consumer, and its reopened consumer receives the unchanged output again
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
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
          MODE ACK SEQUENTIAL ACK TIMEOUT 2s RETRY POLICY BACKOFF 100ms MAX 1s
        INHERIT id SET cents = input.amount * 100
        BATCH MAX MESSAGES 16 MAX SIZE 1MiB FLUSH IMMEDIATE;
      START;
      """
    Then the current leader node is saved as placeholder "entry"
    And a node other than placeholder "entry" is saved as placeholder "owner"
    When these Plexus commands are executed on the leader node
      """
      RELOCATE EMITTER app_output ONTO NODE {{owner}} IGNORE PREFERENCES;
      """
    Then within "30s" node "{{entry}}" eventually reports scheduled "emitter" "app_output" owner equals placeholder "owner"
    Given client "app" is connected to node "{{entry}}"
    When client "app" opens consumer "output" on emitter "app_output" expecting fields "id STRING, cents I64"
    And client "app" opens producer "input" on ingestor "orders_in" expecting fields "id STRING, amount I64"
    And producer "input" submits batch "timed input" with rows
      | id  | amount |
      | o-5 | 5      |
    And consumer "output" reads output batch "first attempt"
    # The node serving the consumer has asked for the next delivery, which the emitter never assigns
    # to this consumer: the ACK timeout ends it on the emitter's node, and the end reaches the
    # serving node as the stream's end.
    Then within "30s" the leader node describes emitter "app_output" with
      """
      retries: 1
      """
    And consumer "output" reports an attachment interruption
    When consumer "output" reads output batch "second attempt"
    Then output batches "first attempt" and "second attempt" retain one identity with distinct attempts
    When output batch "second attempt" is acknowledged
    Then batch "timed input" completes

  @client_emitter
  Scenario Outline: Application rejection finishes the batch through the error arms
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
    And client "app" is connected to the leader node
    When client "app" opens consumer "output" on emitter "app_output" expecting fields "id STRING, cents I64"
    And client "app" opens producer "input" on ingestor "orders_in" expecting fields "id STRING, amount I64"
    And producer "input" submits batch "rejected input" with rows
      | id  | amount |
      | o-7 | 7      |
    And consumer "output" reads output batch "rejected output"
    And output batch "rejected output" is rejected because "application refused"
    Then batch "rejected input" fails processing because "rejected"
    And within "30s" the leader node describes emitter "app_output" with
      """
      retained batches: 0
      application rejections: 1
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @client_emitter
  Scenario: One Arrow row larger than the client batch byte limit follows the error arms
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a 1 node nervix cluster is started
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
        BATCH MAX MESSAGES 16 MAX SIZE 1KiB FLUSH IMMEDIATE;
      START;
      """
    And client "app" is connected to the leader node
    When client "app" opens producer "input" on ingestor "orders_in" expecting fields "id STRING, amount I64"
    And producer "input" submits batch "oversized input" with one 4096-byte id
    Then batch "oversized input" fails processing because "rejected"
    And within "30s" the leader node describes emitter "app_output" with
      """
      retained batches: 0
      """

  @client_emitter
  Scenario Outline: A pending output read and saturated input keep commands and domain time moving
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE PACED DOMAIN {{domain}} WITH PERIOD 100ms SKEW 100ms;
      CREATE SCHEMA incoming (id STRING, amount I64);
      CREATE SCHEMA outgoing (id STRING, cents I64);
      CREATE RELAY orders SCHEMA incoming UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR orders_in FROM SCHEMA incoming
        MODE ACK PARALLEL MAX 2 ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO orders INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE CLIENT CONSUMER EMITTER app_output FROM orders
        TO SCHEMA outgoing
          MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s
        INHERIT id SET cents = input.amount * 100
        BATCH MAX MESSAGES 16 MAX SIZE 1MiB FLUSH IMMEDIATE;
      START AT '2030-01-01T00:00:00Z' TIME RATE 2.0;
      """
    And client "app" is connected to the leader node
    When client "app" opens producer "input" on ingestor "orders_in" expecting fields "id STRING, amount I64" with a window of 2 batches and "1MiB"
    And client "app" opens consumer "output" on emitter "app_output" expecting fields "id STRING, cents I64"
    And client "app" executes these Plexus commands
      """
      ATTACH DOMAIN CLOCK;
      """
    And producer "input" submits batch "b1" with rows
      | id  | amount |
      | o-8 | 8      |
    And consumer "output" reads output batch "first output"
    Then output batch "first output" contains id "o-8" and cents 800
    When consumer "output" starts waiting for output batch "second output"
    And producer "input" submits batch "b2" with rows
      | id  | amount |
      | o-9 | 9      |
    And producer "input" submits batch "b3" with rows
      | id   | amount |
      | o-10 | 10     |
    Then producer "input" holds batches "b1, b2"
    And batch "b1" remains pending for "200ms"
    And within "10s" client "app" receives a tick for its attached domain clock
    When client "app" executes these Plexus commands
      """
      SHOW CREATE EMITTER app_output;
      """
    Then the last command output contains
      """
      TO SCHEMA outgoing
      """
    When output batch "first output" is acknowledged
    And consumer "output" finishes waiting for output batch "second output"
    Then output batch "second output" contains id "o-9" and cents 900
    When output batch "second output" is acknowledged
    And consumer "output" reads output batch "third output"
    Then output batch "third output" contains id "o-10" and cents 1000
    When output batch "third output" is acknowledged
    Then batch "b1" completes
    And batch "b2" completes
    And batch "b3" completes

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @client_emitter
  Scenario Outline: Failed and successful emitter alterations preserve the right consumer contract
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
    And <session> is connected to the leader node
    When <session> opens consumer "original" on emitter "app_output" expecting fields "id STRING, cents I64"
    And <session> opens producer "input" on ingestor "orders_in" expecting fields "id STRING, amount I64"
    And producer "input" submits batch "held input" with rows
      | id  | amount |
      | o-1 | 1      |
    And consumer "original" reads output batch "held output"
    Then batch "held input" remains pending for "200ms"
    Given the next pending entity drain in domain "{{domain}}" is forced to time out
    When these Plexus commands fail with "timed out draining domain"
      """
      ALTER CLIENT CONSUMER EMITTER app_output SET TO SCHEMA outgoing
        MODE ACK PARALLEL MAX 2 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s;
      """
    And these Plexus commands are executed on the leader node
      """
      SHOW CREATE EMITTER app_output;
      """
    Then the last command output contains
      """
      MODE ACK SEQUENTIAL ACK TIMEOUT 30s
      """
    When output batch "held output" is acknowledged
    Then batch "held input" completes
    When these Plexus commands are executed on the leader node
      """
      ALTER CLIENT CONSUMER EMITTER app_output SET FLUSH EACH 10ms MAX BATCH SIZE 1MiB;
      """
    And producer "input" submits batch "after flush input" with rows
      | id  | amount |
      | o-2 | 2      |
    And consumer "original" reads output batch "after flush output"
    Then output batch "after flush output" contains id "o-2" and cents 200
    When output batch "after flush output" is acknowledged
    Then batch "after flush input" completes
    When these Plexus commands are executed on the leader node
      """
      ALTER CLIENT CONSUMER EMITTER app_output SET TO SCHEMA outgoing
        MODE ACK PARALLEL MAX 2 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s;
      """
    Then consumer "original" eventually ends
    When <session> opens consumer "replaced" on emitter "app_output" expecting fields "id STRING, cents I64"
    And producer "input" submits batch "after replacement input" with rows
      | id  | amount |
      | o-3 | 3      |
    And consumer "replaced" reads output batch "after replacement output"
    Then output batch "after replacement output" contains id "o-3" and cents 300
    When output batch "after replacement output" is acknowledged
    Then batch "after replacement input" completes

    Examples:
      | cluster_size | session                     |
      | 1            | client "app"                |
      | 3            | WebSocket session "browser" |

  @client_emitter
  Scenario Outline: Consumer credit is reserved per session and returned on close
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA incoming (id STRING, amount I64);
      CREATE SCHEMA outgoing (id STRING, cents I64);
      CREATE RELAY orders SCHEMA incoming UNPARAMETRIZED;
      CREATE CLIENT CONSUMER EMITTER app_output FROM orders
        TO SCHEMA outgoing
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        INHERIT id SET cents = input.amount * 100
        BATCH MAX MESSAGES 16 MAX SIZE 1MiB FLUSH IMMEDIATE;
      START;
      """
    And <session> is connected to the leader node
    When <session> opens consumer "one" on emitter "app_output" expecting fields "id STRING, cents I64"
    And <session> opens consumer "two" on emitter "app_output" expecting fields "id STRING, cents I64"
    And <session> opens consumer "three" on emitter "app_output" expecting fields "id STRING, cents I64"
    And <session> opens consumer "four" on emitter "app_output" expecting fields "id STRING, cents I64"
    Then <session> cannot open a consumer on emitter "app_output" expecting fields "id STRING, cents I64" because "session capacity exhausted"
    When consumer "one" closes
    And <session> opens consumer "replacement" on emitter "app_output" expecting fields "id STRING, cents I64"
    Then within "30s" the leader node describes emitter "app_output" with
      """
      consumers: 4
      """

    Examples:
      | cluster_size | session                     |
      | 1            | client "app"                |
      | 3            | WebSocket session "browser" |

  # A node limited to 1 GiB of memory once allowed its consumers 32 MiB of windows in total, four
  # default 8 MiB windows, and refused every consumer beyond that.
  # A consumer on the emitter's own node reserves nothing for its window now: each batch prepared
  # for a consumer is charged to the bulk pool when it is ready, here the 32 MiB pool of a 1 GiB
  # node. The scenario sets that pool rather than the node's memory, whose memory-pressure
  # watermark in-process nodes would compare with the whole test process. The emitter is pinned to
  # the sessions' node, so on three nodes no consumer is served through another node.
  @client_emitter
  Scenario Outline: Consumers on the emitter's node whose windows together exceed what a small node once allowed all open, and the last one receives
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And node-1 starts with execution-bulk-memory-bytes = 32MiB
    And node-2 starts with execution-bulk-memory-bytes = 32MiB
    And node-3 starts with execution-bulk-memory-bytes = 32MiB
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA incoming (id STRING, amount I64);
      CREATE SCHEMA outgoing (id STRING, cents I64);
      CREATE RELAY orders SCHEMA incoming UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR orders_in
        FROM SCHEMA incoming
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO orders INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE CLIENT CONSUMER EMITTER app_output FROM orders
        TO SCHEMA outgoing
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        INHERIT id SET cents = input.amount * 100
        BATCH MAX MESSAGES 16 MAX SIZE 1MiB FLUSH IMMEDIATE;
      START;
      """
    Then the current leader node is saved as placeholder "entry"
    When these Plexus commands are executed on the leader node
      """
      RELOCATE EMITTER app_output ONTO NODE {{entry}} IGNORE PREFERENCES;
      """
    Then within "30s" node "{{entry}}" eventually reports scheduled "emitter" "app_output" owner equals placeholder "entry"
    Given <first> is connected to node "{{entry}}"
    And <second> is connected to node "{{entry}}"
    When <first> opens consumer "one" on emitter "app_output" expecting fields "id STRING, cents I64"
    And <first> opens consumer "two" on emitter "app_output" expecting fields "id STRING, cents I64"
    And <first> opens consumer "three" on emitter "app_output" expecting fields "id STRING, cents I64"
    And <first> opens consumer "four" on emitter "app_output" expecting fields "id STRING, cents I64"
    And <second> opens consumer "fifth" on emitter "app_output" expecting fields "id STRING, cents I64"
    And consumer "one" closes
    And consumer "two" closes
    And consumer "three" closes
    And consumer "four" closes
    And <second> opens producer "input" on ingestor "orders_in" expecting fields "id STRING, amount I64"
    And producer "input" submits batch "for the fifth" with rows
      | id  | amount |
      | o-5 | 5      |
    And consumer "fifth" reads output batch "received by the fifth"
    Then output batch "received by the fifth" contains id "o-5" and cents 500
    When output batch "received by the fifth" is acknowledged
    Then batch "for the fifth" completes

    Examples:
      | cluster_size | first                     | second                     |
      | 1            | client "first"            | client "second"            |
      | 3            | WebSocket session "first" | WebSocket session "second" |

  # A consumer served through another node sets nothing aside on that node, its serving node: the
  # serving node asks the emitter's node for one delivery at a time and holds at most one its
  # client has not read. The bulk pool is set to the 32 MiB of a 1 GiB node, which four default
  # 8 MiB windows of such consumers once filled, so that a fifth consumer waited for one of them to
  # close; it now opens at once. The scenario sets the pool rather than the node's memory, whose
  # memory-pressure watermark in-process nodes would compare with the whole test process.
  @client_emitter
  Scenario: Five consumers served through another node open at once where four once filled its bulk pool, and the last one receives
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And node-1 starts with execution-bulk-memory-bytes = 32MiB
    And node-2 starts with execution-bulk-memory-bytes = 32MiB
    And node-3 starts with execution-bulk-memory-bytes = 32MiB
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA incoming (id STRING, amount I64);
      CREATE SCHEMA outgoing (id STRING, cents I64);
      CREATE RELAY orders SCHEMA incoming UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR orders_in
        FROM SCHEMA incoming
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO orders INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE CLIENT CONSUMER EMITTER app_output FROM orders
        TO SCHEMA outgoing
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        INHERIT id SET cents = input.amount * 100
        BATCH MAX MESSAGES 16 MAX SIZE 1MiB FLUSH IMMEDIATE;
      START;
      """
    Then the current leader node is saved as placeholder "entry"
    And a node other than placeholder "entry" is saved as placeholder "owner"
    When these Plexus commands are executed on the leader node
      """
      RELOCATE EMITTER app_output ONTO NODE {{owner}} IGNORE PREFERENCES;
      """
    Then within "30s" node "{{entry}}" eventually reports scheduled "emitter" "app_output" owner equals placeholder "owner"
    Given client "first" is connected to node "{{entry}}"
    And client "second" is connected to node "{{entry}}"
    When client "first" opens consumer "one" on emitter "app_output" expecting fields "id STRING, cents I64"
    And client "first" opens consumer "two" on emitter "app_output" expecting fields "id STRING, cents I64"
    And client "first" opens consumer "three" on emitter "app_output" expecting fields "id STRING, cents I64"
    And client "first" opens consumer "four" on emitter "app_output" expecting fields "id STRING, cents I64"
    And client "second" starts opening consumer "fifth" on emitter "app_output" expecting fields "id STRING, cents I64"
    And consumer "fifth" finishes opening
    Then within "30s" the leader node describes emitter "app_output" with
      """
      forwarded consumers: 5
      """
    When consumer "one" closes
    And consumer "two" closes
    And consumer "three" closes
    And consumer "four" closes
    And client "second" opens producer "input" on ingestor "orders_in" expecting fields "id STRING, amount I64"
    And producer "input" submits batch "for the fifth" with rows
      | id  | amount |
      | o-5 | 5      |
    And consumer "fifth" reads output batch "received by the fifth"
    Then output batch "received by the fifth" contains id "o-5" and cents 500
    When output batch "received by the fifth" is acknowledged
    Then batch "for the fifth" completes

  # A consumer open runs on its session's ordered lane, so a request the client sends after it is
  # served once the open is. An open through another node sets nothing aside there and never waits
  # for memory, so a command sent right after it is answered at once, while four consumers of the
  # same node hold what was once all its 32 MiB bulk pool could give them.
  @client_emitter
  Scenario: A command sent after a consumer open through another node is answered while four consumers hold that node
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And node-1 starts with execution-bulk-memory-bytes = 32MiB
    And node-2 starts with execution-bulk-memory-bytes = 32MiB
    And node-3 starts with execution-bulk-memory-bytes = 32MiB
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA incoming (id STRING, amount I64);
      CREATE SCHEMA outgoing (id STRING, cents I64);
      CREATE RELAY orders SCHEMA incoming UNPARAMETRIZED;
      CREATE CLIENT CONSUMER EMITTER app_output FROM orders
        TO SCHEMA outgoing
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        INHERIT id SET cents = input.amount * 100
        BATCH MAX MESSAGES 16 MAX SIZE 1MiB FLUSH IMMEDIATE;
      START;
      """
    Then the current leader node is saved as placeholder "entry"
    And a node other than placeholder "entry" is saved as placeholder "owner"
    When these Plexus commands are executed on the leader node
      """
      RELOCATE EMITTER app_output ONTO NODE {{owner}} IGNORE PREFERENCES;
      """
    Then within "30s" node "{{entry}}" eventually reports scheduled "emitter" "app_output" owner equals placeholder "owner"
    Given client "first" is connected to node "{{entry}}"
    And client "second" is connected to node "{{entry}}"
    When client "first" opens consumer "one" on emitter "app_output" expecting fields "id STRING, cents I64"
    And client "first" opens consumer "two" on emitter "app_output" expecting fields "id STRING, cents I64"
    And client "first" opens consumer "three" on emitter "app_output" expecting fields "id STRING, cents I64"
    And client "first" opens consumer "four" on emitter "app_output" expecting fields "id STRING, cents I64"
    And client "second" starts opening consumer "fifth" on emitter "app_output" expecting fields "id STRING, cents I64"
    And client "second" begins executing these Plexus commands in the background
      """
      DESCRIBE EMITTER app_output;
      """
    Then within "10s" the background Plexus execution reaches a successful outcome
    When consumer "fifth" finishes opening

  # The Rust client finishes a consumer open on a task of its own, which keeps its session until the
  # open is answered. An open through another node is answered without waiting for memory, so an
  # application that drops its client right after such an open ends its session at once, while four
  # consumers of the same node hold what was once all its 32 MiB bulk pool could give them. The
  # serving node is a follower, so the only native sessions it counts are the two clients'.
  @client_emitter
  Scenario: An application that drops its client right after a consumer open through another node ends its session at once
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And node-1 starts with execution-bulk-memory-bytes = 32MiB
    And node-2 starts with execution-bulk-memory-bytes = 32MiB
    And node-3 starts with execution-bulk-memory-bytes = 32MiB
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA incoming (id STRING, amount I64);
      CREATE SCHEMA outgoing (id STRING, cents I64);
      CREATE RELAY orders SCHEMA incoming UNPARAMETRIZED;
      CREATE CLIENT CONSUMER EMITTER app_output FROM orders
        TO SCHEMA outgoing
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        INHERIT id SET cents = input.amount * 100
        BATCH MAX MESSAGES 16 MAX SIZE 1MiB FLUSH IMMEDIATE;
      START;
      """
    Then the current leader node is saved as placeholder "leader"
    And a node other than placeholder "leader" is saved as placeholder "entry"
    And a node other than placeholder "entry" is saved as placeholder "owner"
    When these Plexus commands are executed on the leader node
      """
      RELOCATE EMITTER app_output ONTO NODE {{owner}} IGNORE PREFERENCES;
      """
    Then within "30s" node "{{entry}}" eventually reports scheduled "emitter" "app_output" owner equals placeholder "owner"
    Given client "first" is connected to node "{{entry}}"
    And client "second" is connected to node "{{entry}}"
    When client "first" opens consumer "one" on emitter "app_output" expecting fields "id STRING, cents I64"
    And client "first" opens consumer "two" on emitter "app_output" expecting fields "id STRING, cents I64"
    And client "first" opens consumer "three" on emitter "app_output" expecting fields "id STRING, cents I64"
    And client "first" opens consumer "four" on emitter "app_output" expecting fields "id STRING, cents I64"
    Then within "30s" node "{{entry}}" observability metric "nervix_sessions" with labels eventually equals 2
      """
      transport="grpc"
      """
    When client "second" starts opening consumer "fifth" on emitter "app_output" expecting fields "id STRING, cents I64"
    And client "second" goes away without waiting for consumer "fifth" to open
    Then within "10s" node "{{entry}}" observability metric "nervix_sessions" with labels eventually equals 1
      """
      transport="grpc"
      """

  # Idle consumers served through another node set nothing aside on that node, so its backups,
  # restores, state copies and uploads never wait for them. Four default windows once filled the
  # 32 MiB bulk pool of a 1 GiB node, here the leader, where a backup requested through that node
  # stages its archive in pieces it charges to the pool.
  @client_emitter
  Scenario: A backup through a node that serves four idle consumers of an emitter on another node stages its archive at once
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And node-1 starts with execution-bulk-memory-bytes = 32MiB
    And node-2 starts with execution-bulk-memory-bytes = 32MiB
    And node-3 starts with execution-bulk-memory-bytes = 32MiB
    And a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA incoming (id STRING, amount I64);
      CREATE SCHEMA outgoing (id STRING, cents I64);
      CREATE RELAY orders SCHEMA incoming UNPARAMETRIZED;
      CREATE CLIENT CONSUMER EMITTER app_output FROM orders
        TO SCHEMA outgoing
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        INHERIT id SET cents = input.amount * 100
        BATCH MAX MESSAGES 16 MAX SIZE 1MiB FLUSH IMMEDIATE;
      START;
      """
    Then the current leader node is saved as placeholder "entry"
    And a node other than placeholder "entry" is saved as placeholder "owner"
    When these Plexus commands are executed on the leader node
      """
      RELOCATE EMITTER app_output ONTO NODE {{owner}} IGNORE PREFERENCES;
      """
    Then within "30s" node "{{entry}}" eventually reports scheduled "emitter" "app_output" owner equals placeholder "owner"
    Given client "first" is connected to node "{{entry}}"
    When client "first" opens consumer "one" on emitter "app_output" expecting fields "id STRING, cents I64"
    And client "first" opens consumer "two" on emitter "app_output" expecting fields "id STRING, cents I64"
    And client "first" opens consumer "three" on emitter "app_output" expecting fields "id STRING, cents I64"
    And client "first" opens consumer "four" on emitter "app_output" expecting fields "id STRING, cents I64"
    And the CLI begins backing up "domain {{domain}} --without-state" from node "{{entry}}" into "beside-consumers.nvxb" in the background
    Then within "30s" the background CLI backup finishes
    And the CLI backup succeeded with a JSON report naming domain "{{domain}}"

  # A consumer whose client does not read holds back only its own stream. Its serving node holds at
  # most one delivery the client has not read and asks the emitter's node for no other, while it
  # keeps reading every consumer stream, so the deliveries of another consumer between the same two
  # nodes keep moving. Each of five consumers that do not read, on two sessions whose consumer
  # windows each stay within a session's 32 MiB, is handed a delivery larger than a stream's whole
  # HTTP/2 receive window; together they are more than a connection's window holds.
  # Their emitter sends one message per delivery, keeps several attempts outstanding and waits long
  # for an answer, so each is handed one delivery and none is revoked meanwhile. The five messages
  # come in one batch: an emitter that waits for its application's ACK takes the next batch of its
  # relay only once every message of the one before is confirmed.
  @client_emitter
  Scenario: Consumers served through another node that do not read hold back no other consumer between the same nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And node-1 starts with execution-bulk-memory-bytes = 32MiB
    And node-2 starts with execution-bulk-memory-bytes = 32MiB
    And node-3 starts with execution-bulk-memory-bytes = 32MiB
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA incoming (id STRING, amount I64);
      CREATE SCHEMA tenant_incoming (id STRING, amount I64, tenant STRING);
      CREATE SCHEMA outgoing (id STRING, cents I64);
      CREATE RELAY idle_orders SCHEMA tenant_incoming UNPARAMETRIZED;
      CREATE RELAY read_orders SCHEMA incoming UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR idle_in
        FROM SCHEMA tenant_incoming
          MODE ACK PARALLEL MAX 8 ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO idle_orders INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE CLIENT PRODUCER INGESTOR read_in
        FROM SCHEMA incoming
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO read_orders INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE CLIENT CONSUMER EMITTER idle_output FROM idle_orders
        TO SCHEMA outgoing
          MODE ACK PARALLEL MAX 8 ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        INHERIT id SET cents = input.amount * 100
        BATCH MAX MESSAGES 1 MAX SIZE 1MiB FLUSH IMMEDIATE;
      CREATE CLIENT CONSUMER EMITTER read_output FROM read_orders
        TO SCHEMA outgoing
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        INHERIT id SET cents = input.amount * 100
        BATCH MAX MESSAGES 16 MAX SIZE 1MiB FLUSH IMMEDIATE;
      START;
      """
    Then the current leader node is saved as placeholder "entry"
    And a node other than placeholder "entry" is saved as placeholder "owner"
    When these Plexus commands are executed on the leader node
      """
      RELOCATE EMITTER idle_output ONTO NODE {{owner}} IGNORE PREFERENCES;
      RELOCATE EMITTER read_output ONTO NODE {{owner}} IGNORE PREFERENCES;
      """
    Then within "30s" node "{{entry}}" eventually reports scheduled "emitter" "idle_output" owner equals placeholder "owner"
    And within "30s" node "{{entry}}" eventually reports scheduled "emitter" "read_output" owner equals placeholder "owner"
    Given client "idle" is connected to node "{{entry}}"
    And client "also idle" is connected to node "{{entry}}"
    And client "reading" is connected to node "{{entry}}"
    When client "idle" opens consumer "idle-1" on emitter "idle_output" expecting fields "id STRING, cents I64"
    And client "idle" opens consumer "idle-2" on emitter "idle_output" expecting fields "id STRING, cents I64"
    And client "idle" opens consumer "idle-3" on emitter "idle_output" expecting fields "id STRING, cents I64"
    And client "idle" opens consumer "idle-4" on emitter "idle_output" expecting fields "id STRING, cents I64"
    And client "also idle" starts opening consumer "idle-5" on emitter "idle_output" expecting fields "id STRING, cents I64"
    And consumer "idle-5" finishes opening
    And client "reading" opens consumer "reader" on emitter "read_output" expecting fields "id STRING, cents I64"
    And client "idle" opens producer "idle input" on ingestor "idle_in" expecting fields "id STRING, amount I64, tenant STRING"
    And producer "idle input" submits 5 interleaved rows with 100000-byte ids as batch "large"
    Then within "30s" the leader node describes emitter "idle_output" with
      """
      forwarded retained batches: 5
      """
    When client "reading" opens producer "read input" on ingestor "read_in" expecting fields "id STRING, amount I64"
    And producer "read input" submits batch "read 1" with rows
      | id  | amount |
      | r-1 | 1      |
    And consumer "reader" reads output batch "first read"
    Then output batch "first read" contains id "r-1" and cents 100
    When output batch "first read" is acknowledged
    Then batch "read 1" completes
    When producer "read input" submits batch "read 2" with rows
      | id  | amount |
      | r-2 | 2      |
    And consumer "reader" reads output batch "second read"
    Then output batch "second read" contains id "r-2" and cents 200
    When output batch "second read" is acknowledged
    Then batch "read 2" completes

  @client_emitter
  Scenario: A killed client emitter owner restarts with a fresh consumer endpoint
    Given a nervix-server process is started
    And the server process is configured with these Plexus commands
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
    And client "before" is connected to the server process
    When client "before" opens consumer "before crash" on emitter "app_output" expecting fields "id STRING, cents I64"
    And client "before" opens producer "before input" on ingestor "orders_in" expecting fields "id STRING, amount I64"
    And producer "before input" submits batch "before crash input" with rows
      | id  | amount |
      | o-1 | 1      |
    And consumer "before crash" reads output batch "before crash output"
    Then output batch "before crash output" contains id "o-1" and cents 100
    When output batch "before crash output" is acknowledged
    Then batch "before crash input" completes
    When the server process receives SIGKILL
    Then the server process exits because of SIGKILL
    When the server process is restarted
    Given client "after" is connected to the server process
    When client "after" opens consumer "after crash" on emitter "app_output" expecting fields "id STRING, cents I64"
    And client "after" opens producer "after input" on ingestor "orders_in" expecting fields "id STRING, amount I64"
    And producer "after input" submits batch "after crash input" with rows
      | id  | amount |
      | o-2 | 2      |
    And consumer "after crash" reads output batch "after crash output"
    Then output batch "after crash output" contains id "o-2" and cents 200
    When output batch "after crash output" is acknowledged
    Then batch "after crash input" completes
