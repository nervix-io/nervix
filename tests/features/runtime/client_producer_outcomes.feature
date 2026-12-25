@client_ingestor @client_producer_outcomes
Feature: Client producer row outcomes
  Applications can use the result of each submitted row to decide what to retry.

  Scenario Outline: A producer learns which row failed in a twenty-row batch
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA reading (id STRING, divisor I64);
      CREATE SCHEMA result (id STRING, ratio I64);
      CREATE RELAY readings SCHEMA reading UNPARAMETRIZED;
      CREATE RELAY ratios SCHEMA result UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR measurements FROM SCHEMA reading
        MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO readings INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE JUNCTION divide FROM readings UNPARAMETRIZED
        TO ratios INHERIT id SET ratio = 100 / input.divisor FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION results TO ratios;
      START;
      RELOCATE INGESTOR measurements ONTO NODE node-1 IGNORE PREFERENCES;
      """
    And client "app" is connected to node "<entry_node>"
    When within "30s" client "app" opens producer "measurements" on ingestor "measurements" expecting fields "id STRING, divisor I64"
    And producer "measurements" submits batch "readings" with rows
      | id     | divisor |
      | row-01 | 1       |
      | row-02 | 1       |
      | row-03 | 1       |
      | row-04 | 1       |
      | row-05 | 1       |
      | row-06 | 1       |
      | row-07 | 0       |
      | row-08 | 1       |
      | row-09 | 1       |
      | row-10 | 1       |
      | row-11 | 1       |
      | row-12 | 1       |
      | row-13 | 1       |
      | row-14 | 1       |
      | row-15 | 1       |
      | row-16 | 1       |
      | row-17 | 1       |
      | row-18 | 1       |
      | row-19 | 1       |
      | row-20 | 1       |
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "id":"row-01"
      "id":"row-02"
      "id":"row-03"
      "id":"row-04"
      "id":"row-05"
      "id":"row-06"
      "id":"row-08"
      "id":"row-09"
      "id":"row-10"
      "id":"row-11"
      "id":"row-12"
      "id":"row-13"
      "id":"row-14"
      "id":"row-15"
      "id":"row-16"
      "id":"row-17"
      "id":"row-18"
      "id":"row-19"
      "id":"row-20"
      """
    And batch "readings" reports only row 7 rejected
    When producer "measurements" submits batch "all good" with rows
      | id      | divisor |
      | good-01 | 1       |
      | good-02 | 2       |
    Then batch "all good" completes

    Examples:
      | cluster_size | entry_node |
      | 1            | node-1     |
      | 3            | node-3     |

  Scenario Outline: Row outcomes follow the original order across branches and parallel batches
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA reading (id STRING, customer STRING, divisor I64, handling STRING);
      CREATE SCHEMA ratio_row (id STRING, ratio I64);
      CREATE SCHEMA audit_row (id STRING);
      CREATE SCHEMA customer_key (customer STRING);
      CREATE PARAMETRIZER by_customer SCHEMA customer_key TTL 1h MAX BRANCHES 32 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_customer;
      CREATE RELAY ratios SCHEMA ratio_row PARAMETRIZED BY by_customer;
      CREATE RELAY audited SCHEMA audit_row PARAMETRIZED BY by_customer;
      CREATE CLIENT PRODUCER INGESTOR measurements FROM SCHEMA reading
        MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO readings INHERIT ALL PARAMETRIZED BY by_customer SET customer = message.customer
          FLUSH IMMEDIATE;
      CREATE JUNCTION divide FROM readings PARAMETRIZED BY by_customer
        TO ratios INHERIT id SET ratio = 100 / input.divisor FLUSH IMMEDIATE
          ON EVALUATION ERROR WHERE input.handling = 'audit' SEND TO audited SET id = input.id;
      CREATE SUBSCRIPTION results TO ratios;
      CREATE SUBSCRIPTION handled TO audited;
      START;
      RELOCATE INGESTOR measurements ONTO NODE node-1 IGNORE PREFERENCES;
      """
    And client "app" is connected to node "<entry_node>"
    When within "30s" client "app" opens producer "measurements" on ingestor "measurements" expecting fields "id STRING, customer STRING, divisor I64, handling STRING"
    And producer "measurements" submits batch "interleaved" with rows
      | id             | customer | divisor | handling |
      | good-alpha     | alpha    | 1       | reject   |
      | rejected-beta  | beta     | 0       | reject   |
      | rejected-alpha | alpha    | 0       | reject   |
      | good-beta      | beta     | 2       | reject   |
    And producer "measurements" submits batch "parallel" with rows
      | id                | customer | divisor | handling |
      | rejected-parallel | alpha    | 0       | reject   |
      | good-parallel     | beta     | 4       | reject   |
    And producer "measurements" submits batch "handled" with rows
      | id            | customer | divisor | handling |
      | audited-error | beta     | 0       | audit    |
      | good-handled  | alpha    | 5       | reject   |
    Then batch "handled" completes
    And batch "parallel" reports only row 1 rejected
    And batch "interleaved" reports only rows "2, 3" rejected
    And within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "id":"good-alpha" | "ratio":100
      "id":"good-beta" | "ratio":50
      "id":"good-parallel" | "ratio":25
      "id":"audited-error"
      "id":"good-handled" | "ratio":20
      """

    Examples:
      | cluster_size | entry_node |
      | 1            | node-1     |
      | 3            | node-3     |

  Scenario Outline: A client receives every rejected row when they exceed one reply's limits
    Given node-3 starts with session-collection-entries = <collection_limit>
    And node-3 starts with session-frame-bytes = <frame_limit>
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA reading (divisor I64);
      CREATE SCHEMA ratio_row (ratio I64);
      CREATE RELAY readings SCHEMA reading UNPARAMETRIZED;
      CREATE RELAY ratios SCHEMA ratio_row UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR measurements FROM SCHEMA reading
        MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO readings INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE JUNCTION divide FROM readings UNPARAMETRIZED
        TO ratios SET ratio = 100 / input.divisor FLUSH IMMEDIATE;
      START;
      RELOCATE INGESTOR measurements ONTO NODE <owner> IGNORE PREFERENCES;
      """
    And client "app" is connected to node "node-3"
    When within "30s" client "app" opens producer "measurements" on ingestor "measurements" expecting fields "divisor I64"
    And producer "measurements" submits batch "dense result" with rows
      | divisor |
      | 0       |
      | 0       |
      | 0       |
      | 0       |
      | 0       |
      | 0       |
      | 0       |
      | 0       |
      | 0       |
      | 0       |
      | 0       |
      | 0       |
      | 0       |
      | 0       |
      | 0       |
      | 0       |
      | 0       |
      | 0       |
      | 0       |
      | 0       |
      | 0       |
      | 0       |
      | 0       |
      | 0       |
    Then batch "dense result" reports only rows "1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24" rejected

    Examples:
      | owner  | collection_limit | frame_limit |
      | node-1 | 1                | 4MiB        |
      | node-3 | 1                | 4MiB        |
      | node-1 | 262144           | 1KiB        |
      | node-3 | 262144           | 1KiB        |

  Scenario Outline: Stopping execution keeps the results of rows that already finished
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA reading (id STRING, amount I64);
      CREATE SCHEMA display_row (id STRING, cents I64);
      CREATE RELAY readings SCHEMA reading UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR measurements FROM SCHEMA reading
        MODE ACK PARALLEL MAX 4 ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO readings INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE CLIENT CONSUMER EMITTER display FROM readings TO SCHEMA display_row
        MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s
        INHERIT id SET cents = input.amount * 100
        BATCH MAX MESSAGES 1 MAX SIZE 1MiB FLUSH IMMEDIATE;
      START;
      RELOCATE INGESTOR measurements ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE EMITTER display ONTO NODE node-1 IGNORE PREFERENCES;
      """
    And client "app" is connected to node "<entry_node>"
    When within "30s" client "app" opens producer "measurements" on ingestor "measurements" expecting fields "id STRING, amount I64"
    And client "app" opens consumer "display" on emitter "display" expecting fields "id STRING, cents I64"
    And producer "measurements" submits batch "in progress" with rows
      | id       | amount |
      | finished | 1      |
      | waiting  | 2      |
    And consumer "display" reads output batch "first delivery"
    Then output batch "first delivery" contains id "finished" and cents 100
    When output batch "first delivery" is acknowledged
    And consumer "display" reads output batch "second delivery"
    Then output batch "second delivery" contains id "waiting" and cents 200
    When these Plexus commands begin executing in the background
      """
      STOP ENFORCE AFTER 5s;
      """
    Then within "60s" the background Plexus execution reaches a successful outcome
    And batch "in progress" reports only row 2 interrupted

    Examples:
      | cluster_size | entry_node |
      | 1            | node-1     |
      | 3            | node-3     |
