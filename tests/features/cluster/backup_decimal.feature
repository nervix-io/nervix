Feature: Backup and restore of DECIMAL values
  A backup keeps every digit of a DECIMAL<p, s> wherever its domain holds one: the schemas that
  declare it, the branch keys it is part of, materialized values of both storage widths, the elements
  of a list and the keys a deduplicator remembers. The restored domain shows the same numbers and
  still treats a number it saw before the backup as a duplicate, however its text is written.
  See docs/src/schemas-and-codecs.md#decimals.

  @client_ingestor
  Scenario Outline: A resumed backup restores DECIMAL schema fields, branch keys, materialized values and deduplicator keys
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA quote (desk STRING, id STRING, price DECIMAL< 10, 2 >, notional DECIMAL< 40, 4 >);
      CREATE SCHEMA priced_quote (
        desk STRING, id STRING, price DECIMAL< 10, 2 >, notional DECIMAL< 40, 4 >, prices <decimal_list>
      );
      CREATE SCHEMA price_key (desk STRING, price DECIMAL< 10, 2 >);
      CREATE SCHEMA notional_key (notional DECIMAL< 40, 4 >);
      CREATE PARAMETRIZER by_price SCHEMA price_key TTL 30m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY quotes SCHEMA priced_quote PARAMETRIZED BY by_price WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY first_quotes SCHEMA priced_quote PARAMETRIZED BY by_price;
      CREATE CLIENT PRODUCER INGESTOR quotes_in
        FROM SCHEMA quote
          MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO quotes
          INHERIT ALL
          SET prices = vec(input.price, input.price)
          PARAMETRIZED BY by_price
          SET desk = message.desk, price = message.price
          FLUSH IMMEDIATE;
      CREATE DEDUPLICATOR first_per_notional FROM quotes
        DEDUPLICATE ON SCHEMA notional_key INHERIT notional
        MAX TIME 30m
        PARAMETRIZED BY by_price
        TO first_quotes INHERIT ALL FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION source_quotes TO first_quotes;
      START;
      """
    Given client "app" is connected to the leader node
    When client "app" opens producer "quotes" on ingestor "quotes_in" expecting fields "desk STRING, id STRING, price DECIMAL< 10, 2 >, notional DECIMAL< 40, 4 >"
    And producer "quotes" submits batch "before" with rows
      | desk  | id | price        | notional                                   |
      | rates | q1 | 19.90        | 999999999999999999999999999999999999.9999  |
      | fx    | q2 | -99999999.99 | -999999999999999999999999999999999999.9999 |
      | rates | q3 | 20           | 1.5                                        |
    Then batch "before" completes
    And within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"desk":"rates","price":"19.90"} | "id":"q1" | "notional":"999999999999999999999999999999999999.9999"
      key={"desk":"fx","price":"-99999999.99"} | "id":"q2" | "notional":"-999999999999999999999999999999999999.9999"
      key={"desk":"rates","price":"20.00"} | "id":"q3" | "notional":"1.5000"
      """
    And within "30s" node "node-1" eventually reports materialized state for relay "quotes" containing
      """
      {"branch":{"desk":"rates","price":"19.90"},"fields":{"desk":"rates","id":"q1","notional":"999999999999999999999999999999999999.9999","price":"19.90","prices":["19.90","19.90"]}}
      """
    And within "30s" node "node-1" eventually reports materialized state for relay "quotes" containing
      """
      {"branch":{"desk":"fx","price":"-99999999.99"},"fields":{"desk":"fx","id":"q2","notional":"-999999999999999999999999999999999999.9999","price":"-99999999.99","prices":["-99999999.99","-99999999.99"]}}
      """
    Then the current leader node is saved as placeholder "leader"
    When the CLI backs up "domain {{domain}}" from node "{{leader}}" into "decimal.nvxb" reporting JSON
    Then the CLI backup succeeded with a JSON report naming domain "{{domain}}"
    When the CLI describes backup archive "decimal.nvxb" as json
    Then the described backup has exactly 3 "deduplicator" state sections
    Given the cluster is replaced by a fresh <cluster_size> node cluster whose nodes are named "restored"
    Then the current leader node is saved as placeholder "leader"
    When the CLI restores "domain {{domain}} --resume" from "decimal.nvxb" on node "{{leader}}" reporting JSON
    Then the CLI restore succeeded, restoring domain "{{domain}}" with 0 resource versions and 9 models
    And the CLI restore reports domain "{{domain}}" as "RUNNING" at start version 1
    And within "30s" node "restored-1" eventually reports materialized state for relay "quotes" containing
      """
      {"branch":{"desk":"rates","price":"19.90"},"fields":{"desk":"rates","id":"q1","notional":"999999999999999999999999999999999999.9999","price":"19.90","prices":["19.90","19.90"]}}
      """
    And within "30s" node "restored-1" eventually reports materialized state for relay "quotes" containing
      """
      {"branch":{"desk":"fx","price":"-99999999.99"},"fields":{"desk":"fx","id":"q2","notional":"-999999999999999999999999999999999999.9999","price":"-99999999.99","prices":["-99999999.99","-99999999.99"]}}
      """
    And within "30s" node "restored-1" eventually reports materialized state for relay "quotes" containing
      """
      {"branch":{"desk":"rates","price":"20.00"},"fields":{"desk":"rates","id":"q3","notional":"1.5000","price":"20.00","prices":["20.00","20.00"]}}
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION restored_quotes TO first_quotes;
      SHOW CREATE SCHEMA priced_quote;
      """
    Then the last command output contains
      """
      price <price_type>
      """
    And the last command output contains
      """
      notional <notional_type>
      """
    And the last command output contains
      """
      prices <decimal_list>
      """
    # 1.50 and 1.5 are one number, and the branch of price 20.00 saw it before the backup, so q4 is a
    # duplicate there. The branch of price 19.90 never saw it, so q5 is not.
    Given client "restored_app" is connected to the leader node
    When client "restored_app" opens producer "restored_quotes" on ingestor "quotes_in" expecting fields "desk STRING, id STRING, price DECIMAL< 10, 2 >, notional DECIMAL< 40, 4 >"
    And producer "restored_quotes" submits batch "after" with rows
      | desk  | id | price | notional |
      | rates | q4 | 20.0  | 1.50     |
      | rates | q5 | 19.9  | 1.50     |
      | rates | q6 | 20.00 | 1.51     |
    Then batch "after" completes
    And within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"desk":"rates","price":"19.90"} | "id":"q5" | "notional":"1.5000"
      key={"desk":"rates","price":"20.00"} | "id":"q6" | "notional":"1.5100"
      """
    And the relay subscription does not receive a payload containing fragments within "1s"
      """
      "id":"q4"
      """

    Examples:
      | cluster_size | replica_count | price_type     | notional_type  | decimal_list        |
      | 1            | 0             | DECIMAL<10, 2> | DECIMAL<40, 4> | VEC<DECIMAL<10, 2>> |
      | 3            | 1             | DECIMAL<10, 2> | DECIMAL<40, 4> | VEC<DECIMAL<10, 2>> |
