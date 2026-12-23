Feature: Decimal values
  A DECIMAL<p, s> holds a number exactly: p digits in all, s of them after the point. A client
  producer sends decimals as their Arrow column, a route compares decimals of any digits by their
  numbers, a decimal keys branches, deduplication and reordering, and materialized state, backups
  and restarts keep it. Text shows a decimal in its canonical form, every digit of its scale written.
  Wherever Nervix cannot carry a decimal yet, creating the statement is refused with the field and
  the reason named. See docs/src/schemas-and-codecs.md#decimals.

  @client_ingestor
  Scenario Outline: Decimals of both widths enter through a client producer exactly, and a route compares them across widths
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA quote (
        id STRING, price DECIMAL< 10, 2 >, notional DECIMAL< 40, 4 >, floor DECIMAL< 10, 2 > OPTIONAL
      );
      CREATE SCHEMA judged_quote (
        id STRING,
        price DECIMAL< 10, 2 >,
        notional DECIMAL< 40, 4 >,
        cheaper BOOL,
        same BOOL,
        within BOOL OPTIONAL,
        differs BOOL,
        higher DECIMAL< 10, 2 >,
        fallback DECIMAL< 10, 2 >,
        chosen DECIMAL< 40, 4 > OPTIONAL,
        prices VEC< DECIMAL< 10, 2 > >,
        lowest DECIMAL< 10, 2 > OPTIONAL,
        listed BOOL
      );
      CREATE RELAY quotes SCHEMA quote UNPARAMETRIZED;
      CREATE RELAY judged_quotes SCHEMA judged_quote UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR quotes_in
        FROM SCHEMA quote
          MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO quotes INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE JUNCTION judge_quotes FROM quotes UNPARAMETRIZED
        TO judged_quotes
          SET id = input.id,
              price = input.price,
              notional = input.notional,
              cheaper = input.price < input.notional,
              same = input.price = input.notional,
              within = input.price BETWEEN input.floor AND input.notional,
              differs = input.floor IS DISTINCT FROM input.price,
              higher = greatest(input.price, coalesce(input.floor, input.price)),
              fallback = coalesce(input.floor, input.price),
              chosen = IF input.price > input.notional THEN input.notional ELSE NULL END,
              prices = vec(input.price, coalesce(input.floor, input.price)),
              lowest = min(vec(input.price, coalesce(input.floor, input.price))),
              listed = coalesce(contains(vec(coalesce(input.floor, input.price)), input.price), FALSE)
          FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION judged_quotes_subscription TO judged_quotes;
      START;
      """
    And client "app" is connected to the leader node
    When client "app" opens producer "quotes" on ingestor "quotes_in" expecting fields "id STRING, price DECIMAL< 10, 2 >, notional DECIMAL< 40, 4 >, floor DECIMAL< 10, 2 > OPTIONAL"
    And producer "quotes" submits batch "first" with rows
      | id | price       | notional                                   | floor        |
      | q1 | 19.90       | 19.9                                       | 10           |
      | q2 | -0.05       | 0                                          |              |
      | q3 | 99999999.99 | 999999999999999999999999999999999999.9999  | -99999999.99 |
      | q4 | 0           | -999999999999999999999999999999999999.9999 | 0            |
    Then batch "first" completes
    And within "30s" the relay subscription receives payloads containing all fragments
      """
      "id":"q1" | "price":"19.90" | "notional":"19.9000" | "cheaper":false | "same":true | "within":true | "differs":true | "higher":"19.90" | "fallback":"10.00" | "prices":["19.90","10.00"] | "lowest":"10.00" | "listed":false
      "id":"q2" | "price":"-0.05" | "notional":"0.0000" | "cheaper":true | "same":false | "differs":true | "higher":"-0.05" | "fallback":"-0.05" | "prices":["-0.05","-0.05"] | "lowest":"-0.05" | "listed":true
      "id":"q3" | "price":"99999999.99" | "notional":"999999999999999999999999999999999999.9999" | "cheaper":true | "same":false | "within":true | "higher":"99999999.99" | "fallback":"-99999999.99" | "prices":["99999999.99","-99999999.99"] | "lowest":"-99999999.99" | "listed":false
      "id":"q4" | "price":"0.00" | "notional":"-999999999999999999999999999999999999.9999" | "cheaper":false | "same":false | "within":false | "differs":false | "higher":"0.00" | "fallback":"0.00" | "chosen":"-999999999999999999999999999999999999.9999" | "prices":["0.00","0.00"] | "lowest":"0.00" | "listed":true
      """
    And the relay subscription does not receive a payload containing fragments within "1s"
      """
      "id":"q2" | "within"
      "id":"q1" | "chosen"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @client_ingestor
  Scenario Outline: A DECIMAL keys interleaved branches, a deduplicator and a reorderer, each number in its own branch
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA trade (desk STRING, id STRING, price DECIMAL< 10, 2 >, size DECIMAL< 40, 4 >);
      CREATE SCHEMA price_branch (price DECIMAL< 10, 2 >);
      CREATE PARAMETRIZER by_price SCHEMA price_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY trades SCHEMA trade PARAMETRIZED BY by_price;
      CREATE RELAY first_sizes SCHEMA trade PARAMETRIZED BY by_price;
      CREATE RELAY ordered_trades SCHEMA trade PARAMETRIZED BY by_price;
      CREATE CLIENT PRODUCER INGESTOR trades_in
        FROM SCHEMA trade
          MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO trades INHERIT ALL PARAMETRIZED BY by_price SET price = message.price
          FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA size_key (size DECIMAL< 40, 4 >);
      CREATE DEDUPLICATOR first_per_size FROM trades
        DEDUPLICATE ON SCHEMA size_key INHERIT size
        MAX TIME 10m
        PARAMETRIZED BY by_price
        TO first_sizes INHERIT ALL FLUSH IMMEDIATE;
      CREATE REORDERER order_by_size FROM trades
        COLLECT FOR 2s MAX BATCH SIZE 1MiB
        BY SCHEMA size_key INHERIT size
        MAX TIME 10m
        PARAMETRIZED BY by_price
        TO ordered_trades INHERIT ALL FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION first_sizes_subscription TO first_sizes;
      START;
      """
    And client "app" is connected to the leader node
    When client "app" opens producer "trades" on ingestor "trades_in" expecting fields "desk STRING, id STRING, price DECIMAL< 10, 2 >, size DECIMAL< 40, 4 >"
    And producer "trades" submits batch "first" with rows
      | desk | id | price | size |
      | a    | t1 | 19.90 | 1.5  |
      | b    | t2 | 20    | 1.5  |
      | a    | t3 | 19.9  | 1.50 |
      | b    | t4 | 20.00 | 2    |
      | a    | t5 | 19.90 | 0.25 |
    Then batch "first" completes
    # 19.9 and 19.90 are one number, so t3 is in t1's branch and repeats its size there; the same
    # size in another branch is not a duplicate.
    And within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"price":"19.90"} | "id":"t1" | "size":"1.5000"
      key={"price":"20.00"} | "id":"t2" | "size":"1.5000"
      key={"price":"20.00"} | "id":"t4" | "size":"2.0000"
      key={"price":"19.90"} | "id":"t5" | "size":"0.2500"
      """
    And the relay subscription does not receive a payload containing fragments within "1s"
      """
      "id":"t3"
      """
    # A branch key field takes a decimal written as text, read exactly under its digits, so 19.9
    # names the branch of 19.90, and a number no branch holds names none.
    And within "30s" node "node-1" eventually reports describe relay as "exists"
      """
      DESCRIBE RELAY trades WHERE (price = '19.9');
      """
    And within "30s" node "node-1" eventually reports describe relay as "not exists"
      """
      DESCRIBE RELAY trades WHERE (price = '19.95');
      """
    And within "30s" client "app" sees deduplicator "first_per_size" section "keys" rows matching
      """
      {"branch":{"price":"19.90"},"fields":{"size":"0.2500"}}
      {"branch":{"price":"19.90"},"fields":{"size":"1.5000"}}
      {"branch":{"price":"20.00"},"fields":{"size":"1.5000"}}
      {"branch":{"price":"20.00"},"fields":{"size":"2.0000"}}
      """
    # A state read's condition compares decimals of any digits by the numbers they hold, so every
    # size is below its branch's price, though its unscaled integer is not. No literal is a DECIMAL
    # yet, so a condition that compares one with text or a number is refused.
    When client "app" submits this Plexus command request
      """
      SHOW DEDUPLICATOR first_per_size STATE keys WHERE state.size < branch.price FORMAT JSON;
      """
    Then the last processor state section "keys" rows match
      """
      {"branch":{"price":"19.90"},"fields":{"size":"0.2500"}}
      {"branch":{"price":"19.90"},"fields":{"size":"1.5000"}}
      {"branch":{"price":"20.00"},"fields":{"size":"1.5000"}}
      {"branch":{"price":"20.00"},"fields":{"size":"2.0000"}}
      """
    When client "app" submits this Plexus command request
      """
      SHOW DEDUPLICATOR first_per_size STATE keys WHERE state.size > branch.price FORMAT JSON;
      """
    Then the last processor state has no "keys" rows
    When client "app" submits this Plexus command request
      """
      SHOW DEDUPLICATOR first_per_size STATE keys WHERE branch.price = '19.90' FORMAT JSON;
      """
    Then the typed inspection refuses the read with "invalid_condition"
    When client "app" submits this Plexus command request
      """
      SHOW DEDUPLICATOR first_per_size STATE keys WHERE branch.price = 19.9 FORMAT JSON;
      """
    Then the typed inspection refuses the read with "invalid_condition"
    When these Plexus commands are executed on the leader node
      """
      DELETE SUBSCRIPTION first_sizes_subscription;
      CREATE SUBSCRIPTION ordered_trades_subscription TO ordered_trades;
      """
    And producer "trades" submits batch "second" with rows
      | desk | id | price | size |
      | c    | t6 | 19.90 | 3    |
      | c    | t8 | 19.9  | -1   |
      | c    | t9 | 19.90 | 0    |
    Then batch "second" completes
    # The reorderer sends a branch's rows of one collection by their size, smallest first.
    And within "30s" the relay subscription receives payloads in order
      """
      key={"price":"19.90"} payload={"desk":"c","id":"t8","price":"19.90","size":"-1.0000"}
      key={"price":"19.90"} payload={"desk":"c","id":"t9","price":"19.90","size":"0.0000"}
      key={"price":"19.90"} payload={"desk":"c","id":"t6","price":"19.90","size":"3.0000"}
      """
    # Text that is no decimal number names no branch. A sign right after the point is refused as a
    # comma is, not taken for the number's own sign or for a digit the field would lose.
    When each of these Plexus statements is refused with its diagnostic
      | statement                                     | diagnostic                       |
      | DESCRIBE RELAY trades WHERE (price = '1,5');  | the text is not a decimal number |
      | DESCRIBE RELAY trades WHERE (price = '.-5');  | the text is not a decimal number |
      | DESCRIBE RELAY trades WHERE (price = '.+55'); | the text is not a decimal number |

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @client_ingestor
  Scenario Outline: A correlator pairs the records of a branch whose decimals are one number, whatever their digits
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA bid (desk STRING, id STRING, price DECIMAL< 10, 2 >);
      CREATE SCHEMA ask (desk STRING, id STRING, price DECIMAL< 40, 4 >);
      CREATE SCHEMA matched (desk STRING, bid_id STRING, ask_id STRING, bid DECIMAL< 10, 2 >, ask DECIMAL< 40, 4 >);
      CREATE SCHEMA desk_branch (desk STRING);
      CREATE PARAMETRIZER by_desk SCHEMA desk_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY bids SCHEMA bid PARAMETRIZED BY by_desk;
      CREATE RELAY asks SCHEMA ask PARAMETRIZED BY by_desk;
      CREATE RELAY matches SCHEMA matched PARAMETRIZED BY by_desk;
      CREATE CLIENT PRODUCER INGESTOR bids_in
        FROM SCHEMA bid
          MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO bids INHERIT ALL PARAMETRIZED BY by_desk SET desk = message.desk FLUSH IMMEDIATE;
      CREATE CLIENT PRODUCER INGESTOR asks_in
        FROM SCHEMA ask
          MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO asks INHERIT ALL PARAMETRIZED BY by_desk SET desk = message.desk FLUSH IMMEDIATE;
      CREATE CORRELATOR match_prices
        LEFT FROM bids
        RIGHT FROM asks
        CORRELATE WHERE left.price = right.price
        MATCH EARLIEST
        MAX TIME 10m
        ON CORRELATION TIMEOUT DROP, DROP
        PARAMETRIZED BY by_desk
        TO matches
        SET desk = left.desk, bid_id = left.id, ask_id = right.id, bid = left.price, ask = right.price
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION matches_subscription TO matches;
      START;
      """
    And client "app" is connected to the leader node
    When client "app" opens producer "bids" on ingestor "bids_in" expecting fields "desk STRING, id STRING, price DECIMAL< 10, 2 >"
    And client "app" opens producer "asks" on ingestor "asks_in" expecting fields "desk STRING, id STRING, price DECIMAL< 40, 4 >"
    And producer "bids" submits batch "bids" with rows
      | desk  | id | price |
      | rates | b1 | 19.90 |
      | fx    | b2 | 19.90 |
      | rates | b3 | -0.05 |
    And producer "asks" submits batch "asks" with rows
      | desk  | id | price   |
      | rates | a1 | -0.05   |
      | rates | a2 | 19.9    |
      | fx    | a3 | 19.9000 |
    Then batch "bids" completes
    And batch "asks" completes
    And within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"desk":"rates"} | "bid_id":"b1" | "ask_id":"a2" | "bid":"19.90" | "ask":"19.9000"
      key={"desk":"fx"} | "bid_id":"b2" | "ask_id":"a3" | "bid":"19.90" | "ask":"19.9000"
      key={"desk":"rates"} | "bid_id":"b3" | "ask_id":"a1" | "bid":"-0.05" | "ask":"-0.0500"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @client_ingestor
  Scenario Outline: A route reads a materialized DECIMAL of its branch, and a restart keeps it
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA limit_update (desk STRING, max_price DECIMAL< 10, 2 >);
      CREATE SCHEMA order_in (desk STRING, id STRING, price DECIMAL< 10, 2 >);
      CREATE SCHEMA judged_order (desk STRING, id STRING, max_price DECIMAL< 10, 2 >, allowed BOOL);
      CREATE SCHEMA desk_branch (desk STRING);
      CREATE PARAMETRIZER by_desk SCHEMA desk_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY limits SCHEMA limit_update PARAMETRIZED BY by_desk WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY orders SCHEMA order_in PARAMETRIZED BY by_desk;
      CREATE RELAY judged_orders SCHEMA judged_order PARAMETRIZED BY by_desk;
      CREATE CLIENT PRODUCER INGESTOR limits_in
        FROM SCHEMA limit_update
          MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO limits INHERIT ALL PARAMETRIZED BY by_desk SET desk = message.desk FLUSH IMMEDIATE;
      CREATE CLIENT PRODUCER INGESTOR orders_in
        FROM SCHEMA order_in
          MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO orders INHERIT ALL PARAMETRIZED BY by_desk SET desk = message.desk FLUSH IMMEDIATE;
      CREATE JUNCTION judge_orders FROM orders PARAMETRIZED BY by_desk
        USING MATERIALIZED STATE limits REQUIRED WAIT
        TO judged_orders
          SET desk = input.desk,
              id = input.id,
              max_price = relay_state.limits.max_price,
              allowed = input.price <= relay_state.limits.max_price
          FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION judged_orders_subscription TO judged_orders;
      START;
      """
    And client "app" is connected to the leader node
    When client "app" opens producer "limits" on ingestor "limits_in" expecting fields "desk STRING, max_price DECIMAL< 10, 2 >"
    And producer "limits" submits batch "limits" with rows
      | desk  | max_price |
      | rates | 25.5      |
      | fx    | -0.01     |
    Then batch "limits" completes
    And within "10s" node "node-1" eventually reports materialized state for relay "limits" containing
      """
      {"branch":{"desk":"rates"},"fields":{"desk":"rates","max_price":"25.50"}}
      """
    When client "app" opens producer "orders" on ingestor "orders_in" expecting fields "desk STRING, id STRING, price DECIMAL< 10, 2 >"
    And producer "orders" submits batch "orders" with rows
      | desk  | id | price |
      | rates | o1 | 25.50 |
      | fx    | o2 | 0     |
      | rates | o3 | 25.51 |
    Then batch "orders" completes
    And within "30s" the relay subscription receives payloads containing all fragments
      """
      key={"desk":"rates"} payload={"allowed":true,"desk":"rates","id":"o1","max_price":"25.50"}
      key={"desk":"fx"} payload={"allowed":false,"desk":"fx","id":"o2","max_price":"-0.01"}
      key={"desk":"rates"} payload={"allowed":false,"desk":"rates","id":"o3","max_price":"25.50"}
      """
    When the cluster is restarted
    Then within "60s" node "node-1" eventually reports materialized state for relay "limits" containing
      """
      {"branch":{"desk":"fx"},"fields":{"desk":"fx","max_price":"-0.01"}}
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 1             |

  @client_ingestor
  Scenario Outline: A client batch whose decimal holds more digits than its field is refused before any row is read
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA amounts (price DECIMAL< 10, 2 >, notional DECIMAL< 76, 6 >);
      CREATE RELAY amount_events SCHEMA amounts UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR amounts_in
        FROM SCHEMA amounts
          MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO amount_events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      START;
      """
    And client "app" is connected to the leader node
    When client "app" opens producer "amounts" on ingestor "amounts_in" expecting fields "price DECIMAL< 10, 2 >, notional DECIMAL< 76, 6 >"
    And producer "amounts" submits batch "beyond" that is "with a decimal beyond its digits"
    Then batch "beyond" is not admitted because "invalid batch: invalid data"
    When producer "amounts" submits batch "within" with rows
      | price        | notional                                                                      |
      | -99999999.99 | 9999999999999999999999999999999999999999999999999999999999999999999999.999999 |
    Then batch "within" completes

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A DECIMAL type outside its bounds is refused by the grammar naming the bound
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands fail with "<diagnostic>"
      """
      CREATE SCHEMA priced (id STRING, price <type>);
      """

    Examples:
      | cluster_size | type            | diagnostic                     |
      | 1            | DECIMAL<77, 2>  | invalid DECIMAL precision '77' |
      | 3            | DECIMAL<0, 0>   | invalid DECIMAL precision '0'  |
      | 1            | DECIMAL<10, 11> | invalid DECIMAL scale '11'     |
      | 3            | VEC<DECIMAL<5>> | expected                       |

  Scenario Outline: Wherever a DECIMAL cannot be carried yet, creating the statement is refused naming the field
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA priced (
        id STRING, quoted_at DATETIME, price DECIMAL< 10, 2 >, prices VEC< DECIMAL< 40, 4 > >, count I64, amount F64
      );
      CREATE SCHEMA scored (
        id STRING, score F64, total DECIMAL< 10, 2 > OPTIONAL, totals VEC< DECIMAL< 40, 4 > > OPTIONAL
      );
      CREATE SCHEMA price_only (price DECIMAL< 10, 2 >);
      CREATE SCHEMA identified (id STRING);
      CREATE WIRE JSON SCHEMA price_json MODE STRICT (price string);
      CREATE WIRE CBOR SCHEMA price_cbor MODE STRICT (price text);
      CREATE WIRE AVRO SCHEMA price_avro MODE STRICT (price string);
      CREATE WIRE JSON SCHEMA identified_json MODE STRICT (id string);
      CREATE WIRE JSON CODEC identified_codec FROM WIRE SCHEMA identified_json TO SCHEMA identified;
      CREATE RELAY priced_events SCHEMA priced UNPARAMETRIZED;
      CREATE RELAY scored_events SCHEMA scored UNPARAMETRIZED;
      CREATE POSTGRES CLIENT postgres_main POOL SIZE MIN 0 MAX 2 CONFIG { 'addr' = 'postgres://test:test@127.0.0.1:5432/test?sslmode=disable' };
      CREATE MYSQL CLIENT mysql_main POOL SIZE MIN 0 MAX 2 CONFIG { 'addr' = 'mysql://test:test@127.0.0.1:3306/test' };
      CREATE CLICKHOUSE CLIENT clickhouse_main CONFIG { 'addr' = 'http://127.0.0.1:8123', 'user' = 'default', 'database' = 'test', 'timeout_ms' = '1000' };
      CREATE MONGODB CLIENT mongodb_main POOL SIZE MIN 0 MAX 2 CONFIG { 'addr' = 'mongodb://test:test@127.0.0.1:27017/test', 'database' = 'test' };
      CREATE S3 CLIENT s3_main CONFIG { 'endpoint' = 'http://127.0.0.1:9000', 'region' = 'us-east-1', 'access_key_id' = 'declaration-key', 'secret_access_key' = 'declaration-secret', 'path_style_access' = true };
      CREATE ICEBERG_REST CLIENT iceberg_catalog CONFIG { 'uri' = 'http://127.0.0.1:8181', 'warehouse' = 's3://test/warehouse' };
      CREATE OTEL CLIENT otel_main CONFIG { 'endpoint' = 'http://127.0.0.1:1', 'protocol' = 'grpc', 'timeout_ms' = 5000 };
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '127.0.0.1:9092' };
      CREATE RABBITMQ CLIENT rabbitmq_main CONFIG { 'addr' = 'amqp://test:test@127.0.0.1:5672/%2f' };
      """
    When each of these Plexus statements is refused with its diagnostic
      | statement                                                                                                                                                                                                                                                                                                                      | diagnostic                                                                                                                 |
      | CREATE JAQ JSON CODEC priced_codec TO SCHEMA priced WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';                                                                                                                                                                                                                               | cannot carry DECIMAL field 'price': this codec format does not read or write a DECIMAL                                     |
      | CREATE UDF price_of WITH ROTO_0_13 ARGS (value DECIMAL< 10, 2 >) RETURNS I64 CODE $roto$ fn price_of(value: I64Column) -> I64Column { value } $roto$;                                                                                                                                                                          | cannot take DECIMAL argument 'value': a UDF does not read a DECIMAL                                                        |
      | CREATE UDF total_of WITH ROTO_0_13 ARGS (value I64) RETURNS VEC< DECIMAL< 10, 2 > > CODE $roto$ fn total_of(value: I64Column) -> I64Column { value } $roto$;                                                                                                                                                                   | cannot return a DECIMAL: a UDF does not write one                                                                          |
      | CREATE JUNCTION add_prices FROM priced_events UNPARAMETRIZED TO scored_events SET id = input.id, score = 1.0, total = input.price + input.price FLUSH IMMEDIATE;                                                                                                                                                               | a DECIMAL takes comparisons only                                                                                           |
      | CREATE JUNCTION cast_price FROM priced_events UNPARAMETRIZED TO scored_events SET id = input.id, score = CAST::< F64 >(input.price) FLUSH IMMEDIATE;                                                                                                                                                                           | a DECIMAL converts to no other type                                                                                        |
      | CREATE JUNCTION parse_price FROM priced_events UNPARAMETRIZED TO scored_events SET id = input.id, score = 1.0, total = PARSE::< DECIMAL< 10, 2 > >(input.id) FLUSH IMMEDIATE;                                                                                                                                                  | a DECIMAL converts to no other type                                                                                        |
      | CREATE JUNCTION compare_price FROM priced_events UNPARAMETRIZED TO scored_events SET id = input.id, score = 1.0 WHERE input.price > input.amount FLUSH IMMEDIATE;                                                                                                                                                              | requires matching operand types                                                                                            |
      | CREATE POSTGRES TABLE EMITTER outgoing FROM priced_events TO postgres_main TABLE 'Orders' MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s VALUES { 'id' = input.id, 'price' = input.price } BATCH MAX MESSAGES 10 MAX SIZE 64KiB FLUSH IMMEDIATE;                                                                                   | VALUES key 'price' is a DECIMAL, which POSTGRES TABLE declares rejected                                                    |
      | CREATE WIRE JSON CODEC priced_codec FROM WIRE SCHEMA price_json TO SCHEMA price_only;                                                                                                                                                                                                                                          | cannot carry DECIMAL field 'price': this codec format does not read or write a DECIMAL                                     |
      | CREATE WIRE CBOR CODEC priced_codec FROM WIRE SCHEMA price_cbor TO SCHEMA price_only;                                                                                                                                                                                                                                          | cbor field 'price' type mismatch: wire text                                                                                |
      | CREATE WIRE AVRO CODEC priced_codec FROM WIRE SCHEMA price_avro TO SCHEMA price_only;                                                                                                                                                                                                                                          | avro field 'price' type mismatch: wire string                                                                              |
      | CREATE JUNCTION read_price FROM priced_events UNPARAMETRIZED TO scored_events SET id = input.id, score = 1.0, total = JSON_VALUE::< DECIMAL< 10, 2 > >(input.id, '$.price') FLUSH IMMEDIATE;                                                                                                                                   | which a JSON read does not produce                                                                                         |
      | CREATE JUNCTION read_price FROM priced_events UNPARAMETRIZED TO scored_events SET id = input.id, score = 1.0, total = JSON_VALUE(input.id, '$.price') FLUSH IMMEDIATE;                                                                                                                                                         | which a JSON read does not produce                                                                                         |
      | CREATE JUNCTION read_prices FROM priced_events UNPARAMETRIZED TO scored_events SET id = input.id, score = 1.0, totals = TRY_JSON_VALUE(input.id, '$.prices') FLUSH IMMEDIATE;                                                                                                                                                  | which a JSON read does not produce                                                                                         |
      | CREATE JUNCTION drop_sign FROM priced_events UNPARAMETRIZED TO scored_events SET id = input.id, score = 1.0, total = abs(input.price) FLUSH IMMEDIATE;                                                                                                                                                                         | function 'abs' requires numeric input, found                                                                               |
      | CREATE JUNCTION average_prices FROM priced_events UNPARAMETRIZED TO scored_events SET id = input.id, score = mean(input.prices) FLUSH IMMEDIATE;                                                                                                                                                                               | function 'mean' requires numeric input, found                                                                              |
      | CREATE JUNCTION add_lists FROM priced_events UNPARAMETRIZED TO scored_events SET id = input.id, score = 1.0, totals = list_add(input.prices, input.prices) FLUSH IMMEDIATE;                                                                                                                                                    | function 'list_add' requires numeric input, found                                                                          |
      | CREATE WINDOW PROCESSOR top_prices FROM priced_events WIDTH 3 MESSAGES STEP 3 MESSAGES UNPARAMETRIZED TO scored_events SET id = FIRST(input.id), score = 1.0, total = MAX(input.price);                                                                                                                                        | function 'MAX' takes no DECIMAL argument                                                                                   |
      | CREATE MYSQL TABLE EMITTER outgoing FROM priced_events TO mysql_main TABLE 'Orders' MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s VALUES { 'id' = input.id, 'price' = input.price } BATCH MAX MESSAGES 10 MAX SIZE 64KiB FLUSH IMMEDIATE;                                                                                         | VALUES key 'price' is a DECIMAL, which MYSQL TABLE declares rejected: a MySQL emitter writes no DECIMAL                    |
      | CREATE CLICKHOUSE TABLE EMITTER outgoing FROM priced_events TO clickhouse_main TABLE 'Orders' MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ON LOST IN FLIGHT RESEND VALUES { 'id' = input.id, 'prices' = input.prices } BATCH MAX MESSAGES 10 MAX SIZE 64KiB FLUSH IMMEDIATE;                                                    | VALUES key 'prices' is a list of DECIMAL, which CLICKHOUSE TABLE declares rejected: a ClickHouse emitter writes no DECIMAL |
      | CREATE MONGODB COLLECTION EMITTER outgoing FROM priced_events TO mongodb_main COLLECTION 'orders' MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s VALUES { 'id' = input.id, 'price' = input.price } BATCH MAX MESSAGES 10 MAX SIZE 64KiB FLUSH IMMEDIATE;                                                                           | VALUES key 'price' is a DECIMAL, which MONGODB COLLECTION declares rejected: a MongoDB emitter writes no DECIMAL           |
      | CREATE ICEBERG TABLE EMITTER outgoing FROM priced_events TO s3_main TABLE 'orders' NAMESPACE 'test' LOCATION 's3://test/tables/orders' CATALOG iceberg_catalog COMMIT EACH 1s MAX SIZE 1MiB MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s VALUES { 'id' = input.id, 'price' = input.price } FLUSH EACH 100ms MAX BATCH SIZE 1MiB; | VALUES key 'price' is a DECIMAL, which ICEBERG TABLE declares rejected: an Iceberg emitter writes no DECIMAL               |
      | CREATE OTEL LOGS EMITTER outgoing FROM priced_events TO otel_main MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s VALUES { 'time' = input.quoted_at, 'body' = input.price } BATCH MAX MESSAGES 10 MAX SIZE 64KiB FLUSH IMMEDIATE;                                                                                                   | VALUES key 'body' requires STRING, found Decimal128(10, 2)                                                                 |
      | CREATE OTEL LOGS EMITTER outgoing FROM priced_events TO otel_main MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s VALUES { 'time' = input.quoted_at, 'body' = input.id } ATTRIBUTES { 'price' = input.price } BATCH MAX MESSAGES 10 MAX SIZE 64KiB FLUSH IMMEDIATE;                                                                 | ATTRIBUTES key 'price' requires a string, boolean, number, datetime or an ARRAY or VEC of those, found Decimal128(10, 2)   |
      | CREATE KAFKA TOPIC EMITTER outgoing FROM priced_events TO kafka_main TOPIC 'orders' MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING identified_codec SET id = input.id INVOKE write_header('price', input.price) FLUSH IMMEDIATE;                                                                                  | write_header value must be STRING, found Decimal128(10, 2)                                                                 |
      | CREATE KAFKA TOPIC EMITTER outgoing FROM priced_events TO kafka_main TOPIC 'orders' MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING identified_codec KEY input.price SET id = input.id FLUSH IMMEDIATE;                                                                                                            | envelope KEY requires an exact, non-null, non-sensitive STRING or BYTES value                                              |
      | CREATE RABBITMQ QUEUE EMITTER outgoing FROM priced_events TO rabbitmq_main QUEUE 'orders' MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ON LOST IN FLIGHT RESEND ENCODE USING identified_codec PROPERTIES { 'content_type' = input.price } SET id = input.id FLUSH IMMEDIATE;                                                 | envelope PROPERTIES key 'content_type' requires an exact, non-null, non-sensitive STRING value                             |

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A protobuf codec, a WASM processor and an inferencer tensor refuse a DECIMAL when they are created
    Given a <cluster_size> node nervix cluster is started
    And node "node-1" has WASM processor fixture resource directory "wasm_processor"
    And node "node-1" has ONNX fixture resource directory "onnx_model"
    And node "node-1" has resource directory "proto_dir" containing
      """
      {"price.proto":"syntax = \"proto3\";\npackage test;\nmessage Price { string price = 1; }\n"}
      """
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE guest;
      UPLOAD RESOURCE guest VERSION '{{wasm_processor}}';
      CREATE RESOURCE model;
      UPLOAD RESOURCE model VERSION '{{onnx_model}}';
      CREATE RESOURCE bundle;
      UPLOAD RESOURCE bundle VERSION '{{proto_dir}}';
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA metric (value I32);
      CREATE SCHEMA priced (value I32, price DECIMAL< 10, 2 >);
      CREATE SCHEMA priced_list (value I32, prices VEC< DECIMAL< 40, 4 > >);
      CREATE SCHEMA scored (score <score_type>);
      CREATE RELAY metrics SCHEMA metric UNPARAMETRIZED;
      CREATE RELAY priced_metrics SCHEMA priced UNPARAMETRIZED;
      CREATE RELAY listed_metrics SCHEMA priced_list UNPARAMETRIZED;
      CREATE RELAY scores SCHEMA scored UNPARAMETRIZED;
      """
    When these Plexus commands fail with "cannot carry DECIMAL field 'price': this codec format does not read or write a DECIMAL"
      """
      CREATE PROTOBUF CODEC priced_codec USING RESOURCE bundle VERSION 1
        CONFIG {'file' = 'price.proto'} MESSAGE 'test.Price'
        TO SCHEMA priced WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      """
    And these Plexus commands fail with "cannot pass DECIMAL field 'price' to its guest: a WASM guest does not read or write a DECIMAL"
      """
      CREATE WASM PROCESSOR filtering FROM priced_metrics
        USING RESOURCE guest VERSION 1 FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000 MAX MEMORY 64MiB MAX TABLE ELEMENTS 4096
        UNPARAMETRIZED TO metrics SET value = value;
      """
    And these Plexus commands fail with "cannot pass DECIMAL field 'prices' to its guest: a WASM guest does not read or write a DECIMAL"
      """
      CREATE WASM PROCESSOR filtering FROM metrics
        USING RESOURCE guest VERSION 1 FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000 MAX MEMORY 64MiB MAX TABLE ELEMENTS 4096
        UNPARAMETRIZED TO listed_metrics SET value = value, prices = prices;
      """
    And these Plexus commands fail with "inference input 'features' requires"
      """
      CREATE INFERENCER scoring FROM listed_metrics
        USING RESOURCE model VERSION 1
        FILE 'models/simple_score.onnx' WORKING MEMORY RELEASED
        INPUTS {'features' <tensor_type>[2] = input.prices}
        OUTPUT SCHEMA {'score' <tensor_type>[1]}
        UNPARAMETRIZED TO scores SET score = score FLUSH IMMEDIATE;
      """
    Then the last command error contains
      """
      Decimal256(40, 4)
      """

    Examples:
      | cluster_size | score_type    | tensor_type       |
      | 1            | ARRAY<F32, 1> | DENSE TENSOR<F32> |
      | 3            | ARRAY<F32, 1> | DENSE TENSOR<F32> |
