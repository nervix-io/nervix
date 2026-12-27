Feature: Exact decimals in Nervix extensions

  @client_ingestor
  Scenario Outline: A Roto function calculates exact decimals and refuses only the row that overflows
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE UDF double_price WITH ROTO_0_13
        ARGS (price DECIMAL< 5, 2 > OPTIONAL) RETURNS DECIMAL< 5, 2 > OPTIONAL
        CODE $roto$
          fn double_price(price: DecimalColumn) -> DecimalColumn {
            price.add(price).rescale(5, 2, "exact")
          }
        $roto$;
      CREATE UDF keep_notional WITH ROTO_0_13
        ARGS (amount DECIMAL< 40, 4 >) RETURNS DECIMAL< 40, 4 >
        CODE $roto$
          fn keep_notional(amount: DecimalColumn) -> DecimalColumn { amount }
        $roto$;
      CREATE UDF keep_amounts WITH ROTO_0_13
        ARGS (amounts VEC< DECIMAL< 40, 4 > >) RETURNS VEC< DECIMAL< 40, 4 > >
        CODE $roto$
          fn keep_amounts(amounts: VecDecimalColumn) -> VecDecimalColumn { amounts }
        $roto$;
      CREATE SCHEMA quote (id STRING, price DECIMAL< 5, 2 > OPTIONAL, notional DECIMAL< 40, 4 >);
      CREATE SCHEMA result (id STRING, price DECIMAL< 5, 2 > OPTIONAL, notional DECIMAL< 40, 4 >, amounts VEC< DECIMAL< 40, 4 > >);
      CREATE SCHEMA invalid_quote (input_id STRING, reason STRING);
      CREATE RELAY quotes SCHEMA quote UNPARAMETRIZED;
      CREATE RELAY results SCHEMA result UNPARAMETRIZED;
      CREATE RELAY invalid_quotes SCHEMA invalid_quote UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR source FROM SCHEMA quote
        MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO quotes INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE JUNCTION calculate FROM quotes UNPARAMETRIZED
        TO results SET id = input.id, price = udf::double_price(input.price),
          notional = udf::keep_notional(input.notional), amounts = udf::keep_amounts(vec(input.notional))
        FLUSH IMMEDIATE
        ON ANY ERROR SEND TO invalid_quotes SET input_id = input.id, reason = error.message;
      CREATE SUBSCRIPTION calculated TO results;
      CREATE SUBSCRIPTION rejected TO invalid_quotes;
      START;
      """
    Given client "app" is connected to the leader node
    When client "app" opens producer "quotes" on ingestor "source" expecting fields "id STRING, price DECIMAL< 5, 2 > OPTIONAL, notional DECIMAL< 40, 4 >"
    And producer "quotes" submits batch "quotes" with rows
      | id       | price  | notional                             |
      | exact    | 19.99  | 123456789012345678901234567890.1234  |
      | too-wide | 600.00 | 0                                    |
      | absent   |        | -123456789012345678901234567890.1234 |
    Then batch "quotes" completes
    And within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "id":"exact" | "price":39.98 | "notional":123456789012345678901234567890.1234 | "amounts":[123456789012345678901234567890.1234]
      {"amounts":[-123456789012345678901234567890.1234],"id":"absent","notional":-123456789012345678901234567890.1234}
      "input_id":"too-wide" | overflow
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @client_ingestor
  Scenario Outline: A WebAssembly guest preserves both decimal widths, a list and an absent amount
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has "<guest>" WASM processor fixture resource directory "guest_files"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE guest;
      UPLOAD RESOURCE guest VERSION '{{guest_files}}';
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA quote (value I32, price DECIMAL< 5, 2 > OPTIONAL, notional DECIMAL< 40, 4 >);
      CREATE SCHEMA prepared_quote (value I32, price DECIMAL< 5, 2 > OPTIONAL,
        notional DECIMAL< 40, 4 >, amounts VEC< DECIMAL< 40, 4 > >);
      CREATE RELAY quotes SCHEMA quote UNPARAMETRIZED;
      CREATE RELAY prepared SCHEMA prepared_quote UNPARAMETRIZED;
      CREATE RELAY kept SCHEMA prepared_quote UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR source FROM SCHEMA quote
        MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO quotes INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE JUNCTION prepare FROM quotes UNPARAMETRIZED TO prepared
        SET value = input.value, price = input.price, notional = input.notional,
          amounts = vec(input.notional, input.notional) FLUSH IMMEDIATE;
      CREATE WASM PROCESSOR even_quotes FROM prepared
        USING RESOURCE guest VERSION 1 FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000 MAX MEMORY 64MiB MAX TABLE ELEMENTS 4096
        UNPARAMETRIZED TO kept SET value = value, price = price, notional = notional, amounts = amounts;
      CREATE SUBSCRIPTION kept_quotes TO kept;
      START;
      """
    Given client "app" is connected to the leader node
    When client "app" opens producer "quotes" on ingestor "source" expecting fields "value I32, price DECIMAL< 5, 2 > OPTIONAL, notional DECIMAL< 40, 4 >"
    And producer "quotes" submits batch "quotes" with rows
      | value | price | notional                             |
      | 1     | 0     | 0                                    |
      | 2     | 19.99 | 123456789012345678901234567890.1234  |
      | 3     | 0     | 0                                    |
      | 4     |       | -123456789012345678901234567890.1234 |
    Then batch "quotes" completes
    And within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "value":2 | "price":19.99 | "notional":123456789012345678901234567890.1234 | "amounts":[123456789012345678901234567890.1234,123456789012345678901234567890.1234]
      {"amounts":[-123456789012345678901234567890.1234,-123456789012345678901234567890.1234],"notional":-123456789012345678901234567890.1234,"value":4}
      """

    Examples:
      | cluster_size | guest |
      | 1            | rust  |
      | 3            | rust  |
      | 1            | go    |
      | 3            | go    |

  @client_ingestor
  Scenario Outline: A guest's oversized decimal fails on its output and the other published rows arrive
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has a WASM fixture emitting prices for two outputs in resource directory "guest_files"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE guest;
      UPLOAD RESOURCE guest VERSION '{{guest_files}}';
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA trigger (value I32);
      CREATE SCHEMA displayed_price (price DECIMAL< 5, 2 >);
      CREATE SCHEMA audited_price (stored_price DECIMAL< 6, 2 >);
      CREATE SCHEMA output_error (destination STRING, reason STRING, trigger_value I32 OPTIONAL);
      CREATE RELAY triggers SCHEMA trigger UNPARAMETRIZED;
      CREATE RELAY prices SCHEMA displayed_price UNPARAMETRIZED;
      CREATE RELAY audited_prices SCHEMA audited_price UNPARAMETRIZED;
      CREATE RELAY errors SCHEMA output_error UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR source FROM SCHEMA trigger
        MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND TIMESTAMP NOW
        TO triggers INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE WASM PROCESSOR publish_prices FROM triggers
        USING RESOURCE guest VERSION 1 FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000 MAX MEMORY 64MiB MAX TABLE ELEMENTS 4096
        UNPARAMETRIZED
        ON ANY ERROR SEND TO errors SET destination = 'processor', reason = error.message
        TO prices SET price = price
          ON VALIDATION ERROR SEND TO errors
            SET destination = 'prices', reason = error.message, trigger_value = input.value
        TO audited_prices SET stored_price = stored_price
          ON ANY ERROR SEND TO errors SET destination = 'audit', reason = error.message;
      CREATE SUBSCRIPTION displayed TO prices;
      CREATE SUBSCRIPTION audited TO audited_prices;
      CREATE SUBSCRIPTION failed TO errors;
      START;
      """
    Given client "app" is connected to the leader node
    When client "app" opens producer "quotes" on ingestor "source" expecting fields "value I32"
    And producer "quotes" submits batch "trigger" with rows
      | value |
      | 12    |
    Then batch "trigger" completes
    And within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      "price":19.99
      "stored_price":25.99
      "stored_price":1000.00
      "destination":"prices" | decimal | "trigger_value":12
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
