Feature: Exact decimal numbers in JSON
  Scenario Outline: A JSON codec preserves every digit of a price and nested amounts
    Given HTTP receiver "decimal_prices" is running
    And HTTP receiver "decimal_prices" answers unscripted requests with "respond 204"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA payment (price DECIMAL< 20, 2 >, amounts VEC< ARRAY< DECIMAL< 40, 4 >, 2 > >, tip DECIMAL< 10, 2 > OPTIONAL);
      CREATE WIRE JSON SCHEMA payment_wire MODE STRICT (price number, amounts array, tip number OPTIONAL);
      CREATE WIRE JSON CODEC payment_codec FROM WIRE SCHEMA payment_wire TO SCHEMA payment;
      CREATE RELAY payments SCHEMA payment UNPARAMETRIZED;
      CREATE VHOST edge decimal-prices-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/prices';
      CREATE HTTP ENDPOINT INGESTOR payment_source
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING payment_codec
        TO payments INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT destination CONFIG {
        'endpoint' = '{{http_receiver.decimal_prices}}', 'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST EMITTER payment_emitter FROM payments
        TO destination METHOD 'POST' PATH '/prices'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 1s
          ENCODE USING payment_codec
        INHERIT ALL FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION payment_subscription TO payments;
      START;
      """
    And http payload is posted to host "decimal-prices-{{test_id}}.example.com" path "/prices"
      """
      {"price":1234567890123456.780,"amounts":[[999999999999999999999999999999999999.1234,-1.250e1]],"tip":null}
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "price":1234567890123456.78 | "amounts":[[999999999999999999999999999999999999.1234,-12.5000]]
      """
    And HTTP receiver "decimal_prices" eventually receives at least 1 requests
    And HTTP receiver "decimal_prices" request 1 carries header "Host" and a body containing '"price":1234567890123456.78'
    And HTTP receiver "decimal_prices" request 1 carries header "Host" and a body containing '"amounts":[[999999999999999999999999999999999999.1234,-12.5000]]'
    When http payload is posted to host "decimal-prices-{{test_id}}.example.com" path "/prices"
      """
      {"price":19,"amounts":[],"tip":0.710}
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "price":19.00 | "tip":0.71
      """
    When http payload is posted to host "decimal-prices-{{test_id}}.example.com" path "/prices"
      """
      {"price":19.999,"amounts":[]}
      """
    Then within "30s" the active session observes a server error containing
      """
      a digit after the point would be lost
      """
    When http payload is posted to host "decimal-prices-{{test_id}}.example.com" path "/prices"
      """
      {"price":1e100,"amounts":[]}
      """
    Then within "30s" the active session observes a server error containing
      """
      the number does not fit 20 digits
      """
    When http payload is posted to host "decimal-prices-{{test_id}}.example.com" path "/prices"
      """
      {"price":"19.99","amounts":[]}
      """
    Then within "30s" the active session observes a server error containing
      """
      codec 'payment_codec' failed to parse field 'price'
      """
    When http payload is posted to host "decimal-prices-{{test_id}}.example.com" path "/prices"
      """
      {"price":19.99,"amounts":[[null,0]]}
      """
    Then within "30s" the active session observes a server error containing
      """
      codec 'payment_codec' failed to parse field 'amounts'
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: JSON_VALUE takes the digits of a decimal without rounding
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA document (id STRING, body STRING);
      CREATE SCHEMA result (id STRING, price DECIMAL< 20, 2 > OPTIONAL, list VEC< DECIMAL< 40, 4 > > OPTIONAL, matched BOOL);
      CREATE JAQ JSON CODEC document_codec TO SCHEMA document WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      CREATE RELAY documents SCHEMA document UNPARAMETRIZED;
      CREATE RELAY results SCHEMA result UNPARAMETRIZED;
      CREATE VHOST edge json-price-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/document';
      CREATE HTTP ENDPOINT INGESTOR document_source
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING document_codec
        TO documents INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE JUNCTION read_document FROM documents
        FILTER WHERE JSON_EXISTS(input.body, '$.price') AND
          CASE WHEN input.id = 'exact'
            THEN NOT is_null(JSON_VALUE::< DECIMAL< 20, 2 > >(input.body, '$.price'))
            ELSE TRUE
          END
        UNPARAMETRIZED
        TO results
        SET id = input.id,
            price = TRY_JSON_VALUE(input.body, '$.price'),
            list = JSON_VALUE(input.body, '$.amounts'),
            matched = NOT is_null(TRY_JSON_VALUE::< DECIMAL< 20, 2 > >(input.body, '$.price'))
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION result_subscription TO results;
      START;
      """
    And http payload is posted to host "json-price-{{test_id}}.example.com" path "/document"
      """
      {"id":"exact","body":"{\"price\":1234567890123456.78,\"amounts\":[999999999999999999999999999999999999.1234,1.99e1]}"}
      """
    And http payload is posted to host "json-price-{{test_id}}.example.com" path "/document"
      """
      {"id":"too_many_places","body":"{\"price\":19.999}"}
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "id":"exact" | "price":1234567890123456.78 | "list":[999999999999999999999999999999999999.1234,19.9000] | "matched":true
      "id":"too_many_places" | "matched":false
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: JSON wire declarations name the number type a decimal requires
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA payment (price <price_type>);
      CREATE SCHEMA payments (price VEC< <price_type> >);
      CREATE WIRE JSON SCHEMA text_price MODE STRICT (price string);
      CREATE WIRE JSON SCHEMA integer_price MODE STRICT (price integer);
      CREATE WIRE JSON SCHEMA number_price MODE STRICT (price number);
      """
    When each of these Plexus statements is refused with its diagnostic
      | statement                                                                                                 | diagnostic                                                |
      | CREATE WIRE JSON CODEC price_codec FROM WIRE SCHEMA text_price TO SCHEMA payment;                         | json field 'price' needs wire number for its <price_type> |
      | CREATE WIRE JSON CODEC price_codec FROM WIRE SCHEMA integer_price TO SCHEMA payment;                      | json field 'price' needs wire number for its <price_type> |
      | CREATE WIRE JSON CODEC price_codec FROM WIRE SCHEMA number_price TO SCHEMA payments;                      | json field 'price' needs wire array                       |
      | CREATE WIRE JSON CODEC price_codec FROM WIRE SCHEMA number_price TO SCHEMA payment ENCODE price AS NANOS; | codec encoding rule field 'price' must be DURATION        |

    Examples:
      | cluster_size | price_type     |
      | 1            | DECIMAL<10, 2> |
      | 3            | DECIMAL<10, 2> |

  Scenario Outline: JAQ preserves a written number and protobuf admits an exact binary value
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has resource directory "prices_proto" containing
      """
      {"price.proto":"syntax = \"proto3\"; package prices; message Quote { double price = 1; }"}
      """
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE quote_definition;
      UPLOAD RESOURCE quote_definition VERSION '{{prices_proto}}';
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA quote (source STRING, price DECIMAL< 20, 2 >);
      CREATE JAQ JSON CODEC json_quote TO SCHEMA quote
        WITH JAQ TRANSFORMATIONS ON INGESTION '{source: "jaq", price: .price}';
      CREATE PROTOBUF CODEC proto_quote USING RESOURCE quote_definition VERSION 1
        CONFIG {'file' = 'price.proto', 'include' = '.'} MESSAGE 'prices.Quote' TO SCHEMA quote
        WITH JAQ TRANSFORMATIONS ON INGESTION '{source: "protobuf", price: .price}';
      CREATE RELAY quotes SCHEMA quote UNPARAMETRIZED;
      CREATE VHOST edge transformed-prices-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT jaq_ingress ON edge PATH '/jaq';
      CREATE HTTP ENDPOINT protobuf_ingress ON edge PATH '/protobuf';
      CREATE HTTP ENDPOINT INGESTOR jaq_source
        FROM jaq_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING json_quote
        TO quotes INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR protobuf_source
        FROM protobuf_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING proto_quote
        TO quotes INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION quote_subscription TO quotes;
      START;
      """
    And http payload is posted to host "transformed-prices-{{test_id}}.example.com" path "/jaq"
      """
      {"price":1234567890123456.78}
      """
    And hex-encoded "PROTOBUF" bytes are posted to host "transformed-prices-{{test_id}}.example.com" path "/protobuf"
      """
      090000000000c03340
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "source":"jaq" | "price":1234567890123456.78
      "source":"protobuf" | "price":19.75
      """
    When hex-encoded "PROTOBUF" bytes are posted to host "transformed-prices-{{test_id}}.example.com" path "/protobuf"
      """
      093d0ad7a370fd3340
      """
    Then within "30s" the active session observes a server error containing
      """
      a digit after the point would be lost
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A hash map finds equal decimal keys declared with different scales
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has resource directory "rate_data" containing
      """
      {"rates.jsonl":"{\"price\":19.90,\"rate\":1234567890123456.7800}\n"}
      """
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE rates_file;
      UPLOAD RESOURCE rates_file VERSION '{{rate_data}}';
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA rate (price DECIMAL< 10, 2 >, rate DECIMAL< 30, 4 >);
      CREATE SCHEMA search (price DECIMAL< 12, 1 >);
      CREATE SCHEMA match_result (rate DECIMAL< 30, 4 > OPTIONAL);
      CREATE WIRE JSON SCHEMA rates_wire MODE STRICT (price number, rate number);
      CREATE WIRE JSON SCHEMA search_wire MODE STRICT (price number);
      CREATE WIRE JSON CODEC rates_codec FROM WIRE SCHEMA rates_wire TO SCHEMA rate;
      CREATE WIRE JSON CODEC search_codec FROM WIRE SCHEMA search_wire TO SCHEMA search;
      CREATE HASH MAP rates KEY price FROM RESOURCE rates_file VERSION 1
        PATH 'rates.jsonl' DECODE USING rates_codec;
      CREATE RELAY searches SCHEMA search UNPARAMETRIZED;
      CREATE RELAY matches SCHEMA match_result UNPARAMETRIZED;
      CREATE VHOST edge decimal-rate-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/search';
      CREATE HTTP ENDPOINT INGESTOR search_source
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING search_codec
        TO searches INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE JUNCTION find_rate FROM searches UNPARAMETRIZED
        TO matches SET rate = LOOKUP_HASH_MAP('rates', input.price, 'rate') FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION matches_subscription TO matches;
      START;
      """
    And these Plexus commands are executed on the leader node
      """
      LOOKUP rates KEY '19.9';
      """
    Then the last command output contains
      """
      1234567890123456.7800
      """
    When http payload is posted to host "decimal-rate-{{test_id}}.example.com" path "/search"
      """
      {"price":19.9}
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "rate":1234567890123456.7800
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
