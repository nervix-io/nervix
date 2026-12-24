Feature: AVRO and CBOR wire schemas carry exact decimal amounts
  A payment can enter a graph in its native wire format and leave with every digit intact.

  @decimal_wire_schemas
  Scenario Outline: A <format> payment keeps its exact decimal amounts on <cluster_size> nodes
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "wire_decimals_{{test_id}}" exists with 1 partitions
    And Kafka topic "wire_decimals_{{test_id}}" is observed
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA payment (narrow <narrow_type>, wide <wide_type>, history <history_type>);
      CREATE WIRE <format> SCHEMA payment_wire MODE STRICT (
        narrow <narrow_wire>, wide <wide_wire>, history <history_wire>
      );
      CREATE WIRE <format> CODEC payment_codec FROM WIRE SCHEMA payment_wire TO SCHEMA payment;
      CREATE RELAY payments SCHEMA payment UNPARAMETRIZED;
      CREATE VHOST edge wire-decimals-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT payment_input ON edge PATH '/payment';
      CREATE HTTP ENDPOINT INGESTOR payment_source FROM payment_input MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING payment_codec
        TO payments INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC EMITTER payment_output FROM payments
        TO kafka_main TOPIC 'wire_decimals_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 50ms MAX 1s
          ENCODE USING payment_codec
        INHERIT ALL FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER batch_output FROM payments
        TO kafka_main TOPIC 'wire_decimals_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 50ms MAX 1s
          ENCODE USING payment_codec
        INHERIT ALL BATCH MAX MESSAGES 10 MAX SIZE 1KiB FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION payment_subscription TO payments;
      START;
      """
    When hex-encoded "<format>" bytes are posted to host "wire-decimals-{{test_id}}.example.com" path "/payment"
      """
      <input>
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "narrow":"-12.30" | "wide":"-123456789012345678901234567890123456789012345678901234567890.1234" | "history":<history>
      """
    And within "30s" the observed broker receives exactly these encoded payloads
      """
      hex:<output>
      hex:<batch_output>
      """
    When hex-encoded "<format>" bytes are posted to host "wire-decimals-{{test_id}}.example.com" path "/payment"
      """
      <refused>
      """
    Then within "30s" the active session observes a server error containing
      """
      codec 'payment_codec' failed to parse field 'narrow'
      """

    # The fixtures were encoded independently from the format specifications. The CBOR sender
    # uses exponents -1 and -5. Nervix emits -2 and -4 from the fields' declared scales.
    # The refused AVRO value has eleven digits. The refused CBOR value needs a third fractional digit.
    Examples:
      | cluster_size | format | narrow_type    | wide_type      | narrow_wire    | wide_wire      | history_type        | history_wire          | history           | input                                                                                                                        | output                                                                                                                           | batch_output                                                                                                                       | refused                                                                                                                        |
      | 1            | AVRO   | DECIMAL<10, 2> | DECIMAL<76, 4> | decimal<10, 2> | decimal<76, 4> | VEC<DECIMAL<10, 2>> | array<decimal<10, 2>> | ["12.00","-0.07"] | 04fb3236fcffb9fcf0d90b9d2853de5d81462ac000dcc38532ed278169500e040404b002f900                                                 | 04fb3236fcffb9fcf0d90b9d2853de5d81462ac000dcc38532ed278169500e040404b002f900                                                     | 0204fb3236fcffb9fcf0d90b9d2853de5d81462ac000dcc38532ed278169500e040404b002f90000                                                   | 0a02540be40036fcffb9fcf0d90b9d2853de5d81462ac000dcc38532ed278169500e040404b002f900                                             |
      | 3            | AVRO   | DECIMAL<10, 2> | DECIMAL<76, 4> | decimal<10, 2> | decimal<76, 4> | VEC<DECIMAL<10, 2>> | array<decimal<10, 2>> | ["12.00","-0.07"] | 04fb3236fcffb9fcf0d90b9d2853de5d81462ac000dcc38532ed278169500e040404b002f900                                                 | 04fb3236fcffb9fcf0d90b9d2853de5d81462ac000dcc38532ed278169500e040404b002f900                                                     | 0204fb3236fcffb9fcf0d90b9d2853de5d81462ac000dcc38532ed278169500e040404b002f90000                                                   | 0a02540be40036fcffb9fcf0d90b9d2853de5d81462ac000dcc38532ed278169500e040404b002f900                                             |
      | 1            | CBOR   | DECIMAL<10, 2> | DECIMAL<76, 4> | decimal        | decimal        | VEC<I64>            | array                 | [1,-2]            | a3666e6172726f77c48220387a6477696465c48224c3581b1e02bc1e97858bdc6cb95058f342547ff7605ccc02bc74f1e2df7367686973746f7279820121 | bf666e6172726f77c482213904cd6477696465c48223c3581b030046030f26f462d7ac21a27eb9d53fff233c7acd12d87e96aff167686973746f7279820121ff | 81bf666e6172726f77c482213904cd6477696465c48223c3581b030046030f26f462d7ac21a27eb9d53fff233c7acd12d87e96aff167686973746f7279820121ff | a3666e6172726f77c4822239300c6477696465c48223c3581b030046030f26f462d7ac21a27eb9d53fff233c7acd12d87e96aff167686973746f7279820121 |
      | 3            | CBOR   | DECIMAL<10, 2> | DECIMAL<76, 4> | decimal        | decimal        | VEC<I64>            | array                 | [1,-2]            | a3666e6172726f77c48220387a6477696465c48224c3581b1e02bc1e97858bdc6cb95058f342547ff7605ccc02bc74f1e2df7367686973746f7279820121 | bf666e6172726f77c482213904cd6477696465c48223c3581b030046030f26f462d7ac21a27eb9d53fff233c7acd12d87e96aff167686973746f7279820121ff | 81bf666e6172726f77c482213904cd6477696465c48223c3581b030046030f26f462d7ac21a27eb9d53fff233c7acd12d87e96aff167686973746f7279820121ff | a3666e6172726f77c4822239300c6477696465c48223c3581b030046030f26f462d7ac21a27eb9d53fff233c7acd12d87e96aff167686973746f7279820121 |

  @decimal_wire_schemas
  Scenario Outline: A wire schema must describe the same decimal type on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA payment (price <price_type>);
      CREATE WIRE AVRO SCHEMA wider MODE STRICT (price <wider_type>);
      CREATE WIRE AVRO SCHEMA different_scale MODE STRICT (price <other_scale>);
      CREATE WIRE AVRO SCHEMA avro_float MODE STRICT (price float);
      CREATE WIRE AVRO SCHEMA avro_double MODE STRICT (price double);
      CREATE WIRE CBOR SCHEMA cbor_float MODE STRICT (price float);
      CREATE SCHEMA payment_list (prices <prices_type>);
      CREATE WIRE CBOR SCHEMA cbor_list MODE STRICT (prices array);
      """
    When each of these Plexus statements is refused with its diagnostic
      | statement                                                                         | diagnostic                                                                  |
      | CREATE WIRE AVRO CODEC prices FROM WIRE SCHEMA wider TO SCHEMA payment;           | avro field 'price' type mismatch: wire <wider_type>, internal <price_type>  |
      | CREATE WIRE AVRO CODEC prices FROM WIRE SCHEMA different_scale TO SCHEMA payment; | avro field 'price' type mismatch: wire <other_scale>, internal <price_type> |
      | CREATE WIRE AVRO CODEC prices FROM WIRE SCHEMA avro_float TO SCHEMA payment;      | avro field 'price' type mismatch: wire float, internal <price_type>         |
      | CREATE WIRE AVRO CODEC prices FROM WIRE SCHEMA avro_double TO SCHEMA payment;     | avro field 'price' type mismatch: wire double, internal <price_type>        |
      | CREATE WIRE CBOR CODEC prices FROM WIRE SCHEMA cbor_float TO SCHEMA payment;      | cbor field 'price' type mismatch: wire float, internal <price_type>         |
      | CREATE WIRE CBOR CODEC prices FROM WIRE SCHEMA cbor_list TO SCHEMA payment_list;  | cbor field 'prices' type mismatch: wire array, internal <prices_type>       |

    Examples:
      | cluster_size | price_type     | wider_type     | other_scale    | prices_type         |
      | 1            | DECIMAL<10, 2> | decimal<11, 2> | decimal<10, 3> | VEC<DECIMAL<10, 2>> |
      | 3            | DECIMAL<10, 2> | decimal<11, 2> | decimal<10, 3> | VEC<DECIMAL<10, 2>> |

  @decimal_wire_schemas
  Scenario Outline: CBOR accepts decimal tags only as declared amounts on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA payment (price <price_type>, id I64);
      CREATE WIRE CBOR SCHEMA payment_wire MODE STRICT (price decimal, id integer);
      CREATE WIRE CBOR CODEC payment_codec FROM WIRE SCHEMA payment_wire TO SCHEMA payment;
      CREATE RELAY payments SCHEMA payment UNPARAMETRIZED;
      CREATE VHOST edge wire-decimals-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT payment_input ON edge PATH '/payment';
      CREATE HTTP ENDPOINT INGESTOR payment_source FROM payment_input MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING payment_codec
        TO payments INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION payment_subscription TO payments;
      START;
      """

    # The price is valid. A decimal fraction and then a bignum appear in the integer field.
    When hex-encoded "CBOR" bytes are posted to host "wire-decimals-{{test_id}}.example.com" path "/payment"
      """
      a2657072696365c48221187b626964c4820007
      """
    Then within "30s" the active session observes a server error containing
      """
      codec 'payment_codec' failed to parse field 'id': CBOR tag is not a schemaful value
      """
    When hex-encoded "CBOR" bytes are posted to host "wire-decimals-{{test_id}}.example.com" path "/payment"
      """
      a2657072696365c48221187b626964c24107
      """
    Then within "30s" the active session observes a server error containing
      """
      codec 'payment_codec' failed to parse field 'id': CBOR tag is not a schemaful value
      """

    # A timestamp tag, a tagged exponent, a bignum without bytes and a third item are refused.
    When hex-encoded "CBOR" bytes are posted to host "wire-decimals-{{test_id}}.example.com" path "/payment"
      """
      a2657072696365c10762696407
      """
    Then within "30s" the active session observes a server error containing
      """
      codec 'payment_codec' failed to parse field 'price': CBOR tag is not a schemaful value
      """
    When hex-encoded "CBOR" bytes are posted to host "wire-decimals-{{test_id}}.example.com" path "/payment"
      """
      a2657072696365c482c241010762696407
      """
    Then within "30s" the active session observes a server error containing
      """
      CBOR decimal needs two items
      """
    When hex-encoded "CBOR" bytes are posted to host "wire-decimals-{{test_id}}.example.com" path "/payment"
      """
      a2657072696365c48221c30762696407
      """
    Then within "30s" the active session observes a server error containing
      """
      CBOR decimal needs two items
      """
    When hex-encoded "CBOR" bytes are posted to host "wire-decimals-{{test_id}}.example.com" path "/payment"
      """
      a2657072696365c48321187b0062696407
      """
    Then within "30s" the active session observes a server error containing
      """
      CBOR decimal needs two items
      """

    # The price holds eleven digits, one more than its precision permits.
    When hex-encoded "CBOR" bytes are posted to host "wire-decimals-{{test_id}}.example.com" path "/payment"
      """
      a2657072696365c482211b00000002540be40062696407
      """
    Then within "30s" the active session observes a server error containing
      """
      does not fit <price_type>
      """

    Examples:
      | cluster_size | price_type     |
      | 1            | DECIMAL<10, 2> |
      | 3            | DECIMAL<10, 2> |
