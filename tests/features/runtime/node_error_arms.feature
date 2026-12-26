Feature: Error arms of the node itself
  A node with routes, a generator excepted, writes its own error arms once, before its first route.
  They handle what fails before the routes: a payload its codec or its RATE LIMIT refuses, a
  FILTER WHERE, a key, a window's admission or a WASM guest. A route's arms handle what fails inside
  that route, and neither level handles the other's errors. An ingestor's own arms read the bytes
  of a payload refused before it became rows as the sensitive error.payload, beside its metadata
  and headers, and the payload is consumed whatever they do.

  @node_error_arms
  Scenario Outline: An ingestor's own arm keeps the bytes, metadata and headers of a payload its codec refused
    Given Kafka is running
    And runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "undecodable_{{test_id}}" exists with 1 partitions
    When these Plexus commands are executed
      """
      CREATE SCHEMA event (user_id I64);
      CREATE SCHEMA undecodable_event (
        class STRING,
        operation STRING,
        source_offset I64 OPTIONAL,
        route STRING,
        body BYTES OPTIONAL
      );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (user_id integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE RELAY undecodable SCHEMA undecodable_event UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR event_source
        FROM kafka_main TOPIC 'undecodable_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'undecodable_{{test_id}}' START AT EARLIEST
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING event_codec
        ON CODEC ERROR SEND TO undecodable
          SET class = error.class,
              operation = error.operation,
              source_offset = metadata.offset,
              route = coalesce(read_header('route'), 'absent'),
              body = leak_sensitive(error.payload)
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION undecodable_subscription TO undecodable;
      """
    And Kafka message with headers "route=primary" is published to topic "undecodable_{{test_id}}" partition 0
      """
      {"user_id":"eleven"}
      """
    And Kafka message with headers "" is published to topic "undecodable_{{test_id}}" partition 0
      """
      {"user_id":12}
      """
    And these Plexus commands are executed
      """
      START;
      """
    # The body is the refused payload's bytes exactly as published, the docstring's line breaks
    # included.
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      "class":"codec" | "operation":"decode" | "source_offset":0 | "route":"primary" | "body":"CnsidXNlcl9pZCI6ImVsZXZlbiJ9Cg=="
      """
    And the active session observes no server error containing "decode rejection" within "3s"
    And within "30s" DESCRIBE INGESTOR "event_source" on the leader node contains
      """
      nervix_ingestor_decode_rejections_total: 1
      """
    And within "30s" Kafka consumer group "undecodable_{{test_id}}" next offset for topic "undecodable_{{test_id}}" partition 0 is "at least 2"

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  # A JAQ JSON payload is read value by value, so its own arm keeps the bytes of the value that
  # failed: exactly that value when it was read and did not fit the schema, and from its start to
  # the payload's end when the reader could not read it. The values before the failure move on.
  @node_error_arms
  Scenario Outline: An ingestor's own arm keeps the bytes of the value its value-by-value codec refused
    Given Kafka is running
    And runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "lines_{{test_id}}" exists with 1 partitions
    When these Plexus commands are executed
      """
      CREATE SCHEMA event (user_id I64);
      CREATE SCHEMA undecodable_line (source_offset I64 OPTIONAL, body BYTES OPTIONAL);
      CREATE JAQ JSON CODEC line_codec TO SCHEMA event WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE RELAY undecodable SCHEMA undecodable_line UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR line_source
        FROM kafka_main TOPIC 'lines_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'lines_{{test_id}}' START AT EARLIEST
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING line_codec
        ON CODEC ERROR SEND TO undecodable
          SET source_offset = metadata.offset, body = leak_sensitive(error.payload)
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION undecodable_subscription TO undecodable;
      """
    And Kafka message with headers "" is published to topic "lines_{{test_id}}" partition 0
      """
      {"user_id":1}
      {"user_id":"two"}
      {"user_id":3}
      """
    And Kafka message with headers "" is published to topic "lines_{{test_id}}" partition 0
      """
      {"user_id":4}
      {bad}
      {"user_id":6}
      """
    And these Plexus commands are executed
      """
      START;
      """
    # The first body is `{"user_id":"two"}`; the second is `{bad}` and everything after it, the
    # docstring's last line break included.
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      "source_offset":0 | "body":"eyJ1c2VyX2lkIjoidHdvIn0="
      "source_offset":1 | "body":"e2JhZH0KeyJ1c2VyX2lkIjo2fQo="
      """
    And within "30s" DESCRIBE INGESTOR "line_source" on the leader node contains
      """
      nervix_ingestor_decode_rejections_total: 2
      """
    And within "30s" Kafka consumer group "lines_{{test_id}}" next offset for topic "lines_{{test_id}}" partition 0 is "at least 2"

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  @node_error_arms
  Scenario Outline: An ingestor's own arm keeps a payload its RATE LIMIT can never admit
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "node_oversized_{{test_id}}" exists with 1 partitions
    When these Plexus commands are executed
      """
      CREATE SCHEMA event (seq I64, note STRING OPTIONAL);
      CREATE SCHEMA oversized_event (class STRING, operation STRING, body BYTES OPTIONAL);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer, note string OPTIONAL);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE RELAY oversized SCHEMA oversized_event UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR oversized_in
        FROM kafka_main TOPIC 'node_oversized_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'node_oversized_{{test_id}}' START AT EARLIEST
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s
        RATE LIMIT 1KiB OF payload.bytes PER 1s BURST 16 SKIP
        ON QUIESCE SUSPEND DECODE USING event_codec
        ON LIMIT ERROR SEND TO oversized
          SET class = error.class, operation = error.operation, body = leak_sensitive(error.payload)
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION oversized_subscription TO oversized;
      """
    And these Kafka messages are rapidly published to topic "node_oversized_{{test_id}}"
      """
      {"seq":1}
      {"seq":2,"note":"thirty-two bytes long"}
      {"seq":3}
      """
    And these Plexus commands are executed
      """
      START;
      """
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      "class":"limit" | "operation":"rate_limit" | "body":"eyJzZXEiOjIsIm5vdGUiOiJ0aGlydHktdHdvIGJ5dGVzIGxvbmcifQ=="
      """
    And within "30s" DESCRIBE INGESTOR "oversized_in" on the leader node contains
      """
      nervix_ingestor_rate_limit_rejected_total: 1
      """
    And within "30s" Kafka consumer group "node_oversized_{{test_id}}" next offset for topic "node_oversized_{{test_id}}" partition 0 is "at least 3"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @node_error_arms
  Scenario: The registry refuses an ingestor arm that stores the payload in a field that is not sensitive, or reads a row it never has
    Given a 1 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (user_id I64);
      CREATE SCHEMA undecodable_event (user_id I64 OPTIONAL, body BYTES OPTIONAL);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (user_id integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE RELAY undecodable SCHEMA undecodable_event UNPARAMETRIZED;
      CREATE VHOST edge node-arms-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      """
    When these Plexus commands fail with "ingestor 'event_source' in domain '{{domain}}' has an invalid SEND TO 'undecodable' in error arm 1"
      """
      CREATE HTTP ENDPOINT INGESTOR event_source FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        ON CODEC ERROR SEND TO undecodable SET body = error.payload
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      """
    And these Plexus commands fail with "ingestor 'event_source' in domain '{{domain}}' error arm 1 reads input, which a codec error of the node reaches its own error arms without"
      """
      CREATE HTTP ENDPOINT INGESTOR event_source FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        ON CODEC ERROR SEND TO undecodable SET user_id = input.user_id
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      """

  @node_error_arms
  Scenario Outline: A failure before the routes reaches the node's own arms once, and a route's error never reaches them
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA reading (id STRING, divisor I64, amount I64);
      CREATE SCHEMA ratio (id STRING, ratio I64);
      CREATE SCHEMA failure (id STRING, operation STRING);
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT (id string, divisor integer, amount integer);
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE RELAY readings SCHEMA reading UNPARAMETRIZED;
      CREATE RELAY ratios SCHEMA ratio UNPARAMETRIZED;
      CREATE RELAY node_failures SCHEMA failure UNPARAMETRIZED;
      CREATE VHOST edge node-arms-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_source FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TO readings INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE JUNCTION handling FROM readings
        FILTER WHERE 10 / input.divisor > 0
        UNPARAMETRIZED
        ON EVALUATION ERROR SEND TO node_failures SET id = input.id, operation = error.operation
        TO ratios INHERIT id SET ratio = 100 / input.amount FLUSH IMMEDIATE
        ON ANY ERROR LOG RETHROW;
      CREATE SUBSCRIPTION node_failure_subscription TO node_failures;
      START;
      """
    And http payload is posted to host "node-arms-{{test_id}}.example.com" path "/readings"
      """
      {"id":"before","divisor":0,"amount":1}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "id":"before" | "operation":"filter_where"
      """
    When http payload is posted to host "node-arms-{{test_id}}.example.com" path "/readings"
      """
      {"id":"inside","divisor":1,"amount":0}
      """
    Then within "30s" the active session observes a server error containing
      """
      junction 'handling' message error in domain '{{domain}}'
      """
    And the relay subscription does not receive a payload containing fragments within "5s"
      """
      "id":"inside"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @node_error_arms
  Scenario Outline: A WASM processor's own arm handles each input a trapping guest held
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has trapping WASM processor fixture resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE wasm_trapping_filter;
      UPLOAD RESOURCE wasm_trapping_filter VERSION '{{wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA metric ( value I32 );
      CREATE SCHEMA guest_failure ( value I32, class STRING, operation STRING );
      CREATE WIRE JSON SCHEMA metric_wire MODE STRICT ( value integer );
      CREATE WIRE JSON CODEC metric_codec FROM WIRE SCHEMA metric_wire TO SCHEMA metric;
      CREATE RELAY raw_metrics SCHEMA metric UNPARAMETRIZED;
      CREATE RELAY filtered_metrics SCHEMA metric UNPARAMETRIZED;
      CREATE RELAY guest_failures SCHEMA guest_failure UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/metrics';
      CREATE HTTP ENDPOINT INGESTOR metric_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING metric_codec
        TO raw_metrics INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE WASM PROCESSOR filter_even_rows FROM raw_metrics
        USING RESOURCE wasm_trapping_filter VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        UNPARAMETRIZED
        ON INTERNAL ERROR SEND TO guest_failures
          SET value = input.value, class = error.class, operation = error.operation
        TO filtered_metrics
        SET value = value;
      CREATE SUBSCRIPTION guest_failure_subscription TO guest_failures;
      START;
      """
    When http payload is posted to host "http-{{test_id}}.example.com" path "/metrics"
      """
      {"value":7}
      """
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      "value":7 | "class":"internal" | "operation":"wasm"
      """
    And the active session observes no server error containing "filter_even_rows" within "3s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @node_error_arms
  Scenario Outline: ALTER changes a node's own arms apart from its routes' arms
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA reading (id STRING, amount I64);
      CREATE SCHEMA failure (id STRING, operation STRING);
      CREATE RELAY readings SCHEMA reading UNPARAMETRIZED;
      CREATE RELAY totals SCHEMA reading UNPARAMETRIZED;
      CREATE RELAY failures SCHEMA failure UNPARAMETRIZED;
      CREATE JUNCTION handling FROM readings UNPARAMETRIZED
        TO totals INHERIT ALL FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR windowed FROM readings WIDTH 2 MESSAGES STEP 2 MESSAGES UNPARAMETRIZED
        TO totals SET id = FIRST(input.id), amount = SUM(input.amount);
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER JUNCTION handling
        ADD ON EVALUATION ERROR SEND TO failures SET id = input.id, operation = error.operation,
        ADD ON LIMIT ERROR LOG AT 1,
        ALTER ROUTE TO totals ADD ON ANY ERROR DROP;
      ALTER WINDOW PROCESSOR windowed
        ADD ON LIMIT ERROR DROP,
        ADD ON ANY ERROR LOG,
        DROP ON ERROR 2;
      DESCRIBE JUNCTION handling;
      """
    Then the last command output contains
      """
      error arm 1: ON LIMIT ERROR LOG
      error arm 2: ON EVALUATION ERROR SEND TO failures SET id = input.id, operation = error.operation
      """
    And the last command output contains
      """
      output 0 error arm 1: ON ANY ERROR DROP
      """
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE WINDOW PROCESSOR windowed;
      """
    Then the last command output contains
      """
      error arm 1: ON LIMIT ERROR DROP
      """
    And the last command output contains
      """
      output 0 error arms: none
      """
    When these Plexus commands fail with "junction 'handling' in domain '{{domain}}' writes an error arm no error reaches"
      """
      ALTER JUNCTION handling ADD ON EVALUATION ERROR DROP;
      """
    And these Plexus commands fail with "no error arm 5"
      """
      ALTER WINDOW PROCESSOR windowed DROP ON ERROR 5;
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A window's records are its state, and its arms say nothing about them. The first two records of each
  # branch are in the window when the arms change, and the third one completes it.
  @node_error_arms @altered_window
  Scenario Outline: A window keeps the records it holds while ALTER adds <arm>, on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA rec ( tenant STRING, v I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( tenant string, v integer );
      CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 16 EVICT LRU;
      CREATE RELAY incoming SCHEMA rec PARAMETRIZED BY by_tenant;
      CREATE RELAY result SCHEMA rec PARAMETRIZED BY by_tenant;
      CREATE RELAY refused SCHEMA rec PARAMETRIZED BY by_tenant;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/records';
      CREATE HTTP ENDPOINT INGESTOR source FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING rec_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR totals FROM incoming
        WIDTH 3 MESSAGES STEP 3 MESSAGES PARAMETRIZED BY by_tenant
        TO result SET tenant = FIRST(input.tenant), v = SUM(input.v);
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION observed TO result;
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/records"
      """
      {"tenant":"acme","v":3}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/records"
      """
      {"tenant":"globex","v":100}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/records"
      """
      {"tenant":"acme","v":4}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/records"
      """
      {"tenant":"globex","v":200}
      """
    And these Plexus commands are executed on the leader node
      """
      ALTER WINDOW PROCESSOR totals ADD <definition>;
      """
    Then the last command output contains
      """
      quiesce level: <level>
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/records"
      """
      {"tenant":"acme","v":5}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/records"
      """
      {"tenant":"globex","v":300}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"acme","v":12
      "tenant":"globex","v":600
      """
    And the relay subscription does not receive a payload within "3s"

    Examples:
      | arm                          | definition                                                            | level        | cluster_size |
      | an arm that logs             | ON LIMIT ERROR LOG                                                    | DYNAMIC      | 1            |
      | an arm that logs             | ON LIMIT ERROR LOG                                                    | DYNAMIC      | 3            |
      | an arm that sends to a relay | ON LIMIT ERROR SEND TO refused SET tenant = input.tenant, v = input.v | ENTITY_PAUSE | 1            |
      | an arm that sends to a relay | ON LIMIT ERROR SEND TO refused SET tenant = input.tenant, v = input.v | ENTITY_PAUSE | 3            |

  # Correlators, inferencers and WASM processors had no ALTER statement before their own arms; each
  # now alters its own list by position, and a correlator its route's list beside it.
  @node_error_arms
  Scenario Outline: ALTER changes the own arms of a running correlator, inferencer and WASM processor
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has ONNX fixture resource directory "onnx_model"
    And node "node-1" has trapping WASM processor fixture resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE inference;
      UPLOAD RESOURCE inference VERSION '{{onnx_model}}';
      CREATE RESOURCE wasm_trapping_filter;
      UPLOAD RESOURCE wasm_trapping_filter VERSION '{{wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA order_line ( order_id STRING, item STRING );
      CREATE SCHEMA payment ( order_id STRING, amount I64 );
      CREATE SCHEMA settled ( order_id STRING, amount I64 );
      CREATE SCHEMA order_key ( order_id STRING );
      CREATE SCHEMA reading ( vector <vector_type> );
      CREATE SCHEMA score ( score F32 );
      CREATE SCHEMA metric ( value I32 );
      CREATE RELAY orders SCHEMA order_line UNPARAMETRIZED;
      CREATE RELAY payments SCHEMA payment UNPARAMETRIZED;
      CREATE RELAY settled_orders SCHEMA settled UNPARAMETRIZED;
      CREATE RELAY readings SCHEMA reading UNPARAMETRIZED;
      CREATE RELAY scores SCHEMA score UNPARAMETRIZED;
      CREATE RELAY raw_metrics SCHEMA metric UNPARAMETRIZED;
      CREATE RELAY filtered_metrics SCHEMA metric UNPARAMETRIZED;
      CREATE CORRELATOR matching
        LEFT FROM orders
        RIGHT FROM payments
        ATTACHED
        CORRELATE BY SCHEMA order_key LEFT INHERIT order_id RIGHT INHERIT order_id
        MATCH EARLIEST
        MAX TIME 5m
        ON CORRELATION TIMEOUT DROP, DROP
        UNPARAMETRIZED
        TO settled_orders SET order_id = left.order_id, amount = right.amount FLUSH IMMEDIATE;
      CREATE INFERENCER scoring FROM readings
        USING RESOURCE inference VERSION 1 FILE 'models/simple_score.onnx' WORKING MEMORY RELEASED
        INPUTS { 'features' <tensor_type>[2] = input.vector }
        OUTPUT SCHEMA { 'score' <tensor_type>[1] }
        UNPARAMETRIZED
        TO scores SET score = dot(score, score) FLUSH IMMEDIATE;
      CREATE WASM PROCESSOR filter_even_rows FROM raw_metrics
        USING RESOURCE wasm_trapping_filter VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        UNPARAMETRIZED
        ON INTERNAL ERROR LOG
        TO filtered_metrics
        SET value = value;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER CORRELATOR matching
        ADD ON EVALUATION ERROR DROP,
        ADD ON ANY ERROR LOG,
        ALTER ROUTE TO settled_orders ADD ON ANY ERROR DROP;
      ALTER INFERENCER scoring
        ADD ON INTERNAL ERROR LOG,
        ADD ON EVALUATION ERROR DROP AT 1;
      ALTER WASM PROCESSOR filter_even_rows
        REPLACE ON ERROR 1 ON LIMIT ERROR DROP;
      DESCRIBE CORRELATOR matching;
      """
    Then the last command output contains
      """
      error arm 1: ON EVALUATION ERROR DROP
      error arm 2: ON ANY ERROR LOG
      """
    And the last command output contains
      """
      output 0 error arm 1: ON ANY ERROR DROP
      """
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE INFERENCER scoring;
      """
    Then the last command output contains
      """
      error arm 1: ON EVALUATION ERROR DROP
      error arm 2: ON INTERNAL ERROR LOG
      """
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE WASM PROCESSOR filter_even_rows;
      """
    Then the last command output contains
      """
      error arm 1: ON LIMIT ERROR DROP
      """
    When these Plexus commands fail with "no error arm 3"
      """
      ALTER INFERENCER scoring DROP ON ERROR 3;
      """
    And these Plexus commands are executed on the leader node
      """
      ALTER CORRELATOR matching DROP ON ERROR;
      DESCRIBE CORRELATOR matching;
      """
    Then the last command output contains
      """
      error arms: none
      """
    And the last command output contains
      """
      output 0 error arm 1: ON ANY ERROR DROP
      """

    Examples:
      | cluster_size | vector_type   | tensor_type       |
      | 1            | ARRAY<F32, 2> | DENSE TENSOR<F32> |
      | 3            | ARRAY<F32, 2> | DENSE TENSOR<F32> |
