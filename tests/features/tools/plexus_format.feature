Feature: Plexus file formatting

  The formatter is an offline tool: it never starts a cluster or opens a session, so these
  scenarios exercise the executable directly rather than a one-node and three-node topology.

  Scenario: An unreadable Plexus file reports its UTF-8 decoding cause
    Given a Plexus file "pipeline.plexus" with invalid UTF-8
    When nervix-plexus-format formats the Plexus file "pipeline.plexus"
    Then the formatter exits with code 4
    And the last command error contains
      """
      invalid utf-8 sequence of 1 bytes from index 0
      """

  Scenario: The formatter help lists its formatting flags
    When the nervix-plexus-format help is requested
    Then the last command output contains
      """
      Usage: nervix-plexus-format [OPTIONS] <PATH>...
      """
    And the last command output contains
      """
      --check
      """
    And the last command output contains
      """
      --stdout
      """

  Scenario: An unformatted Plexus file is rewritten in place
    Given a Plexus file "pipeline.plexus" containing
      """
      use    demo  ;begin;
      """
    When nervix-plexus-format formats the Plexus file "pipeline.plexus"
    Then the formatter exits with code 0
    And the Plexus file "pipeline.plexus" contains
      """
      USE demo;
      BEGIN;
      """

  Scenario: An already formatted file is left untouched
    Given a Plexus file "pipeline.plexus" containing
      """
      USE demo;
      BEGIN;
      """
    When nervix-plexus-format formats the Plexus file "pipeline.plexus"
    Then the formatter exits with code 0
    And the Plexus file "pipeline.plexus" is unchanged

  Scenario: Check mode reports an unformatted file without rewriting it
    Given a Plexus file "pipeline.plexus" containing
      """
      use    demo  ;
      """
    When nervix-plexus-format checks the Plexus file "pipeline.plexus"
    Then the formatter exits with code 1
    And the last command output contains
      """
      pipeline.plexus
      """
    And the Plexus file "pipeline.plexus" is unchanged

  Scenario: Check mode accepts an already formatted file
    Given a Plexus file "pipeline.plexus" containing
      """
      USE demo;
      """
    When nervix-plexus-format checks the Plexus file "pipeline.plexus"
    Then the formatter exits with code 0

  Scenario: Comments between statements survive formatting
    Given a Plexus file "pipeline.plexus" containing
      """
      // header

      use demo;

      // why we begin
      begin;

      // tail
      """
    When nervix-plexus-format formats the Plexus file "pipeline.plexus"
    Then the formatter exits with code 0
    And the Plexus file "pipeline.plexus" contains
      """
      // header

      USE demo;

      // why we begin
      BEGIN;

      // tail
      """

  Scenario: A statement holding a comment is left exactly as written
    Given a Plexus file "pipeline.plexus" containing
      """
      use    demo;

      CREATE RELAY orders // keep me
        SCHEMA order UNPARAMETRIZED CAPACITY 1;
      """
    When nervix-plexus-format formats the Plexus file "pipeline.plexus"
    Then the formatter exits with code 0
    And the Plexus file "pipeline.plexus" contains
      """
      USE demo;

      CREATE RELAY orders // keep me
        SCHEMA order UNPARAMETRIZED CAPACITY 1;
      """

  Scenario: A pooled client is rewritten with its pool clause between the type and the mount
    Given a Plexus file "pipeline.plexus" containing
      """
      create postgres client postgres_main pool size min 2 max 8 mount dev_tls version 1
        config { 'addr' = 'postgresql://HOST:5432/DATABASE?sslmode=verify-full' };
      """
    When nervix-plexus-format formats the Plexus file "pipeline.plexus"
    Then the formatter exits with code 0
    And the Plexus file "pipeline.plexus" contains
      """
      CREATE POSTGRES CLIENT postgres_main
        POOL SIZE MIN 2 MAX 8
        MOUNT dev_tls VERSION 1
        CONFIG {
          'addr' = 'postgresql://HOST:5432/DATABASE?sslmode=verify-full'
        };
      """

  Scenario: HTTP REQUEST emitters keep their attachment, request head and explicit body selection when formatted
    Given a Plexus file "http_emitters.plexus" containing
      """
      create HTTP REQUEST EMITTER deliver_event from outgoing ATTACHED to api method 'PATCH'
        path '/v1/events?notify=true'
        headers { 'content-type' = 'application/json', 'authorization' = client secret 'secret.api_token' }
        on response 2xx ok
        on response 403 misconfigured
        on response 401, 407, 408, 425, 429, 5xx retry
        on response 413 refused as destination limit
        on response any refused
        mode ack retry policy backoff 250ms max 30s
        encode using event_body_codec inherit event_id, payload
        flush each 100ms max batch size 1MiB;
      create HTTP REQUEST EMITTER delete_event from outgoing where input.request_method = 'DELETE'
        DETACHED
        to api method 'DELETE' path '/v1/events'
        on response 2xx ok
        on response 403 misconfigured
        on response 401, 407, 408, 425, 429, 5xx retry
        on response 413 refused as destination limit
        on response any refused
        mode ack retry policy backoff 250ms max 30s without body
        flush immediate;
      """
    When nervix-plexus-format formats the Plexus file "http_emitters.plexus"
    Then the formatter exits with code 0
    And the Plexus file "http_emitters.plexus" contains
      """
      CREATE HTTP REQUEST EMITTER deliver_event
        FROM outgoing
        ATTACHED
        TO api METHOD 'PATCH' PATH '/v1/events?notify=true' HEADERS { 'content-type' = 'application/json', 'authorization' = CLIENT SECRET 'secret.api_token' } ON RESPONSE 2xx OK ON RESPONSE 403 MISCONFIGURED ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY ON RESPONSE 413 REFUSED AS DESTINATION LIMIT ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s
          ENCODE USING event_body_codec
        INHERIT event_id, payload
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      CREATE HTTP REQUEST EMITTER delete_event
        FROM outgoing WHERE input.request_method = 'DELETE'
        DETACHED
        TO api METHOD 'DELETE' PATH '/v1/events' ON RESPONSE 2xx OK ON RESPONSE 403 MISCONFIGURED ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY ON RESPONSE 413 REFUSED AS DESTINATION LIMIT ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s
          WITHOUT BODY
        FLUSH IMMEDIATE;
      """
    When nervix-plexus-format checks the Plexus file "http_emitters.plexus"
    Then the formatter exits with code 0

  Scenario: A directory is searched recursively for Plexus files
    Given a Plexus file "top.plexus" containing
      """
      use    demo  ;
      """
    And a Plexus file "nested/deep/inner.plexus" containing
      """
      begin;
      """
    And a Plexus file "nested/notes.txt" containing
      """
      use    demo  ;
      """
    When nervix-plexus-format formats the Plexus directory
    Then the formatter exits with code 0
    And the Plexus file "top.plexus" contains
      """
      USE demo;
      """
    And the Plexus file "nested/deep/inner.plexus" contains
      """
      BEGIN;
      """
    And the Plexus file "nested/notes.txt" is unchanged

  Scenario: Check mode reports unformatted files found by searching a directory
    Given a Plexus file "nested/deep/inner.plexus" containing
      """
      use    demo  ;
      """
    When nervix-plexus-format checks the Plexus directory
    Then the formatter exits with code 1
    And the last command output contains
      """
      inner.plexus
      """
    And the Plexus file "nested/deep/inner.plexus" is unchanged

  Scenario: A file that cannot be parsed is reported and left untouched
    Given a Plexus file "broken.plexus" containing
      """
      CREATE RELAY;
      """
    When nervix-plexus-format formats the Plexus file "broken.plexus"
    Then the formatter exits with code 3
    And the last command error contains
      """
      expected relay_name
      """
    And the Plexus file "broken.plexus" is unchanged

  Scenario: A duration longer than any clock can hold is reported and left untouched
    Given a Plexus file "broken.plexus" containing
      """
      create paced domain simulation with period 18446744073709551615.5s500000000ns skew 1s;
      """
    When nervix-plexus-format formats the Plexus file "broken.plexus"
    Then the formatter exits with code 3
    And the last command error contains
      """
      expected duration_literal
      """
    And the Plexus file "broken.plexus" is unchanged

  Scenario: A later statement that cannot be parsed is reported at its own line
    Given a Plexus file "broken.plexus" containing
      """
      USE demo;
      CREATE RELAY;
      """
    When nervix-plexus-format formats the Plexus file "broken.plexus"
    Then the formatter exits with code 3
    And the last command error contains
      """
      broken.plexus:2:13
      """
    And the last command error contains
      """
      expected relay_name
      """
    And the Plexus file "broken.plexus" is unchanged

  Scenario: An expression a statement embeds is reported at its own offending token
    Given a Plexus file "broken.plexus" containing
      """
      create subscription readings to metrics where input.value = = 1;
      """
    When nervix-plexus-format formats the Plexus file "broken.plexus"
    Then the formatter exits with code 3
    And the last command error contains
      """
      broken.plexus:1:61
      """
    And the last command error contains
      """
      found =
      """
    And the Plexus file "broken.plexus" is unchanged

  Scenario: A number split at its dot is not a float in a statement's expression
    Given a Plexus file "broken.plexus" containing
      """
      create subscription readings to metrics where input.value = 1 .5;
      """
    When nervix-plexus-format formats the Plexus file "broken.plexus"
    Then the formatter exits with code 3
    And the last command error contains
      """
      broken.plexus:1:63
      """
    And the last command error contains
      """
      found .
      """
    And the Plexus file "broken.plexus" is unchanged

  Scenario: A file that cannot be lexed is reported at the lex stage and left untouched
    Given a Plexus file "unlexable.plexus" containing
      """
      USE 'demo;
      """
    When nervix-plexus-format formats the Plexus file "unlexable.plexus"
    Then the formatter exits with code 3
    And the last command error contains
      """
      lex error
      """
    And the Plexus file "unlexable.plexus" is unchanged

  Scenario: Standard input is formatted to standard output
    When nervix-plexus-format formats the standard input
      """
      use    demo  ;
      """
    Then the formatter exits with code 0
    And the last command output contains
      """
      USE demo;
      """

  Scenario: An MQTT topic keeps its exact case through formatting
    Given a Plexus file "pipeline.plexus" containing
      """
      create mqtt topic ingestor sensor_readings
        from mqtt_main topic 'Sensors' session clean qos 0 mode no ack on quiesce drop
        decode using reading_codec
        to readings unparametrized flush immediate;
      """
    When nervix-plexus-format formats the Plexus file "pipeline.plexus"
    Then the formatter exits with code 0
    And the Plexus file "pipeline.plexus" contains
      """
      CREATE MQTT TOPIC INGESTOR sensor_readings
        FROM mqtt_main TOPIC 'Sensors' SESSION CLEAN QOS 0 MODE NO ACK ON QUIESCE DROP
      """

  Scenario: A dollar-quoted value ending in part of its delimiter keeps its value
    Given a Plexus file "pipeline.plexus" containing
      """
      create user auditor with password $p$it's "quoted"$s$p$;
      """
    When nervix-plexus-format formats the Plexus file "pipeline.plexus"
    Then the formatter exits with code 0
    And the Plexus file "pipeline.plexus" contains
      """
      CREATE USER auditor WITH PASSWORD $s_1$it's "quoted"$s$s_1$;
      """

  Scenario: A configuration value holding a comma and a line break stays one entry
    Given a Plexus file "pipeline.plexus" containing
      """
      create kafka client kafka_main config { 'bootstrap.servers' = 'localhost:9092', 'sasl.jaas.config' = $v$first,
      second$v$ };
      """
    When nervix-plexus-format formats the Plexus file "pipeline.plexus"
    Then the formatter exits with code 0
    And the Plexus file "pipeline.plexus" contains
      """
      'sasl.jaas.config' = $s$first,
      second$s$
      """

  Scenario: A Protobuf message name holding a closing brace keeps its value
    Given a Plexus file "pipeline.plexus" containing
      """
      create PROTOBUF CODEC notification_codec using resource proto_bundle version 2
        config { 'file' = 'notification.proto' } message 'nervix.test.Notification}'
        to schema notification_schema with jaq transformations on ingestion '.';
      """
    When nervix-plexus-format formats the Plexus file "pipeline.plexus"
    Then the formatter exits with code 0
    And the Plexus file "pipeline.plexus" contains
      """
      MESSAGE 'nervix.test.Notification}'
      """

  Scenario: A domain clock period is written as one duration
    Given a Plexus file "pipeline.plexus" containing
      """
      create paced domain simulation with period 1500ms skew 250ms;
      """
    When nervix-plexus-format formats the Plexus file "pipeline.plexus"
    Then the formatter exits with code 0
    And the Plexus file "pipeline.plexus" contains
      """
      CREATE PACED DOMAIN simulation WITH PERIOD 1500ms SKEW 250ms;
      """

  Scenario: A leap second in a start time is written as the instant it reads as
    Given a Plexus file "pipeline.plexus" containing
      """
      start at '2016-12-31T23:59:60.5Z';
      """
    When nervix-plexus-format formats the Plexus file "pipeline.plexus"
    Then the formatter exits with code 0
    And the Plexus file "pipeline.plexus" contains
      """
      START AT '2017-01-01T00:00:00.500+00:00' TIME RATE 1;
      """

  @kinded_emitter_formatter
  Scenario: SQS queue names retain their case and quoting
    Given a Plexus file "pipeline.plexus" containing
      """
      create SQS QUEUE EMITTER order_events from orders to sqs_main queue 'Orders.fifo' FIFO GROUP 'orders' send single mode ack retry policy backoff 1s max 5s encode using order_codec flush immediate;
      """
    When nervix-plexus-format formats the Plexus file "pipeline.plexus"
    Then the formatter exits with code 0
    And the Plexus file "pipeline.plexus" contains
      """
      TO sqs_main QUEUE 'Orders.fifo' FIFO GROUP 'orders'
      """

  Scenario: An array in a VALUES map is one column value
    Given a Plexus file "pipeline.plexus" containing
      """
      create CLICKHOUSE TABLE EMITTER to_ch from notifications
        to clickhouse_client table 'my_table'
        mode ack retry policy backoff 250ms max 30s on lost in flight resend
        values { 'tags' = [input.first_tag, input.second_tag] } batch max messages 500 max size 8MiB
        flush immediate;
      """
    When nervix-plexus-format formats the Plexus file "pipeline.plexus"
    Then the formatter exits with code 0
    And the Plexus file "pipeline.plexus" contains
      """
      'tags' = [input.first_tag, input.second_tag]
      """

  Scenario: A carriage return inside a literal survives formatting
    Given a Plexus file "pipeline.plexus" containing the escaped text
      """
      create user auditor with password $p$first line\r\nsecond line$p$;\r\nuse demo;\r\n
      """
    When nervix-plexus-format formats the Plexus file "pipeline.plexus"
    Then the formatter exits with code 0
    And the Plexus file "pipeline.plexus" contains the escaped text
      """
      CREATE USER auditor WITH PASSWORD $s$first line\r\nsecond line$s$;\nUSE demo;\n
      """

  Scenario: A trailing comment ending in a carriage return is formatted in one pass
    Given a Plexus file "pipeline.plexus" containing the escaped text
      """
      COMMIT; // done \r
      """
    When nervix-plexus-format formats the Plexus file "pipeline.plexus"
    Then the formatter exits with code 0
    And the Plexus file "pipeline.plexus" contains the escaped text
      """
      COMMIT; // done\n
      """

  Scenario: Clause keywords written as calls and field scopes stay in their expressions
    Given a Plexus file "pipeline.plexus" containing
      """
      create junction peaks from sensors where (max(input.readings) > 10) filter where (output.total > 0)
        unparametrized to alerts inherit all flush immediate;
      create deduplicator distinct_peaks from sensors deduplicate on schema peak_key
        set peak = max(input.readings), id = input.id
        max time 10m unparametrized to distinct_readings inherit all flush immediate;
      create reorderer peaks_in_order from sensors by schema peak_key
        set peak = max(input.readings), id = input.id max time 10s unparametrized
        to ordered_readings inherit all flush immediate;
      create correlator suffix_matches left from sensors where right(left.name, 2) = right.suffix
        right from labels where output.id > 0 correlate by schema suffix_key
        left set suffix = right(left.name, 2) right set suffix = right(right.suffix, 2)
        match earliest max time 5s on correlation timeout drop, drop unparametrized
        to matched set id = left.id flush immediate;
      alter junction peaks set filter where concat(input.name, replace(input.name, 'a', 'b')) != '',
        set detached;
      """
    When nervix-plexus-format formats the Plexus file "pipeline.plexus"
    Then the formatter exits with code 0
    And the Plexus file "pipeline.plexus" contains
      """
      CREATE JUNCTION peaks
        FROM sensors WHERE max(input.readings) > 10
        ATTACHED
        FILTER WHERE output.total > 0
        UNPARAMETRIZED
        TO alerts
          INHERIT ALL
          FLUSH IMMEDIATE;
      CREATE DEDUPLICATOR distinct_peaks
        FROM sensors
        ATTACHED
        DEDUPLICATE ON SCHEMA peak_key
        SET peak = max(input.readings),
            id = input.id
        MAX TIME 10m
        UNPARAMETRIZED
        TO distinct_readings
          INHERIT ALL
          FLUSH IMMEDIATE;
      CREATE REORDERER peaks_in_order
        FROM sensors
        ATTACHED
        BY SCHEMA peak_key
        SET peak = max(input.readings),
            id = input.id
        MAX TIME 10s
        UNPARAMETRIZED
        TO ordered_readings
          INHERIT ALL
          FLUSH IMMEDIATE;
      CREATE CORRELATOR suffix_matches
        LEFT FROM sensors WHERE right(left.name, 2) = right.suffix
        RIGHT FROM labels WHERE output.id > 0
        ATTACHED
        CORRELATE BY SCHEMA suffix_key
          LEFT SET suffix = right(left.name, 2)
          RIGHT SET suffix = right(right.suffix, 2)
        MATCH EARLIEST
        MAX TIME 5s
        ON CORRELATION TIMEOUT DROP, DROP
        UNPARAMETRIZED
        TO matched
          SET id = left.id
          FLUSH IMMEDIATE;
      ALTER JUNCTION peaks SET FILTER WHERE concat(input.name, replace(input.name, 'a', 'b')) != '', SET DETACHED;
      """
    When nervix-plexus-format checks the Plexus file "pipeline.plexus"
    Then the formatter exits with code 0

  Scenario: Fields named like clause keywords stay in their expressions
    Given a Plexus file "trips.plexus" containing
      """
      create junction route_trips from trips where input.to > 0 and on > by
        filter where output.to != max unparametrized
        to routed set to = input.to, on = to + 1, by = input.by where on > 0
        flush immediate;
      create deduplicator distinct_trips from trips deduplicate on schema trip_key
        set destination = input.to, source = by max time 10m
        unparametrized to distinct_trips_out inherit to, on flush immediate;
      create reorderer ordered_trips from trips by schema trip_order inherit by, max
        set destination = input.to max time 10s unparametrized
        to ordered_trips_out inherit all except on flush immediate;
      create correlator matched_trips left from trips where left.to > 0 right from stops
        correlate by schema stop_key left set match = left.to right inherit match
        match earliest max time 5s
        on correlation timeout drop, drop unparametrized to matched set to = left.to
        flush immediate;
      alter junction route_trips set filter where input.to > on,
        add route to archive set to = input.to flush immediate,
        set detached;
      """
    When nervix-plexus-format formats the Plexus file "trips.plexus"
    Then the formatter exits with code 0
    And the Plexus file "trips.plexus" contains
      """
      CREATE JUNCTION route_trips
        FROM trips WHERE input.to > 0 AND on > by
        ATTACHED
        FILTER WHERE output.to != max
        UNPARAMETRIZED
        TO routed
          SET to = input.to,
              on = to + 1,
              by = input.by
          WHERE on > 0
          FLUSH IMMEDIATE;
      CREATE DEDUPLICATOR distinct_trips
        FROM trips
        ATTACHED
        DEDUPLICATE ON SCHEMA trip_key
        SET destination = input.to,
            source = by
        MAX TIME 10m
        UNPARAMETRIZED
        TO distinct_trips_out
          INHERIT to, on
          FLUSH IMMEDIATE;
      CREATE REORDERER ordered_trips
        FROM trips
        ATTACHED
        BY SCHEMA trip_order
        INHERIT by, max
        SET destination = input.to
        MAX TIME 10s
        UNPARAMETRIZED
        TO ordered_trips_out
          INHERIT ALL EXCEPT on
          FLUSH IMMEDIATE;
      CREATE CORRELATOR matched_trips
        LEFT FROM trips WHERE left.to > 0
        RIGHT FROM stops
        ATTACHED
        CORRELATE BY SCHEMA stop_key
          LEFT SET match = left.to
          RIGHT INHERIT match
        MATCH EARLIEST
        MAX TIME 5s
        ON CORRELATION TIMEOUT DROP, DROP
        UNPARAMETRIZED
        TO matched
          SET to = left.to
          FLUSH IMMEDIATE;
      ALTER JUNCTION route_trips SET FILTER WHERE input.to > on, ADD ROUTE TO archive SET to = input.to FLUSH IMMEDIATE, SET DETACHED;
      """
    When nervix-plexus-format checks the Plexus file "trips.plexus"
    Then the formatter exits with code 0

  Scenario: Names spelled like reserved words are written between backticks
    Given a Plexus file "spans.plexus" containing
      """
      create junction closed_spans from spans where input.end > input.from and `end` > 0
        unparametrized using materialized state limits default { `end` = 1 }
        to closed set `end` = input.end, `from` = input.from, `status` = udf::case(input.in)
        where `in` > 0 flush immediate;
      create subscription watch to closed where `end` > 0 and input.from = 1;
      """
    When nervix-plexus-format formats the Plexus file "spans.plexus"
    Then the formatter exits with code 0
    And the Plexus file "spans.plexus" contains
      """
      CREATE JUNCTION closed_spans
        FROM spans WHERE input.end > input.from AND `end` > 0
        ATTACHED
        UNPARAMETRIZED
        USING MATERIALIZED STATE limits DEFAULT { `end` = 1 }
        TO closed
          SET `end` = input.end,
              `from` = input.from,
              status = udf::case(input.in)
          WHERE `in` > 0
          FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION watch TO closed WHERE `end` > 0 AND input.from = 1;
      """
    When nervix-plexus-format checks the Plexus file "spans.plexus"
    Then the formatter exits with code 0
