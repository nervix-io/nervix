Feature: Codecs carry DURATION values
  A codec writes a DURATION outside Nervix the way its ENCODE rule says: ISO8601 as text such as
  PT1M30S, or NANOS, MICROS, MILLIS or SECONDS as a number of that unit. MICROS, MILLIS and SECONDS
  may add ROUND, CEIL or FLOOR. Without a rounding word a value goes out exactly or its row fails,
  and is never changed silently: a whole-number field takes only whole numbers of the unit, and a
  float field takes the float that reads back as the same nanoseconds. Reading converts exactly or
  refuses the payload. A JAQ codec sees a DURATION as ISO 8601 text.

  @duration_codecs
  Scenario Outline: A JSON codec reads and writes DURATION fields under every rule on <cluster_size> nodes
    Given HTTP receiver "json_durations" is running
    And HTTP receiver "json_durations" answers unscripted requests with "respond 204"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA timing (
        fraction DURATION,
        id STRING,
        micros DURATION,
        millis DURATION,
        nanos DURATION,
        seconds DURATION,
        text DURATION,
        waits <duration_list>
      );
      CREATE WIRE JSON SCHEMA timing_wire MODE STRICT (
        fraction number,
        id string,
        micros integer,
        millis number,
        nanos integer,
        seconds integer,
        text string,
        waits array
      );
      CREATE WIRE JSON CODEC timing_codec FROM WIRE SCHEMA timing_wire TO SCHEMA timing
        ENCODE fraction AS SECONDS, micros AS MICROS, millis AS MILLIS, nanos AS NANOS,
          seconds AS SECONDS, text AS ISO8601, waits AS SECONDS;
      CREATE RELAY timings SCHEMA timing UNPARAMETRIZED;
      CREATE VHOST edge json-durations-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/timings';
      CREATE HTTP ENDPOINT INGESTOR timing_source
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING timing_codec
        TO timings INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT json_durations CONFIG {
        'endpoint' = '{{http_receiver.json_durations}}', 'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST EMITTER timing_sink FROM timings
        TO json_durations METHOD 'POST' PATH '/timings'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 1s
          ENCODE USING timing_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION timing_subscription TO timings;
      START;
      """
    And these Plexus commands are executed on the leader node
      """
      SHOW CREATE CODEC timing_codec;
      """
    Then the last command output contains
      """
      ENCODE fraction AS SECONDS, micros AS MICROS, millis AS MILLIS, nanos AS NANOS, seconds AS SECONDS, text AS ISO8601, waits AS SECONDS
      """
    # Reading takes each value exactly: P1DT2H3M4.5S counts a day as 24 hours, 0.25 under MILLIS is
    # 250 microseconds, and each element of the untyped array is converted from the number it holds.
    When http payload is posted to host "json-durations-{{test_id}}.example.com" path "/timings"
      """
      {"fraction":1.5,"id":"t1","micros":-2500,"millis":0.25,"nanos":90000000001,"seconds":5400,"text":"P1DT2H3M4.5S","waits":[2,1.5,0.001]}
      """
    Then within "10s" the relay subscription receives a payload
      """
      {"fraction":"1s 500ms","id":"t1","micros":"-2ms 500us","millis":"250us","nanos":"1m 30s 1ns","seconds":"1h 30m","text":"1d 2h 3m 4s 500ms","waits":["2s","1s 500ms","1ms"]}
      """
    # Writing gives every value back exactly: ISO 8601 text in its canonical form, whole numbers in
    # the integer fields, the float that reads back as the same nanoseconds in the number fields,
    # and in the untyped array an integer for a whole number of seconds and a float otherwise.
    And HTTP receiver "json_durations" eventually receives at least 1 requests
    And HTTP receiver "json_durations" request 1 carries this "JSON" payload
      """
      {"fraction":1.5,"id":"t1","micros":-2500,"millis":0.25,"nanos":90000000001,"seconds":5400,"text":"PT26H3M4.5S","waits":[2,1.5,0.001]}
      """

    Examples:
      | cluster_size | duration_list |
      | 1            | VEC<DURATION> |
      | 3            | VEC<DURATION> |

  @duration_codecs
  Scenario Outline: A whole-number field and a float field write <value> under SECONDS as each rounding word says on <cluster_size> nodes
    Given HTTP receiver "rounded_durations" is running
    And HTTP receiver "rounded_durations" answers unscripted requests with "respond 204"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA request (id STRING);
      CREATE SCHEMA rounding (
        float_ceil DURATION,
        float_floor DURATION,
        float_plain DURATION,
        float_round DURATION,
        id STRING,
        whole_ceil DURATION,
        whole_floor DURATION,
        whole_round DURATION
      );
      CREATE WIRE JSON SCHEMA request_wire MODE STRICT (id string);
      CREATE WIRE JSON CODEC request_codec FROM WIRE SCHEMA request_wire TO SCHEMA request;
      CREATE WIRE JSON SCHEMA rounding_wire MODE STRICT (
        float_ceil number,
        float_floor number,
        float_plain number,
        float_round number,
        id string,
        whole_ceil integer,
        whole_floor integer,
        whole_round integer
      );
      CREATE WIRE JSON CODEC rounding_codec FROM WIRE SCHEMA rounding_wire TO SCHEMA rounding
        ENCODE float_ceil AS SECONDS CEIL, float_floor AS SECONDS FLOOR, float_plain AS SECONDS,
          float_round AS SECONDS ROUND, whole_ceil AS SECONDS CEIL, whole_floor AS SECONDS FLOOR,
          whole_round AS SECONDS ROUND;
      CREATE RELAY requests SCHEMA request UNPARAMETRIZED;
      CREATE RELAY roundings SCHEMA rounding UNPARAMETRIZED;
      CREATE VHOST edge rounded-durations-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/requests';
      CREATE HTTP ENDPOINT INGESTOR request_source
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING request_codec
        TO requests INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE JUNCTION round_requests FROM requests UNPARAMETRIZED
        TO roundings
          SET id = input.id,
              float_ceil = <value>,
              float_floor = <value>,
              float_plain = <value>,
              float_round = <value>,
              whole_ceil = <value>,
              whole_floor = <value>,
              whole_round = <value>
          FLUSH IMMEDIATE;
      CREATE HTTP CLIENT rounded_durations CONFIG {
        'endpoint' = '{{http_receiver.rounded_durations}}', 'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST EMITTER rounding_sink FROM roundings
        TO rounded_durations METHOD 'POST' PATH '/roundings'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 1s
          ENCODE USING rounding_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    And http payload is posted to host "rounded-durations-{{test_id}}.example.com" path "/requests"
      """
      {"id":"r1"}
      """
    Then HTTP receiver "rounded_durations" eventually receives at least 1 requests
    And HTTP receiver "rounded_durations" request 1 carries this "JSON" payload
      """
      {"float_ceil":<float_ceil>,"float_floor":<float_floor>,"float_plain":<float_plain>,"float_round":<float_round>,"id":"r1","whole_ceil":<whole_ceil>,"whole_floor":<whole_floor>,"whole_round":<whole_round>}
      """

    Examples:
      | cluster_size | value     | whole_round | whole_ceil | whole_floor | float_round | float_ceil | float_floor | float_plain |
      | 1            | 1.5s      | 2           | 2          | 1           | 2.0         | 2.0        | 1.0         | 1.5         |
      | 3            | 1.5s      | 2           | 2          | 1           | 2.0         | 2.0        | 1.0         | 1.5         |
      | 1            | 0s - 1.5s | -2          | -1         | -2          | -2.0        | -1.0       | -2.0        | -1.5        |
      | 3            | 0s - 1.5s | -2          | -1         | -2          | -2.0        | -1.0       | -2.0        | -1.5        |

  @duration_codecs
  Scenario Outline: A DURATION its rule cannot write fails its row, and the emitter's error route receives it on <cluster_size> nodes
    Given HTTP receiver "whole_durations" is running
    And HTTP receiver "whole_durations" answers unscripted requests with "respond 204"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA request (id STRING);
      CREATE SCHEMA waiting (id STRING, wait DURATION);
      CREATE SCHEMA refusal (error_code STRING, error_message STRING, id STRING, operation STRING);
      CREATE WIRE JSON SCHEMA request_wire MODE STRICT (id string);
      CREATE WIRE JSON CODEC request_codec FROM WIRE SCHEMA request_wire TO SCHEMA request;
      CREATE WIRE JSON SCHEMA waiting_wire MODE STRICT (id string, wait integer);
      CREATE WIRE JSON CODEC waiting_codec FROM WIRE SCHEMA waiting_wire TO SCHEMA waiting
        ENCODE wait AS SECONDS;
      CREATE RELAY requests SCHEMA request UNPARAMETRIZED;
      CREATE RELAY waitings SCHEMA waiting UNPARAMETRIZED;
      CREATE RELAY refusals SCHEMA refusal UNPARAMETRIZED;
      CREATE VHOST edge whole-durations-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/requests';
      CREATE HTTP ENDPOINT INGESTOR request_source
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING request_codec
        TO requests INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE JUNCTION time_requests FROM requests UNPARAMETRIZED
        TO waitings
          SET id = input.id,
              wait = IF input.id = 'whole' THEN 2s ELSE 1.5s END
          FLUSH IMMEDIATE;
      CREATE HTTP CLIENT whole_durations CONFIG {
        'endpoint' = '{{http_receiver.whole_durations}}', 'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST EMITTER waiting_sink FROM waitings
        TO whole_durations METHOD 'POST' PATH '/waitings'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 1s
          ENCODE USING waiting_codec
        INHERIT ALL
        FLUSH IMMEDIATE
        ON ANY ERROR SEND TO refusals
          SET id = input.id,
              error_code = error.class,
              operation = error.operation,
              error_message = error.message;
      CREATE SUBSCRIPTION refusals_subscription TO refusals;
      START;
      """
    And http payload is posted to host "whole-durations-{{test_id}}.example.com" path "/requests"
      """
      {"id":"whole"}
      """
    Then HTTP receiver "whole_durations" eventually receives at least 1 requests
    And HTTP receiver "whole_durations" request 1 carries this "JSON" payload
      """
      {"id":"whole","wait":2}
      """
    # 1.5 seconds is no whole number of SECONDS, and the rule names no rounding word, so the row
    # fails rather than being rounded.
    When http payload is posted to host "whole-durations-{{test_id}}.example.com" path "/requests"
      """
      {"id":"fractional"}
      """
    Then within "10s" the relay subscription receives payloads containing all fragments
      """
      "id":"fractional" | "error_code":"codec" | "operation":"encode" | is not a whole number of seconds
      """
    And HTTP receiver "whole_durations" has captured exactly 1 request

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @duration_codecs
  Scenario Outline: A DURATION its rule cannot write inside a list fails its message, and the error names that message on <cluster_size> nodes
    Given HTTP receiver "listed_durations" is running
    And HTTP receiver "listed_durations" answers unscripted requests with "respond 204"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA waiting (id STRING, waits <duration_list>);
      CREATE SCHEMA refusal (error_code STRING, error_message STRING, id STRING, operation STRING);
      CREATE WIRE JSON SCHEMA waiting_wire MODE STRICT (id string, waits array);
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA waiting_wire TO SCHEMA waiting
        ENCODE waits AS NANOS;
      CREATE WIRE JSON CODEC writing_codec FROM WIRE SCHEMA waiting_wire TO SCHEMA waiting
        ENCODE waits AS SECONDS;
      CREATE RELAY waitings SCHEMA waiting UNPARAMETRIZED;
      CREATE RELAY refusals SCHEMA refusal UNPARAMETRIZED;
      CREATE VHOST edge listed-durations-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/waitings';
      CREATE HTTP ENDPOINT INGESTOR waiting_source
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TO waitings INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT listed_durations CONFIG {
        'endpoint' = '{{http_receiver.listed_durations}}', 'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST EMITTER waiting_sink FROM waitings
        TO listed_durations METHOD 'POST' PATH '/waitings'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 1s
          ENCODE USING writing_codec
        INHERIT ALL
        FLUSH IMMEDIATE
        ON ANY ERROR SEND TO refusals
          SET id = input.id,
              error_code = error.class,
              operation = error.operation,
              error_message = error.message;
      CREATE SUBSCRIPTION refusals_subscription TO refusals;
      START;
      """
    And http payload is posted to host "listed-durations-{{test_id}}.example.com" path "/waitings"
      """
      {"id":"writable","waits":[2000000000,1500000000]}
      """
    Then HTTP receiver "listed_durations" eventually receives at least 1 requests
    And HTTP receiver "listed_durations" request 1 carries this "JSON" payload
      """
      {"id":"writable","waits":[2,1.5]}
      """
    # No float holds the longest DURATION as a number of seconds, and the rule names no rounding word.
    # The message is alone in its batch, so the error names row 0, while the value it refuses is the
    # third of the message's list.
    When http payload is posted to host "listed-durations-{{test_id}}.example.com" path "/waitings"
      """
      {"id":"longest","waits":[2000000000,1500000000,9223372036854775807]}
      """
    Then within "10s" the relay subscription receives payloads containing all fragments
      """
      "id":"longest" | "error_code":"codec" | "operation":"encode" | JSON field 'waits' cannot be written as a DURATION at row 0: no float holds the duration as a number of seconds
      """
    And HTTP receiver "listed_durations" has captured exactly 1 request

    Examples:
      | cluster_size | duration_list |
      | 1            | VEC<DURATION> |
      | 3            | VEC<DURATION> |

  @duration_codecs
  Scenario Outline: A payload whose DURATION does not convert exactly is refused on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA checked (
        id STRING,
        millis DURATION OPTIONAL,
        nanos DURATION OPTIONAL,
        seconds DURATION OPTIONAL,
        text DURATION OPTIONAL
      );
      CREATE WIRE JSON SCHEMA checked_wire MODE STRICT (
        id string,
        millis number OPTIONAL,
        nanos integer OPTIONAL,
        seconds integer OPTIONAL,
        text string OPTIONAL
      );
      CREATE WIRE JSON CODEC checked_codec FROM WIRE SCHEMA checked_wire TO SCHEMA checked
        ENCODE millis AS MILLIS, nanos AS NANOS, seconds AS SECONDS ROUND, text AS ISO8601;
      CREATE RELAY checks SCHEMA checked UNPARAMETRIZED;
      CREATE VHOST edge checked-durations-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/checks';
      CREATE HTTP ENDPOINT INGESTOR check_source
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING checked_codec
        TO checks INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION checks_subscription TO checks;
      START;
      """
    When http payload is posted to host "checked-durations-{{test_id}}.example.com" path "/checks"
      """
      {"id":"years","text":"P1Y2D"}
      """
    Then within "10s" the active session observes a server error containing
      """
      codec 'checked_codec' failed to parse field 'text'
      """
    And the last server error also contains
      """
      an ISO 8601 duration in years has no fixed length
      """
    When http payload is posted to host "checked-durations-{{test_id}}.example.com" path "/checks"
      """
      {"id":"weeks","text":"P2W"}
      """
    Then within "10s" the active session observes a server error containing
      """
      an ISO 8601 duration in weeks has no fixed length
      """
    When http payload is posted to host "checked-durations-{{test_id}}.example.com" path "/checks"
      """
      {"id":"literal","text":"1m 30s"}
      """
    Then within "10s" the active session observes a server error containing
      """
      the text is not a readable ISO 8601 duration
      """
    When http payload is posted to host "checked-durations-{{test_id}}.example.com" path "/checks"
      """
      {"id":"sub-nanosecond","millis":0.0000001}
      """
    Then within "10s" the active session observes a server error containing
      """
      the number of milliseconds names no whole number of nanoseconds
      """
    When http payload is posted to host "checked-durations-{{test_id}}.example.com" path "/checks"
      """
      {"id":"too-long","seconds":9223372037}
      """
    Then within "10s" the active session observes a server error containing
      """
      the number of seconds is outside the 64-bit nanosecond range
      """
    # A rounding word has no effect on reading, and a value that converts exactly is read.
    When http payload is posted to host "checked-durations-{{test_id}}.example.com" path "/checks"
      """
      {"id":"exact","millis":1.5,"nanos":-9223372036854775808,"seconds":9223372036,"text":"pt1h0,5s"}
      """
    Then within "10s" the relay subscription receives a payload
      """
      {"id":"exact","millis":"1ms 500us","nanos":"-106751d 23h 47m 16s 854ms 775us 808ns","seconds":"106751d 23h 47m 16s","text":"1h 500ms"}
      """
    And the relay subscription does not receive a payload containing fragments within "1s"
      """
      "id":"years"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @duration_codecs
  Scenario Outline: A CBOR codec reads and writes DURATION fields under every rule on <cluster_size> nodes
    Given HTTP receiver "cbor_durations" is running
    And HTTP receiver "cbor_durations" answers unscripted requests with "respond 204"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA timing (
        fraction DURATION,
        id STRING,
        micros DURATION,
        millis DURATION,
        nanos DURATION,
        seconds DURATION,
        text DURATION,
        waits <duration_list>
      );
      CREATE WIRE CBOR SCHEMA timing_wire MODE STRICT (
        fraction float,
        id text,
        micros integer,
        millis float,
        nanos integer,
        seconds integer,
        text text,
        waits array
      );
      CREATE WIRE CBOR CODEC timing_codec FROM WIRE SCHEMA timing_wire TO SCHEMA timing
        ENCODE fraction AS SECONDS, micros AS MICROS, millis AS MILLIS, nanos AS NANOS,
          seconds AS SECONDS FLOOR, text AS ISO8601, waits AS SECONDS;
      CREATE RELAY timings SCHEMA timing UNPARAMETRIZED;
      CREATE VHOST edge cbor-durations-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/timings';
      CREATE HTTP ENDPOINT INGESTOR timing_source
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING timing_codec
        TO timings INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT cbor_durations CONFIG {
        'endpoint' = '{{http_receiver.cbor_durations}}', 'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST EMITTER timing_sink FROM timings
        TO cbor_durations METHOD 'POST' PATH '/timings'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 1s
          ENCODE USING timing_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION timing_subscription TO timings;
      START;
      """
    And http payload encoded as "CBOR" is posted to host "cbor-durations-{{test_id}}.example.com" path "/timings"
      """
      {"fraction":1.5,"id":"t1","micros":-2500,"millis":0.25,"nanos":90000000001,"seconds":5400,"text":"-P1DT0.5S","waits":[2,1.5,0.001]}
      """
    Then within "10s" the relay subscription receives a payload
      """
      {"fraction":"1s 500ms","id":"t1","micros":"-2ms 500us","millis":"250us","nanos":"1m 30s 1ns","seconds":"1h 30m","text":"-1d 500ms","waits":["2s","1s 500ms","1ms"]}
      """
    And HTTP receiver "cbor_durations" eventually receives at least 1 requests
    And HTTP receiver "cbor_durations" request 1 carries this CBOR item
      """
      {"fraction":1.5,"id":"t1","micros":-2500,"millis":0.25,"nanos":90000000001,"seconds":5400,"text":"-PT24H0.5S","waits":[2,1.5,0.001]}
      """

    Examples:
      | cluster_size | duration_list |
      | 1            | VEC<DURATION> |
      | 3            | VEC<DURATION> |

  @duration_codecs
  Scenario Outline: An AVRO codec reads and writes DURATION fields in long, double and string on <cluster_size> nodes
    Given HTTP receiver "avro_durations" is running
    And HTTP receiver "avro_durations" answers unscripted requests with "respond 204"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA timing (
        id STRING,
        nanos DURATION,
        micros DURATION,
        millis DURATION,
        fraction DURATION,
        text DURATION,
        whole_waits <duration_list>,
        float_waits <duration_list>
      );
      CREATE WIRE AVRO SCHEMA timing_wire MODE STRICT (
        id string,
        nanos long,
        micros long,
        millis double,
        fraction double,
        text string,
        whole_waits <long_array>,
        float_waits <double_array>
      );
      CREATE WIRE AVRO CODEC timing_codec FROM WIRE SCHEMA timing_wire TO SCHEMA timing
        ENCODE nanos AS NANOS, micros AS MICROS CEIL, millis AS MILLIS, fraction AS SECONDS,
          text AS ISO8601, whole_waits AS MILLIS, float_waits AS SECONDS;
      CREATE RELAY timings SCHEMA timing UNPARAMETRIZED;
      CREATE VHOST edge avro-durations-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/timings';
      CREATE HTTP ENDPOINT INGESTOR timing_source
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING timing_codec
        TO timings INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT avro_durations CONFIG {
        'endpoint' = '{{http_receiver.avro_durations}}', 'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST EMITTER timing_sink FROM timings
        TO avro_durations METHOD 'POST' PATH '/timings'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 1s
          ENCODE USING timing_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION timing_subscription TO timings;
      START;
      """
    When http payload encoded as "AVRO" is posted to host "avro-durations-{{test_id}}.example.com" path "/timings"
      """
      {"id":"t1","nanos":90000000001,"micros":-2500,"millis":0.25,"fraction":1.5,"text":"PT0.000000001S","whole_waits":[1500,-2000],"float_waits":[2.0,1.5,0.001]}
      """
    Then within "10s" the relay subscription receives a payload
      """
      {"float_waits":["2s","1s 500ms","1ms"],"fraction":"1s 500ms","id":"t1","micros":"-2ms 500us","millis":"250us","nanos":"1m 30s 1ns","text":"1ns","whole_waits":["1s 500ms","-2s"]}
      """
    And HTTP receiver "avro_durations" eventually receives at least 1 requests
    And HTTP receiver "avro_durations" request 1 carries this "AVRO" payload
      """
      {"id":"t1","nanos":90000000001,"micros":-2500,"millis":0.25,"fraction":1.5,"text":"PT0.000000001S","whole_waits":[1500,-2000],"float_waits":[2.0,1.5,0.001]}
      """

    Examples:
      | cluster_size | duration_list | long_array  | double_array  |
      | 1            | VEC<DURATION> | array<long> | array<double> |
      | 3            | VEC<DURATION> | array<long> | array<double> |

  @duration_codecs
  Scenario Outline: A JAQ codec reads and writes a DURATION as ISO 8601 text on <cluster_size> nodes
    Given HTTP receiver "jaq_durations" is running
    And HTTP receiver "jaq_durations" answers unscripted requests with "respond 204"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA timed (id STRING, wait DURATION);
      CREATE JAQ JSON CODEC timed_codec TO SCHEMA timed
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]' ON EMITTING '{id: .id, wait: .wait}';
      CREATE RELAY timed_events SCHEMA timed UNPARAMETRIZED;
      CREATE VHOST edge jaq-durations-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/timed';
      CREATE HTTP ENDPOINT INGESTOR timed_source
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING timed_codec
        TO timed_events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT jaq_durations CONFIG {
        'endpoint' = '{{http_receiver.jaq_durations}}', 'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST EMITTER timed_sink FROM timed_events
        TO jaq_durations METHOD 'POST' PATH '/timed'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 1s
          ENCODE USING timed_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION timed_subscription TO timed_events;
      START;
      """
    And http payload is posted to host "jaq-durations-{{test_id}}.example.com" path "/timed"
      """
      [{"id":"j1","wait":"-P1DT0.5S"}]
      """
    Then within "10s" the relay subscription receives a payload
      """
      {"id":"j1","wait":"-1d 500ms"}
      """
    And HTTP receiver "jaq_durations" eventually receives at least 1 requests
    And HTTP receiver "jaq_durations" request 1 carries this JSON value
      """
      {"id":"j1","wait":"-PT24H0.5S"}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @duration_codecs
  Scenario Outline: A codec whose DURATION field has no fitting rule is refused when it is created on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA timed (id STRING, wait DURATION);
      CREATE SCHEMA timed_list (id STRING, waits <duration_list>);
      """
    When these Plexus commands fail with "<diagnostic>"
      """
      <statement>
      """

    Examples:
      | cluster_size | duration_list | statement                                                                                                                                                                                      | diagnostic                                                                                                   |
      | 1            | VEC<DURATION> | CREATE WIRE JSON SCHEMA timed_wire MODE STRICT (id string, wait string); CREATE WIRE JSON CODEC timed_codec FROM WIRE SCHEMA timed_wire TO SCHEMA timed;                                       | json field 'wait' needs ENCODE wait AS ISO8601 for its DURATION value                                        |
      | 3            | VEC<DURATION> | CREATE WIRE JSON SCHEMA timed_wire MODE STRICT (id string, wait integer); CREATE WIRE JSON CODEC timed_codec FROM WIRE SCHEMA timed_wire TO SCHEMA timed ENCODE wait AS ISO8601;               | json field 'wait' needs ENCODE wait AS NANOS, MICROS, MILLIS or SECONDS for its DURATION value               |
      | 1            | VEC<DURATION> | CREATE WIRE JSON SCHEMA timed_list_wire MODE STRICT (id string, waits array); CREATE WIRE JSON CODEC timed_list_codec FROM WIRE SCHEMA timed_list_wire TO SCHEMA timed_list;                   | json field 'waits' needs ENCODE waits AS ISO8601, NANOS, MICROS, MILLIS or SECONDS for its DURATION elements |
      | 3            | VEC<DURATION> | CREATE WIRE CBOR SCHEMA timed_wire MODE STRICT (id text, wait text); CREATE WIRE CBOR CODEC timed_codec FROM WIRE SCHEMA timed_wire TO SCHEMA timed ENCODE wait AS SECONDS;                    | cbor field 'wait' needs ENCODE wait AS ISO8601 for its DURATION value                                        |
      | 1            | VEC<DURATION> | CREATE WIRE AVRO SCHEMA timed_wire MODE STRICT (id string, wait int); CREATE WIRE AVRO CODEC timed_codec FROM WIRE SCHEMA timed_wire TO SCHEMA timed ENCODE wait AS SECONDS;                   | avro field 'wait' type mismatch: wire int, internal DURATION                                                 |
      | 3            | VEC<DURATION> | CREATE WIRE AVRO SCHEMA timed_wire MODE STRICT (id string, wait float); CREATE WIRE AVRO CODEC timed_codec FROM WIRE SCHEMA timed_wire TO SCHEMA timed ENCODE wait AS MILLIS;                  | avro field 'wait' type mismatch: wire float, internal DURATION                                               |
      | 1            | VEC<DURATION> | CREATE WIRE JSON SCHEMA timed_wire MODE STRICT (id string, wait string); CREATE WIRE JSON CODEC timed_codec FROM WIRE SCHEMA timed_wire TO SCHEMA timed ENCODE id AS SECONDS, wait AS ISO8601; | codec encoding rule field 'id' must be DURATION or a list of DURATION elements, found STRING                 |
      | 3            | VEC<DURATION> | CREATE WIRE JSON SCHEMA timed_wire MODE STRICT (id string, wait integer); CREATE WIRE JSON CODEC timed_codec FROM WIRE SCHEMA timed_wire TO SCHEMA timed ENCODE wait AS NANOS ROUND;           | found ROUND                                                                                                  |
      | 1            | VEC<DURATION> | CREATE WIRE JSON SCHEMA timed_wire MODE STRICT (id string, wait string); CREATE WIRE JSON CODEC timed_codec FROM WIRE SCHEMA timed_wire TO SCHEMA timed ENCODE wait AS ISO8601 FLOOR;          | found FLOOR                                                                                                  |
