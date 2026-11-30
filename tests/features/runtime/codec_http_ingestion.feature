Feature: HTTP codec ingestion
  Scenario Outline: JSON ingestion preserves every wire value and reports strict and malformed payloads
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA json_value (
        max_u8 U8,
        min_i8 I8,
        max_u16 U16,
        min_i16 I16,
        max_u32 U32,
        min_i32 I32,
        min_i64 I64,
        max_u64 U64,
        float32 F32,
        float64 F64,
        enabled BOOL,
        text STRING,
        occurred_at DATETIME,
        body BYTES,
        nested <nested_type>,
        optional_note STRING OPTIONAL
      );
      CREATE WIRE JSON SCHEMA json_value_wire MODE STRICT (
        max_u8 integer,
        min_i8 integer,
        max_u16 integer,
        min_i16 integer,
        max_u32 integer,
        min_i32 integer,
        min_i64 integer,
        max_u64 integer,
        float32 number,
        float64 number,
        enabled boolean,
        text string,
        occurred_at string,
        body string,
        nested array,
        optional_note string OPTIONAL
      );
      CREATE WIRE JSON CODEC json_value_codec
        FROM WIRE SCHEMA json_value_wire
        TO SCHEMA json_value
        ENCODE occurred_at AS RFC3339, body AS BASE64;
      CREATE RELAY json_values SCHEMA json_value UNPARAMETRIZED;
      CREATE VHOST edge json-values-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT json_values_endpoint ON edge PATH '/ingest';
      CREATE HTTP ENDPOINT INGESTOR json_values_ingestor
        FROM json_values_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING json_value_codec
        TO json_values
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION json_values_subscription TO json_values;
      START;
      """
    When http payload is posted to host "json-values-{{test_id}}.example.com" path "/ingest"
      """
      {"max_u8":255,"min_i8":-128,"max_u16":65535,"min_i16":-32768,"max_u32":4294967295,"min_i32":-2147483648,"min_i64":-9223372036854775808,"max_u64":18446744073709551615,"float32":1.25,"float64":-2.5,"enabled":true,"text":"line one\nline two \"quoted\" 雪","occurred_at":"2024-02-29T12:34:56.123456789Z","body":"AP9iaW5hcnk=","nested":[[-32768,32767],[0,42]],"optional_note":null}
      """
    Then within "10s" the relay subscription receives a payload
      """
      "max_u64":18446744073709551615
      """
    And the last relay subscription payload contains
      """
      "min_i64":-9223372036854775808
      """
    And the last relay subscription payload contains
      """
      "max_u8":255
      """
    And the last relay subscription payload contains
      """
      "min_i8":-128
      """
    And the last relay subscription payload contains
      """
      "max_u16":65535
      """
    And the last relay subscription payload contains
      """
      "min_i16":-32768
      """
    And the last relay subscription payload contains
      """
      "max_u32":4294967295
      """
    And the last relay subscription payload contains
      """
      "min_i32":-2147483648
      """
    And the last relay subscription payload contains
      """
      "float32":1.25
      """
    And the last relay subscription payload contains
      """
      "float64":-2.5
      """
    And the last relay subscription payload contains
      """
      "enabled":true
      """
    And the last relay subscription payload contains
      """
      "text":"line one\nline two \"quoted\" 雪"
      """
    And the last relay subscription payload contains
      """
      "body":"AP9iaW5hcnk="
      """
    And the last relay subscription payload contains
      """
      "occurred_at":"2024-02-29T12:34:56.123456789+00:00"
      """
    And the last relay subscription payload contains
      """
      "nested":[[-32768,32767],[0,42]]
      """
    And the last relay subscription payload does not contain "optional_note"
    When http payload is posted to host "json-values-{{test_id}}.example.com" path "/ingest"
      """
      {"max_u8":0,"min_i8":0,"max_u16":0,"min_i16":0,"max_u32":0,"min_i32":0,"min_i64":0,"max_u64":0,"float32":0.0,"float64":0.0,"enabled":false,"text":"strict","occurred_at":"2024-02-29T12:34:56Z","body":"","nested":[],"extra":true}
      """
    Then within "10s" the active session observes a server error containing
      """
      codec 'json_value_codec' has unexpected field 'extra'
      """
    When http payload is posted to host "json-values-{{test_id}}.example.com" path "/ingest"
      """
      {"min_i64":
      """
    Then within "10s" the active session observes a server error containing
      """
      failed to parse json payload for codec 'json_value_codec'
      """
    When http payload is posted to host "json-values-{{test_id}}.example.com" path "/ingest"
      """
      {"max_u8":256,"min_i8":0,"max_u16":0,"min_i16":0,"max_u32":0,"min_i32":0,"min_i64":0,"max_u64":0,"float32":0.0,"float64":0.0,"enabled":false,"text":"range","occurred_at":"2024-02-29T12:34:56Z","body":"","nested":[]}
      """
    Then within "10s" the active session observes a server error containing
      """
      codec 'json_value_codec' failed to parse field 'max_u8': field 'max_u8' holds a JSON number, which is incompatible with U8
      """

    Examples:
      | cluster_size | nested_type        |
      | 1            | VEC<ARRAY<I16, 2>> |
      | 3            | VEC<ARRAY<I16, 2>> |

  Scenario Outline: A CBOR codec binds each representation to its declared internal type
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA exact_value (
        u8_max U8,
        i8_min I8,
        u16_max U16,
        i16_min I16,
        u32_max U32,
        i32_min I32,
        u64_max U64,
        i64_min I64,
        f32_value F32,
        f64_value F64,
        occurred_at DATETIME
      );
      CREATE WIRE CBOR SCHEMA exact_value_wire MODE STRICT (
        u8_max integer,
        i8_min integer,
        u16_max integer,
        i16_min integer,
        u32_max integer,
        i32_min integer,
        u64_max integer,
        i64_min integer,
        f32_value float,
        f64_value float,
        occurred_at text
      );
      CREATE WIRE CBOR CODEC exact_value_codec
        FROM WIRE SCHEMA exact_value_wire
        TO SCHEMA exact_value ENCODE occurred_at AS RFC3339;
      CREATE RELAY exact_values SCHEMA exact_value UNPARAMETRIZED;
      CREATE VHOST edge exact-values-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT exact_values_endpoint ON edge PATH '/ingest';
      CREATE HTTP ENDPOINT INGESTOR exact_values_ingestor
        FROM exact_values_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING exact_value_codec
        TO exact_values
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION exact_values_subscription TO exact_values;
      START;
      """
    When http payload encoded as "CBOR" is posted to host "exact-values-{{test_id}}.example.com" path "/ingest"
      """
      {"u8_max":255,"i8_min":-128,"u16_max":65535,"i16_min":-32768,"u32_max":4294967295,"i32_min":-2147483648,"u64_max":18446744073709551615,"i64_min":-9223372036854775808,"f32_value":1.25,"f64_value":-2.5,"occurred_at":"2024-02-29T12:34:56.123456789Z"}
      """
    Then within "10s" the relay subscription receives a payload
      """
      {"f32_value":1.25,"f64_value":-2.5,"i16_min":-32768,"i32_min":-2147483648,"i64_min":-9223372036854775808,"i8_min":-128,"occurred_at":"2024-02-29T12:34:56.123456789+00:00","u16_max":65535,"u32_max":4294967295,"u64_max":18446744073709551615,"u8_max":255}
      """
    When http payload encoded as "CBOR" is posted to host "exact-values-{{test_id}}.example.com" path "/ingest"
      """
      {"u8_max":256,"i8_min":0,"u16_max":0,"i16_min":0,"u32_max":0,"i32_min":0,"u64_max":0,"i64_min":0,"f32_value":0.5,"f64_value":0.5,"occurred_at":"2024-02-29T12:34:56Z"}
      """
    Then within "10s" the active session observes a server error containing
      """
      codec 'exact_value_codec' failed to parse field 'u8_max'
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A <wire_format> number reads as the F32 whose shortest decimal it is
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA single_value ( value F32 );
      CREATE WIRE <wire_format> SCHEMA single_value_wire MODE STRICT ( value number );
      CREATE WIRE <wire_format> CODEC single_value_codec
        FROM WIRE SCHEMA single_value_wire
        TO SCHEMA single_value;
      CREATE RELAY single_values SCHEMA single_value UNPARAMETRIZED;
      CREATE VHOST edge single-values-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT single_values_endpoint ON edge PATH '/ingest';
      CREATE HTTP ENDPOINT INGESTOR single_values_ingestor
        FROM single_values_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING single_value_codec
        TO single_values
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION single_values_subscription TO single_values;
      START;
      """
    When http payload is posted to host "single-values-{{test_id}}.example.com" path "/ingest"
      """
      {"value":7.038531e-26}
      """
    Then within "10s" the relay subscription receives a payload
      """
      {"value":7.038530691851209e-26}
      """

    Examples:
      | cluster_size | wire_format |
      | 1            | JSON        |
      | 3            | JSON        |

  Scenario Outline: HTTP endpoint ingestor maps a payload encoded as <wire_format> from wire field order into internal schema order
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (
        tenant STRING,
        user_id I64
      );
        CREATE WIRE <wire_format> SCHEMA notification_wire MODE STRICT (
        user_id <user_id_wire_type>,
        tenant <tenant_wire_type>
      );
        CREATE WIRE <wire_format> CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
        CREATE IF NOT EXISTS SCHEMA tenant_user_id_branch ( tenant STRING, user_id I64 );
        CREATE IF NOT EXISTS PARAMETRIZER by_http_notifications SCHEMA tenant_user_id_branch TTL 5m;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_http_notifications;
        CREATE VHOST edge http-{{test_id}}.example.com;
        CREATE HTTP ENDPOINT http_notifications_endpoint
        ON edge
        PATH '/ingest';
        CREATE HTTP ENDPOINT INGESTOR http_notifications
        FROM http_notifications_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_http_notifications
        SET tenant = message.tenant, user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
        CREATE SUBSCRIPTION notifications_subscription TO notifications;
        START;
      """
    When http payload encoded as "<wire_format>" is posted to host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"acme","user_id":42}
      """
    Then the relay subscription receives a payload
      """
      {"tenant":"acme","user_id":42}
      """
    And the last relay subscription payload contains key fragment '{"tenant":"acme","user_id":42}'

    Examples:
      | cluster_size | replica_count | wire_format | tenant_wire_type | user_id_wire_type |
      | 1            | 0             | JSON        | string           | integer           |
      | 1            | 0             | CBOR        | text             | integer           |
      | 1            | 0             | AVRO        | STRING           | LONG              |
      | 3            | 0             | JSON        | string           | integer           |
      | 3            | 0             | CBOR        | text             | integer           |
      | 3            | 0             | AVRO        | STRING           | LONG              |
      | 3            | 1             | JSON        | string           | integer           |
      | 3            | 1             | CBOR        | text             | integer           |
      | 3            | 1             | AVRO        | STRING           | LONG              |

  Scenario Outline: HTTP endpoint ingestor delivers <wire_format> array and vector fields through a schemaful codec
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA metrics (
        device STRING,
        cpu_last_64 <cpu_type>,
        labels <labels_type> OPTIONAL
      );
        CREATE WIRE <wire_format> SCHEMA metrics_wire MODE STRICT (
        device STRING,
        cpu_last_64 <cpu_wire_type>,
        labels <labels_wire_type> OPTIONAL
      );
        CREATE WIRE <wire_format> CODEC metrics_codec
        FROM WIRE SCHEMA metrics_wire
        TO SCHEMA metrics;
        CREATE IF NOT EXISTS SCHEMA device_branch ( device STRING );
        CREATE IF NOT EXISTS PARAMETRIZER by_metrics_ingestor SCHEMA device_branch TTL 5m;
        CREATE RELAY metrics_stream SCHEMA metrics PARAMETRIZED BY by_metrics_ingestor;
        CREATE VHOST edge http-arrays-{{test_id}}.example.com;
        CREATE HTTP ENDPOINT metrics_endpoint
        ON edge
        PATH '/ingest';
        CREATE HTTP ENDPOINT INGESTOR metrics_ingestor
        FROM metrics_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING metrics_codec
        TO metrics_stream
        INHERIT ALL
        PARAMETRIZED BY by_metrics_ingestor
        SET device = message.device
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
        CREATE SUBSCRIPTION metrics_stream_subscription TO metrics_stream;
        START;
      """
    When http payload encoded as "<wire_format>" is posted to host "http-arrays-{{test_id}}.example.com" path "/ingest"
      """
      {"device":"edge-1","cpu_last_64":[1.0,2.5,3.25],"labels":["prod","api"]}
      """
    Then the relay subscription receives a payload
      """
      {"cpu_last_64":[1.0,2.5,3.25],"device":"edge-1","labels":["prod","api"]}
      """
    And the last relay subscription payload contains key fragment '{"device":"edge-1"}'

    Examples:
      | cluster_size | wire_format | cpu_type      | labels_type | cpu_wire_type | labels_wire_type |
      | 1            | JSON        | ARRAY<F32, 3> | VEC<STRING> | ARRAY         | ARRAY            |
      | 1            | AVRO        | ARRAY<F32, 3> | VEC<STRING> | ARRAY<FLOAT>  | ARRAY<STRING>    |
      | 3            | JSON        | ARRAY<F32, 3> | VEC<STRING> | ARRAY         | ARRAY            |
      | 3            | AVRO        | ARRAY<F32, 3> | VEC<STRING> | ARRAY<FLOAT>  | ARRAY<STRING>    |

  Scenario Outline: HTTP endpoint ingestor preserves multidimensional fixed and variable array shapes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA shaped_metrics (
        device STRING,
        matrix <matrix_type>,
        samples <samples_type>
      );
      CREATE WIRE JSON SCHEMA shaped_metrics_wire MODE STRICT (
        device STRING,
        matrix ARRAY,
        samples ARRAY
      );
      CREATE WIRE JSON CODEC shaped_metrics_codec
        FROM WIRE SCHEMA shaped_metrics_wire
        TO SCHEMA shaped_metrics;
      CREATE RELAY shaped_metrics_stream SCHEMA shaped_metrics UNPARAMETRIZED;
      CREATE VHOST edge shaped-arrays-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT shaped_metrics_endpoint
        ON edge
        PATH '/ingest';
      CREATE HTTP ENDPOINT INGESTOR shaped_metrics_ingestor
        FROM shaped_metrics_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING shaped_metrics_codec
        TO shaped_metrics_stream
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION shaped_metrics_stream_subscription TO shaped_metrics_stream;
      START;
      """
    When http payload encoded as "JSON" is posted to host "shaped-arrays-{{test_id}}.example.com" path "/ingest"
      """
      {"device":"edge-1","matrix":[[1.0,2.0,3.0],[4.0,5.0,6.0]],"samples":[[10.0,11.0],[20.0,21.0],[30.0,31.0]]}
      """
    Then the relay subscription receives a payload
      """
      {"device":"edge-1","matrix":[[1.0,2.0,3.0],[4.0,5.0,6.0]],"samples":[[10.0,11.0],[20.0,21.0],[30.0,31.0]]}
      """

    Examples:
      | cluster_size | matrix_type      | samples_type       |
      | 1            | ARRAY<F32, 2, 3> | VEC<ARRAY<F32, 2>> |
      | 3            | ARRAY<F32, 2, 3> | VEC<ARRAY<F32, 2>> |

  Scenario Outline: Schemaful <wire_format> wire schemas enforce strictness for extra fields
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (
        tenant STRING,
        user_id I64
      );

      CREATE WIRE <wire_format> SCHEMA strict_notification_wire MODE STRICT (
        tenant <tenant_wire_type>,
        user_id <user_id_wire_type>
      );

      CREATE WIRE <wire_format> SCHEMA loose_notification_wire MODE LOOSE (
        tenant <tenant_wire_type>,
        user_id <user_id_wire_type>
      );

      CREATE WIRE <wire_format> CODEC strict_notification_codec
        FROM WIRE SCHEMA strict_notification_wire
        TO SCHEMA notification;

      CREATE WIRE <wire_format> CODEC loose_notification_codec
        FROM WIRE SCHEMA loose_notification_wire
        TO SCHEMA notification;

      CREATE RELAY strict_notifications SCHEMA notification UNPARAMETRIZED;
      CREATE RELAY loose_notifications SCHEMA notification UNPARAMETRIZED;

      CREATE VHOST edge strict-loose-{{test_id}}.example.com;

      CREATE HTTP ENDPOINT strict_ingress
        ON edge
        PATH '/strict';

      CREATE HTTP ENDPOINT loose_ingress
        ON edge
        PATH '/loose';

      CREATE HTTP ENDPOINT INGESTOR strict_notifications_ingestor
        FROM strict_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING strict_notification_codec
        TO strict_notifications
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;

      CREATE HTTP ENDPOINT INGESTOR loose_notifications_ingestor
        FROM loose_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING loose_notification_codec
        TO loose_notifications
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;

      CREATE SUBSCRIPTION strict_notifications_subscription TO strict_notifications;
      CREATE SUBSCRIPTION loose_notifications_subscription TO loose_notifications;
      START;
      """
    When http payload encoded as "<wire_format>" is posted to host "strict-loose-{{test_id}}.example.com" path "/strict"
      """
      {"tenant":"acme","user_id":42,"ignored":"drop-me"}
      """
    Then the relay subscription does not receive a payload within "500ms"
    When http payload encoded as "<wire_format>" is posted to host "strict-loose-{{test_id}}.example.com" path "/loose"
      """
      {"tenant":"acme","user_id":42,"ignored":"drop-me"}
      """
    Then the relay subscription receives a payload
      """
      {"tenant":"acme","user_id":42}
      """
    And the last relay subscription payload does not contain "ignored"

    Examples:
      | cluster_size | wire_format | tenant_wire_type | user_id_wire_type |
      | 1            | JSON        | string           | integer           |
      | 3            | JSON        | string           | integer           |
      | 1            | CBOR        | text             | integer           |
      | 3            | CBOR        | text             | integer           |

  Scenario Outline: HTTP endpoint ingestor delivers <wire_format> array and vector fields through a JAQ-native codec
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA metrics (
        device STRING,
        cpu_last_64 <cpu_type>,
        labels <labels_type> OPTIONAL
      );
        CREATE JAQ <wire_format> CODEC metrics_codec
        TO SCHEMA metrics
        WITH JAQ TRANSFORMATIONS ON INGESTION '.';
        CREATE IF NOT EXISTS SCHEMA device_branch ( device STRING );
        CREATE IF NOT EXISTS PARAMETRIZER by_metrics_ingestor SCHEMA device_branch TTL 5m;
        CREATE RELAY metrics_stream SCHEMA metrics PARAMETRIZED BY by_metrics_ingestor;
        CREATE VHOST edge http-binary-arrays-{{test_id}}.example.com;
        CREATE HTTP ENDPOINT metrics_endpoint
        ON edge
        PATH '/ingest';
        CREATE HTTP ENDPOINT INGESTOR metrics_ingestor
        FROM metrics_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING metrics_codec
        TO metrics_stream
        INHERIT ALL
        PARAMETRIZED BY by_metrics_ingestor
        SET device = message.device
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
        CREATE SUBSCRIPTION metrics_stream_subscription TO metrics_stream;
        START;
      """
    When http payload encoded as "<wire_format>" is posted to host "http-binary-arrays-{{test_id}}.example.com" path "/ingest"
      """
      {"device":"edge-1","cpu_last_64":[1.0,2.5,3.25],"labels":["prod","api"]}
      """
    Then the relay subscription receives a payload
      """
      {"cpu_last_64":[1.0,2.5,3.25],"device":"edge-1","labels":["prod","api"]}
      """
    And the last relay subscription payload contains key fragment '{"device":"edge-1"}'

    Examples:
      | cluster_size | wire_format | cpu_type      | labels_type |
      | 1            | CBOR        | ARRAY<F32, 3> | VEC<STRING> |
      | 3            | CBOR        | ARRAY<F32, 3> | VEC<STRING> |

  Scenario Outline: HTTP endpoint ingestor delivers a single <wire_format> payload through a JAQ-native codec
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification (
        tenant STRING,
        user_id I64
      );
        CREATE JAQ <wire_format> CODEC notification_codec
        TO SCHEMA notification
        WITH JAQ TRANSFORMATIONS ON INGESTION '.';
        CREATE IF NOT EXISTS SCHEMA tenant_user_id_branch ( tenant STRING, user_id I64 );
        CREATE IF NOT EXISTS PARAMETRIZER by_http_notifications SCHEMA tenant_user_id_branch TTL 5m;
        CREATE RELAY notifications SCHEMA notification PARAMETRIZED BY by_http_notifications;
        CREATE VHOST edge http-{{test_id}}.example.com;
        CREATE HTTP ENDPOINT http_notifications_endpoint
        ON edge
        PATH '/ingest';
        CREATE HTTP ENDPOINT INGESTOR http_notifications
        FROM http_notifications_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_http_notifications
        SET tenant = message.tenant, user_id = message.user_id
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB
        ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
        CREATE SUBSCRIPTION notifications_subscription TO notifications;
        START;
      """
    When http payload encoded as "<wire_format>" is posted to host "http-{{test_id}}.example.com" path "/ingest"
      """
      {"tenant":"acme","user_id":42}
      """
    Then the relay subscription receives a payload
      """
      {"tenant":"acme","user_id":42}
      """
    And the last relay subscription payload contains key fragment '{"tenant":"acme","user_id":42}'

    Examples:
      | cluster_size | replica_count | wire_format |
      | 1            | 0             | CBOR        |
      | 3            | 0             | CBOR        |
      | 3            | 1             | CBOR        |
