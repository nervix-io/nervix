Feature: Database emitter batches
  ClickHouse, Postgres, MySQL and MongoDB write each batch as one insert or bulk write that carries
  its members as rows or documents. MAX MESSAGES bounds the rows of every write, MAX SIZE bounds the
  exact bytes of what the write carries, and one write may take rows from successive Arrow carriers
  of one source relay and branch. The destination's own limits bound every write as well, and a row
  the destination or MAX SIZE rejects never costs the rest of its batch its write.

  @emitter_batch_databases @database_batch_messages
  Scenario Outline: A <connector_body> write carries at most MAX MESSAGES rows taken across successive carriers
    Given <connector_body> is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the "<connector_body>" batch table "batched_{{test_id}}" recording its writes exists
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64, note STRING, tags <tags_type>, raw STRING );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge databases-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT events_endpoint ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR http_events
        FROM events_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING ingest_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      <client>
      CREATE <emitter_kind> EMITTER batched FROM events
        TO <target> 'batched_{{test_id}}'

        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s <lost_in_flight>
        VALUES {
          "seq" = input.seq,
          "note" = input.note,
          "tags" = input.tags,
          "pair" = array(input.seq, input.seq * 10),
          "raw" = hex_decode(input.raw)
        }
        BATCH MAX MESSAGES 3 MAX SIZE 1MiB
        FLUSH EACH 20s MAX BATCH SIZE 1MiB ON GENERAL ERROR LOG;
      START;
      """
    # Four requests are four Arrow carriers of one relay; the flush that releases them packs rows
    # across them, three to a write.
    And http payload is posted to host "databases-{{test_id}}.example.com" path "/events"
      """
      [{"seq":1,"note":"one","tags":[[1]],"raw":"01"},{"seq":2,"note":"two","tags":<second_tags>,"raw":"00ff"}]
      """
    And http payload is posted to host "databases-{{test_id}}.example.com" path "/events"
      """
      [{"seq":3,"note":"three","tags":[],"raw":""}]
      """
    And http payload is posted to host "databases-{{test_id}}.example.com" path "/events"
      """
      [{"seq":4,"note":"four","tags":[[4,40]],"raw":"7f"},{"seq":5,"note":"five","tags":<fifth_tags>,"raw":"80"},{"seq":6,"note":"six","tags":[[6]],"raw":"0a0d22"}]
      """
    And http payload is posted to host "databases-{{test_id}}.example.com" path "/events"
      """
      [{"seq":7,"note":"seven","tags":[[7]],"raw":"5c"}]
      """
    Then within "45s" the "<connector_body>" batch table "batched_{{test_id}}" records writes of "3, 3, 1" rows
    And the "<connector_body>" batch table "batched_{{test_id}}" eventually holds exactly these rows
      """
      {"seq":1,"note":"one","tags":[[1]],"pair":[1,10],"raw":"01"}
      {"seq":2,"note":"two","tags":<second_tags>,"pair":[2,20],"raw":"00ff"}
      {"seq":3,"note":"three","tags":[],"pair":[3,30],"raw":""}
      {"seq":4,"note":"four","tags":[[4,40]],"pair":[4,40],"raw":"7f"}
      {"seq":5,"note":"five","tags":<fifth_tags>,"pair":[5,50],"raw":"80"}
      {"seq":6,"note":"six","tags":[[6]],"pair":[6,60],"raw":"0a0d22"}
      {"seq":7,"note":"seven","tags":[[7]],"pair":[7,70],"raw":"5c"}
      """

    Examples:
      | cluster_size | connector_body | tags_type     | second_tags      | fifth_tags | client                                                                                                                                   | target        | emitter_kind       | lost_in_flight           |
      | 1            | ClickHouse     | VEC<VEC<I64>> | [[2],[20,21]]    | [[5],[]]   | CREATE CLICKHOUSE CLIENT db CONFIG { 'addr' = '{{clickhouse_addr}}', 'user' = 'default', 'password' = 'nervix', 'timeout_ms' = '5000' }; | db TABLE      | CLICKHOUSE TABLE   | ON LOST IN FLIGHT RESEND |
      | 3            | ClickHouse     | VEC<VEC<I64>> | [[2],[20,21]]    | [[5],[]]   | CREATE CLICKHOUSE CLIENT db CONFIG { 'addr' = '{{clickhouse_addr}}', 'user' = 'default', 'password' = 'nervix', 'timeout_ms' = '5000' }; | db TABLE      | CLICKHOUSE TABLE   | ON LOST IN FLIGHT RESEND |
      | 1            | Postgres       | VEC<VEC<I64>> | [[2,22],[20,21]] | [[5],[50]] | CREATE POSTGRES CLIENT db POOL SIZE MIN 1 MAX 4 CONFIG { 'addr' = '{{postgres_addr}}' };                                                 | db TABLE      | POSTGRES TABLE     |                          |
      | 3            | Postgres       | VEC<VEC<I64>> | [[2,22],[20,21]] | [[5],[50]] | CREATE POSTGRES CLIENT db POOL SIZE MIN 1 MAX 4 CONFIG { 'addr' = '{{postgres_addr}}' };                                                 | db TABLE      | POSTGRES TABLE     |                          |
      | 1            | MySQL          | VEC<VEC<I64>> | [[2],[20,21]]    | [[5],[]]   | CREATE MYSQL CLIENT db POOL SIZE MIN 1 MAX 4 CONFIG { 'addr' = '{{mysql_addr}}' };                                                       | db TABLE      | MYSQL TABLE        |                          |
      | 3            | MySQL          | VEC<VEC<I64>> | [[2],[20,21]]    | [[5],[]]   | CREATE MYSQL CLIENT db POOL SIZE MIN 1 MAX 4 CONFIG { 'addr' = '{{mysql_addr}}' };                                                       | db TABLE      | MYSQL TABLE        |                          |
      | 1            | MongoDB        | VEC<VEC<I64>> | [[2],[20,21]]    | [[5],[]]   | CREATE MONGODB CLIENT db POOL SIZE MIN 1 MAX 4 CONFIG { 'addr' = '{{mongodb_addr}}', 'database' = 'nervix' };                            | db COLLECTION | MONGODB COLLECTION |                          |
      | 3            | MongoDB        | VEC<VEC<I64>> | [[2],[20,21]]    | [[5],[]]   | CREATE MONGODB CLIENT db POOL SIZE MIN 1 MAX 4 CONFIG { 'addr' = '{{mongodb_addr}}', 'database' = 'nervix' };                            | db COLLECTION | MONGODB COLLECTION |                          |

  @emitter_batch_databases @database_batch_size @emitter_payload_observations
  Scenario Outline: MAX SIZE bounds the exact bytes of every <connector_body> write
    Given <connector_body> is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the "<connector_body>" batch table "limit_a_{{test_id}}" recording its writes exists
    And the "<connector_body>" batch table "limit_b_{{test_id}}" recording its writes exists
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64, note STRING );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge database-sizes-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT events_endpoint ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR http_events
        FROM events_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING ingest_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      <client>
      CREATE <emitter_kind> EMITTER at_limit FROM events
        TO <target> 'limit_a_{{test_id}}'

        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s <lost_in_flight>
        VALUES { "seq" = input.seq, "note" = input.note }
        BATCH MAX MESSAGES 3 MAX SIZE <three_rows>
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE <emitter_kind> EMITTER below_limit FROM events
        TO <target> 'limit_b_{{test_id}}'

        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s <lost_in_flight>
        VALUES { "seq" = input.seq, "note" = input.note }
        BATCH MAX MESSAGES 3 MAX SIZE <one_byte_less>
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    # Every row measures the same, so a write of three rows measures exactly <three_rows>. It fits
    # the first emitter's limit. It is one byte over the second's, which halves each candidate of
    # three into a write of two and returns the third row to the front of the next candidate.
    And http payload is posted to host "database-sizes-{{test_id}}.example.com" path "/events"
      """
      [{"seq":1,"note":"abc"},{"seq":2,"note":"abc"},{"seq":3,"note":"abc"},{"seq":4,"note":"abc"},{"seq":5,"note":"abc"},{"seq":6,"note":"abc"},{"seq":7,"note":"abc"}]
      """
    Then within "30s" the "<connector_body>" batch table "limit_a_{{test_id}}" records writes of "3, 3, 1" rows
    And within "30s" the "<connector_body>" batch table "limit_b_{{test_id}}" records writes of "2, 2, 2, 1" rows
    And the "<connector_body>" batch table "limit_b_{{test_id}}" eventually holds exactly these rows
      """
      {"seq":1,"note":"abc"}
      {"seq":2,"note":"abc"}
      {"seq":3,"note":"abc"}
      {"seq":4,"note":"abc"}
      {"seq":5,"note":"abc"}
      {"seq":6,"note":"abc"}
      {"seq":7,"note":"abc"}
      """

    And within "30s" DESCRIBE EMITTER "at_limit" on the leader node contains
      """
      batch: MAX MESSAGES 3 MAX SIZE <three_rows>
      batch container: <container>
      """
    And within "30s" DESCRIBE EMITTER "at_limit" on the leader node contains
      """
      payloads: 3 source_messages=7
      """
    And within "30s" DESCRIBE EMITTER "below_limit" on the leader node contains
      """
      payloads: 4 source_messages=7
      """
    And the last command output owner is saved as placeholder "metrics_owner"
    And node "{{metrics_owner}}" observability metric "nervix_emitter_payload_encoded_bytes_total" with labels eventually reaches at least 1
      """
      emitter="below_limit"
      """
    And node "{{metrics_owner}}" observability metric "nervix_emitter_payload_splits_total" with labels eventually equals 3
      """
      emitter="below_limit"
      """
    And node "{{metrics_owner}}" observability metric "nervix_emitter_messages_per_payload_count" with labels eventually equals 4
      """
      emitter="below_limit"
      """

    Examples:
      | cluster_size | connector_body | three_rows | one_byte_less | client                                                                                                                                   | target        | emitter_kind       | container                         | lost_in_flight           |
      | 1            | ClickHouse     | 59B        | 58B           | CREATE CLICKHOUSE CLIENT db CONFIG { 'addr' = '{{clickhouse_addr}}', 'user' = 'default', 'password' = 'nervix', 'timeout_ms' = '5000' }; | db TABLE      | CLICKHOUSE TABLE   | RowBinaryWithNamesAndTypes insert | ON LOST IN FLIGHT RESEND |
      | 3            | ClickHouse     | 59B        | 58B           | CREATE CLICKHOUSE CLIENT db CONFIG { 'addr' = '{{clickhouse_addr}}', 'user' = 'default', 'password' = 'nervix', 'timeout_ms' = '5000' }; | db TABLE      | CLICKHOUSE TABLE   | RowBinaryWithNamesAndTypes insert | ON LOST IN FLIGHT RESEND |
      | 1            | Postgres       | 1036B      | 1035B         | CREATE POSTGRES CLIENT db POOL SIZE MIN 1 MAX 4 CONFIG { 'addr' = '{{postgres_addr}}' };                                                 | db TABLE      | POSTGRES TABLE     | binary-array insert               |                          |
      | 3            | Postgres       | 1036B      | 1035B         | CREATE POSTGRES CLIENT db POOL SIZE MIN 1 MAX 4 CONFIG { 'addr' = '{{postgres_addr}}' };                                                 | db TABLE      | POSTGRES TABLE     | binary-array insert               |                          |
      | 1            | MySQL          | 137B       | 136B          | CREATE MYSQL CLIENT db POOL SIZE MIN 1 MAX 4 CONFIG { 'addr' = '{{mysql_addr}}' };                                                       | db TABLE      | MYSQL TABLE        | parameterized insert              |                          |
      | 3            | MySQL          | 137B       | 136B          | CREATE MYSQL CLIENT db POOL SIZE MIN 1 MAX 4 CONFIG { 'addr' = '{{mysql_addr}}' };                                                       | db TABLE      | MYSQL TABLE        | parameterized insert              |                          |
      | 1            | MongoDB        | 147B       | 146B          | CREATE MONGODB CLIENT db POOL SIZE MIN 1 MAX 4 CONFIG { 'addr' = '{{mongodb_addr}}', 'database' = 'nervix' };                            | db COLLECTION | MONGODB COLLECTION | BSON bulk write                   |                          |
      | 3            | MongoDB        | 147B       | 146B          | CREATE MONGODB CLIENT db POOL SIZE MIN 1 MAX 4 CONFIG { 'addr' = '{{mongodb_addr}}', 'database' = 'nervix' };                            | db COLLECTION | MONGODB COLLECTION | BSON bulk write                   |                          |

  @emitter_batch_databases @database_batch_rejections @emitter_outcomes
  Scenario Outline: Rows <connector_body> or MAX SIZE rejects reach the error arms and the rest of their batch is written
    Given <connector_body> is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the "<connector_body>" batch table "rejecting_{{test_id}}" rejecting poison notes exists
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64, note STRING );
      CREATE SCHEMA rejected_event (
        seq I64, error_code STRING, error_operation STRING, error_message STRING,
        external_code STRING OPTIONAL, no_external_code BOOL
      );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE RELAY rejected_events SCHEMA rejected_event UNPARAMETRIZED;
      CREATE VHOST edge database-rejections-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT events_endpoint ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR http_events
        FROM events_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING ingest_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      <client>
      CREATE <emitter_kind> EMITTER batched FROM events
        TO <target> 'rejecting_{{test_id}}'

        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s <lost_in_flight>
        VALUES {
          "seq" = input.seq,
          "note" = CASE WHEN input.note = 'huge' THEN repeat('x', 1000) ELSE input.note END
        }
        <conflict_clause>
        BATCH MAX MESSAGES 10 MAX SIZE <max_size>
        FLUSH IMMEDIATE
        ON ANY ERROR SEND TO rejected_events
          SET seq = input.seq,
              error_code = error.class,
              error_operation = error.operation,
              error_message = error.message,
              external_code = error.external_code,
              no_external_code = is_null(error.external_code)
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION rejected_events_subscription TO rejected_events;
      START;
      """
    # The four rows do not fit MAX SIZE together, so the write is halved. The first half fails on
    # the poison row and is written again row by row; the huge row alone is still over MAX SIZE.
    # The database's own code names its refusal of the poison row; the emitter refused the huge row
    # itself, so no database gave it a code. A Postgres insert also measures the column-type check
    # it carries, about 700 bytes for one row, so its limit is the larger one.
    And http payload is posted to host "database-rejections-{{test_id}}.example.com" path "/events"
      """
      [{"seq":1,"note":"healthy_a"},{"seq":2,"note":"poison"},{"seq":3,"note":"huge"},{"seq":4,"note":"healthy_b"}]
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "seq":2 | "error_code":"refused" | "error_operation":"publish" | "external_code":"<external_code>"
      "seq":3 | "error_code":"limit" | "error_operation":"encode" | <measured_request> of one row measures | MAX SIZE <max_size> | "no_external_code":true
      """
    And the "<connector_body>" batch table "rejecting_{{test_id}}" eventually holds exactly these rows
      """
      {"seq":1,"note":"healthy_a"}
      {"seq":4,"note":"healthy_b"}
      """
    And the relay subscription does not receive a payload within "1s"

    And within "30s" DESCRIBE EMITTER "batched" on the leader node contains
      """
      destination:
      """
    And the last command output owner is saved as placeholder "rejection_owner"
    And node "{{rejection_owner}}" observability metric "nervix_emitter_records_rejected_total" with labels eventually equals 1
      """
      emitter="batched"
      code="refused"
      """
    And node "{{rejection_owner}}" observability metric "nervix_emitter_records_rejected_total" with labels eventually equals 1
      """
      emitter="batched"
      code="limit"
      """
    And node "{{rejection_owner}}" observability metric "nervix_emitter_records_failed_total" with labels eventually equals 0
      """
      emitter="batched"
      """

    Examples:
      | cluster_size | connector_body | max_size | client                                                                                                                                   | target        | emitter_kind       | external_code       | measured_request                                 | conflict_clause | lost_in_flight           |
      | 1            | ClickHouse     | 600B     | CREATE CLICKHOUSE CLIENT db CONFIG { 'addr' = '{{clickhouse_addr}}', 'user' = 'default', 'password' = 'nervix', 'timeout_ms' = '5000' }; | db TABLE      | CLICKHOUSE TABLE   | VIOLATED_CONSTRAINT | CLICKHOUSE TABLE RowBinaryWithNamesAndTypes body |                 | ON LOST IN FLIGHT RESEND |
      | 3            | ClickHouse     | 600B     | CREATE CLICKHOUSE CLIENT db CONFIG { 'addr' = '{{clickhouse_addr}}', 'user' = 'default', 'password' = 'nervix', 'timeout_ms' = '5000' }; | db TABLE      | CLICKHOUSE TABLE   | VIOLATED_CONSTRAINT | CLICKHOUSE TABLE RowBinaryWithNamesAndTypes body |                 | ON LOST IN FLIGHT RESEND |
      | 1            | Postgres       | 1200B    | CREATE POSTGRES CLIENT db POOL SIZE MIN 1 MAX 4 CONFIG { 'addr' = '{{postgres_addr}}' };                                                 | db TABLE      | POSTGRES TABLE     | 23514               | POSTGRES TABLE insert                            |                 |                          |
      | 3            | Postgres       | 1200B    | CREATE POSTGRES CLIENT db POOL SIZE MIN 1 MAX 4 CONFIG { 'addr' = '{{postgres_addr}}' };                                                 | db TABLE      | POSTGRES TABLE     | 23514               | POSTGRES TABLE insert                            |                 |                          |
      | 1            | MySQL          | 600B     | CREATE MYSQL CLIENT db POOL SIZE MIN 1 MAX 4 CONFIG { 'addr' = '{{mysql_addr}}' };                                                       | db TABLE      | MYSQL TABLE        | 3819 (HY000)        | MYSQL TABLE insert                               |                 |                          |
      | 3            | MySQL          | 600B     | CREATE MYSQL CLIENT db POOL SIZE MIN 1 MAX 4 CONFIG { 'addr' = '{{mysql_addr}}' };                                                       | db TABLE      | MYSQL TABLE        | 3819 (HY000)        | MYSQL TABLE insert                               |                 |                          |
      | 1            | MongoDB        | 600B     | CREATE MONGODB CLIENT db POOL SIZE MIN 1 MAX 4 CONFIG { 'addr' = '{{mongodb_addr}}', 'database' = 'nervix' };                            | db COLLECTION | MONGODB COLLECTION | 121                 | MONGODB write                                    |                 |                          |
      | 3            | MongoDB        | 600B     | CREATE MONGODB CLIENT db POOL SIZE MIN 1 MAX 4 CONFIG { 'addr' = '{{mongodb_addr}}', 'database' = 'nervix' };                            | db COLLECTION | MONGODB COLLECTION | 121                 | MONGODB write                                    |                 |                          |

    Examples: MongoDB upserts
      | cluster_size | connector_body | max_size | client                                                                                                        | target        | emitter_kind       | external_code | measured_request | conflict_clause               | lost_in_flight |
      | 1            | MongoDB        | 600B     | CREATE MONGODB CLIENT db POOL SIZE MIN 1 MAX 4 CONFIG { 'addr' = '{{mongodb_addr}}', 'database' = 'nervix' }; | db COLLECTION | MONGODB COLLECTION | 121           | MONGODB write    | ON CONFLICT ("seq") DO UPDATE |                |
      | 3            | MongoDB        | 600B     | CREATE MONGODB CLIENT db POOL SIZE MIN 1 MAX 4 CONFIG { 'addr' = '{{mongodb_addr}}', 'database' = 'nervix' }; | db COLLECTION | MONGODB COLLECTION | 121           | MONGODB write    | ON CONFLICT ("seq") DO UPDATE |                |

  @emitter_batch_databases @database_batch_conflicts
  Scenario Outline: A <connector_body> conflict policy resolves a key repeated inside one batch
    Given <connector_body> is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the "<connector_body>" batch table "updated_{{test_id}}" keyed by seq exists
    And the "<connector_body>" batch table "kept_{{test_id}}" keyed by seq exists
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64, note STRING );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge database-conflicts-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT events_endpoint ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR http_events
        FROM events_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING ingest_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      <client>
      CREATE <emitter_kind> EMITTER updating FROM events
        TO <target> 'updated_{{test_id}}'

        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        VALUES { "seq" = input.seq, "note" = input.note }
        <update_policy>
        BATCH MAX MESSAGES 10 MAX SIZE 64KiB
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE <emitter_kind> EMITTER keeping FROM events
        TO <target> 'kept_{{test_id}}'

        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
        VALUES { "seq" = input.seq, "note" = input.note }
        <keep_policy>
        BATCH MAX MESSAGES 10 MAX SIZE 64KiB
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    # One batch carries both rows for key 1: DO UPDATE leaves the later one, DO NOTHING the first.
    And http payload is posted to host "database-conflicts-{{test_id}}.example.com" path "/events"
      """
      [{"seq":1,"note":"first"},{"seq":1,"note":"second"},{"seq":2,"note":"only"}]
      """
    Then the "<connector_body>" batch table "updated_{{test_id}}" eventually holds exactly these rows
      """
      {"seq":1,"note":"second"}
      {"seq":2,"note":"only"}
      """
    And the "<connector_body>" batch table "kept_{{test_id}}" eventually holds exactly these rows
      """
      {"seq":1,"note":"first"}
      {"seq":2,"note":"only"}
      """

    Examples:
      | cluster_size | connector_body | update_policy                 | keep_policy                    | client                                                                                                        | target        | emitter_kind       |
      | 1            | Postgres       | ON CONFLICT ("seq") DO UPDATE | ON CONFLICT ("seq") DO NOTHING | CREATE POSTGRES CLIENT db POOL SIZE MIN 1 MAX 4 CONFIG { 'addr' = '{{postgres_addr}}' };                      | db TABLE      | POSTGRES TABLE     |
      | 3            | Postgres       | ON CONFLICT ("seq") DO UPDATE | ON CONFLICT ("seq") DO NOTHING | CREATE POSTGRES CLIENT db POOL SIZE MIN 1 MAX 4 CONFIG { 'addr' = '{{postgres_addr}}' };                      | db TABLE      | POSTGRES TABLE     |
      | 1            | MySQL          | ON CONFLICT DO UPDATE         | ON CONFLICT DO NOTHING         | CREATE MYSQL CLIENT db POOL SIZE MIN 1 MAX 4 CONFIG { 'addr' = '{{mysql_addr}}' };                            | db TABLE      | MYSQL TABLE        |
      | 3            | MySQL          | ON CONFLICT DO UPDATE         | ON CONFLICT DO NOTHING         | CREATE MYSQL CLIENT db POOL SIZE MIN 1 MAX 4 CONFIG { 'addr' = '{{mysql_addr}}' };                            | db TABLE      | MYSQL TABLE        |
      | 1            | MongoDB        | ON CONFLICT ("seq") DO UPDATE | ON CONFLICT ("seq") DO NOTHING | CREATE MONGODB CLIENT db POOL SIZE MIN 1 MAX 4 CONFIG { 'addr' = '{{mongodb_addr}}', 'database' = 'nervix' }; | db COLLECTION | MONGODB COLLECTION |
      | 3            | MongoDB        | ON CONFLICT ("seq") DO UPDATE | ON CONFLICT ("seq") DO NOTHING | CREATE MONGODB CLIENT db POOL SIZE MIN 1 MAX 4 CONFIG { 'addr' = '{{mongodb_addr}}', 'database' = 'nervix' }; | db COLLECTION | MONGODB COLLECTION |

  @emitter_batch_databases @database_batch_retries
  Scenario Outline: An ambiguous <connector_body> write is retried with exactly the rows it carried
    Given <connector_body> is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the "<connector_body>" batch table "retried_{{test_id}}" recording its writes exists
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64, note STRING );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge database-retries-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT events_endpoint ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR http_events
        FROM events_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING ingest_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      <client>
      CREATE <emitter_kind> EMITTER batched FROM events
        TO <target> 'retried_{{test_id}}'

        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s <lost_in_flight>
        VALUES { "seq" = input.seq, "note" = input.note }
        BATCH MAX MESSAGES 3 MAX SIZE 64KiB
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    # The destination takes all three writes, but the emitter learns only that the first carried
    # its rows. The rows of the other two are packed again into the same two writes.
    When the emitter of emitter "batched" stalls after resolving 3 records of its next publish
    And http payload is posted to host "database-retries-{{test_id}}.example.com" path "/events"
      """
      [{"seq":1,"note":"a"},{"seq":2,"note":"b"},{"seq":3,"note":"c"},{"seq":4,"note":"d"},{"seq":5,"note":"e"},{"seq":6,"note":"f"},{"seq":7,"note":"g"}]
      """
    Then within "30s" the "<connector_body>" batch table "retried_{{test_id}}" records writes of "3, 3, 1, 3, 1" rows
    And the "<connector_body>" batch table "retried_{{test_id}}" eventually holds exactly these rows
      """
      {"seq":1,"note":"a"}
      {"seq":2,"note":"b"}
      {"seq":3,"note":"c"}
      {"seq":4,"note":"d"}
      {"seq":4,"note":"d"}
      {"seq":5,"note":"e"}
      {"seq":5,"note":"e"}
      {"seq":6,"note":"f"}
      {"seq":6,"note":"f"}
      {"seq":7,"note":"g"}
      {"seq":7,"note":"g"}
      """

    Examples:
      | cluster_size | connector_body | client                                                                                                                                   | target        | emitter_kind       | lost_in_flight           |
      | 1            | ClickHouse     | CREATE CLICKHOUSE CLIENT db CONFIG { 'addr' = '{{clickhouse_addr}}', 'user' = 'default', 'password' = 'nervix', 'timeout_ms' = '5000' }; | db TABLE      | CLICKHOUSE TABLE   | ON LOST IN FLIGHT RESEND |
      | 3            | ClickHouse     | CREATE CLICKHOUSE CLIENT db CONFIG { 'addr' = '{{clickhouse_addr}}', 'user' = 'default', 'password' = 'nervix', 'timeout_ms' = '5000' }; | db TABLE      | CLICKHOUSE TABLE   | ON LOST IN FLIGHT RESEND |
      | 1            | Postgres       | CREATE POSTGRES CLIENT db POOL SIZE MIN 1 MAX 4 CONFIG { 'addr' = '{{postgres_addr}}' };                                                 | db TABLE      | POSTGRES TABLE     |                          |
      | 3            | Postgres       | CREATE POSTGRES CLIENT db POOL SIZE MIN 1 MAX 4 CONFIG { 'addr' = '{{postgres_addr}}' };                                                 | db TABLE      | POSTGRES TABLE     |                          |
      | 1            | MySQL          | CREATE MYSQL CLIENT db POOL SIZE MIN 1 MAX 4 CONFIG { 'addr' = '{{mysql_addr}}' };                                                       | db TABLE      | MYSQL TABLE        |                          |
      | 3            | MySQL          | CREATE MYSQL CLIENT db POOL SIZE MIN 1 MAX 4 CONFIG { 'addr' = '{{mysql_addr}}' };                                                       | db TABLE      | MYSQL TABLE        |                          |
      | 1            | MongoDB        | CREATE MONGODB CLIENT db POOL SIZE MIN 1 MAX 4 CONFIG { 'addr' = '{{mongodb_addr}}', 'database' = 'nervix' };                            | db COLLECTION | MONGODB COLLECTION |                          |
      | 3            | MongoDB        | CREATE MONGODB CLIENT db POOL SIZE MIN 1 MAX 4 CONFIG { 'addr' = '{{mongodb_addr}}', 'database' = 'nervix' };                            | db COLLECTION | MONGODB COLLECTION |                          |

  @emitter_batch_databases @mysql_batch_placeholders
  Scenario Outline: A MySQL write never binds more placeholders than one statement accepts
    Given MySQL is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the "MySQL" batch table "placeholders_{{test_id}}" recording its writes exists
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64, note STRING );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION 'range(.count) | {seq: ., note: "n"}';
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge mysql-placeholders-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT events_endpoint ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR http_events
        FROM events_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING ingest_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE MYSQL CLIENT db POOL SIZE MIN 1 MAX 4 CONFIG { 'addr' = '{{mysql_addr}}' };
      CREATE MYSQL TABLE EMITTER batched FROM events
        TO db TABLE 'placeholders_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s VALUES {
          "seq" = input.seq,
          "note" = input.note,
          "tags" = array(array(input.seq)),
          "pair" = array(input.seq, input.seq),
          "raw" = hex_decode('00')
        } BATCH MAX MESSAGES 20000 MAX SIZE 16MiB
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    # Five mapped columns bind five placeholders a row, and one statement binds at most 65,535, so
    # a write carries at most 13,107 rows however many MAX MESSAGES allows.
    And http payload is posted to host "mysql-placeholders-{{test_id}}.example.com" path "/events"
      """
      {"count":20000}
      """
    Then within "60s" the "MySQL" batch table "placeholders_{{test_id}}" records writes of "13107, 6893" rows
    And the "MySQL" batch table "placeholders_{{test_id}}" eventually holds 20000 rows

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @emitter_batch_databases @mongodb_batch_document_limit
  Scenario Outline: A MongoDB document above the server's document limit is rejected before its write
    Given MongoDB is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the "MongoDB" batch table "documents_{{test_id}}" recording its writes exists
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64, note STRING );
      CREATE SCHEMA rejected_event (
        seq I64, error_code STRING, error_operation STRING, error_message STRING
      );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE RELAY rejected_events SCHEMA rejected_event UNPARAMETRIZED;
      CREATE VHOST edge mongodb-documents-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT events_endpoint ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR http_events
        FROM events_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING ingest_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE MONGODB CLIENT db POOL SIZE MIN 1 MAX 4 CONFIG {
        'addr' = '{{mongodb_addr}}', 'database' = 'nervix'
      };
      CREATE MONGODB COLLECTION EMITTER batched FROM events
        TO db COLLECTION 'documents_{{test_id}}'
        MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s VALUES {
          "seq" = input.seq,
          "note" = CASE WHEN input.note = 'huge' THEN repeat('x', 17000000) ELSE input.note END
        } BATCH MAX MESSAGES 10 MAX SIZE 64MiB
        FLUSH IMMEDIATE
        ON ANY ERROR SEND TO rejected_events
          SET seq = input.seq,
              error_code = error.class,
              error_operation = error.operation,
              error_message = error.message
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION rejected_events_subscription TO rejected_events;
      START;
      """
    # The huge row fits MAX SIZE but no MongoDB document may exceed 16 MiB, so it never reaches the
    # write that carries the rows around it.
    And http payload is posted to host "mongodb-documents-{{test_id}}.example.com" path "/events"
      """
      [{"seq":1,"note":"healthy_a"},{"seq":2,"note":"huge"},{"seq":3,"note":"healthy_b"}]
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "seq":2 | "error_code":"destination_limit" | "error_operation":"publish" | 16777216
      """
    And within "30s" the "MongoDB" batch table "documents_{{test_id}}" records writes of "2" rows
    And the "MongoDB" batch table "documents_{{test_id}}" eventually holds exactly these rows
      """
      {"seq":1,"note":"healthy_a"}
      {"seq":3,"note":"healthy_b"}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
