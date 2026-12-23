Feature: Language-level client suites
  Every host binding has a test suite written in its own language, in that language's standard test
  framework, that uses the binding as an application does. A suite's boundary tier needs no cluster
  and runs through `just test-client-<host>-api`; its cluster tier runs here, against a cluster whose
  session listener serves the example's transport, starting on a follower when the cluster has one. The harness holds
  the run to the tests `tests/client-suites-inventory.toml` registers for the host's cluster tier:
  every one ran once and passed, nothing was skipped, and nothing else ran.

  The graph is the cross-language conformance graph's shape: a client ingestor whose output reaches
  a client emitter, and a second client ingestor that feeds a relay no emitter reads, which the
  suite subscribes to. The suite creates what a test changes, such as a paced domain it stops and
  starts, or a relay it drops, itself.

  A running suite can ask its scenario to perform a declared testing-build action and waits for
  its numbered confirmation. Its subscription restoration test cuts the session relay, asks every
  node to refuse its next subscription opening as unavailable, restores the relay, checks the
  interruption and the refusal's cause, message and retry wait, then reads rows after recovery.
  Its clock restoration test uses the same exchange to refuse the next clock attachment as
  in-transaction, checks the interrupted clock and refusal details, then reads its restored state
  with the same domain and generation. Every fault is cleared during test teardown.

  The cluster keeps eight replicas of every partition, more than it has servers for, so a suite can
  ask for them with a SYNC and read what each partition waited for.

  Scenario Outline: A <runtime> client's suite passes its cluster tests over <transport> on <cluster_size> nodes
    Given client grpc transport is configured with mode "<transport>"
    And runtime replication is configured with replica count 8 and snapshot interval "30s"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA suite_row (
        id U32,
        tenant STRING,
        amount I64,
        ratio F64,
        flag BOOL,
        note STRING OPTIONAL,
        raw BYTES OPTIONAL,
        at DATETIME,
        tags <tags_type>,
        grid <grid_type>,
        secret STRING SENSITIVE
      );
      CREATE SCHEMA suite_out_row (
        id U32,
        tenant STRING,
        amount I64,
        ratio F64,
        flag BOOL,
        note STRING OPTIONAL,
        raw BYTES OPTIONAL,
        at DATETIME,
        tags <tags_type>,
        grid <grid_type>,
        secret STRING SENSITIVE,
        echo U32
      );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY typed_rows SCHEMA suite_row PARAMETRIZED BY by_tenant;
      CREATE RELAY watched_rows SCHEMA suite_row PARAMETRIZED BY by_tenant;
      CREATE CLIENT PRODUCER INGESTOR typed_in
        FROM SCHEMA suite_row
          MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO typed_rows
          INHERIT ALL
          PARAMETRIZED BY by_tenant SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE CLIENT CONSUMER EMITTER typed_out FROM typed_rows
        TO SCHEMA suite_out_row
          MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s
        INHERIT ALL EXCEPT secret
        SET secret = leak_sensitive(input.secret), echo = input.id
        BATCH MAX MESSAGES 16 MAX SIZE 1MiB
        FLUSH IMMEDIATE;
      CREATE CLIENT PRODUCER INGESTOR watched_in
        FROM SCHEMA suite_row
          MODE ACK PARALLEL MAX 8 ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO watched_rows
          INHERIT ALL
          PARAMETRIZED BY by_tenant SET tenant = message.tenant
          FLUSH IMMEDIATE;
      START;
      """
    When the "<runtime>" client suite runs its cluster tests
    Then within "600s" the client suite passes every registered cluster test

    @client_suite_python @long_running @slots_1
    Examples: CPython over the Python package
      | runtime | cluster_size | transport | tags_type   | grid_type     |
      | python  | 1            | https     | VEC<STRING> | ARRAY<I16, 2> |
      | python  | 3            | https     | VEC<STRING> | ARRAY<I16, 2> |
      | python  | 1            | http      | VEC<STRING> | ARRAY<I16, 2> |
      | python  | 3            | http      | VEC<STRING> | ARRAY<I16, 2> |

    @client_conformance_toolchain @client_suite_java @long_running @slots_1
    Examples: Java over the JVM library on TLS and plaintext listeners
      | runtime | cluster_size | transport | tags_type   | grid_type     |
      | java    | 1            | https     | VEC<STRING> | ARRAY<I16, 2> |
      | java    | 3            | https     | VEC<STRING> | ARRAY<I16, 2> |
      | java    | 1            | http      | VEC<STRING> | ARRAY<I16, 2> |
      | java    | 3            | http      | VEC<STRING> | ARRAY<I16, 2> |

    @client_conformance_toolchain @client_suite_ruby @long_running @slots_1
    Examples: Ruby over the native gem on TLS and plaintext listeners
      | runtime | cluster_size | transport | tags_type   | grid_type     |
      | ruby    | 1            | https     | VEC<STRING> | ARRAY<I16, 2> |
      | ruby    | 3            | https     | VEC<STRING> | ARRAY<I16, 2> |
      | ruby    | 1            | http      | VEC<STRING> | ARRAY<I16, 2> |
      | ruby    | 3            | http      | VEC<STRING> | ARRAY<I16, 2> |

    @client_conformance_toolchain @client_suite_c @long_running @slots_1
    Examples: C11 over the shared C binding on TLS and plaintext listeners
      | runtime | cluster_size | transport | tags_type   | grid_type     |
      | c       | 1            | https     | VEC<STRING> | ARRAY<I16, 2> |
      | c       | 3            | https     | VEC<STRING> | ARRAY<I16, 2> |
      | c       | 1            | http      | VEC<STRING> | ARRAY<I16, 2> |
      | c       | 3            | http      | VEC<STRING> | ARRAY<I16, 2> |

    @client_conformance_toolchain @client_suite_cpp @long_running @slots_1
    Examples: C++17 over the shared C binding on TLS and plaintext listeners
      | runtime | cluster_size | transport | tags_type   | grid_type     |
      | cpp     | 1            | https     | VEC<STRING> | ARRAY<I16, 2> |
      | cpp     | 3            | https     | VEC<STRING> | ARRAY<I16, 2> |
      | cpp     | 1            | http      | VEC<STRING> | ARRAY<I16, 2> |
      | cpp     | 3            | http      | VEC<STRING> | ARRAY<I16, 2> |
