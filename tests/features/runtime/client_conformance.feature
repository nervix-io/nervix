Feature: Cross-language client conformance
  Every client runtime reads the same rows, answers and failures through the finalized session
  protocol and prints the same report, so one expected report is the oracle for every language.
  The shared Rust binding is driven through its C ABI from C and C++ and in process,
  from Java 21 through JNI, Ruby through the native gem, and CPython through the Python package
  on the same host session runtime; Go over native
  gRPC and TypeScript on Node.js and Bun over the binary WebSocket are independent implementations
  generated from the schema. Every binding host also attaches to a
  paced domain clock that is already running, reads the clock the attach reported before it uses a
  tick, and keeps the generations a STOP and START and a restored session report apart. Every
  binding host also publishes typed Arrow batches through a client ingestor and consumes,
  retries, rejects and acknowledges their output through a client emitter, across a lost session.

  The rows cover the extremes of every integer width, 64-bit values on both sides of the
  JavaScript safe-integer boundary, an absent and a present-zero optional value, strings with
  multi-byte characters and an embedded NUL, bytes that are not UTF-8, empty strings and bytes,
  float sign and subnormal bits, the extreme DATETIME nanoseconds, the longest, the zero and the
  shortest DURATION a literal writes, decimals of both widths at their extremes, zero and absent,
  a redacted sensitive field and two interleaved branches, on both an unpartitioned relay and
  distinct units of a relay with four partitions. A client batch also carries the extreme signed
  DURATION nanoseconds and the extreme decimals of both widths both ways.
  Strings and bytes are reported as hex, floats as their bits, and a decimal as the hex of its
  unscaled integer, two's complement from the least significant byte.

  @client_upload_failure
  Scenario Outline: A <runtime> client distinguishes an upload identity conflict from its completed retry
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE upload_bundle;
      """
    And node "node-1" has resource directory "upload_probe_directory" containing
      """
      {"payload.txt":"first archive\n"}
      """
    When the "<runtime>" client probe retries resource "upload_bundle" from directory "upload_probe_directory" on a follower when available
    Then within "180s" the client probe reports
      """
      UPLOAD completed
      RETRY completed
      CONFLICT IdentityConflict
      PASS
      """

    @client_probe_in_process
    Examples: the shared Rust binding's C ABI in process
      | runtime          | cluster_size |
      | c-abi-in-process | 1            |
      | c-abi-in-process | 3            |

    @client_conformance_toolchain @client_probe_c
    Examples: C
      | runtime | cluster_size |
      | c       | 1            |
      | c       | 3            |

    @client_conformance_toolchain @client_probe_cpp
    Examples: C++
      | runtime | cluster_size |
      | c++     | 1            |
      | c++     | 3            |

    @client_conformance_toolchain @client_probe_python
    Examples: Python
      | runtime | cluster_size |
      | python  | 1            |
      | python  | 3            |

    @client_conformance_toolchain @client_probe_java
    Examples: Java
      | runtime | cluster_size |
      | java    | 1            |
      | java    | 3            |

    @client_conformance_toolchain @client_probe_ruby
    Examples: Ruby through the native gem
      | runtime | cluster_size |
      | ruby    | 1            |
      | ruby    | 3            |

  Scenario Outline: A <runtime> client round-trips an operation, typed rows, an error and a closure
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA typed_message (
        id U32,
        tenant STRING,
        u8v U8,
        i8v I8,
        u16v U16,
        i16v I16,
        u32v U32,
        i32v I32,
        u64v U64,
        i64v I64,
        f32v F32,
        f64v F64,
        flag BOOL,
        text STRING,
        raw BYTES,
        at DATETIME,
        maybe I64 OPTIONAL,
        secret STRING SENSITIVE
      );
      CREATE SCHEMA typed_row (
        id U32,
        tenant STRING,
        u8v U8,
        i8v I8,
        u16v U16,
        i16v I16,
        u32v U32,
        i32v I32,
        u64v U64,
        i64v I64,
        f32v F32,
        f64v F64,
        flag BOOL,
        text STRING,
        raw BYTES,
        at DATETIME,
        maybe I64 OPTIONAL,
        secret STRING SENSITIVE,
        wait DURATION,
        price DECIMAL< 10, 2 > OPTIONAL,
        notional DECIMAL< 40, 4 > OPTIONAL
      );
      CREATE SCHEMA priced_message (
        id U32,
        tenant STRING,
        price DECIMAL< 10, 2 > OPTIONAL,
        notional DECIMAL< 40, 4 > OPTIONAL
      );
      CREATE WIRE JSON SCHEMA typed_row_wire MODE STRICT (
        id integer,
        tenant string,
        u8v integer,
        i8v integer,
        u16v integer,
        i16v integer,
        u32v integer,
        i32v integer,
        u64v integer,
        i64v integer,
        f32v number,
        f64v number,
        flag boolean,
        text string,
        raw string,
        at string,
        maybe integer OPTIONAL,
        secret string
      );
      CREATE WIRE JSON CODEC typed_row_codec
        FROM WIRE SCHEMA typed_row_wire
        TO SCHEMA typed_message
        ENCODE at AS RFC3339, raw AS BASE64;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m <partition_clause> MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY typed_rows SCHEMA typed_row PARAMETRIZED BY by_tenant LABELS { 'probe' = ' retained Δ ' };
      CREATE VHOST edge conformance-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT typed_ingress ON edge PATH '/typed';
      CREATE HTTP ENDPOINT INGESTOR typed_ingestor
        FROM typed_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING typed_row_codec
        TO typed_rows
          SET id = message.id,
              tenant = message.tenant,
              u8v = message.u8v,
              i8v = message.i8v,
              u16v = message.u16v,
              i16v = message.i16v,
              u32v = message.u32v,
              i32v = message.i32v,
              u64v = coalesce(message.u64v, CAST::< U64 >(0)),
              i64v = coalesce(message.i64v, CAST::< I64 >(0)),
              f32v = message.f32v,
              f64v = message.f64v,
              flag = message.flag,
              text = concat(message.text, ''),
              raw = hex_decode(hex_encode(message.raw)),
              at = coalesce(message.at, now()),
              maybe = nullif(message.maybe, -1),
              secret = concat(message.secret, ''),
              wait = CASE message.id
                WHEN CAST::< U32 >(1) THEN 106751d 23h 47m 16s 854ms 775us 807ns
                WHEN CAST::< U32 >(2) THEN 0s
                ELSE 1ns
              END
          PARAMETRIZED BY by_tenant
          SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE CLIENT PRODUCER INGESTOR priced_ingestor
        FROM SCHEMA priced_message
          MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO typed_rows
          SET id = message.id,
              tenant = message.tenant,
              u8v = CAST::< U8 >(0),
              i8v = CAST::< I8 >(0),
              u16v = CAST::< U16 >(0),
              i16v = CAST::< I16 >(0),
              u32v = CAST::< U32 >(0),
              i32v = CAST::< I32 >(0),
              u64v = CAST::< U64 >(0),
              i64v = 0,
              f32v = CAST::< F32 >(0.0),
              f64v = 0.0,
              flag = FALSE,
              text = '',
              raw = hex_decode(''),
              at = CAST::< DATETIME >(0),
              secret = '',
              wait = 0s,
              price = message.price,
              notional = message.notional
          PARAMETRIZED BY by_tenant
          SET tenant = message.tenant
          FLUSH IMMEDIATE;
      START;
      """
    And client "app" is connected to the leader node
    When the "<runtime>" client probe subscribes as "probe" to relay "typed_rows" on a follower when available expecting 7 rows
    And http payload is posted to node "node-1" with host "conformance-{{test_id}}.example.com" path "/typed"
      """
      {"id":1,"tenant":"acme","u8v":255,"i8v":127,"u16v":65535,"i16v":32767,"u32v":4294967295,"i32v":2147483647,"u64v":18446744073709551615,"i64v":9223372036854775807,"f32v":3.4028235e38,"f64v":1.7976931348623157e308,"flag":true,"text":"h\u00e9llo \u4e16\u754c \ud83d\ude80","raw":"AP/+gAA=","at":"2262-04-11T23:47:16.854775807Z","secret":"s1"}
      """
    And http payload is posted to node "node-1" with host "conformance-{{test_id}}.example.com" path "/typed"
      """
      {"id":2,"tenant":"beta","u8v":0,"i8v":-128,"u16v":0,"i16v":-32768,"u32v":0,"i32v":-2147483648,"u64v":0,"i64v":-9223372036854775808,"f32v":-0.0,"f64v":5e-324,"flag":false,"text":"a\u0000b","raw":"","at":"1677-09-21T00:12:43.145224192Z","maybe":0,"secret":"s2"}
      """
    And http payload is posted to node "node-1" with host "conformance-{{test_id}}.example.com" path "/typed"
      """
      {"id":3,"tenant":"acme","u8v":1,"i8v":-1,"u16v":1,"i16v":-1,"u32v":1,"i32v":-1,"u64v":9007199254740993,"i64v":-9007199254740993,"f32v":1.5,"f64v":0.1,"flag":true,"text":"","raw":"AA==","at":"1970-01-01T00:00:00.000000001Z","maybe":9007199254740992,"secret":"s3"}
      """
    And client "app" opens producer "priced" on ingestor "priced_ingestor" expecting fields "id U32, tenant STRING, price DECIMAL< 10, 2 > OPTIONAL, notional DECIMAL< 40, 4 > OPTIONAL"
    And producer "priced" submits batch "decimals" with rows
      | id | tenant | price        | notional                                   |
      | 4  | beta   | 99999999.99  | 999999999999999999999999999999999999.9999  |
      | 5  | acme   | -99999999.99 | -999999999999999999999999999999999999.9999 |
      | 6  | acme   | 19.99        | -0.0001                                    |
      | 7  | beta   | 0.00         |                                            |
    Then batch "decimals" completes
    And within "180s" the client probe reports
      """
      {{client_probe_redirect_report}}
      OPERATION completed
      ERROR failed diagnostics=1 span=12..12
      FIELD id U32 required public
      FIELD tenant STRING required public
      FIELD u8v U8 required public
      FIELD i8v I8 required public
      FIELD u16v U16 required public
      FIELD i16v I16 required public
      FIELD u32v U32 required public
      FIELD i32v I32 required public
      FIELD u64v U64 required public
      FIELD i64v I64 required public
      FIELD f32v F32 required public
      FIELD f64v F64 required public
      FIELD flag BOOL required public
      FIELD text STRING required public
      FIELD raw BYTES required public
      FIELD at DATETIME required public
      FIELD maybe I64 nullable public
      FIELD secret STRING required sensitive
      FIELD wait DURATION required public
      FIELD price <price_type> nullable public
      FIELD notional <notional_type> nullable public
      PARAMETRIZER by_tenant
      KEY tenant STRING required public
      SUBSCRIBED
      ROW [tenant=str:61636d65] id=u32:1 tenant=str:61636d65 u8v=u8:255 i8v=i8:127 u16v=u16:65535 i16v=i16:32767 u32v=u32:4294967295 i32v=i32:2147483647 u64v=u64:18446744073709551615 i64v=i64:9223372036854775807 f32v=f32:7f7fffff f64v=f64:7fefffffffffffff flag=bool:true text=str:68c3a96c6c6f20e4b896e7958c20f09f9a80 raw=bytes:00fffe8000 at=datetime:9223372036854775807 maybe=null secret=redacted wait=duration:9223372036854775807 price=null notional=null
      ROW [tenant=str:62657461] id=u32:2 tenant=str:62657461 u8v=u8:0 i8v=i8:-128 u16v=u16:0 i16v=i16:-32768 u32v=u32:0 i32v=i32:-2147483648 u64v=u64:0 i64v=i64:-9223372036854775808 f32v=f32:80000000 f64v=f64:0000000000000001 flag=bool:false text=str:610062 raw=bytes: at=datetime:-9223372036854775808 maybe=i64:0 secret=redacted wait=duration:0 price=null notional=null
      ROW [tenant=str:61636d65] id=u32:3 tenant=str:61636d65 u8v=u8:1 i8v=i8:-1 u16v=u16:1 i16v=i16:-1 u32v=u32:1 i32v=i32:-1 u64v=u64:9007199254740993 i64v=i64:-9007199254740993 f32v=f32:3fc00000 f64v=f64:3fb999999999999a flag=bool:true text=str: raw=bytes:00 at=datetime:1 maybe=i64:9007199254740992 secret=redacted wait=duration:1 price=null notional=null
      ROW [tenant=str:62657461] id=u32:4 tenant=str:62657461 u8v=u8:0 i8v=i8:0 u16v=u16:0 i16v=i16:0 u32v=u32:0 i32v=i32:0 u64v=u64:0 i64v=i64:0 f32v=f32:00000000 f64v=f64:0000000000000000 flag=bool:false text=str: raw=bytes: at=datetime:0 maybe=null secret=redacted wait=duration:0 price=decimal:ffe30b54020000000000000000000000 notional=decimal:ffffffffff60f5b9abbfa45cc3f129631d000000000000000000000000000000
      ROW [tenant=str:61636d65] id=u32:5 tenant=str:61636d65 u8v=u8:0 i8v=i8:0 u16v=u16:0 i16v=i16:0 u32v=u32:0 i32v=i32:0 u64v=u64:0 i64v=i64:0 f32v=f32:00000000 f64v=f64:0000000000000000 flag=bool:false text=str: raw=bytes: at=datetime:0 maybe=null secret=redacted wait=duration:0 price=decimal:011cf4abfdffffffffffffffffffffff notional=decimal:01000000009f0a4654405ba33c0ed69ce2ffffffffffffffffffffffffffffff
      ROW [tenant=str:61636d65] id=u32:6 tenant=str:61636d65 u8v=u8:0 i8v=i8:0 u16v=u16:0 i16v=i16:0 u32v=u32:0 i32v=i32:0 u64v=u64:0 i64v=i64:0 f32v=f32:00000000 f64v=f64:0000000000000000 flag=bool:false text=str: raw=bytes: at=datetime:0 maybe=null secret=redacted wait=duration:0 price=decimal:cf070000000000000000000000000000 notional=decimal:ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff
      ROW [tenant=str:62657461] id=u32:7 tenant=str:62657461 u8v=u8:0 i8v=i8:0 u16v=u16:0 i16v=i16:0 u32v=u32:0 i32v=i32:0 u64v=u64:0 i64v=i64:0 f32v=f32:00000000 f64v=f64:0000000000000000 flag=bool:false text=str: raw=bytes: at=datetime:0 maybe=null secret=redacted wait=duration:0 price=decimal:00000000000000000000000000000000 notional=null
      CHECKS ok
      CLOSED completed
      PASS
      """

    Examples: the C ABI in process
      | runtime          | cluster_size | partition_clause | price_type    | notional_type |
      | c-abi-in-process | 1            |                  | DECIMAL<10,2> | DECIMAL<40,4> |
      | c-abi-in-process | 3            |                  | DECIMAL<10,2> | DECIMAL<40,4> |
      | c-abi-in-process | 1            | PARTITIONS 4     | DECIMAL<10,2> | DECIMAL<40,4> |
      | c-abi-in-process | 3            | PARTITIONS 4     | DECIMAL<10,2> | DECIMAL<40,4> |

    @client_conformance_toolchain @client_probe_c
    Examples: C over the shared Rust binding
      | runtime | cluster_size | partition_clause | price_type    | notional_type |
      | c       | 1            |                  | DECIMAL<10,2> | DECIMAL<40,4> |
      | c       | 3            |                  | DECIMAL<10,2> | DECIMAL<40,4> |
      | c       | 1            | PARTITIONS 4     | DECIMAL<10,2> | DECIMAL<40,4> |
      | c       | 3            | PARTITIONS 4     | DECIMAL<10,2> | DECIMAL<40,4> |

    @client_conformance_toolchain @client_probe_cpp
    Examples: C++ over the shared Rust binding
      | runtime | cluster_size | partition_clause | price_type    | notional_type |
      | c++     | 1            |                  | DECIMAL<10,2> | DECIMAL<40,4> |
      | c++     | 3            |                  | DECIMAL<10,2> | DECIMAL<40,4> |
      | c++     | 1            | PARTITIONS 4     | DECIMAL<10,2> | DECIMAL<40,4> |
      | c++     | 3            | PARTITIONS 4     | DECIMAL<10,2> | DECIMAL<40,4> |

    @client_conformance_toolchain @client_probe_python
    Examples: CPython over the Python package
      | runtime | cluster_size | partition_clause | price_type    | notional_type |
      | python  | 1            |                  | DECIMAL<10,2> | DECIMAL<40,4> |
      | python  | 3            |                  | DECIMAL<10,2> | DECIMAL<40,4> |
      | python  | 1            | PARTITIONS 4     | DECIMAL<10,2> | DECIMAL<40,4> |
      | python  | 3            | PARTITIONS 4     | DECIMAL<10,2> | DECIMAL<40,4> |

    @client_conformance_toolchain @client_probe_java
    Examples: Java 21 over the JNI library
      | runtime | cluster_size | partition_clause | price_type    | notional_type |
      | java    | 1            |                  | DECIMAL<10,2> | DECIMAL<40,4> |
      | java    | 3            |                  | DECIMAL<10,2> | DECIMAL<40,4> |
      | java    | 1            | PARTITIONS 4     | DECIMAL<10,2> | DECIMAL<40,4> |
      | java    | 3            | PARTITIONS 4     | DECIMAL<10,2> | DECIMAL<40,4> |

    @client_conformance_toolchain @client_probe_ruby
    Examples: Ruby through the native gem
      | runtime | cluster_size | partition_clause | price_type    | notional_type |
      | ruby    | 1            |                  | DECIMAL<10,2> | DECIMAL<40,4> |
      | ruby    | 3            |                  | DECIMAL<10,2> | DECIMAL<40,4> |
      | ruby    | 1            | PARTITIONS 4     | DECIMAL<10,2> | DECIMAL<40,4> |
      | ruby    | 3            | PARTITIONS 4     | DECIMAL<10,2> | DECIMAL<40,4> |

    @client_conformance_toolchain @client_probe_go
    Examples: an independent Go client over native gRPC
      | runtime | cluster_size | partition_clause | price_type    | notional_type |
      | go      | 1            |                  | DECIMAL<10,2> | DECIMAL<40,4> |
      | go      | 3            |                  | DECIMAL<10,2> | DECIMAL<40,4> |
      | go      | 1            | PARTITIONS 4     | DECIMAL<10,2> | DECIMAL<40,4> |
      | go      | 3            | PARTITIONS 4     | DECIMAL<10,2> | DECIMAL<40,4> |

    @client_conformance_toolchain @client_probe_node
    Examples: an independent TypeScript client on Node.js over the binary WebSocket
      | runtime | cluster_size | partition_clause | price_type    | notional_type |
      | node    | 1            |                  | DECIMAL<10,2> | DECIMAL<40,4> |
      | node    | 3            |                  | DECIMAL<10,2> | DECIMAL<40,4> |
      | node    | 1            | PARTITIONS 4     | DECIMAL<10,2> | DECIMAL<40,4> |
      | node    | 3            | PARTITIONS 4     | DECIMAL<10,2> | DECIMAL<40,4> |

    @client_conformance_toolchain @client_probe_bun
    Examples: the same TypeScript client on Bun
      | runtime | cluster_size | partition_clause | price_type    | notional_type |
      | bun     | 1            |                  | DECIMAL<10,2> | DECIMAL<40,4> |
      | bun     | 3            |                  | DECIMAL<10,2> | DECIMAL<40,4> |
      | bun     | 1            | PARTITIONS 4     | DECIMAL<10,2> | DECIMAL<40,4> |
      | bun     | 3            | PARTITIONS 4     | DECIMAL<10,2> | DECIMAL<40,4> |

  Scenario Outline: A <runtime> C binding connects through two failed HTTPS endpoints and a live seed, and distinguishes session-local repeats from durable recovery
    Given client grpc transport is configured with mode "https"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event_row (id U32);
      CREATE RELAY events SCHEMA event_row UNPARAMETRIZED;
      START;
      """
    When the "<runtime>" client probe connects through a seed after its first gRPC address is unavailable
    Then within "120s" the client probe reports
      """
      CONNECTED seed
      EVENT wait=deadline
      ATTACH first=completed replay=failed
      SUBSCRIBE first=completed replay=failed
      DELETE first=completed replay=failed
      CHECKS ok
      PASS
      """

    Examples: the C ABI in process
      | runtime          | cluster_size |
      | c-abi-in-process | 1            |
      | c-abi-in-process | 3            |

    @client_conformance_toolchain @client_probe_c
    Examples: C over the shared Rust binding
      | runtime | cluster_size |
      | c       | 1            |
      | c       | 3            |

    @client_conformance_toolchain @client_probe_cpp
    Examples: C++ over the shared Rust binding
      | runtime | cluster_size |
      | c++     | 1            |
      | c++     | 3            |

  Scenario Outline: A <runtime> client reads the cause, message and typed wait of a restoration refused for now
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA watched_row (value STRING);
      CREATE RELAY watched SCHEMA watched_row UNPARAMETRIZED;
      START;
      """
    Then the current leader node is saved as placeholder "leader"
    Given the gRPC endpoint of node "{{leader}}" is forwarded from fixture address "127.0.0.1"
    When the "<runtime>" client probe subscribes for restoration through the forwarded gRPC endpoint of node "{{leader}}"
    When the TCP forwarder at "127.0.0.1" stops
    Then within "30s" the client probe prints "INTERRUPTED"
    When every node refuses the next subscription it is asked to open as unavailable
    And the TCP forwarder at "127.0.0.1" restarts
    Then within "120s" the client probe reports
      """
      SUBSCRIBED
      INTERRUPTED
      RESTORATION cause=unavailable message=the serving node could not open the subscription now wait=retry after=positive
      CHECKS ok
      PASS
      """

    Examples: the C ABI in process
      | runtime          | cluster_size |
      | c-abi-in-process | 1            |
      | c-abi-in-process | 3            |

    @client_conformance_toolchain @client_probe_c
    Examples: C over the shared Rust binding
      | runtime | cluster_size |
      | c       | 1            |
      | c       | 3            |

    @client_conformance_toolchain @client_probe_cpp
    Examples: C++ over the shared Rust binding
      | runtime | cluster_size |
      | c++     | 1            |
      | c++     | 3            |

    @client_conformance_toolchain @client_probe_java
    Examples: Java 21 over the JNI library
      | runtime | cluster_size |
      | java    | 1            |
      | java    | 3            |

  Scenario Outline: A <runtime> client reads why a subscription whose relay was dropped while it was disconnected ended
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA watched_row (value STRING);
      CREATE RELAY watched SCHEMA watched_row UNPARAMETRIZED;
      START;
      """
    Then the current leader node is saved as placeholder "leader"
    Given the gRPC endpoint of node "{{leader}}" is forwarded from fixture address "127.0.0.1"
    When the "<runtime>" client probe subscribes for restoration through the forwarded gRPC endpoint of node "{{leader}}"
    When the TCP forwarder at "127.0.0.1" stops
    Then within "30s" the client probe prints "INTERRUPTED"
    When these Plexus commands are executed on the leader node
      """
      DROP RELAY watched;
      """
    And the TCP forwarder at "127.0.0.1" restarts
    Then within "120s" the client probe reports
      """
      SUBSCRIBED
      INTERRUPTED
      ENDED reason=relay_removed
      CHECKS ok
      PASS
      """

    Examples: the C ABI in process
      | runtime          | cluster_size |
      | c-abi-in-process | 1            |
      | c-abi-in-process | 3            |

    @client_conformance_toolchain @client_probe_c
    Examples: C over the shared Rust binding
      | runtime | cluster_size |
      | c       | 1            |
      | c       | 3            |

    @client_conformance_toolchain @client_probe_cpp
    Examples: C++ over the shared Rust binding
      | runtime | cluster_size |
      | c++     | 1            |
      | c++     | 3            |

    @client_conformance_toolchain @client_probe_java
    Examples: Java 21 over the JNI library
      | runtime | cluster_size |
      | java    | 1            |
      | java    | 3            |

  Scenario Outline: A <runtime> client reads the running domain clock it attached to before its ticks and keeps its generations apart
    # Holding the clock authority's first progress proves which node owns it, and that every live
    # node has installed the started generation, because the authority emits only after that. The
    # probe enters on another node when the cluster has one, reads the clock the attach reported
    # through the binding before it uses a tick, then follows a STOP and START and the attachment
    # the binding restores after the scenario cuts its session, without a tick of one generation
    # following the state of another.
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "authority_domain"
    And the leader node is configured with these Plexus commands
      """
      CREATE PACED DOMAIN {{domain}} WITH PERIOD 100ms SKEW 10ms;
      """
    And the gRPC endpoint of node "<entry_node>" is forwarded from fixture address "127.0.0.1"
    And domain clock progress for domain "{{domain}}" on node "<clock_owner>" is paused before delivery
    When these Plexus commands are executed on the leader node
      """
      START AT '2030-01-01T00:00:00Z' TIME RATE 2.0;
      """
    Then domain clock progress for domain "{{domain}}" on node "<clock_owner>" reaches the delivery pause within the authority observation budget
    When domain clock progress for domain "{{domain}}" on node "<clock_owner>" resumes
    And the "<runtime>" client probe attaches to the domain clock through the forwarded gRPC endpoint of node "<entry_node>"
    Then within "120s" the client probe prints "TICK domain={{domain}} generation=1 boundary=origin+(id-1)*period"
    When these Plexus commands are executed on the leader node
      """
      STOP;
      """
    And these Plexus commands are executed on the leader node
      """
      START AT '2031-01-01T00:00:00Z' TIME RATE 4.0;
      """
    Then within "120s" the client probe prints "TICK domain={{domain}} generation=2 boundary=origin+(id-1)*period"
    When the TCP forwarder at "127.0.0.1" stops
    Then within "120s" the client probe prints "INTERRUPTED domain={{domain}}"
    When the TCP forwarder at "127.0.0.1" restarts
    Then within "180s" the client probe reports
      """
      ATTACHED completed
      CLOCK domain={{domain}} generation=1 state=paced period=100000000 skew=10000000 origin=1893456000000000000 rate=f64:4000000000000000
      PROJECTION domain={{domain}} generation=1 anchor=origin wait=50000000 window=origin..origin skew=admitted beyond=refused
      TICK domain={{domain}} generation=1 boundary=origin+(id-1)*period
      STATE domain={{domain}} generation=2 state=paced period=100000000 skew=10000000 origin=1924992000000000000 rate=f64:4010000000000000
      TICK domain={{domain}} generation=2 boundary=origin+(id-1)*period
      INTERRUPTED domain={{domain}}
      STATE domain={{domain}} generation=2 state=paced period=100000000 skew=10000000 origin=1924992000000000000 rate=f64:4010000000000000
      TICK domain={{domain}} generation=2 boundary=origin+(id-1)*period
      DETACHED completed
      CHECKS ok
      PASS
      """

    Examples: the C ABI in process
      | runtime          | cluster_size | clock_owner | entry_node |
      | c-abi-in-process | 1            | node-1      | node-1     |
      | c-abi-in-process | 3            | node-2      | node-1     |

    @client_conformance_toolchain @client_probe_c
    Examples: C over the shared Rust binding
      | runtime | cluster_size | clock_owner | entry_node |
      | c       | 1            | node-1      | node-1     |
      | c       | 3            | node-2      | node-1     |

    @client_conformance_toolchain @client_probe_cpp
    Examples: C++ over the shared Rust binding
      | runtime | cluster_size | clock_owner | entry_node |
      | c++     | 1            | node-1      | node-1     |
      | c++     | 3            | node-2      | node-1     |

    @client_conformance_toolchain @client_probe_python
    Examples: CPython over the Python package
      | runtime | cluster_size | clock_owner | entry_node |
      | python  | 1            | node-1      | node-1     |
      | python  | 3            | node-2      | node-1     |

    @client_conformance_toolchain @client_probe_java
    Examples: Java 21 over the JNI library
      | runtime | cluster_size | clock_owner | entry_node |
      | java    | 1            | node-1      | node-1     |
      | java    | 3            | node-2      | node-1     |

    @client_conformance_toolchain @client_probe_ruby
    Examples: Ruby through the native gem
      | runtime | cluster_size | clock_owner | entry_node |
      | ruby    | 1            | node-1      | node-1     |
      | ruby    | 3            | node-2      | node-1     |

  Scenario Outline: A <runtime> client publishes typed batches through a client ingestor and acknowledges their output through a client emitter
    # The probe builds each batch column by column through the binding, from buffers it overwrites
    # as soon as each call returns, and reads every delivered column in one call per list level.
    # A submission stays unresolved until the application acknowledges its output. The scenario
    # cuts the probe's session while it holds one delivery unacknowledged, so that delivery's
    # reference expires, its submission's outcome is unknown, and the restored consumer receives
    # the same batch again.
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA typed_in_row (
        id U32,
        tenant STRING,
        u8v U8,
        i8v I8,
        u16v U16,
        i16v I16,
        u32v U32,
        i32v I32,
        u64v U64,
        i64v I64,
        f32v F32,
        f64v F64,
        flag BOOL,
        text STRING OPTIONAL,
        raw BYTES OPTIONAL,
        at DATETIME,
        maybe I64 OPTIONAL,
        tags <tags_type>,
        grid <grid_type>,
        spans <spans_type> OPTIONAL,
        secret STRING SENSITIVE,
        wait DURATION,
        price DECIMAL< 10, 2 >,
        notional DECIMAL< 40, 4 > OPTIONAL
      );
      CREATE SCHEMA typed_out_row (
        id U32,
        tenant STRING,
        u8v U8,
        i8v I8,
        u16v U16,
        i16v I16,
        u32v U32,
        i32v I32,
        u64v U64,
        i64v I64,
        f32v F32,
        f64v F64,
        flag BOOL,
        text STRING OPTIONAL,
        raw BYTES OPTIONAL,
        at DATETIME,
        maybe I64 OPTIONAL,
        tags <tags_type>,
        grid <grid_type>,
        spans <spans_type> OPTIONAL,
        secret STRING SENSITIVE,
        wait DURATION,
        price DECIMAL< 10, 2 >,
        notional DECIMAL< 40, 4 > OPTIONAL,
        echo U32
      );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY typed_rows SCHEMA typed_in_row PARAMETRIZED BY by_tenant;
      CREATE CLIENT PRODUCER INGESTOR typed_in
        FROM SCHEMA typed_in_row
          MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO typed_rows
          INHERIT ALL
          PARAMETRIZED BY by_tenant SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE CLIENT CONSUMER EMITTER typed_out FROM typed_rows
        TO SCHEMA typed_out_row
          MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s
        INHERIT ALL EXCEPT secret
        SET secret = leak_sensitive(input.secret), echo = input.id
        BATCH MAX MESSAGES 16 MAX SIZE 1MiB
        FLUSH IMMEDIATE;
      START;
      """
    And the gRPC endpoint of node "node-1" is forwarded from fixture address "127.0.0.1"
    When the "<runtime>" client probe publishes to ingestor "typed_in" and consumes emitter "typed_out" through the forwarded gRPC endpoint of node "node-1"
    Then within "120s" the client probe prints "HOLDING"
    When the TCP forwarder at "127.0.0.1" stops
    Then within "120s" the client probe prints "WAITING restore"
    When the TCP forwarder at "127.0.0.1" restarts
    Then within "180s" the client probe reports
      """
      REFUSED producer schema mismatch
      REFUSED consumer schema mismatch
      CONSUMER generation=1 state=active window=sequential/1 ack_timeout=60000000000 credit=4/1048576 max=16/1048576
      OUTPUT FIELD id U32 required public
      OUTPUT FIELD tenant STRING required public
      OUTPUT FIELD u8v U8 required public
      OUTPUT FIELD i8v I8 required public
      OUTPUT FIELD u16v U16 required public
      OUTPUT FIELD i16v I16 required public
      OUTPUT FIELD u32v U32 required public
      OUTPUT FIELD i32v I32 required public
      OUTPUT FIELD u64v U64 required public
      OUTPUT FIELD i64v I64 required public
      OUTPUT FIELD f32v F32 required public
      OUTPUT FIELD f64v F64 required public
      OUTPUT FIELD flag BOOL required public
      OUTPUT FIELD text STRING nullable public
      OUTPUT FIELD raw BYTES nullable public
      OUTPUT FIELD at DATETIME required public
      OUTPUT FIELD maybe I64 nullable public
      OUTPUT FIELD tags <tags_type> required public
      OUTPUT FIELD grid <grid_type> required public
      OUTPUT FIELD spans <spans_type> nullable public
      OUTPUT FIELD secret STRING required sensitive
      OUTPUT FIELD wait DURATION required public
      OUTPUT FIELD price <price_type> required public
      OUTPUT FIELD notional <notional_type> nullable public
      OUTPUT FIELD echo U32 required public
      PRODUCER generation=1 state=active admission=open window=sequential/1 ack_timeout=60000000000 credit=2/1048576
      INPUT FIELD id U32 required public
      INPUT FIELD tenant STRING required public
      INPUT FIELD u8v U8 required public
      INPUT FIELD i8v I8 required public
      INPUT FIELD u16v U16 required public
      INPUT FIELD i16v I16 required public
      INPUT FIELD u32v U32 required public
      INPUT FIELD i32v I32 required public
      INPUT FIELD u64v U64 required public
      INPUT FIELD i64v I64 required public
      INPUT FIELD f32v F32 required public
      INPUT FIELD f64v F64 required public
      INPUT FIELD flag BOOL required public
      INPUT FIELD text STRING nullable public
      INPUT FIELD raw BYTES nullable public
      INPUT FIELD at DATETIME required public
      INPUT FIELD maybe I64 nullable public
      INPUT FIELD tags <tags_type> required public
      INPUT FIELD grid <grid_type> required public
      INPUT FIELD spans <spans_type> nullable public
      INPUT FIELD secret STRING required sensitive
      INPUT FIELD wait DURATION required public
      INPUT FIELD price <price_type> required public
      INPUT FIELD notional <notional_type> nullable public
      OPENED
      NEXT deadline
      NEXT cancelled
      SUBMIT invalid argument
      OUTCOME not_admitted invalid_batch schema_mismatch
      SUBMITTED first
      DELIVERY relay=typed_rows members=3 branch=32 identity=16 reference=16
      PENDING first unresolved
      ROW id=u32:1 tenant=str:61636d65 u8v=u8:255 i8v=i8:127 u16v=u16:65535 i16v=i16:32767 u32v=u32:4294967295 i32v=i32:2147483647 u64v=u64:18446744073709551615 i64v=i64:9223372036854775807 f32v=f32:7f7fffff f64v=f64:7fefffffffffffff flag=bool:true text=str:68c3a96c6c6f20e4b896e7958c20f09f9a80 raw=bytes:00fffe8000 at=datetime:9223372036854775807 maybe=null tags=[str:61,str:,str:68c3a96c6c6f] grid=[[i16:1,i16:-2],[i16:32767,i16:-32768]] spans=[[datetime:-9223372036854775808,datetime:9223372036854775807]] secret=str:7331 wait=duration:9223372036854775807 price=decimal:ffe30b54020000000000000000000000 notional=decimal:ffffffffff60f5b9abbfa45cc3f129631d000000000000000000000000000000 echo=u32:1
      ROW id=u32:2 tenant=str:61636d65 u8v=u8:0 i8v=i8:-128 u16v=u16:0 i16v=i16:-32768 u32v=u32:0 i32v=i32:-2147483648 u64v=u64:0 i64v=i64:-9223372036854775808 f32v=f32:80000000 f64v=f64:0000000000000001 flag=bool:false text=str:610062 raw=bytes: at=datetime:-9223372036854775808 maybe=i64:0 tags=[] grid=[[i16:0,i16:0],[i16:0,i16:0]] spans=null secret=str:7332 wait=duration:-9223372036854775808 price=decimal:011cf4abfdffffffffffffffffffffff notional=decimal:01000000009f0a4654405ba33c0ed69ce2ffffffffffffffffffffffffffffff echo=u32:2
      ROW id=u32:3 tenant=str:61636d65 u8v=u8:1 i8v=i8:-1 u16v=u16:1 i16v=i16:-1 u32v=u32:1 i32v=i32:-1 u64v=u64:9007199254740993 i64v=i64:-9007199254740993 f32v=f32:3fc00000 f64v=f64:3fb999999999999a flag=bool:true text=null raw=null at=datetime:1 maybe=i64:9007199254740992 tags=[str:78] grid=[[i16:-1,i16:1],[i16:2,i16:-2]] spans=[] secret=str:7333 wait=duration:1 price=decimal:cf070000000000000000000000000000 notional=null echo=u32:3
      RETRY confirmed
      REDELIVERED same identity new reference
      ACK stale_reference
      ACK confirmed
      OUTCOME completed
      SUBMITTED second
      ACK confirmed
      REJECT confirmed
      OUTCOME row_outcomes rows=2 1:rejected
      SUBMITTED third
      SUBMITTED fourth
      SUBMIT deadline
      ACK confirmed
      ACK confirmed
      OUTCOME completed
      OUTCOME completed
      SUBMITTED fifth
      ACK confirmed
      OUTCOME completed
      PRODUCER extra opened
      SUBMITTED held
      HOLDING
      NEXT interrupted
      ACK expired
      OUTCOME outcome_unknown session_lost
      CLOSED extra producer
      WAITING restore
      REDELIVERED held same identity
      ACK confirmed
      SUBMITTED sixth
      ACK confirmed
      OUTCOME completed
      STATE producer=active extra=closed consumer=active
      CLOSED completed
      CHECKS ok
      PASS
      """
    And within "30s" the leader node describes ingestor "typed_in" with
      """
      producers: 0
      outstanding batches: 0
      """
    And within "30s" the leader node describes emitter "typed_out" with
      """
      consumers: 0
      retained batches: 0
      """

    Examples: the C ABI in process
      | runtime          | cluster_size | tags_type   | grid_type        | spans_type              | price_type    | notional_type |
      | c-abi-in-process | 1            | VEC<STRING> | ARRAY<I16, 2, 2> | VEC<ARRAY<DATETIME, 2>> | DECIMAL<10,2> | DECIMAL<40,4> |
      | c-abi-in-process | 3            | VEC<STRING> | ARRAY<I16, 2, 2> | VEC<ARRAY<DATETIME, 2>> | DECIMAL<10,2> | DECIMAL<40,4> |

    @client_conformance_toolchain @client_probe_c
    Examples: C over the shared Rust binding
      | runtime | cluster_size | tags_type   | grid_type        | spans_type              | price_type    | notional_type |
      | c       | 1            | VEC<STRING> | ARRAY<I16, 2, 2> | VEC<ARRAY<DATETIME, 2>> | DECIMAL<10,2> | DECIMAL<40,4> |
      | c       | 3            | VEC<STRING> | ARRAY<I16, 2, 2> | VEC<ARRAY<DATETIME, 2>> | DECIMAL<10,2> | DECIMAL<40,4> |

    @client_conformance_toolchain @client_probe_cpp
    Examples: C++ over the shared Rust binding
      | runtime | cluster_size | tags_type   | grid_type        | spans_type              | price_type    | notional_type |
      | c++     | 1            | VEC<STRING> | ARRAY<I16, 2, 2> | VEC<ARRAY<DATETIME, 2>> | DECIMAL<10,2> | DECIMAL<40,4> |
      | c++     | 3            | VEC<STRING> | ARRAY<I16, 2, 2> | VEC<ARRAY<DATETIME, 2>> | DECIMAL<10,2> | DECIMAL<40,4> |

    @client_conformance_toolchain @client_probe_python
    Examples: CPython over the Python package
      | runtime | cluster_size | tags_type   | grid_type        | spans_type              | price_type    | notional_type |
      | python  | 1            | VEC<STRING> | ARRAY<I16, 2, 2> | VEC<ARRAY<DATETIME, 2>> | DECIMAL<10,2> | DECIMAL<40,4> |
      | python  | 3            | VEC<STRING> | ARRAY<I16, 2, 2> | VEC<ARRAY<DATETIME, 2>> | DECIMAL<10,2> | DECIMAL<40,4> |

    @client_conformance_toolchain @client_probe_java
    Examples: Java 21 over the JNI library
      | runtime | cluster_size | tags_type   | grid_type        | spans_type              | price_type    | notional_type |
      | java    | 1            | VEC<STRING> | ARRAY<I16, 2, 2> | VEC<ARRAY<DATETIME, 2>> | DECIMAL<10,2> | DECIMAL<40,4> |
      | java    | 3            | VEC<STRING> | ARRAY<I16, 2, 2> | VEC<ARRAY<DATETIME, 2>> | DECIMAL<10,2> | DECIMAL<40,4> |

    @client_conformance_toolchain @client_probe_ruby
    Examples: Ruby through the native gem
      | runtime | cluster_size | tags_type   | grid_type        | spans_type              | price_type    | notional_type |
      | ruby    | 1            | VEC<STRING> | ARRAY<I16, 2, 2> | VEC<ARRAY<DATETIME, 2>> | DECIMAL<10,2> | DECIMAL<40,4> |
      | ruby    | 3            | VEC<STRING> | ARRAY<I16, 2, 2> | VEC<ARRAY<DATETIME, 2>> | DECIMAL<10,2> | DECIMAL<40,4> |

  @client_wire_corpus
  Scenario Outline: A <runtime> client reads every frame of the conformance corpus the Rust encoder wrote
    When the "<runtime>" client probe decodes the conformance corpus
    Then within "60s" the client probe reports the conformance corpus

    @client_conformance_toolchain @client_probe_go
    Examples: an independent Go reader
      | runtime |
      | go      |

    @client_conformance_toolchain @client_probe_node
    Examples: an independent TypeScript reader on Node.js
      | runtime |
      | node    |

    @client_conformance_toolchain @client_probe_bun
    Examples: the same TypeScript reader on Bun
      | runtime |
      | bun     |
