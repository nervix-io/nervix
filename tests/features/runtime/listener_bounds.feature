Feature: Declared public listener bounds
  A node bounds the connections and input its listeners retain and reports refusals without
  stopping the listener or consuming the input as a record.

  Scenario Outline: Ordinary fragmented HTTP input within its bounds is admitted on <cluster_size> nodes
    Given node-1 starts with execution-data-memory-bytes = 5MiB
    And node-1 starts with endpoint-websocket-max-frame-bytes = 64KiB
    And node-1 starts with endpoint-websocket-max-message-bytes = 64KiB
    # Data holds two relay operations of 2.5 MiB each.
    And node-1 starts with execution-relay-encoded-bytes = 1MiB
    And node-1 starts with execution-relay-decoded-bytes = 1MiB
    And node-1 starts with execution-relay-scratch-bytes = 512KiB
    And node-1 starts with endpoint-http-max-request-body-bytes = 1MiB
    # Small read buffers keep the up-front read scratch, four read buffers, small beside Data.
    And node-1 starts with public-listener-http1-buffer-bytes = 8KiB
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (value STRING);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (value string);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge bounded-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT intake ON edge PATH '/ingest';
      CREATE HTTP ENDPOINT INGESTOR intake_ingestor FROM intake MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      START;
      """
    Then within "30s" node "node-1" eventually reports describe ingestor "intake_ingestor" as "ready: true"
    And node "node-1" admits an ordinary fragmented HTTP body for host "bounded-{{test_id}}.example.com"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: HTTP input arriving in small network pieces within its bounds is admitted on <cluster_size> nodes with <framing> framing
    Given node-1 starts with execution-data-memory-bytes = 5MiB
    And node-1 starts with endpoint-websocket-max-frame-bytes = 64KiB
    And node-1 starts with endpoint-websocket-max-message-bytes = 64KiB
    # Data holds two relay operations of 2.5 MiB each.
    And node-1 starts with execution-relay-encoded-bytes = 1MiB
    And node-1 starts with execution-relay-decoded-bytes = 1MiB
    And node-1 starts with execution-relay-scratch-bytes = 512KiB
    And node-1 starts with endpoint-http-max-request-body-bytes = 1MiB
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (value STRING);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (value string);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge bounded-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT intake ON edge PATH '/ingest';
      CREATE HTTP ENDPOINT INGESTOR intake_ingestor FROM intake MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      START;
      """
    Then within "30s" node "node-1" eventually reports describe ingestor "intake_ingestor" as "ready: true"
    And node "node-1" admits an HTTP body arriving in 512 byte pieces with <framing> framing for host "bounded-{{test_id}}.example.com"

    Examples:
      | cluster_size | framing |
      | 1            | chunked |
      | 3            | chunked |
      | 1            | length  |
      | 3            | length  |

  Scenario Outline: A half-open gRPC session is reaped by transport keepalive on <cluster_size> nodes
    Given node-1 starts with client-session-grpc-server-keepalive-ping-interval = 500ms
    And node-1 starts with client-session-grpc-server-keepalive-ping-timeout = 2s
    And a <cluster_size> node nervix cluster is started
    Then node "node-1" releases a gRPC session whose peer stops reading within "30s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Default HTTP framing bounds refuse an oversized chunked trailer on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (value STRING);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (value string);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge bounded-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT intake ON edge PATH '/ingest';
      CREATE HTTP ENDPOINT INGESTOR intake_ingestor FROM intake MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      START;
      """
    Then within "30s" node "node-1" eventually reports describe ingestor "intake_ingestor" as "ready: true"
    And node "node-1" refuses an oversized chunked trailer for host "bounded-{{test_id}}.example.com"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A public listener waits its declared pause after an accept failure on <cluster_size> nodes
    Given node-1 starts with listener-accept-retry-delay = 500ms
    And a <cluster_size> node nervix cluster is started
    Then the <listener> listener on node "node-1" waits at least "500ms" after an accept failure

    Examples:
      | cluster_size | listener      |
      | 1            | http          |
      | 3            | http          |
      | 1            | console       |
      | 3            | console       |
      | 1            | observability |
      | 3            | observability |

  Scenario Outline: Slow HTTP headers end at the declared timeout on <cluster_size> nodes
    Given node-1 starts with public-listener-http1-request-head-timeout = 500ms
    And node-1 starts with public-listener-io-idle-timeout = 10s
    And a <cluster_size> node nervix cluster is started
    Then the <listener> listener on node "node-1" refuses unfinished headers after "500ms"

    Examples:
      | cluster_size | listener      |
      | 1            | http          |
      | 3            | http          |
      | 1            | console       |
      | 3            | console       |
      | 1            | observability |
      | 3            | observability |

  Scenario Outline: HTTP connections beyond the declared capacity are refused and capacity returns on <cluster_size> nodes
    Given node-1 starts with public-listener-max-connections = 2
    And node-1 starts with public-listener-io-idle-timeout = 120s
    And a <cluster_size> node nervix cluster is started
    Then the <listener> listener on node "node-1" admits two connections and refuses a third with status 503

    Examples:
      | cluster_size | listener      |
      | 1            | console       |
      | 3            | console       |
      | 1            | observability |
      | 3            | observability |

  Scenario Outline: Default HTTP body admission refuses input above its byte bound on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (value STRING);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (value string);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge bounded-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT intake ON edge PATH '/ingest';
      CREATE HTTP ENDPOINT INGESTOR intake_ingestor FROM intake MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      START;
      """
    Then within "30s" node "node-1" eventually reports describe ingestor "intake_ingestor" as "ready: true"
    And node "node-1" refuses a 33554433 byte HTTP payload for host "bounded-{{test_id}}.example.com" with status 413 using length framing

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Unacceptable HTTP bodies are refused before decode on <cluster_size> nodes
    Given node-1 starts with endpoint-http-max-request-body-bytes = 1KiB
    And node-1 starts with endpoint-http-request-body-timeout = 500ms
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (value STRING);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (value string);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge bounded-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT intake ON edge PATH '/ingest';
      CREATE HTTP ENDPOINT INGESTOR intake_ingestor FROM intake MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION received_bodies TO events;
      START;
      """
    Then within "30s" node "node-1" eventually reports describe ingestor "intake_ingestor" as "ready: true"
    And node "node-1" refuses a 2048 byte HTTP payload for host "bounded-{{test_id}}.example.com" with status <status> using <framing> framing
    When http payload is posted to host "bounded-{{test_id}}.example.com" path "/ingest"
      """
      {"value":"still serving"}
      """
    Then the relay subscription receives a payload
      """
      {"value":"still serving"}
      """

    Examples:
      | cluster_size | framing | status |
      | 1            | length  | 413    |
      | 3            | length  | 413    |
      | 1            | chunked | 413    |
      | 3            | chunked | 413    |
      | 1            | stalled | 408    |
      | 3            | stalled | 408    |

  Scenario Outline: An idle public connection ends at its declared deadline on <cluster_size> nodes
    Given node-1 starts with public-listener-io-idle-timeout = 500ms
    And a <cluster_size> node nervix cluster is started
    Then the <listener> listener on node "node-1" closes an idle connection after "500ms"

    Examples:
      | cluster_size | listener      |
      | 1            | http          |
      | 3            | http          |
      | 1            | console       |
      | 3            | console       |
      | 1            | observability |
      | 3            | observability |

  # The idle deadline ends a connection whose client stopped talking, never a request whose answer
  # the endpoint still owes: that wait ends at ACK TIMEOUT, the client's disconnect or the intake's
  # end. The held request's node runs no client session through the hold, which its idle deadline
  # would end.
  @endpoint_ack
  Scenario Outline: An acknowledged HTTP request held past the idle deadline still gets its answer on <cluster_size> nodes
    Given node-1 starts with public-listener-io-idle-timeout = 2s
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( tenant STRING, value I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, value integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY releases SCHEMA event PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY released SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge idle-ack-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT intake ON edge PATH '/events';
      CREATE HTTP ENDPOINT release_intake ON edge PATH '/release';
      CREATE HTTP ENDPOINT INGESTOR acknowledged
        FROM intake MODE ACK MAX 1 ACK TIMEOUT 30s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR release_ingestor
        FROM release_intake MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO releases INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE JUNCTION release_gate FROM events PARAMETRIZED BY by_tenant
        USING MATERIALIZED STATE releases REQUIRED WAIT
        TO released INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    Then within "30s" node "node-1" eventually reports describe ingestor "acknowledged" as "ready: true"
    When endpoint request "held" is posted on node "node-1" host "idle-ack-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"held","value":42}
      """
    And physical time passes for "5s"
    And http payload is posted to node "node-1" with host "idle-ack-{{test_id}}.example.com" path "/release"
      """
      {"tenant":"held","value":0}
      """
    Then endpoint request "held" answers HTTP 200 with "completed" cause "none"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # The node also serves the background alteration and the subscription; keepalive pings carry
  # their connections through the hold.
  Scenario Outline: An HTTP request buffered past the idle deadline is answered when its ingestor resumes on <cluster_size> nodes
    Given <intake_node> starts with public-listener-io-idle-timeout = 5s
    And <intake_node> starts with client-session-grpc-server-keepalive-ping-interval = 500ms
    And entity gate deadline is configured as "60s"
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( value I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( value integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE WIRE JSON CODEC next_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge idle-resume-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT intake ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR incoming FROM intake MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND AFTER RESUME DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION event_subscription TO events;
      START;
      """
    And the entity gate for domain "{{domain}}" pauses after engagement
    When these Plexus commands begin executing in the background
      """
      ALTER HTTP ENDPOINT INGESTOR incoming SET DECODE USING next_codec;
      """
    Then the entity gate pause for domain "{{domain}}" is reached
    When endpoint request "buffered" is posted on node "<intake_node>" host "idle-resume-{{test_id}}.example.com" path "/events"
      """
      {"value":41}
      """
    Then within "5s" node "<intake_node>" eventually reports describe ingestor "incoming" as "nervix_ingestor_quiesce_buffered_records: 1"
    When physical time passes for "8s"
    And the entity gate pause for domain "{{domain}}" is released
    Then the background Plexus execution succeeds
    And endpoint request "buffered" answers HTTP 202
    And the relay subscription receives a payload
      """
      {"value":41}
      """

    Examples:
      | cluster_size | intake_node |
      | 1            | node-1      |
      | 3            | node-2      |

  # A WebSocket client is not idle while the endpoint still has to take or answer the frame it sent.
  # One frame is sent during a pause and answered after it. The other is sent after the pause and
  # waits for its ingestor's next copy. Each waits longer than the idle deadline.
  @websocket_endpoint_held_past_idle
  Scenario Outline: A WebSocket frame held past the idle deadline is taken and answered on <cluster_size> nodes
    Given <intake_node> starts with public-listener-io-idle-timeout = 5s
    And <intake_node> starts with client-session-grpc-server-keepalive-ping-interval = 500ms
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge idle-frame-{{test_id}}.example.com;
      CREATE SIGNALING PROTOCOL greeting FORMAT JSON
        ON CONNECT ACCEPT DATA SEND JAQ '{"ready":true}' WAIT JAQ '.ready == true' TIMEOUT 2m;
      CREATE WEBSOCKETS ENDPOINT answered ON edge PATH '/answered' WITH SIGNALING PROTOCOL greeting;
      CREATE WEBSOCKETS ENDPOINT INGESTOR answered_source FROM answered MODE ACK MAX 8 ACK TIMEOUT 2m
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND AFTER RESUME DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WEBSOCKETS ENDPOINT streamed ON edge PATH '/streamed';
      CREATE WEBSOCKETS ENDPOINT INGESTOR streamed_source FROM streamed MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION observed TO events;
      START;
      """
    When the teardown of domain "{{domain}}" on node "<intake_node>" holds
    And the ingestor start of domain "{{domain}}" on node "<intake_node>" holds
    And these Plexus commands begin executing in the background
      """
      ALTER PARAMETRIZER by_tenant SET MAX BRANCHES 2048;
      """
    Then the teardown of domain "{{domain}}" on node "<intake_node>" reaches its hold
    When endpoint websocket "answered" is opened on node "<intake_node>" host "idle-frame-{{test_id}}.example.com" path "/answered"
    Then endpoint websocket "answered" receives a JSON frame
      """
      {"ready":true}
      """
    When a payload is sent on endpoint websocket "answered"
      """
      {"ready":true}
      """
    And a payload is sent on endpoint websocket "answered"
      """
      {"tenant":"eta","seq":1}
      """
    And physical time passes for "8s"
    And the teardown of domain "{{domain}}" on node "<intake_node>" leaves its hold
    # The pause has ended on the intake node, and no ingestor's next copy has started there.
    Then the ingestor start of domain "{{domain}}" on node "<intake_node>" reaches its hold
    When endpoint websocket "streamed" is opened on node "<intake_node>" host "idle-frame-{{test_id}}.example.com" path "/streamed"
    And a payload is sent on endpoint websocket "streamed"
      """
      {"tenant":"acme","seq":1}
      """
    And physical time passes for "8s"
    And the ingestor start of domain "{{domain}}" on node "<intake_node>" leaves its hold
    Then endpoint websocket "answered" acknowledges with "completed" cause "none"
    And endpoint websocket "streamed" answers a ping within "30s"
    And within "90s" the background Plexus execution reaches a successful outcome
    And within "60s" the relay subscription receives the "seq" values of each "tenant" exactly once in order
      """
      eta: 1
      acme: 1
      """
    And the relay subscription does not receive a payload within "2s"

    Examples:
      | cluster_size | intake_node |
      | 1            | node-1      |
      | 3            | node-2      |

  Scenario Outline: A stalled console TLS handshake ends at its declared deadline on <cluster_size> nodes
    Given the web console listener is configured for HTTPS
    And node-1 starts with public-listener-tls-handshake-timeout = 500ms
    And a <cluster_size> node nervix cluster is started
    Then node "node-1" closes an unfinished console TLS handshake after "500ms"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Header input beyond the declared byte bound is refused on <cluster_size> nodes
    Given node-1 starts with public-listener-http1-max-header-bytes = 16KiB
    And a <cluster_size> node nervix cluster is started
    Then the <listener> listener on node "node-1" refuses 32768 header bytes with status 431

    Examples:
      | cluster_size | listener      |
      | 1            | http          |
      | 3            | http          |
      | 1            | console       |
      | 3            | console       |
      | 1            | observability |
      | 3            | observability |

  Scenario Outline: Header lines beyond the declared count are refused on <cluster_size> nodes
    Given node-1 starts with public-listener-http1-max-headers = 8
    And a <cluster_size> node nervix cluster is started
    Then the <listener> listener on node "node-1" admits a request head with 8 headers
    And the <listener> listener on node "node-1" refuses a request head with 9 headers with status 431

    Examples:
      | cluster_size | listener      |
      | 1            | http          |
      | 3            | http          |
      | 1            | console       |
      | 3            | console       |
      | 1            | observability |
      | 3            | observability |

  Scenario Outline: The default header count admits 100 header lines on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    Then the http listener on node "node-1" admits a request head with 100 headers
    And the http listener on node "node-1" refuses a request head with 101 headers with status 431

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A gRPC client sends no more than the declared <window> window ahead on <cluster_size> nodes
    # A new connection's window starts at RFC 9113's 65,535 bytes, and the listener raises it at
    # once only when that adds at least half of it, so the connection example declares 160 KiB.
    Given node-1 starts with <setting> = <declared>
    And a <cluster_size> node nervix cluster is started
    Then a gRPC client of node "node-1" may send <granted> bytes ahead on a new stream

    Examples:
      | cluster_size | window     | setting                                                    | declared | granted |
      | 1            | stream     | client-session-grpc-server-stream-receive-window-bytes     | 96KiB    | 98304   |
      | 3            | stream     | client-session-grpc-server-stream-receive-window-bytes     | 96KiB    | 98304   |
      | 1            | connection | client-session-grpc-server-connection-receive-window-bytes | 160KiB   | 163840  |
      | 3            | connection | client-session-grpc-server-connection-receive-window-bytes | 160KiB   | 163840  |

  Scenario Outline: A stalled gRPC TLS handshake ends at its declared deadline on <cluster_size> nodes
    Given client grpc transport is configured with mode "https"
    And node-1 starts with public-listener-tls-handshake-timeout = 500ms
    And a <cluster_size> node nervix cluster is started
    Then node "node-1" closes an unfinished gRPC TLS handshake after "500ms"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A node publishes its resolved listener bounds through consensus on <cluster_size> nodes
    Given node-1 starts with public-listener-max-connections = 17
    And node-1 starts with public-listener-http1-request-head-timeout = 2s
    And node-1 starts with listener-accept-retry-delay = 500ms
    And node-1 starts with public-listener-http1-max-headers = 64
    And node-1 starts with endpoint-http-max-request-body-bytes = 1MiB
    And node-1 starts with endpoint-http-request-body-copy-unit-bytes = 32KiB
    And node-1 starts with public-listener-http1-refusal-drain-timeout = 750ms
    And node-1 starts with public-listener-websocket-write-buffer-bytes = 64KiB
    And node-1 starts with client-session-grpc-server-max-handlers-per-connection = 7
    And node-1 starts with client-session-grpc-server-max-streams-per-connection = 9
    And node-1 starts with client-session-grpc-server-stream-receive-window-bytes = 2MiB
    And node-1 starts with client-session-grpc-server-connection-receive-window-bytes = 4MiB
    And node-1 starts with client-session-grpc-server-stream-send-buffer-bytes = 256KiB
    And node-1 starts with client-session-grpc-server-max-pending-reset-streams = 30
    And node-1 starts with client-session-grpc-server-max-error-reset-streams = 512
    And node-1 starts with client-session-grpc-server-remembered-reset-streams = 64
    And node-1 starts with client-session-grpc-server-reset-stream-duration = 2s
    And node-1 starts with client-session-grpc-server-data-frame-budget-permille = 250
    And node-1 starts with client-session-grpc-server-max-empty-data-frames = 7
    And a <cluster_size> node nervix cluster is started
    Then node "node-<cluster_size>" eventually describes committed capabilities for node "node-1"
    When these Plexus commands are executed through the client on node "node-<cluster_size>"
      """
      DESCRIBE CLUSTER;
      """
    Then the last command output contains
      """
      max_connections: 17
      """
    And the last command output contains
      """
      header_timeout: 2s
      """
    And the last command output contains
      """
      accept_retry_delay: 500ms
      """
    And the last command output contains
      """
      http_body_bytes: 1048576
      """
    And the last command output contains
      """
      http_body_copy_bytes: 32768
      """
    And the last command output contains
      """
      http_refusal_drain_timeout: 750ms
      """
    And the last command output contains
      """
      grpc_concurrency: 7
      """
    And the last command output contains
      """
      grpc_max_streams: 9
      """
    And the last command output contains
      """
      max_headers: 64
      """
    And the last command output contains
      """
      websocket_write_buffer_bytes: 65536
      """
    And the last command output contains
      """
      grpc_stream_window_bytes: 2097152
      """
    And the last command output contains
      """
      grpc_connection_window_bytes: 4194304
      """
    And the last command output contains
      """
      grpc_send_buffer_bytes: 262144
      """
    And the last command output contains
      """
      grpc_max_pending_reset_streams: 30
      """
    And the last command output contains
      """
      grpc_max_error_reset_streams: 512
      """
    And the last command output contains
      """
      grpc_remembered_reset_streams: 64
      """
    And the last command output contains
      """
      grpc_reset_stream_duration: 2s
      """
    And the last command output contains
      """
      grpc_data_frame_budget_permille: 250
      """
    And the last command output contains
      """
      grpc_max_empty_data_frames: 7
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A streamed HTTP body waits for room another request holds and completes once it frees on <cluster_size> nodes
    Given node-1 starts with execution-data-memory-bytes = 5MiB
    And node-1 starts with endpoint-websocket-max-frame-bytes = 64KiB
    And node-1 starts with endpoint-websocket-max-message-bytes = 64KiB
    # Data holds two relay operations of 2.5 MiB each.
    And node-1 starts with execution-relay-encoded-bytes = 1MiB
    And node-1 starts with execution-relay-decoded-bytes = 1MiB
    And node-1 starts with execution-relay-scratch-bytes = 512KiB
    And node-1 starts with endpoint-http-max-request-body-bytes = 1MiB
    And node-1 starts with endpoint-http-request-body-timeout = 120s
    And node-1 starts with public-listener-io-idle-timeout = 120s
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (value STRING);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (value string);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge bounded-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT intake ON edge PATH '/ingest';
      CREATE HTTP ENDPOINT INGESTOR intake_ingestor FROM intake MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION received_bodies TO events;
      START;
      """
    Then within "30s" node "node-1" eventually reports describe ingestor "intake_ingestor" as "ready: true"
    And node "node-1" observability metric "nervix_data_limit_bytes" with labels eventually equals 5242880
      """
      nervix_data_limit_bytes
      """
    And node "node-1" holds back a streamed HTTP body for host "bounded-{{test_id}}.example.com" until other input frees room
    When http payload is posted to node "node-1" with host "bounded-{{test_id}}.example.com" path "/ingest"
      """
      {"value":"after-capacity-wait"}
      """
    Then the relay subscription receives a payload
      """
      "value":"after-capacity-wait"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @listener_data_admission
  Scenario Outline: Time waiting for Data does not expire an HTTP body on <cluster_size> nodes
    Given node-1 starts with endpoint-http-request-body-timeout = 1s
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (value STRING);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (value string);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge bounded-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT intake ON edge PATH '/ingest';
      CREATE HTTP ENDPOINT INGESTOR intake_ingestor FROM intake MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION received_events TO events;
      START;
      """
    Then within "30s" node "node-1" eventually reports describe ingestor "intake_ingestor" as "ready: true"
    When node "node-1" fills its Data
    And endpoint request "waiting" is posted on node "node-1" host "bounded-{{test_id}}.example.com" path "/ingest"
      """
      {"value":"after-memory-wait"}
      """
    Then within "5s" node "node-1" observability metric "nervix_data_requests_waiting" with labels eventually reaches at least 1
      """
      kind="source"
      """
    And endpoint request "waiting" has not answered within "2s"
    When node "node-1" releases the room it filled
    Then endpoint request "waiting" answers HTTP 202
    And within "15s" the relay subscription receives a payload
      """
      "value":"after-memory-wait"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @listener_data_admission @websocket_data_admission
  Scenario Outline: A full node waits before reading WebSocket fragments on <cluster_size> nodes in <mode> mode
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (value STRING);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (value string);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge bounded-{{test_id}}.example.com;
      CREATE SIGNALING PROTOCOL ready_frames FORMAT JSON
        ON CONNECT SEND JAQ '{"ready":true}' WAIT JAQ '.ready == true' TIMEOUT 30s;
      CREATE WEBSOCKETS ENDPOINT intake ON edge PATH '/ws' WITH SIGNALING PROTOCOL ready_frames;
      CREATE WEBSOCKETS ENDPOINT INGESTOR intake_ingestor FROM intake <mode>
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION received_events TO events;
      START;
      """
    Then within "30s" node "node-1" eventually reports describe ingestor "intake_ingestor" as "ready: true"
    When endpoint websocket "first" is opened on node "node-1" host "bounded-{{test_id}}.example.com" path "/ws"
    And endpoint websocket "second" is opened on node "node-1" host "bounded-{{test_id}}.example.com" path "/ws"
    And endpoint websocket "third" is opened on node "node-1" host "bounded-{{test_id}}.example.com" path "/ws"
    And endpoint websocket "fourth" is opened on node "node-1" host "bounded-{{test_id}}.example.com" path "/ws"
    Then endpoint websocket "first" receives a JSON frame
      """
      {"ready":true}
      """
    And endpoint websocket "second" receives a JSON frame
      """
      {"ready":true}
      """
    And endpoint websocket "third" receives a JSON frame
      """
      {"ready":true}
      """
    And endpoint websocket "fourth" receives a JSON frame
      """
      {"ready":true}
      """
    When a payload is sent on endpoint websocket "first"
      """
      {"ready":true}
      """
    And a payload is sent on endpoint websocket "second"
      """
      {"ready":true}
      """
    And a payload is sent on endpoint websocket "third"
      """
      {"ready":true}
      """
    And a payload is sent on endpoint websocket "fourth"
      """
      {"ready":true}
      """
    Then endpoint websocket "first" answers a ping within "5s"
    And endpoint websocket "second" answers a ping within "5s"
    And endpoint websocket "third" answers a ping within "5s"
    And endpoint websocket "fourth" answers a ping within "5s"
    When node "node-1" fills its Data
    And endpoint websocket "first" sends the first text fragment with 32768 padding bytes
      """
      {"value":"first-message"
      """
    And endpoint websocket "second" sends the first text fragment with 32768 padding bytes
      """
      {"value":"second-message"
      """
    And endpoint websocket "third" sends the first text fragment with 32768 padding bytes
      """
      {"value":"third-message"
      """
    And endpoint websocket "fourth" sends the first text fragment with 32768 padding bytes
      """
      {"value":"fourth-message"
      """
    Then within "10s" node "node-1" observability metric "nervix_data_requests_waiting" with labels eventually reaches at least 4
      """
      kind="source"
      """
    When endpoint websocket "first" sends the final text fragment with 32768 padding bytes
      """
      }
      """
    And endpoint websocket "second" sends the final text fragment with 32768 padding bytes
      """
      }
      """
    And endpoint websocket "third" sends the final text fragment with 32768 padding bytes
      """
      }
      """
    And endpoint websocket "fourth" sends the final text fragment with 32768 padding bytes
      """
      }
      """
    Then the relay subscription does not receive a payload within "1s"
    When node "node-1" releases the room it filled
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "value":"first-message"
      "value":"second-message"
      "value":"third-message"
      "value":"fourth-message"
      """
    And the relay subscription does not receive a payload within "1s"
    And endpoint websocket "first" <reply>
    And endpoint websocket "second" <reply>
    And endpoint websocket "third" <reply>
    And endpoint websocket "fourth" <reply>
    And within "10s" node "node-1" observability metric "nervix_data_requests_waiting" with labels eventually equals 0
      """
      kind="source"
      """

    Examples:
      | cluster_size | mode                          | reply                                      |
      | 1            | MODE NO ACK                   | answers a ping within "10s"                |
      | 3            | MODE NO ACK                   | answers a ping within "10s"                |
      | 1            | MODE ACK MAX 8 ACK TIMEOUT 5m | acknowledges with "completed" cause "none" |
      | 3            | MODE ACK MAX 8 ACK TIMEOUT 5m | acknowledges with "completed" cause "none" |

  Scenario Outline: A WebSocket endpoint closes only the session that exceeds its <limit> bound on <cluster_size> nodes
    Given node-1 starts with endpoint-websocket-max-frame-bytes = 16B
    And node-1 starts with endpoint-websocket-max-message-bytes = 32B
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (value STRING);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (value string);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge bounded-{{test_id}}.example.com;
      CREATE WEBSOCKETS ENDPOINT intake ON edge PATH '/ws';
      CREATE WEBSOCKETS ENDPOINT INGESTOR intake_ingestor FROM intake MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION received_events TO events;
      START;
      """
    Then within "30s" node "node-1" eventually reports describe ingestor "intake_ingestor" as "ready: true"
    When an endpoint websocket is opened on node "node-1" host "bounded-{{test_id}}.example.com" path "/ws"
    Then a second WebSocket on host "bounded-{{test_id}}.example.com" path "/ws" closes without a Close frame for an oversized <limit>
    When a payload is sent on the endpoint websocket
      """
      {"value":"ok"}
      """
    Then the relay subscription receives a payload
      """
      {"value":"ok"}
      """

    Examples:
      | cluster_size | limit   |
      | 1            | frame   |
      | 3            | frame   |
      | 1            | message |
      | 3            | message |

  Scenario Outline: A WebSocket upgrade keeps the listener idle deadline on <cluster_size> nodes
    Given node-1 starts with public-listener-io-idle-timeout = 2s
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (value STRING);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (value string);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge bounded-{{test_id}}.example.com;
      CREATE WEBSOCKETS ENDPOINT intake ON edge PATH '/ws';
      CREATE WEBSOCKETS ENDPOINT INGESTOR intake_ingestor FROM intake MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      START;
      """
    Then within "30s" node "node-1" eventually reports describe ingestor "intake_ingestor" as "ready: true"
    And a WebSocket on host "bounded-{{test_id}}.example.com" path "/ws" closes without a Close frame after "2s" of silence

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
