Feature: Bounded execution and transient memory

  @saturated_execution @deloxide_stress
  Scenario Outline: Saturated data-path and control execution leave management work responsive
    Given a <cluster_size> node nervix cluster is started
    And client "management" is connected to node "<node_id>"
    When data-path execution is saturated on every node
    And control execution is saturated on every node
    Then node "<node_id>" observability path "/readyz" eventually responds with 200 and "ready"
    And within "10s" client "management" completes these Plexus statements
      """
      CREATE DOMAIN {{domain}};
      CREATE DOMAIN {{domain}}_first;
      CREATE DOMAIN {{domain}}_second;
      CREATE DOMAIN {{domain}}_third;
      CREATE DOMAIN {{domain}}_fourth;
      CREATE DOMAIN {{domain}}_fifth;
      """
    And the last command output contains
      """
      created domain '{{domain}}_fifth'
      """
    And within "10s" client "management" completes these Plexus statements
      """
      LIST DOMAINS;
      """
    And the last command output contains
      """
      {{domain}}_fifth
      """
    And node "<node_id>" eventually observes a stable leader

    Examples:
      | cluster_size | node_id |
      | 1            | node-1  |

    @slots_12
    Examples:
      | cluster_size | node_id |
      | 3            | node-2  |

  Scenario Outline: Credentials a node cannot verify now wait for a password permit and connect once one frees
    Given a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE USER busy_user WITH PASSWORD 'busy-sign-in-password';
      """
    And credential verification on the leader node is saturated
    And the client begins connecting to the saturated node as user "busy_user" with password "busy-sign-in-password"
    Then the pending client connection has not completed within "2s"
    When the saturated credential verification is released
    Then the pending client connection completes
    And the last command output contains
      """
      raft.current_leader:
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # Operator code that never returns keeps the data-path permit it took. Password work has a
  # semaphore of its own, so a user still logs in while every data-path permit is held.
  @login_beside_held_data_path
  Scenario Outline: A login succeeds while work that never returns holds every data-path permit on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE USER steady_user WITH PASSWORD 'steady-password';
      """
    And data-path execution is saturated on every node
    And the client connects to the leader node as user "steady_user" with password "steady-password"
    Then the last command output contains
      """
      raft.current_leader:
      """
    When data-path execution is released on every node

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # Operator code the node cannot bound, such as a UDF, runs behind the data-path semaphore, which
  # has one place for each CPU, so a graph of slow operator code can use the whole machine. Each
  # tenant's branch submits its own call of the slow UDF, so ten branches ask for ten places at
  # once and eight of them hold one together on an eight-CPU node.
  @operator_code_runs_one_job_per_cpu @slots_8
  Scenario Outline: Slow operator code on an eight-CPU node runs one job for each CPU at once on <cluster_size> nodes
    Given node-1 starts with node-cpu-count = 8
    And node-2 starts with node-cpu-count = 8
    And node-3 starts with node-cpu-count = 8
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE UDF spin WITH ROTO_0_13 ARGS (value I64) RETURNS I64
        CODE $roto$
          fn spin(value: I64Column) -> I64Column {
              let count = 0;
              while count < 1500000000 {
                  count = count + 1;
              }
              value.add_s(count - 1500000000)
          }
        $roto$;
      CREATE SCHEMA job ( tenant STRING, seq I64 );
      CREATE JAQ JSON CODEC job_codec TO SCHEMA job WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY jobs SCHEMA job PARAMETRIZED BY by_tenant;
      CREATE RELAY done SCHEMA job PARAMETRIZED BY by_tenant;
      CREATE VHOST edge spin-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/jobs';
      CREATE HTTP ENDPOINT INGESTOR job_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING job_codec
        TO jobs INHERIT ALL PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE JUNCTION spin_jobs FROM jobs PARAMETRIZED BY by_tenant
        TO done SET tenant = input.tenant, seq = udf::spin(input.seq)
        FLUSH IMMEDIATE;
      CREATE PLACEMENT one_node DOMAIN WIDE REQUIRE NODES WHERE node.name = 'node-1';
      CREATE SUBSCRIPTION done_subscription TO done;
      START;
      """
    When http payload is posted to node "node-1" with host "spin-{{test_id}}.example.com" path "/jobs"
      """
      [{"tenant":"a","seq":1},{"tenant":"b","seq":2},{"tenant":"c","seq":3},{"tenant":"d","seq":4},{"tenant":"e","seq":5},{"tenant":"f","seq":6},{"tenant":"g","seq":7},{"tenant":"h","seq":8},{"tenant":"i","seq":9},{"tenant":"j","seq":10}]
      """
    Then within "60s" node "node-1" runs 8 operator-code jobs at once
    And within "120s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"a"} | "tenant":"a" | "seq":1
      key={"tenant":"b"} | "tenant":"b" | "seq":2
      key={"tenant":"c"} | "tenant":"c" | "seq":3
      key={"tenant":"d"} | "tenant":"d" | "seq":4
      key={"tenant":"e"} | "tenant":"e" | "seq":5
      key={"tenant":"f"} | "tenant":"f" | "seq":6
      key={"tenant":"g"} | "tenant":"g" | "seq":7
      key={"tenant":"h"} | "tenant":"h" | "seq":8
      key={"tenant":"i"} | "tenant":"i" | "seq":9
      key={"tenant":"j"} | "tenant":"j" | "seq":10
      """
    And the relay subscription does not receive a payload within "2s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # Operator code that keeps every CPU of the node busy takes every data-path permit, and nothing
  # else waits behind it: consensus keeps its leader, management statements complete, a statement that
  # compiles takes the control permit at once, and every record of the two interleaved branches is
  # delivered exactly once.
  @operator_code_uses_every_cpu_beside_control_work @slots_8
  Scenario Outline: A graph that uses every CPU of an eight-CPU node leaves consensus, statements and compiles responsive on <cluster_size> nodes
    Given node-1 starts with node-cpu-count = 8
    And node-2 starts with node-cpu-count = 8
    And node-3 starts with node-cpu-count = 8
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE UDF spin WITH ROTO_0_13 ARGS (value I64) RETURNS I64
        CODE $roto$
          fn spin(value: I64Column) -> I64Column {
              let count = 0;
              while count < 1500000000 {
                  count = count + 1;
              }
              value.add_s(count - 1500000000)
          }
        $roto$;
      CREATE SCHEMA job ( tenant STRING, seq I64 );
      CREATE JAQ JSON CODEC job_codec TO SCHEMA job WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY jobs SCHEMA job PARAMETRIZED BY by_tenant;
      CREATE RELAY done SCHEMA job PARAMETRIZED BY by_tenant;
      CREATE VHOST edge busy-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/jobs';
      CREATE HTTP ENDPOINT INGESTOR job_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING job_codec
        TO jobs INHERIT ALL PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE JUNCTION spin_jobs FROM jobs PARAMETRIZED BY by_tenant
        TO done SET tenant = input.tenant, seq = udf::spin(input.seq)
        FLUSH IMMEDIATE;
      CREATE PLACEMENT one_node DOMAIN WIDE REQUIRE NODES WHERE node.name = 'node-1';
      CREATE SUBSCRIPTION done_subscription TO done;
      START;
      """
    Then the current leader node is saved as placeholder "leader_before"
    Given client "management" is connected to node "node-1"
    When http payload is posted to node "node-1" with host "busy-{{test_id}}.example.com" path "/jobs"
      """
      [{"tenant":"alpha","seq":1},{"tenant":"beta","seq":2},{"tenant":"c","seq":3},{"tenant":"d","seq":4},{"tenant":"e","seq":5},{"tenant":"f","seq":6},{"tenant":"g","seq":7},{"tenant":"h","seq":8},{"tenant":"i","seq":9},{"tenant":"j","seq":10}]
      """
    Then within "60s" node "node-1" runs 8 operator-code jobs at once
    When http payload is posted to node "node-1" with host "busy-{{test_id}}.example.com" path "/jobs"
      """
      [{"tenant":"beta","seq":12},{"tenant":"alpha","seq":11},{"tenant":"beta","seq":14},{"tenant":"alpha","seq":13}]
      """
    Then within "10s" client "management" completes these Plexus statements
      """
      CREATE DOMAIN {{domain}}_busy_first;
      CREATE DOMAIN {{domain}}_busy_second;
      LIST DOMAINS;
      """
    And the last command output contains
      """
      {{domain}}_busy_second
      """
    When these Plexus commands begin executing in the background
      """
      CREATE UDF add_one WITH ROTO_0_13 ARGS (value I64) RETURNS I64
        CODE $roto$ fn add_one(value: I64Column) -> I64Column { value.add_s(1) } $roto$;
      """
    Then within "30s" the background Plexus execution reaches a successful outcome
    And node "node-1" eventually observes a stable leader
    And the current leader node is saved as placeholder "leader_after"
    And placeholder "leader_before" equals placeholder "leader_after"
    And within "180s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "seq":1
      key={"tenant":"beta"} | "tenant":"beta" | "seq":2
      key={"tenant":"c"} | "tenant":"c" | "seq":3
      key={"tenant":"d"} | "tenant":"d" | "seq":4
      key={"tenant":"e"} | "tenant":"e" | "seq":5
      key={"tenant":"f"} | "tenant":"f" | "seq":6
      key={"tenant":"g"} | "tenant":"g" | "seq":7
      key={"tenant":"h"} | "tenant":"h" | "seq":8
      key={"tenant":"i"} | "tenant":"i" | "seq":9
      key={"tenant":"j"} | "tenant":"j" | "seq":10
      key={"tenant":"beta"} | "tenant":"beta" | "seq":12
      key={"tenant":"alpha"} | "tenant":"alpha" | "seq":11
      key={"tenant":"beta"} | "tenant":"beta" | "seq":14
      key={"tenant":"alpha"} | "tenant":"alpha" | "seq":13
      """
    And the relay subscription does not receive a payload within "2s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A model run is operator code too. The slow model keeps one CPU busy for about two seconds a
  # run, and each tenant's branch runs it on its own session, so ten branches ask for ten permits at
  # once and eight of them hold one together on an eight-CPU node.
  @model_runs_one_per_cpu @slots_8
  Scenario Outline: Slow model runs on an eight-CPU node run one for each CPU at once on <cluster_size> nodes
    Given node-1 starts with node-cpu-count = 8
    And node-2 starts with node-cpu-count = 8
    And node-3 starts with node-cpu-count = 8
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has ONNX fixture resource directory "slow_model" with "models/slow_score.onnx" copied from fixture "slow_score.onnx"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE inference;
      """
    When these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE inference VERSION '{{slow_model}}';
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA features (tenant STRING, vector <input_type>);
      CREATE SCHEMA scored (score <output_type>);
      CREATE WIRE JSON SCHEMA features_wire MODE STRICT (tenant string, vector array);
      CREATE WIRE JSON CODEC features_codec FROM WIRE SCHEMA features_wire TO SCHEMA features;
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER tenants SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY features SCHEMA features PARAMETRIZED BY tenants;
      CREATE RELAY scored SCHEMA scored PARAMETRIZED BY tenants;
      CREATE VHOST edge slow-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/features';
      CREATE HTTP ENDPOINT INGESTOR source FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING features_codec
        TO features INHERIT ALL PARAMETRIZED BY tenants SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE INFERENCER slow FROM features
        USING RESOURCE inference VERSION 1 FILE 'models/slow_score.onnx' WORKING MEMORY RELEASED
        INPUTS {'features' <tensor_type>[2] = input.vector}
        OUTPUT SCHEMA {'score' <tensor_type>[1]}
        PARAMETRIZED BY tenants TO scored SET score = score FLUSH IMMEDIATE;
      CREATE PLACEMENT one_node DOMAIN WIDE REQUIRE NODES WHERE node.name = 'node-1';
      CREATE SUBSCRIPTION scored_subscription TO scored;
      START;
      """
    When http payloads are posted concurrently to host "slow-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"a","vector":[1.0,0.0]}
      {"tenant":"b","vector":[1.0,0.0]}
      {"tenant":"c","vector":[1.0,0.0]}
      {"tenant":"d","vector":[1.0,0.0]}
      {"tenant":"e","vector":[1.0,0.0]}
      {"tenant":"f","vector":[1.0,0.0]}
      {"tenant":"g","vector":[1.0,0.0]}
      {"tenant":"h","vector":[1.0,0.0]}
      {"tenant":"i","vector":[1.0,0.0]}
      {"tenant":"j","vector":[1.0,0.0]}
      """
    Then within "60s" node "node-1" runs 8 operator-code jobs at once
    And within "120s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"a"} | "score":[1024.0]
      key={"tenant":"b"} | "score":[1024.0]
      key={"tenant":"c"} | "score":[1024.0]
      key={"tenant":"d"} | "score":[1024.0]
      key={"tenant":"e"} | "score":[1024.0]
      key={"tenant":"f"} | "score":[1024.0]
      key={"tenant":"g"} | "score":[1024.0]
      key={"tenant":"h"} | "score":[1024.0]
      key={"tenant":"i"} | "score":[1024.0]
      key={"tenant":"j"} | "score":[1024.0]
      """
    And the relay subscription does not receive a payload within "2s"

    # The types are example values because a scenario outline reads every angle-bracketed word as a
    # placeholder.
    Examples:
      | cluster_size | input_type    | output_type   | tensor_type       |
      | 1            | ARRAY<F32, 2> | ARRAY<F32, 1> | DENSE TENSOR<F32> |
      | 3            | ARRAY<F32, 2> | ARRAY<F32, 1> | DENSE TENSOR<F32> |

  @emitter_encoding_waits_for_a_data_path_permit
  Scenario Outline: An emitter's transformed encoding waits for a data-path permit while no node has room for it
    Given Kafka is running
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "transformed_out_{{test_id}}" is observed
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification ( user_id I64 );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC notification_in FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE JAQ JSON CODEC notification_out
        TO SCHEMA notification
        WITH JAQ TRANSFORMATIONS ON EMITTING '{payload: .}';
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE VHOST edge transformed-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/notifications';
      CREATE HTTP ENDPOINT INGESTOR notification_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_in
        TO notifications
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE KAFKA CLIENT kafka_main
        CONFIG {
          'bootstrap.servers' = '{{kafka_addr}}'
        };
      CREATE KAFKA TOPIC EMITTER transformed_notifications FROM notifications TO kafka_main TOPIC 'transformed_out_{{test_id}}' MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 1s ENCODE USING notification_out
        INHERIT ALL
        FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      START;
      """
    And data-path execution is saturated on every node
    And http payload is posted to host "transformed-{{test_id}}.example.com" path "/notifications"
      """
      {"user_id":42}
      """
    # While every data-path permit is held, the encoding waits for a place on them:
    # the emitter keeps its rows, publishes nothing yet and reports no failure.
    Then the observed broker does not receive a payload within "3s"
    And DESCRIBE EMITTER "transformed_notifications" on the leader node reports no transient error for "3s"
    When data-path execution is released on every node
    Then the observed broker receives a payload
      """
      {"payload":{"user_id":42}}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @retained_unfolding_waits_for_a_data_path_permit
  Scenario Outline: A retained endpoint body waits for a data-path permit when it drains
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA retained_event ( seq I64 );
      CREATE JAQ JSON CODEC retained_codec TO SCHEMA retained_event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      CREATE JAQ JSON CODEC delivery_codec TO SCHEMA retained_event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      CREATE RELAY retained_events SCHEMA retained_event UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}-retained-unfolding.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR retained_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING retained_codec
        TO retained_events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION retained_subscription TO retained_events;
      START;
      """
    Given the entity gate for domain "{{domain}}" pauses after engagement
    When these Plexus commands begin executing in the background
      """
      ALTER HTTP ENDPOINT INGESTOR retained_ingestor SET DECODE USING delivery_codec;
      """
    Then the entity gate pause for domain "{{domain}}" is reached
    And within "10s" node "node-1" eventually reports describe ingestor "retained_ingestor" as "status: quiesced"
    When http payload is posted to node "node-1" with host "http-{{test_id}}-retained-unfolding.example.com" path "/events"
      """
      {"seq":1}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}-retained-unfolding.example.com" path "/events"
      """
      {"seq":2}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}-retained-unfolding.example.com" path "/events"
      """
      {"seq":3}
      """
    Then within "10s" node "node-1" eventually reports describe ingestor "retained_ingestor" as "nervix_ingestor_quiesce_buffered_records: 3"
    When data-path execution is saturated on every node
    And the entity gate pause for domain "{{domain}}" is released
    Then the background Plexus execution succeeds
    And within "10s" node "node-1" eventually reports describe ingestor "retained_ingestor" as "status: running"
    And within "10s" node "node-1" eventually reports describe ingestor "retained_ingestor" as "nervix_ingestor_quiesce_buffered_records: 3"
    When data-path execution is released on every node
    Then within "30s" the relay subscription receives payloads in order
      """
      "seq":1
      "seq":2
      "seq":3
      """
    And within "10s" node "node-1" eventually reports describe ingestor "retained_ingestor" as "nervix_ingestor_quiesce_buffered_records: 0"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @polled_unfolding_waits_for_a_data_path_permit
  Scenario Outline: A polled payload waits for a data-path permit when the node cannot unfold it
    Given the HTTP mock server is running
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA polled_event ( user_id I64 );
      CREATE JAQ JSON CODEC polled_codec TO SCHEMA polled_event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      CREATE RELAY polled_events SCHEMA polled_event UNPARAMETRIZED;
      CREATE HTTP CLIENT polled_http CONFIG {
        'endpoint' = '{{mock_http_addr}}/http/{{test_id}}',
        'timeout_ms' = 5000,
        'idle_timeout_ms' = 5000
      };
      CREATE HTTP REQUEST INGESTOR polled_ingestor
        FROM polled_http METHOD 'GET' ON RESPONSE 2xx OK ON RESPONSE ANY RETRY EVERY 1s
        MODE NO ACK ON QUIESCE SUSPEND DECODE USING polled_codec
        TO polled_events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION polled_subscription TO polled_events;
      """
    When data-path execution is saturated on every node
    And these Plexus commands are executed
      """
      START;
      """
    # The mock answers only the first poll with its payload, and nothing can be unfolded while
    # every data-path permit is held.
    Then the HTTP mock eventually answers a poll with its payload
    And the relay subscription does not receive a payload within "3s"
    When data-path execution is released on every node
    Then within "30s" the relay subscription receives a payload
      """
      "user_id":42
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @unacknowledged_unfolding_waits_for_a_data_path_permit
  Scenario Outline: An unacknowledged <source> payload waits for a data-path permit when the node cannot unfold it
    Given unacknowledged source "<source>" is running
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When the unacknowledged source "<source>" ingestor is created
    And data-path execution is saturated on every node
    And these Plexus commands are executed
      """
      START;
      """
    Then within "30s" DESCRIBE INGESTOR "unacknowledged_source" on the leader node contains
      """
      ready: true
      """
    When the unacknowledged source "<source>" delivers the payload of user 42
    # Nothing can be unfolded while every data-path permit is held, so the ingestor holds the
    # payload and takes nothing more from its source, which keeps the payload sent after it.
    Then the relay subscription does not receive a payload within "3s"
    When the unacknowledged source "<source>" delivers the payload of user 7
    And data-path execution is released on every node
    Then within "30s" the relay subscription receives payloads in order
      """
      "user_id":42
      "user_id":7
      """
    And the relay subscription does not receive a payload within "2s"
    And the active session observes no server error containing "did not unfold" within "100ms"

    Examples:
      | cluster_size | source           |
      | 1            | nats             |
      | 3            | nats             |
      | 1            | syslog           |
      | 3            | syslog           |
      | 1            | zeromq           |
      | 3            | zeromq           |
      | 1            | kafka            |
      | 3            | kafka            |
      | 1            | mqtt             |
      | 3            | mqtt             |
      | 1            | pulsar           |
      | 3            | pulsar           |
      | 1            | rabbitmq         |
      | 3            | rabbitmq         |
      | 1            | redis            |
      | 3            | redis            |
      | 1            | websocket client |
      | 3            | websocket client |

  @unacknowledged_endpoint_frame_waits_for_a_data_path_permit
  Scenario Outline: An unacknowledged WebSocket endpoint frame waits for a data-path permit when the node cannot unfold it
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA frame_event ( seq I64 );
      CREATE JAQ JSON CODEC frame_codec TO SCHEMA frame_event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      CREATE RELAY frame_events SCHEMA frame_event UNPARAMETRIZED;
      CREATE VHOST edge ws-{{test_id}}-frame-unfolding.example.com;
      CREATE WEBSOCKETS ENDPOINT ingress ON edge PATH '/frames';
      CREATE WEBSOCKETS ENDPOINT INGESTOR frame_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING frame_codec
        TO frame_events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION frame_subscription TO frame_events;
      START;
      """
    When an endpoint websocket is opened on node "node-1" host "ws-{{test_id}}-frame-unfolding.example.com" path "/frames"
    And data-path execution is saturated on every node
    And a payload is sent on the endpoint websocket
      """
      {"seq":1}
      """
    And a payload is sent on the endpoint websocket
      """
      {"seq":2}
      """
    # A frame in MODE NO ACK has no answer its sender waits for, so while every data-path permit
    # is held the first frame waits, and the connection reads nothing further, instead of closing
    # with 1013 and losing the frame.
    Then the endpoint websocket stays open and silent for "3s"
    And the relay subscription does not receive a payload within "1s"
    When data-path execution is released on every node
    Then within "30s" the relay subscription receives payloads in order
      """
      "seq":1
      "seq":2
      """
    And the relay subscription does not receive a payload within "2s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # The ingestor's client connects to the broker listener that holds it to a 10-second keep-alive
  # and closes a connection that sends nothing for 15 seconds. The payload waits for a data-path
  # permit for longer than that, and a payload published after the broker would have closed the
  # connection is only received by a connection that stayed open.
  @unacknowledged_unfolding_keeps_mqtt_connected
  Scenario Outline: An MQTT NO ACK ingestor stays connected while its payload waits for a data-path permit
    Given MQTT is running
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA waiting_event ( user_id I64 );
      CREATE JAQ JSON CODEC waiting_codec TO SCHEMA waiting_event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      CREATE RELAY waiting_events SCHEMA waiting_event UNPARAMETRIZED;
      CREATE MQTT CLIENT waiting_client CONFIG {
        'addr' = '{{mqtt_short_keepalive_addr}}',
        'client_id' = 'nervix-cucumber-unfolding-keepalive-{{test_id}}'
      };
      CREATE MQTT TOPIC INGESTOR waiting_ingestor
        FROM waiting_client TOPIC 'unfolding_keepalive_{{test_id}}' SESSION CLEAN QOS 0
        MODE NO ACK ON QUIESCE DROP DECODE USING waiting_codec
        TO waiting_events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION waiting_subscription TO waiting_events;
      """
    And data-path execution is saturated on every node
    And these Plexus commands are executed
      """
      START;
      """
    Then within "30s" DESCRIBE INGESTOR "waiting_ingestor" on the leader node contains
      """
      ready: true
      """
    When 1 JSON messages with user id 42 are rapidly published to "MQTT" input "unfolding_keepalive_{{test_id}}"
    And physical time passes for "20s"
    And 1 JSON messages with user id 7 are rapidly published to "MQTT" input "unfolding_keepalive_{{test_id}}"
    And data-path execution is released on every node
    Then within "30s" the relay subscription receives payloads in order
      """
      "user_id":42
      "user_id":7
      """
    And the relay subscription does not receive a payload within "2s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A consumer-group member that polls nothing for max.poll.interval.ms leaves its group. The
  # payload waits for a data-path permit for longer than that while the group keeps its member.
  @unacknowledged_unfolding_keeps_kafka_group
  Scenario Outline: A Kafka NO ACK consumer group keeps its member while its payload waits for a data-path permit
    Given Kafka is running
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "unfolding_group_{{test_id}}" exists with 1 partitions
    When these Plexus commands are executed
      """
      CREATE SCHEMA waiting_event ( user_id I64 );
      CREATE JAQ JSON CODEC waiting_codec TO SCHEMA waiting_event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      CREATE RELAY waiting_events SCHEMA waiting_event UNPARAMETRIZED;
      CREATE KAFKA CLIENT waiting_client CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}',
        'max.poll.interval.ms' = '6000'
      } INGESTOR { 'session.timeout.ms' = '6000', 'heartbeat.interval.ms' = '500' };
      CREATE KAFKA TOPIC INGESTOR waiting_ingestor
        FROM waiting_client TOPIC 'unfolding_group_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'unfolding_group_{{test_id}}' START AT EARLIEST
        MODE NO ACK ON QUIESCE SUSPEND DECODE USING waiting_codec
        TO waiting_events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION waiting_subscription TO waiting_events;
      """
    And data-path execution is saturated on every node
    And these Plexus commands are executed
      """
      START;
      """
    Then within "30s" Kafka consumer group "unfolding_group_{{test_id}}" eventually has 1 consumers
    When these Kafka messages are rapidly published to topic "unfolding_group_{{test_id}}"
      """
      {"user_id":42}
      {"user_id":7}
      """
    Then Kafka consumer group "unfolding_group_{{test_id}}" keeps its single stable member for "9s"
    When data-path execution is released on every node
    Then within "30s" the relay subscription receives payloads in order
      """
      "user_id":42
      "user_id":7
      """
    And within "30s" Kafka consumer group "unfolding_group_{{test_id}}" next offset for topic "unfolding_group_{{test_id}}" partition 0 is "at least 2"
    And the relay subscription does not receive a payload within "2s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A graceful STOP lets the work an ingestor already took finish. A payload waiting for a data-path
  # permit is such work, so the stop waits for it rather than cutting it. The stop begins once the
  # payload is seen waiting, and the permits come back once the stop is seen waiting for the payload.
  @unacknowledged_unfolding_holds_stop
  Scenario Outline: A graceful STOP waits for a payload that waits for a data-path permit
    Given unacknowledged source "kafka" is running
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When the unacknowledged source "kafka" ingestor is created
    And data-path execution is saturated on every node
    And these Plexus commands are executed
      """
      START;
      """
    Then within "30s" DESCRIBE INGESTOR "unacknowledged_source" on the leader node contains
      """
      ready: true
      """
    And the last command output owner is saved as placeholder "payload_owner"
    When the unacknowledged source "kafka" delivers the payload of user 42
    # The ingestor read the payload and holds its 14 bytes undecoded, since decoding needs a permit.
    Then node "{{payload_owner}}" observability metric "nervix_ingestor_read_payloads_total" with labels eventually equals 1
      """
      domain="{{domain}}"
      ingestor="unacknowledged_source"
      """
    And node "{{payload_owner}}" eventually reports held memory "ingest" between 14 and 14 bytes
    And within "30s" a data-path job waits for a place on node "{{payload_owner}}"
    When these Plexus commands begin executing in the background
      """
      STOP;
      """
    Then within "30s" DESCRIBE DOMAIN on the leader node contains
      """
      ingestor 'unacknowledged_source': work a node has in hand or still releases (1)
      """
    And the background Plexus execution is still running after "3s"
    When data-path execution is released on every node
    Then the background Plexus execution succeeds
    And within "30s" the relay subscription receives a payload
      """
      "user_id":42
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # What an ingestor took stays work in motion until a route holds its rows, so a STOP also waits for
  # rows that are decoded and on no route yet. No row runs inline in the outlines below, so a route's
  # program waits for a data-path permit however few rows it has. The rows hold more than the 14 bytes
  # of their payload, which shows that they are past decoding when the stop begins.
  @unacknowledged_rows_hold_stop
  Scenario Outline: A graceful STOP waits for a decoded Kafka row that waits for a data-path permit on its way to its route
    Given node-1 starts with vm-inline-row-limit = 0
    And node-2 starts with vm-inline-row-limit = 0
    And node-3 starts with vm-inline-row-limit = 0
    And Kafka is running
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "decoded_rows_{{test_id}}" exists with 1 partitions
    When these Plexus commands are executed
      """
      CREATE SCHEMA decoded_event ( user_id I64 );
      CREATE WIRE JSON SCHEMA decoded_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC decoded_codec FROM WIRE SCHEMA decoded_wire TO SCHEMA decoded_event;
      CREATE RELAY decoded_events SCHEMA decoded_event UNPARAMETRIZED;
      CREATE KAFKA CLIENT decoded_client CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR decoded_source
        FROM decoded_client TOPIC 'decoded_rows_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'decoded_rows_{{test_id}}' START AT EARLIEST
        MODE NO ACK ON QUIESCE SUSPEND DECODE USING decoded_codec
        TO decoded_events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION decoded_subscription TO decoded_events;
      """
    And data-path execution is saturated on every node
    And these Plexus commands are executed
      """
      START;
      """
    Then within "30s" DESCRIBE INGESTOR "decoded_source" on the leader node contains
      """
      ready: true
      """
    And the last command output owner is saved as placeholder "rows_owner"
    When Kafka message is published to topic "decoded_rows_{{test_id}}"
      """
      {"user_id":42}
      """
    Then within "30s" a data-path job waits for a place on node "{{rows_owner}}"
    And node "{{rows_owner}}" eventually reports held memory "ingest" between 15 and 64 bytes
    When these Plexus commands begin executing in the background
      """
      STOP;
      """
    Then within "30s" DESCRIBE DOMAIN on the leader node contains
      """
      ingestor 'decoded_source': work a node has in hand or still releases (1)
      """
    And the background Plexus execution is still running after "3s"
    When data-path execution is released on every node
    Then the background Plexus execution succeeds
    And within "30s" the relay subscription receives a payload
      """
      "user_id":42
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @unacknowledged_rows_hold_stop
  Scenario Outline: A graceful STOP waits for the decoded row of an HTTP poll that waits for a data-path permit on its way to its route
    Given node-1 starts with vm-inline-row-limit = 0
    And node-2 starts with vm-inline-row-limit = 0
    And node-3 starts with vm-inline-row-limit = 0
    And the HTTP mock server is running
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA polled_event ( user_id I64 );
      CREATE WIRE JSON SCHEMA polled_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC polled_codec FROM WIRE SCHEMA polled_wire TO SCHEMA polled_event;
      CREATE RELAY polled_events SCHEMA polled_event UNPARAMETRIZED;
      CREATE HTTP CLIENT polled_http CONFIG {
        'endpoint' = '{{mock_http_addr}}/http/{{test_id}}',
        'timeout_ms' = 5000,
        'idle_timeout_ms' = 5000
      };
      CREATE HTTP REQUEST INGESTOR polled_source
        FROM polled_http METHOD 'GET' ON RESPONSE 2xx OK ON RESPONSE ANY RETRY EVERY 1s
        MODE NO ACK ON QUIESCE SUSPEND DECODE USING polled_codec
        TO polled_events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION polled_subscription TO polled_events;
      """
    When data-path execution is saturated on every node
    And these Plexus commands are executed
      """
      START;
      DESCRIBE INGESTOR polled_source;
      """
    Then the last command output owner is saved as placeholder "rows_owner"
    And the HTTP mock eventually answers a poll with its payload
    And within "30s" a data-path job waits for a place on node "{{rows_owner}}"
    And node "{{rows_owner}}" eventually reports held memory "ingest" between 15 and 64 bytes
    When these Plexus commands begin executing in the background
      """
      STOP;
      """
    Then within "30s" DESCRIBE DOMAIN on the leader node contains
      """
      ingestor 'polled_source': work a node has in hand or still releases (1)
      """
    And the background Plexus execution is still running after "3s"
    When data-path execution is released on every node
    Then the background Plexus execution succeeds
    And within "30s" the relay subscription receives a payload
      """
      "user_id":42
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @unacknowledged_rows_hold_stop
  Scenario Outline: A graceful STOP waits for the row of a payload a pause retained, which waits for a data-path permit on its way to its route
    Given node-1 starts with vm-inline-row-limit = 0
    And node-2 starts with vm-inline-row-limit = 0
    And node-3 starts with vm-inline-row-limit = 0
    And NATS is running
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA retained_event ( user_id I64 );
      CREATE WIRE JSON SCHEMA retained_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC retained_codec FROM WIRE SCHEMA retained_wire TO SCHEMA retained_event;
      CREATE WIRE JSON CODEC delivery_codec FROM WIRE SCHEMA retained_wire TO SCHEMA retained_event;
      CREATE RELAY retained_events SCHEMA retained_event UNPARAMETRIZED;
      CREATE NATS CLIENT retained_client CONFIG {
        'addr' = '{{nats_addr}}', 'max_message_size' = 1048576
      };
      CREATE NATS SUBJECT INGESTOR retained_source
        FROM retained_client SUBJECT 'retained_rows_{{test_id}}'
        QUEUE GROUP 'retained_rows_{{test_id}}' INSTANCES 1 MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB ON OVERFLOW DROP OLDEST DECODE USING retained_codec
        TO retained_events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION retained_subscription TO retained_events;
      START;
      """
    Then within "30s" DESCRIBE INGESTOR "retained_source" on the leader node contains
      """
      ready: true
      """
    And the last command output owner is saved as placeholder "rows_owner"
    Given the entity gate for domain "{{domain}}" pauses after engagement
    When these Plexus commands begin executing in the background
      """
      ALTER NATS SUBJECT INGESTOR retained_source SET DECODE USING delivery_codec;
      """
    Then the entity gate pause for domain "{{domain}}" is reached
    And within "10s" node "{{rows_owner}}" eventually reports describe ingestor "retained_source" as "status: quiesced"
    When One NATS message is published to subject "retained_rows_{{test_id}}"
      """
      {"user_id":42}
      """
    Then within "10s" node "{{rows_owner}}" eventually reports describe ingestor "retained_source" as "nervix_ingestor_quiesce_buffered_records: 1"
    When data-path execution is saturated on every node
    And the entity gate pause for domain "{{domain}}" is released
    # The replayed payload leaves the pause buffer once its row is decoded.
    Then the background Plexus execution succeeds
    And within "30s" a data-path job waits for a place on node "{{rows_owner}}"
    And within "10s" node "{{rows_owner}}" eventually reports describe ingestor "retained_source" as "nervix_ingestor_quiesce_buffered_records: 0"
    And node "{{rows_owner}}" eventually reports held memory "ingest" between 15 and 64 bytes
    When these Plexus commands begin executing in the background
      """
      STOP;
      """
    Then within "30s" DESCRIBE DOMAIN on the leader node contains
      """
      ingestor 'retained_source': work a node has in hand or still releases (1)
      """
    And the background Plexus execution is still running after "3s"
    When data-path execution is released on every node
    Then the background Plexus execution succeeds
    And within "30s" the relay subscription receives a payload
      """
      "user_id":42
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @acknowledged_unfolding_waits_for_a_data_path_permit
  Scenario Outline: An acknowledged Kafka payload waits for a data-path permit instead of being presented again, and counts no decode rejection
    Given Kafka is running
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "acknowledged_wait_{{test_id}}" exists with 1 partitions
    When these Plexus commands are executed
      """
      CREATE SCHEMA waiting_event ( user_id I64 );
      CREATE JAQ JSON CODEC waiting_codec TO SCHEMA waiting_event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      CREATE RELAY waiting_events SCHEMA waiting_event UNPARAMETRIZED;
      CREATE KAFKA CLIENT waiting_client CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR waiting_ingestor
        FROM waiting_client TOPIC 'acknowledged_wait_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'acknowledged_wait_{{test_id}}' START AT EARLIEST
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING waiting_codec
        TO waiting_events INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION waiting_subscription TO waiting_events;
      """
    And data-path execution is saturated on every node
    And Kafka message is published to topic "acknowledged_wait_{{test_id}}"
      """
      {"user_id":42}
      """
    And these Plexus commands are executed
      """
      START;
      """
    Then the relay subscription does not receive a payload within "3s"
    And the active session observes no server error containing "did not unfold" within "100ms"
    When data-path execution is released on every node
    Then within "30s" the relay subscription receives a payload
      """
      "user_id":42
      """
    And the relay subscription does not receive a payload within "2s"
    And within "30s" Kafka consumer group "acknowledged_wait_{{test_id}}" next offset for topic "acknowledged_wait_{{test_id}}" partition 0 is "at least 1"
    # A payload that waited for a data-path permit was never refused by its codec.
    And within "30s" DESCRIBE INGESTOR "waiting_ingestor" on the leader node contains
      """
      nervix_ingestor_decode_rejections_total: 0
      """
    And within "30s" DESCRIBE INGESTOR "waiting_ingestor" on the leader node contains
      """
      last decode rejection: -
      """
    When these Plexus commands are executed
      """
      DESCRIBE INGESTOR waiting_ingestor;
      """
    Then the last command output owner is saved as placeholder "waiting_owner"
    And node "{{waiting_owner}}" observability metric "nervix_ingestor_unfolding_refused_total" with labels eventually equals 0
      """
      ingestor="waiting_ingestor"
      connector="KAFKA"
      entity="TOPIC"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A consumer forwarded from another node is topology-specific: its serving node and the node that
  # owns its emitter must differ, so the scenario runs on three nodes only.
  @client_emitter
  Scenario: A forwarded consumer keeps its stream while its serving node's data-path permits are held and receives the batch
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA incoming (id STRING, amount I64);
      CREATE SCHEMA outgoing (id STRING, cents I64);
      CREATE RELAY orders SCHEMA incoming UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR orders_in
        FROM SCHEMA incoming
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO orders INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE CLIENT CONSUMER EMITTER app_output FROM orders
        TO SCHEMA outgoing
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        INHERIT id SET cents = input.amount * 100
        BATCH MAX MESSAGES 16 MAX SIZE 1MiB FLUSH IMMEDIATE;
      START;
      """
    Then the current leader node is saved as placeholder "owner"
    And a node other than placeholder "owner" is saved as placeholder "serving"
    When these Plexus commands are executed on the leader node
      """
      RELOCATE INGESTOR orders_in ONTO NODE {{owner}} IGNORE PREFERENCES;
      RELOCATE EMITTER app_output ONTO NODE {{owner}} IGNORE PREFERENCES;
      """
    Then within "30s" node "{{serving}}" eventually reports scheduled "ingestor" "orders_in" owner equals placeholder "owner"
    And within "30s" node "{{serving}}" eventually reports scheduled "emitter" "app_output" owner equals placeholder "owner"
    Given client "app" is connected to node "{{serving}}"
    And client "source" is connected to node "{{owner}}"
    When client "app" opens consumer "remote" on emitter "app_output" expecting fields "id STRING, cents I64"
    Then within "30s" the leader node describes emitter "app_output" with
      """
      consumers: 1
      forwarded consumers: 1
      """
    When client "source" opens producer "input" on ingestor "orders_in" expecting fields "id STRING, amount I64"
    # The serving node encodes the forwarded consumer's heartbeats and deliveries. They are small, so
    # they are encoded at once on the async workers while every data-path permit is held, and the
    # stream stays open.
    And data-path execution on node "{{serving}}" is saturated
    And producer "input" submits batch "held" with rows
      | id  | amount |
      | o-5 | 7      |
    Then within "30s" the leader node describes emitter "app_output" with
      """
      forwarded retained batches: 1
      """
    When data-path execution is released on every node
    And consumer "remote" reads output batch "held output"
    Then output batch "held output" contains id "o-5" and cents 700
    When output batch "held output" is acknowledged
    Then batch "held" completes
    And within "30s" the leader node describes emitter "app_output" with
      """
      consumers: 1
      forwarded consumers: 1
      retained batches: 0
      """
