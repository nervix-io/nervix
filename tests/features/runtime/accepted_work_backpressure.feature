Feature: Accepted work waits for internal CPU room

  @accepted_worker_room
  Scenario Outline: A NO ACK input survives a fully held data-path semaphore
    Given node-1 starts with vm-inline-row-limit = 0
    And node-2 starts with vm-inline-row-limit = 0
    And node-3 starts with vm-inline-row-limit = 0
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE UDF add_one WITH ROTO_0_13 ARGS (value I64) RETURNS I64
        CODE $roto$ fn add_one(value: I64Column) -> I64Column { value.add_s(1) } $roto$;
      CREATE SCHEMA event ( id STRING, value I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( id string, value integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY accepted SCHEMA event UNPARAMETRIZED;
      CREATE RELAY delivered SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge accepted-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR source FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        ON ANY ERROR DROP
        TO accepted INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE JUNCTION transform FROM accepted UNPARAMETRIZED
        TO delivered SET id = input.id, value = <expression>
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION output TO delivered;
      START;
      """
    Given processor "junction" "transform" pauses around its accepted input's first poll
    When http payload is posted to node "node-1" with host "accepted-{{test_id}}.example.com" path "/events"
      """
      {"id":"kept","value":41}
      """
    Then processor "junction" "transform" has accepted its paused input
    When accepted-work CPU place "<cpu_place>" is full on every node
    And processor "junction" "transform" first polls its paused input
    And accepted-work CPU places are released on every node
    And processor "junction" "transform" resumes its paused input
    And http payload is posted to node "node-1" with host "accepted-{{test_id}}.example.com" path "/events"
      """
      {"id":"barrier","value":41}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "id":"kept" | "value":42
      "id":"barrier" | "value":42
      """
    And the active session observes no server error containing "transform" within "100ms"

    @accepted_data_room
    Examples:
      | cluster_size | cpu_place | expression      |
      | 1            | data-path | input.value + 1 |
      | 3            | data-path | input.value + 1 |

    @accepted_data_path_room
    Examples:
      | cluster_size | cpu_place | expression                |
      | 1            | data-path | udf::add_one(input.value) |
      | 3            | data-path | udf::add_one(input.value) |

  # A MODE NO ACK row has no source to send it again, so a node that gave up its delivery to another
  # node would lose it. Node-1 is cordoned, so the relay runs on another node and every row posted
  # to node-1 crosses to it; one node alone has no such delivery, so this case runs on three. The
  # row is held at its delivery's grant request, the step that prepares the exchange with the other
  # node. That exchange is small, so it runs at once on the async workers while every data-path
  # permit is held. The subscription reads the relay on its own node.
  @accepted_remote_delivery
  Scenario: A NO ACK row on its way to another node keeps its place while every node's data-path permits stay held
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    When these Plexus commands are executed through the client on node "node-1"
      """
      CORDON NODE node-1;
      """
    Given the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( id STRING, value I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( id string, value integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY delivered SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge remote-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR source FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        ON ANY ERROR DROP
        TO delivered INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      START;
      DESCRIBE RELAY delivered;
      """
    Then the last command output owner is saved as placeholder "delivered_owner"
    When these Plexus commands are executed on node "{{delivered_owner}}"
      """
      CREATE SUBSCRIPTION output TO delivered;
      """
    Given relay payloads for domain "{{domain}}" are held before their grant requests
    When http payload is posted to node "node-1" with host "remote-{{test_id}}.example.com" path "/events"
      """
      {"id":"kept","value":41}
      """
    Then a relay payload for domain "{{domain}}" is waiting before its grant request
    When accepted-work CPU place "data-path" is full on every node
    And relay payload grant requests for domain "{{domain}}" are released
    And accepted-work CPU places stay full on every node for "10s" and are then released
    And http payload is posted to node "node-1" with host "remote-{{test_id}}.example.com" path "/events"
      """
      {"id":"barrier","value":43}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "id":"kept" | "value":41
      "id":"barrier" | "value":43
      """
    And the relay subscription does not receive a payload within "100ms"

  # The junction's batch in hand waits for a data-path permit that never returns. It is work in
  # motion, which a graceful stop waits for without a limit, so the stop ends only because its
  # request enforces it.
  @accepted_worker_stop
  Scenario Outline: STOP ENFORCE AFTER ends accepted input waiting for a data-path permit that never returns
    Given node-1 starts with vm-inline-row-limit = 0
    And node-2 starts with vm-inline-row-limit = 0
    And node-3 starts with vm-inline-row-limit = 0
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE UDF add_one WITH ROTO_0_13 ARGS (value I64) RETURNS I64
        CODE $roto$ fn add_one(value: I64Column) -> I64Column { value.add_s(1) } $roto$;
      CREATE SCHEMA event ( id STRING, value I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( id string, value integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY accepted SCHEMA event UNPARAMETRIZED;
      CREATE RELAY delivered SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge accepted-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR source FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        ON ANY ERROR DROP
        TO accepted INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE JUNCTION transform FROM accepted UNPARAMETRIZED
        TO delivered SET id = input.id, value = udf::add_one(input.value)
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION output TO delivered;
      START;
      """
    Given processor "junction" "transform" pauses around its accepted input's first poll
    When http payload is posted to node "node-1" with host "accepted-{{test_id}}.example.com" path "/events"
      """
      {"id":"stopped","value":41}
      """
    Then processor "junction" "transform" has accepted its paused input
    When accepted-work CPU place "data-path" is full on every node
    And processor "junction" "transform" first polls its paused input
    And processor "junction" "transform" resumes its paused input
    Then within "30s" these Plexus commands complete on the leader node
      """
      STOP ENFORCE AFTER 2s;
      """
    When accepted-work CPU places are released on every node

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # The input waits for a data-path permit, which is work still in motion, so the node's save waits
  # for it, without a limit of its own, instead of cutting it. Only freeing the permits lets the save
  # end, and the input is then saved or delivered rather than lost.
  @accepted_worker_shutdown
  Scenario Outline: A node's save waits for accepted input queued for a held data-path permit and ends once the permit frees
    Given graceful shutdown drain is enabled
    And shutdown timeout is configured as "20s"
    And schema change drain timeout is configured as "2s"
    And node-1 starts with vm-inline-row-limit = 0
    And node-2 starts with vm-inline-row-limit = 0
    And node-3 starts with vm-inline-row-limit = 0
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE UDF add_one WITH ROTO_0_13 ARGS (value I64) RETURNS I64
        CODE $roto$ fn add_one(value: I64Column) -> I64Column { value.add_s(1) } $roto$;
      CREATE SCHEMA event ( id STRING, value I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( id string, value integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY accepted SCHEMA event UNPARAMETRIZED;
      CREATE RELAY delivered SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge accepted-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR source FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        ON ANY ERROR DROP
        TO accepted INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE JUNCTION transform FROM accepted UNPARAMETRIZED
        TO delivered SET id = input.id, value = udf::add_one(input.value)
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION output TO delivered;
      START;
      """
    Given processor "junction" "transform" pauses around its accepted input's first poll
    When http payload is posted to node "node-1" with host "accepted-{{test_id}}.example.com" path "/events"
      """
      {"id":"stopped","value":41}
      """
    Then processor "junction" "transform" has accepted its paused input
    When accepted-work CPU place "data-path" is full on every node
    And processor "junction" "transform" first polls its paused input
    And processor "junction" "transform" resumes its paused input
    When these Plexus commands are executed through the client on node "node-1"
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "junction" "transform" is saved as placeholder "transform_owner"
    When every node begins stopping
    Then node "{{transform_owner}}" is still saving or moving its units after "2s"
    When accepted-work CPU places are released on every node
    And all nodes are gracefully stopped
    Then the last cluster operation completes within "30s"
    And every node reports that its last shutdown did not disrupt the cluster

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A request the node has not accepted yet waits for a data-path permit while its sender keeps it
  # open, as accepted work does: a fully held semaphore is no reason to refuse it.
  @accepted_worker_request_wait
  Scenario Outline: An acknowledged HTTP request waits for a fully held data-path semaphore and is answered once it frees
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( id STRING, value I64 );
      CREATE JAQ JSON CODEC event_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      CREATE RELAY accepted SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge request-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR source FROM ingress
        MODE ACK MAX 8 ACK TIMEOUT 30s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING event_codec
        TO accepted INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION output TO accepted;
      START;
      """
    Then within "30s" node "node-1" eventually reports describe ingestor "source" as "ready: true"
    When accepted-work CPU place "data-path" is full on every node
    And endpoint request "held" is posted on node "node-1" host "request-{{test_id}}.example.com" path "/events"
      """
      {"id":"held","value":41}
      """
    Then endpoint request "held" has not answered within "2s"
    When accepted-work CPU places are released on every node
    Then endpoint request "held" answers HTTP 200
    And within "30s" the relay subscription receives a payload
      """
      "id":"held"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # Every row traverses several forced worker offloads on two branches. Reserve room for that
  # measured load while retaining the full multi-slice input and the original receive bound.
  @slots_8
  @accepted_stateful_pipeline
  Scenario Outline: Stateful processors keep interleaved branches through a fully held data-path semaphore
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And node-1 starts with vm-inline-row-limit = 0
    And node-2 starts with vm-inline-row-limit = 0
    And node-3 starts with vm-inline-row-limit = 0
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (tenant STRING, id STRING, value I64);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE SCHEMA id_key (id STRING);
      CREATE PARAMETRIZER tenants SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE JAQ JSON CODEC event_codec TO SCHEMA event WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY accepted SCHEMA event PARAMETRIZED BY tenants;
      CREATE RELAY unique_events SCHEMA event PARAMETRIZED BY tenants;
      CREATE RELAY ordered_events SCHEMA event PARAMETRIZED BY tenants;
      CREATE RELAY left_windows SCHEMA event PARAMETRIZED BY tenants;
      CREATE RELAY right_windows SCHEMA event PARAMETRIZED BY tenants;
      CREATE RELAY delivered SCHEMA event PARAMETRIZED BY tenants;
      CREATE VHOST edge stateful-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR source FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        ON ANY ERROR DROP
        TO accepted INHERIT ALL PARAMETRIZED BY tenants SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA unique_events_key (id STRING);
      CREATE DEDUPLICATOR unique_events FROM accepted DEDUPLICATE ON SCHEMA unique_events_key INHERIT id MAX TIME 5m
        PARAMETRIZED BY tenants TO unique_events INHERIT ALL FLUSH IMMEDIATE;
      CREATE SCHEMA ordered_events_key ( value I64 );
      CREATE REORDERER ordered_events FROM unique_events BY SCHEMA ordered_events_key INHERIT value MAX TIME 1ms
        PARAMETRIZED BY tenants TO ordered_events INHERIT ALL FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR windows FROM ordered_events WIDTH 2 MESSAGES STEP 1 MESSAGES
        PARAMETRIZED BY tenants
        TO left_windows SET tenant = LAST(input.tenant), id = LAST(input.id), value = SUM(input.value)
        TO right_windows SET tenant = LAST(input.tenant), id = LAST(input.id), value = SUM(input.value);
      CREATE CORRELATOR pairs LEFT FROM left_windows RIGHT FROM right_windows
        CORRELATE BY SCHEMA id_key LEFT INHERIT id RIGHT INHERIT id MATCH EARLIEST MAX TIME 5m
        ON CORRELATION TIMEOUT DROP, DROP PARAMETRIZED BY tenants
        TO delivered SET tenant = left.tenant, id = left.id, value = right.value
          FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION output TO delivered;
      START;
      """
    When http payload is posted to node "node-1" with host "stateful-{{test_id}}.example.com" path "/events"
      """
      [{"tenant":"alpha","id":"a1","value":1},{"tenant":"beta","id":"b1","value":10},
       {"tenant":"alpha","id":"a2","value":2},{"tenant":"beta","id":"b2","value":20}]
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"alpha"} | "id":"a2" | "value":3
      key={"tenant":"beta"} | "id":"b2" | "value":30
      """
    Given processor "<kind>" "<processor>" pauses around its accepted input's first poll
    When accepted-work rows 3 through 1027 are posted to node "node-1" host "stateful-{{test_id}}.example.com" path "/events"
    Then processor "<kind>" "<processor>" has accepted its paused input
    When accepted-work CPU place "data-path" is full on every node
    And processor "<kind>" "<processor>" first polls its paused input
    And accepted-work CPU places are released on every node
    And processor "<kind>" "<processor>" resumes its paused input
    And http payload is posted to node "node-1" with host "stateful-{{test_id}}.example.com" path "/events"
      """
      [{"tenant":"alpha","id":"a2","value":2},{"tenant":"beta","id":"b2","value":20},
       {"tenant":"alpha","id":"a1028","value":1028},{"tenant":"beta","id":"b1028","value":10280}]
      """
    # The 2,052 rows cross four stateful processors as single-row batches, with every program on
    # the data path. Under a shard's parallel load a three-node attempt legitimately needs
    # minutes, and the rows still arrive exactly once, so this wait is generous.
    Then within "600s" accepted-work window rows 3 through 1028 arrive exactly once
    And the relay subscription does not receive a payload within "100ms"
    And the active session observes no server error containing "{{domain}}" within "100ms"

    @accepted_stateful_keys
    Examples:
      | cluster_size | kind         | processor     |
      | 1            | deduplicator | unique_events |

    # A three-node attempt does about 63 to 89 CPU-seconds of work (2.0 to 2.5 cores on a 12-core
    # host) after delivery-level keepalives replaced per-row progress storms; keep the conservative
    # three-node slot weight for parallel shard runs.
    @accepted_stateful_keys @slots_6
    Examples:
      | cluster_size | kind         | processor     |
      | 3            | deduplicator | unique_events |

    @accepted_stateful_order
    Examples:
      | cluster_size | kind      | processor      |
      | 1            | reorderer | ordered_events |

    @accepted_stateful_order @slots_6
    Examples:
      | cluster_size | kind      | processor      |
      | 3            | reorderer | ordered_events |

    @accepted_stateful_window
    Examples:
      | cluster_size | kind   | processor |
      | 1            | window | windows   |

    @accepted_stateful_window @slots_6
    Examples:
      | cluster_size | kind   | processor |
      | 3            | window | windows   |

    @accepted_stateful_correlation
    Examples:
      | cluster_size | kind       | processor |
      | 1            | correlator | pairs     |

    @accepted_stateful_correlation @slots_6
    Examples:
      | cluster_size | kind       | processor |
      | 3            | correlator | pairs     |

  @accepted_stateful_model
  Scenario Outline: A stateful model keeps each branch's installed session while every data-path permit is held
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has ONNX fixture resource directory "onnx_model"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE inference;
      """
    When these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE inference VERSION '{{onnx_model}}';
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
      CREATE VHOST edge model-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/features';
      CREATE HTTP ENDPOINT INGESTOR source FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING features_codec
        ON ANY ERROR DROP
        TO features INHERIT ALL PARAMETRIZED BY tenants SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE SCHEMA running_state ( total <state_type> );
      CREATE INFERENCER running FROM features
        USING RESOURCE inference VERSION 1 FILE 'models/running_sum.onnx' WORKING MEMORY RELEASED
        INPUTS {'features' <tensor_type>[2] = input.vector, 'state_in' <tensor_type>[2] = state.total }
        STATE SCHEMA running_state INITIALIZE { total = ZEROS } SAVE { total = 'state_out' <tensor_type>[2] }
        OUTPUT SCHEMA {'score' <tensor_type>[1]}
        PARAMETRIZED BY tenants TO scored SET score = score FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION output TO scored;
      START;
      """
    When http payload is posted to node "node-1" with host "model-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"alpha","vector":[1.0,10.0]}
      """
    And http payload is posted to node "node-1" with host "model-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"beta","vector":[100.0,1000.0]}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"alpha"} | "score":[11.0]
      key={"tenant":"beta"} | "score":[1100.0]
      """
    Given processor "inferencer" "running" pauses around its accepted input's first poll
    When http payload is posted to node "node-1" with host "model-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"alpha","vector":[2.0,20.0]}
      """
    Then processor "inferencer" "running" has accepted its paused input
    When accepted-work CPU place "data-path" is full on every node
    And processor "inferencer" "running" first polls its paused input
    And accepted-work CPU places are released on every node
    And processor "inferencer" "running" resumes its paused input
    And http payload is posted to node "node-1" with host "model-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"beta","vector":[200.0,2000.0]}
      """
    And http payload is posted to node "node-1" with host "model-{{test_id}}.example.com" path "/features"
      """
      {"tenant":"alpha","vector":[3.0,30.0]}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"alpha"} | "score":[33.0]
      key={"tenant":"beta"} | "score":[3300.0]
      key={"tenant":"alpha"} | "score":[66.0]
      """
    And the active session observes no server error containing "running" within "100ms"

    Examples:
      | cluster_size | input_type    | output_type   | tensor_type       | state_type    |
      | 1            | ARRAY<F32, 2> | ARRAY<F32, 1> | DENSE TENSOR<F32> | ARRAY<F32, 2> |
      | 3            | ARRAY<F32, 2> | ARRAY<F32, 1> | DENSE TENSOR<F32> | ARRAY<F32, 2> |

  @accepted_wasm_checkpoint
  Scenario Outline: A WASM guest keeps interleaved branch checkpoints through full data-path room
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And node-1 starts with vm-inline-row-limit = 0
    And node-2 starts with vm-inline-row-limit = 0
    And node-3 starts with vm-inline-row-limit = 0
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has state-counting WASM processor fixture resource directory "wasm_processor"
    And a parametrized state-counting WASM reset graph is running
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":1}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":1}
      """
    Then within "30s" the 2 branches of WASM PROCESSOR "counting_guest" have published revision 1
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":2}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":2}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "note":"even"
      key={"tenant":"beta"} | "tenant":"beta" | "note":"even"
      """
    Given processor "wasm" "counting_guest" pauses around its accepted input's first poll
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":3}
      """
    Then processor "wasm" "counting_guest" has accepted its paused input
    When accepted-work CPU place "data-path" is full on every node
    And processor "wasm" "counting_guest" first polls its paused input
    And accepted-work CPU places are released on every node
    And processor "wasm" "counting_guest" resumes its paused input
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":3}
      """
    Then within "30s" the 2 branches of WASM PROCESSOR "counting_guest" have published revision 3
    When http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"alpha","sequence":4}
      """
    And http payload is posted to host "wasm-reset-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","sequence":4}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"alpha"} | "tenant":"alpha" | "note":"even"
      key={"tenant":"beta"} | "tenant":"beta" | "note":"even"
      """
    And the active session observes no server error containing "counting_guest" within "100ms"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
