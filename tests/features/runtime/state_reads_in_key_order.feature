@state_reads_in_key_order
Feature: State reads in key order
  A state table lists its rows by partition, then by the values of the branch key, then in the order
  its processor keeps them. A continuation names the last position by those values, so the read goes
  on from there whatever happened to the state meanwhile. A condition on the first fields of the key
  reaches its branches without looking at the others, and a read that needs longer than its time
  limit comes in several replies.

  Scenario Outline: A state read in small replies reaches its end while records keep arriving on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has ONNX fixture resource directory "onnx_model"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE inference;
      UPLOAD RESOURCE inference VERSION '{{onnx_model}}';
      CREATE SCHEMA event ( tenant STRING, user_id I64, txn_id I64, vector ARRAY< F32, 2 > );
      CREATE SCHEMA payment ( tenant STRING, user_id I64, txn_id I64, amount I64 );
      CREATE SCHEMA paid ( txn_id I64, amount I64 );
      CREATE SCHEMA summary ( samples I64 );
      CREATE SCHEMA scored ( score ARRAY< F32, 1 > );
      CREATE SCHEMA running_state ( total ARRAY< F32, 2 > );
      CREATE SCHEMA txn ( txn_id I64 );
      CREATE SCHEMA user_key ( tenant STRING, user_id I64 );
      CREATE JAQ JSON CODEC event_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[] | .vector = [1.0, 2.0]';
      CREATE JAQ JSON CODEC payment_codec TO SCHEMA payment
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE PARAMETRIZER by_user SCHEMA user_key TTL 5m PARTITIONS 3 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA event PARAMETRIZED BY by_user WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY payments SCHEMA payment PARAMETRIZED BY by_user;
      CREATE RELAY unique_events SCHEMA event PARAMETRIZED BY by_user;
      CREATE RELAY ordered_events SCHEMA event PARAMETRIZED BY by_user;
      CREATE RELAY paid_orders SCHEMA paid PARAMETRIZED BY by_user;
      CREATE RELAY summaries SCHEMA summary PARAMETRIZED BY by_user;
      CREATE RELAY scored SCHEMA scored PARAMETRIZED BY by_user;
      CREATE VHOST edge key-order-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT event_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT payment_ingress ON edge PATH '/payments';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM event_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO incoming INHERIT ALL
        PARAMETRIZED BY by_user SET tenant = message.tenant, user_id = message.user_id
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR payment_ingestor FROM payment_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING payment_codec
        TO payments INHERIT ALL
        PARAMETRIZED BY by_user SET tenant = message.tenant, user_id = message.user_id
        FLUSH IMMEDIATE;
      CREATE DEDUPLICATOR seen_txns FROM incoming
        DEDUPLICATE ON SCHEMA txn INHERIT txn_id
        MAX TIME 1h PARAMETRIZED BY by_user
        TO unique_events INHERIT ALL FLUSH IMMEDIATE;
      CREATE REORDERER held_events FROM incoming
        BY SCHEMA txn INHERIT txn_id
        MAX TIME 10m PARAMETRIZED BY by_user
        TO ordered_events INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      CREATE CORRELATOR match_orders
        LEFT FROM incoming
        RIGHT FROM payments
        CORRELATE BY SCHEMA txn LEFT INHERIT txn_id RIGHT INHERIT txn_id
        MATCH EARLIEST
        MAX TIME 10m
        ON CORRELATION TIMEOUT DROP, DROP
        PARAMETRIZED BY by_user
        TO paid_orders SET txn_id = left.txn_id, amount = right.amount
        FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR recent_events FROM incoming
        WIDTH 3 MESSAGES 1h DURATION STEP 1 MESSAGES MAX STATE SIZE 1MiB PARAMETRIZED BY by_user
        TO summaries SET samples = COUNT(input.txn_id);
      CREATE INFERENCER running FROM incoming
        USING RESOURCE inference VERSION 1 FILE 'models/running_sum.onnx' WORKING MEMORY RELEASED
        INPUTS { 'features' DENSE TENSOR< F32 >[2] = input.vector, 'state_in' DENSE TENSOR< F32 >[2] = state.total }
        STATE SCHEMA running_state INITIALIZE { total = ZEROS } SAVE { total = 'state_out' DENSE TENSOR< F32 >[2] }
        OUTPUT SCHEMA { 'score' DENSE TENSOR< F32 >[1] }
        PARAMETRIZED BY by_user
        TO scored SET score = score FLUSH IMMEDIATE;
      START;
      """
    # Two records of each of eight branches, interleaved.
    When http payload is posted to node "node-1" with host "key-order-{{test_id}}.example.com" path "/events"
      """
      [
        {"tenant":"beta","user_id":10,"txn_id":101}, {"tenant":"acme","user_id":3,"txn_id":102},
        {"tenant":"acme-west","user_id":3,"txn_id":103}, {"tenant":"acme","user_id":10,"txn_id":104},
        {"tenant":"beta","user_id":2,"txn_id":105}, {"tenant":"acme","user_id":-2,"txn_id":106},
        {"tenant":"beta","user_id":1,"txn_id":107}, {"tenant":"acme","user_id":1,"txn_id":108},
        {"tenant":"beta","user_id":10,"txn_id":109}, {"tenant":"acme","user_id":3,"txn_id":110},
        {"tenant":"acme-west","user_id":3,"txn_id":111}, {"tenant":"acme","user_id":10,"txn_id":112},
        {"tenant":"beta","user_id":2,"txn_id":113}, {"tenant":"acme","user_id":-2,"txn_id":114},
        {"tenant":"beta","user_id":1,"txn_id":115}, {"tenant":"acme","user_id":1,"txn_id":116}
      ]
      """
    Then within "30s" a client of every node sees deduplicator "seen_txns" hold 16 rows
    And within "30s" a client of every node sees reorderer "held_events" hold 16 rows
    And within "30s" a client of every node sees correlator "match_orders" hold 16 rows
    And within "30s" a client of every node sees window "recent_events" hold 16 rows
    And within "30s" a client of every node sees inferencer "running" hold 8 rows
    # Every line changes branches that were read already and branches that were not, and some lines
    # bring new branches. A payment takes the order it pays out of the correlator, and the third
    # record of a branch pushes the first one out of its window.
    Given these records are ready to arrive at node "node-1" for host "key-order-{{test_id}}.example.com"
      | /events                                                                                      | /payments                                                |
      | [{"tenant":"acme","user_id":1,"txn_id":201},{"tenant":"beta","user_id":2,"txn_id":202}]      | [{"tenant":"acme","user_id":3,"txn_id":102,"amount":5}]  |
      | [{"tenant":"acme","user_id":0,"txn_id":203},{"tenant":"zeta","user_id":4,"txn_id":204}]      |                                                          |
      | [{"tenant":"acme","user_id":-2,"txn_id":205},{"tenant":"beta","user_id":10,"txn_id":206}]    | [{"tenant":"beta","user_id":1,"txn_id":115,"amount":5}]  |
      | [{"tenant":"acme-west","user_id":3,"txn_id":207},{"tenant":"beta","user_id":1,"txn_id":208}] |                                                          |
      | [{"tenant":"acme","user_id":10,"txn_id":209},{"tenant":"beta","user_id":-5,"txn_id":210}]    | [{"tenant":"acme","user_id":10,"txn_id":104,"amount":5}] |
      | [{"tenant":"acme","user_id":3,"txn_id":211},{"tenant":"beta","user_id":2,"txn_id":212}]      |                                                          |
      | [{"tenant":"aaron","user_id":7,"txn_id":213},{"tenant":"zeta","user_id":4,"txn_id":214}]     | [{"tenant":"beta","user_id":10,"txn_id":101,"amount":5}] |
      | [{"tenant":"acme","user_id":1,"txn_id":215},{"tenant":"beta","user_id":10,"txn_id":216}]     |                                                          |
      | [{"tenant":"acme","user_id":0,"txn_id":217},{"tenant":"beta","user_id":1,"txn_id":218}]      |                                                          |
      | [{"tenant":"acme","user_id":-2,"txn_id":219},{"tenant":"zeta","user_id":4,"txn_id":220}]     |                                                          |
      | [{"tenant":"acme","user_id":10,"txn_id":221},{"tenant":"beta","user_id":2,"txn_id":222}]     |                                                          |
      | [{"tenant":"aaron","user_id":7,"txn_id":223},{"tenant":"beta","user_id":-5,"txn_id":224}]    |                                                          |
      | [{"tenant":"acme","user_id":3,"txn_id":225},{"tenant":"zeta","user_id":4,"txn_id":226}]      |                                                          |
      | [{"tenant":"acme","user_id":1,"txn_id":227},{"tenant":"beta","user_id":10,"txn_id":228}]     |                                                          |
    Then within "2m" these state tables are read to their end in replies of 3 rows through every node in turn, while a line of those records arrives before each further reply
      | state table                               | row    | follows     |
      | RELAY incoming MATERIALIZED STATE record  |        |             |
      | DEDUPLICATOR seen_txns STATE keys         | txn_id | seen_at     |
      | REORDERER held_events STATE pending       | txn_id | received_at |
      | CORRELATOR match_orders STATE left        | txn_id | received_at |
      | WINDOW PROCESSOR recent_events STATE rows | txn_id | sequence    |
      | INFERENCER running STATE state            |        |             |

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: The accumulators of a window and the times and keys of held rows are read piece by piece on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( tenant STRING, user_id I64, txn_id I64 );
      CREATE SCHEMA payment ( tenant STRING, user_id I64, txn_id I64, amount I64 );
      CREATE SCHEMA paid ( txn_id I64, amount I64 );
      CREATE SCHEMA summary ( samples I64, highest I64, lowest I64, total I64 );
      CREATE SCHEMA txn ( txn_id I64 );
      CREATE SCHEMA user_key ( tenant STRING, user_id I64 );
      CREATE JAQ JSON CODEC event_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE JAQ JSON CODEC payment_codec TO SCHEMA payment
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE PARAMETRIZER by_user SCHEMA user_key TTL 5m PARTITIONS 3 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA event PARAMETRIZED BY by_user;
      CREATE RELAY payments SCHEMA payment PARAMETRIZED BY by_user;
      CREATE RELAY ordered_events SCHEMA event PARAMETRIZED BY by_user;
      CREATE RELAY paid_orders SCHEMA paid PARAMETRIZED BY by_user;
      CREATE RELAY summaries SCHEMA summary PARAMETRIZED BY by_user;
      CREATE VHOST edge held-times-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT event_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT payment_ingress ON edge PATH '/payments';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM event_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO incoming INHERIT ALL
        PARAMETRIZED BY by_user SET tenant = message.tenant, user_id = message.user_id
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR payment_ingestor FROM payment_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING payment_codec
        TO payments INHERIT ALL
        PARAMETRIZED BY by_user SET tenant = message.tenant, user_id = message.user_id
        FLUSH IMMEDIATE;
      CREATE REORDERER held_events FROM incoming
        BY SCHEMA txn INHERIT txn_id
        MAX TIME 10m PARAMETRIZED BY by_user
        TO ordered_events INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      CREATE CORRELATOR match_orders
        LEFT FROM incoming
        RIGHT FROM payments
        CORRELATE BY SCHEMA txn LEFT INHERIT txn_id RIGHT INHERIT txn_id
        MATCH EARLIEST
        MAX TIME 10m
        ON CORRELATION TIMEOUT DROP, DROP
        PARAMETRIZED BY by_user
        TO paid_orders SET txn_id = left.txn_id, amount = right.amount
        FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR recent_events FROM incoming
        WIDTH 100 MESSAGES 1h DURATION STEP 1 MESSAGES MAX STATE SIZE 1MiB PARAMETRIZED BY by_user
        TO summaries SET samples = COUNT(input.txn_id), highest = MAX(input.txn_id),
          lowest = MIN(input.txn_id), total = SUM(input.txn_id);
      START;
      """
    # Two records of each of eight branches, interleaved.
    When http payload is posted to node "node-1" with host "held-times-{{test_id}}.example.com" path "/events"
      """
      [
        {"tenant":"beta","user_id":10,"txn_id":101}, {"tenant":"acme","user_id":3,"txn_id":102},
        {"tenant":"acme-west","user_id":3,"txn_id":103}, {"tenant":"acme","user_id":10,"txn_id":104},
        {"tenant":"beta","user_id":2,"txn_id":105}, {"tenant":"acme","user_id":-2,"txn_id":106},
        {"tenant":"beta","user_id":1,"txn_id":107}, {"tenant":"acme","user_id":1,"txn_id":108},
        {"tenant":"beta","user_id":10,"txn_id":109}, {"tenant":"acme","user_id":3,"txn_id":110},
        {"tenant":"acme-west","user_id":3,"txn_id":111}, {"tenant":"acme","user_id":10,"txn_id":112},
        {"tenant":"beta","user_id":2,"txn_id":113}, {"tenant":"acme","user_id":-2,"txn_id":114},
        {"tenant":"beta","user_id":1,"txn_id":115}, {"tenant":"acme","user_id":1,"txn_id":116}
      ]
      """
    Then within "30s" a client of every node sees reorderer "held_events" hold 16 rows
    And within "30s" a client of every node sees correlator "match_orders" hold 16 rows
    And within "30s" a client of every node sees window "recent_events" hold 16 rows
    # The one route of the reorderer is number 0, and no row leaves before it came.
    Given client "reader" is connected to node "node-1"
    When client "reader" executes these Plexus commands
      """
      SHOW REORDERER held_events STATE pending WHERE state.output = 0 FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /outcome = "table"
      /rows = 16
      """
    When client "reader" executes these Plexus commands
      """
      SHOW REORDERER held_events STATE pending WHERE state.output > 0 FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /outcome = "table"
      /rows = 0
      """
    When client "reader" executes these Plexus commands
      """
      SHOW REORDERER held_events STATE pending WHERE state.release_at > state.received_at FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /outcome = "table"
      /rows = 16
      """
    When client "reader" executes these Plexus commands
      """
      SHOW REORDERER held_events STATE pending WHERE state.release_at <= state.received_at FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /outcome = "table"
      /rows = 0
      """
    When client "reader" executes these Plexus commands
      """
      SHOW CORRELATOR match_orders STATE left WHERE state.timeout_at > state.received_at FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /outcome = "table"
      /rows = 16
      """
    When client "reader" executes these Plexus commands
      """
      SHOW CORRELATOR match_orders STATE left WHERE state.timeout_at <= state.received_at FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /outcome = "table"
      /rows = 0
      """
    When client "reader" executes these Plexus commands
      """
      SHOW CORRELATOR match_orders STATE left WHERE correlation_key.txn_id = state.txn_id FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /outcome = "table"
      /rows = 16
      """
    When client "reader" executes these Plexus commands
      """
      SHOW CORRELATOR match_orders STATE left WHERE correlation_key.txn_id > 108 FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /outcome = "table"
      /rows = 8
      """
    When client "reader" executes these Plexus commands
      """
      SHOW WINDOW PROCESSOR recent_events STATE accumulators WHERE state.structure = 0 FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /outcome = "table"
      /rows = 8
      """
    When client "reader" executes these Plexus commands
      """
      SHOW WINDOW PROCESSOR recent_events STATE accumulators WHERE state.structure = 1 AND state.count >= 1 FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /outcome = "table"
      /rows = 8
      """
    # The accumulators of a window are the structures its aggregates keep, each with its own number.
    # A line brings records to branches that were read already, to others and to new ones, and a
    # payment takes the order it pays out of the correlator.
    Given these records are ready to arrive at node "node-1" for host "held-times-{{test_id}}.example.com"
      | /events                                                                                      | /payments                                                |
      | [{"tenant":"acme","user_id":1,"txn_id":201},{"tenant":"beta","user_id":2,"txn_id":202}]      | [{"tenant":"acme","user_id":3,"txn_id":102,"amount":5}]  |
      | [{"tenant":"acme","user_id":0,"txn_id":203},{"tenant":"zeta","user_id":4,"txn_id":204}]      |                                                          |
      | [{"tenant":"acme","user_id":-2,"txn_id":205},{"tenant":"beta","user_id":10,"txn_id":206}]    | [{"tenant":"beta","user_id":1,"txn_id":115,"amount":5}]  |
      | [{"tenant":"acme-west","user_id":3,"txn_id":207},{"tenant":"beta","user_id":1,"txn_id":208}] |                                                          |
      | [{"tenant":"acme","user_id":10,"txn_id":209},{"tenant":"beta","user_id":-5,"txn_id":210}]    | [{"tenant":"acme","user_id":10,"txn_id":104,"amount":5}] |
      | [{"tenant":"acme","user_id":3,"txn_id":211},{"tenant":"beta","user_id":2,"txn_id":212}]      |                                                          |
      | [{"tenant":"aaron","user_id":7,"txn_id":213},{"tenant":"zeta","user_id":4,"txn_id":214}]     | [{"tenant":"beta","user_id":10,"txn_id":101,"amount":5}] |
      | [{"tenant":"acme","user_id":1,"txn_id":215},{"tenant":"beta","user_id":10,"txn_id":216}]     |                                                          |
      | [{"tenant":"acme","user_id":0,"txn_id":217},{"tenant":"beta","user_id":1,"txn_id":218}]      |                                                          |
      | [{"tenant":"acme","user_id":-2,"txn_id":219},{"tenant":"zeta","user_id":4,"txn_id":220}]     |                                                          |
      | [{"tenant":"acme","user_id":10,"txn_id":221},{"tenant":"beta","user_id":2,"txn_id":222}]     |                                                          |
      | [{"tenant":"aaron","user_id":7,"txn_id":223},{"tenant":"beta","user_id":-5,"txn_id":224}]    |                                                          |
      | [{"tenant":"acme","user_id":3,"txn_id":225},{"tenant":"zeta","user_id":4,"txn_id":226}]      |                                                          |
      | [{"tenant":"acme","user_id":1,"txn_id":227},{"tenant":"beta","user_id":10,"txn_id":228}]     |                                                          |
    Then within "2m" these state tables are read to their end in replies of 4 rows through every node in turn, while a line of those records arrives before each further reply
      | state table                                       | row       | follows     |
      | CORRELATOR match_orders STATE left                | txn_id    | received_at |
      | WINDOW PROCESSOR recent_events STATE accumulators | structure | structure   |

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A continuation outlives every change of the state and ends with a new schema or partition count on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE JAQ JSON CODEC event_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE VHOST edge token-life-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      START;
      """
    When http payload is posted to node "node-1" with host "token-life-{{test_id}}.example.com" path "/events"
      """
      [{"tenant":"alpha","seq":1},{"tenant":"beta","seq":1},{"tenant":"gamma","seq":1},{"tenant":"delta","seq":1}]
      """
    Then within "30s" node "node-1" eventually reports materialized state for relay "events" containing
      """
      {"branch":{"tenant":"alpha"},"fields":{"tenant":"alpha","seq":1}}
      {"branch":{"tenant":"beta"},"fields":{"tenant":"beta","seq":1}}
      {"branch":{"tenant":"gamma"},"fields":{"tenant":"gamma","seq":1}}
      {"branch":{"tenant":"delta"},"fields":{"tenant":"delta","seq":1}}
      """
    Given client "reader" is connected to node "node-1"
    When client "reader" executes these Plexus commands
      """
      SHOW RELAY events MATERIALIZED STATE record LIMIT 1 FORMAT JSON;
      """
    Then the last typed inspection has 1 returned rows and 4 complete rows
    And the inspection continuation is saved with its complete counts and rows
    # Every branch changes, one more comes, and the domain gets another relay.
    When http payload is posted to node "node-1" with host "token-life-{{test_id}}.example.com" path "/events"
      """
      [{"tenant":"alpha","seq":2},{"tenant":"beta","seq":2},{"tenant":"gamma","seq":2},{"tenant":"delta","seq":2},{"tenant":"epsilon","seq":2}]
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE RELAY audit SCHEMA event UNPARAMETRIZED;
      """
    Then within "30s" node "node-1" eventually reports materialized state for relay "events" containing
      """
      {"branch":{"tenant":"alpha"},"fields":{"tenant":"alpha","seq":2}}
      {"branch":{"tenant":"beta"},"fields":{"tenant":"beta","seq":2}}
      {"branch":{"tenant":"gamma"},"fields":{"tenant":"gamma","seq":2}}
      {"branch":{"tenant":"delta"},"fields":{"tenant":"delta","seq":2}}
      {"branch":{"tenant":"epsilon"},"fields":{"tenant":"epsilon","seq":2}}
      """
    When inspection client "reader" resumes relay "events" with the saved continuation
    Then the last typed inspection has 1 returned rows and 5 complete rows
    # A new field makes the relay's rows another state, which the domain fills anew.
    When these Plexus commands are executed on the leader node
      """
      ALTER SCHEMA event ADD FIELD note STRING OPTIONAL;
      """
    And inspection client "reader" resumes relay "events" with the saved continuation
    Then the typed inspection refuses the read with "stale_continuation"
    When http payload is posted to node "node-1" with host "token-life-{{test_id}}.example.com" path "/events"
      """
      [{"tenant":"alpha","seq":3},{"tenant":"beta","seq":3},{"tenant":"gamma","seq":3},{"tenant":"delta","seq":3}]
      """
    Then within "30s" node "node-1" eventually reports materialized state for relay "events" containing
      """
      {"branch":{"tenant":"alpha"},"fields":{"tenant":"alpha","seq":3}}
      {"branch":{"tenant":"beta"},"fields":{"tenant":"beta","seq":3}}
      {"branch":{"tenant":"gamma"},"fields":{"tenant":"gamma","seq":3}}
      {"branch":{"tenant":"delta"},"fields":{"tenant":"delta","seq":3}}
      """
    When client "reader" executes these Plexus commands
      """
      SHOW RELAY events MATERIALIZED STATE record LIMIT 1 FORMAT JSON;
      """
    Then the last typed inspection has 1 returned rows and 4 complete rows
    And the inspection continuation is saved with its complete counts and rows
    # Another count of partitions gives the branches another order.
    When these Plexus commands are executed on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 4;
      """
    And inspection client "reader" resumes relay "events" with the saved continuation
    Then the typed inspection refuses the read with "stale_continuation"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A continuation ends with a parametrizer that comes back with another partition count on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE JAQ JSON CODEC event_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE VHOST edge token-count-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      START;
      """
    # Each tenant is in a partition of its own: eta in 0, beta in 1, lambda in 2 and kappa in 3.
    When http payload is posted to node "node-1" with host "token-count-{{test_id}}.example.com" path "/events"
      """
      [{"tenant":"eta","seq":1},{"tenant":"beta","seq":1},{"tenant":"lambda","seq":1},{"tenant":"kappa","seq":1}]
      """
    Then within "30s" node "node-1" eventually reports materialized state for relay "events" containing
      """
      {"branch":{"tenant":"eta"},"fields":{"tenant":"eta","seq":1}}
      {"branch":{"tenant":"beta"},"fields":{"tenant":"beta","seq":1}}
      {"branch":{"tenant":"lambda"},"fields":{"tenant":"lambda","seq":1}}
      {"branch":{"tenant":"kappa"},"fields":{"tenant":"kappa","seq":1}}
      """
    Given client "reader" is connected to node "node-1"
    When client "reader" executes these Plexus commands
      """
      SHOW RELAY events MATERIALIZED STATE record LIMIT <rows> FORMAT JSON;
      """
    Then the last typed inspection has <rows> returned rows and 4 complete rows
    And the inspection continuation is saved with its complete counts and rows
    # The new parametrizer counts its epochs from one again, as the one before it did. Only the
    # count tells their partitions apart.
    When these Plexus commands are executed on the leader node
      """
      DROP INGESTOR event_ingestor;
      DROP RELAY events;
      DROP PARAMETRIZER by_tenant;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      """
    And inspection client "reader" resumes relay "events" with the saved continuation
    Then the typed inspection refuses the read with "stale_continuation"

    # The first continuation names a partition that both counts have, the second one that only the
    # former count has.
    Examples:
      | cluster_size | rows |
      | 1            | 1    |
      | 3            | 3    |

  Scenario Outline: A condition on the first fields of the key examines only the branches it selects on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( tenant STRING, user_id I64, seq I64 );
      CREATE JAQ JSON CODEC event_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE SCHEMA user_key ( tenant STRING, user_id I64 );
      CREATE SCHEMA event_order ( seq I64 );
      CREATE SCHEMA summary ( samples I64 );
      CREATE PARAMETRIZER by_user SCHEMA user_key TTL 5m PARTITIONS 3 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_user WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY unique_events SCHEMA event PARAMETRIZED BY by_user;
      CREATE RELAY ordered_events SCHEMA event PARAMETRIZED BY by_user;
      CREATE RELAY summaries SCHEMA summary PARAMETRIZED BY by_user;
      CREATE VHOST edge key-seek-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL
        PARAMETRIZED BY by_user SET tenant = message.tenant, user_id = message.user_id
        FLUSH IMMEDIATE;
      CREATE DEDUPLICATOR seen_events FROM events
        DEDUPLICATE ON SCHEMA event_order INHERIT seq
        MAX TIME 1h PARAMETRIZED BY by_user
        TO unique_events INHERIT ALL FLUSH IMMEDIATE;
      CREATE REORDERER held_events FROM events
        BY SCHEMA event_order INHERIT seq
        MAX TIME 10m PARAMETRIZED BY by_user
        TO ordered_events INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      CREATE WINDOW PROCESSOR recent_events FROM events
        WIDTH 10 MESSAGES 1h DURATION STEP 10 MESSAGES MAX STATE SIZE 1MiB PARAMETRIZED BY by_user
        TO summaries SET samples = COUNT(input.seq);
      START;
      """
    When http payload is posted to node "node-1" with host "key-seek-{{test_id}}.example.com" path "/events"
      """
      [
        {"tenant":"zeta","user_id":3,"seq":1}, {"tenant":"acme","user_id":5,"seq":2},
        {"tenant":"beta","user_id":4,"seq":3}, {"tenant":"acme-west","user_id":1,"seq":4},
        {"tenant":"acme","user_id":1,"seq":5}, {"tenant":"beta","user_id":3,"seq":6},
        {"tenant":"acme","user_id":4,"seq":7}, {"tenant":"acme-west","user_id":3,"seq":8},
        {"tenant":"acme","user_id":2,"seq":9}, {"tenant":"beta","user_id":2,"seq":10},
        {"tenant":"acme","user_id":3,"seq":11}
      ]
      """
    Then within "30s" a client of every node sees deduplicator "seen_events" hold 11 rows
    And within "30s" a client of every node sees reorderer "held_events" hold 11 rows
    And within "30s" a client of every node sees window "recent_events" hold 11 rows
    And within "30s" a client of every node sees relay "events" hold 11 materialized rows
    Given client "reader" is connected to node "node-1"
    Then client "reader" reads these state tables by examining only the branches listed
      | state table                               | condition                                                             | rows | branches |
      | RELAY events MATERIALIZED STATE record    | branch.tenant = 'acme'                                                | 5    | 5        |
      | RELAY events MATERIALIZED STATE record    | branch.tenant = 'acme' AND branch.user_id >= 2 AND branch.user_id < 4 | 2    | 2        |
      | RELAY events MATERIALIZED STATE record    | branch.tenant = 'acme' AND branch.user_id BETWEEN 3 AND 9             | 3    | 3        |
      | RELAY events MATERIALIZED STATE record    | branch.tenant = 'acme' AND branch.user_id = 3                         | 1    | 1        |
      | RELAY events MATERIALIZED STATE record    | branch.tenant = 'acme' AND state.seq = 9                              | 1    | 5        |
      | RELAY events MATERIALIZED STATE record    | branch.tenant > 'acme' AND branch.tenant < 'zeta'                     | 5    | 5        |
      | RELAY events MATERIALIZED STATE record    | branch.tenant = 'nobody'                                              | 0    | 0        |
      | RELAY events MATERIALIZED STATE record    | branch.user_id = 3                                                    | 4    | 11       |
      | DEDUPLICATOR seen_events STATE keys       | branch.tenant = 'acme'                                                | 5    | 5        |
      | DEDUPLICATOR seen_events STATE keys       | branch.tenant = 'acme' AND branch.user_id >= 2 AND branch.user_id < 4 | 2    | 2        |
      | REORDERER held_events STATE pending       | branch.tenant = 'acme'                                                | 5    | 5        |
      | REORDERER held_events STATE pending       | branch.tenant = 'acme' AND branch.user_id >= 2 AND branch.user_id < 4 | 2    | 2        |
      | WINDOW PROCESSOR recent_events STATE rows | branch.tenant = 'acme'                                                | 5    | 5        |
      | WINDOW PROCESSOR recent_events STATE rows | branch.tenant = 'acme' AND branch.user_id >= 2 AND branch.user_id < 4 | 2    | 2        |

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A selective condition that needs longer than one time limit finds its row through several replies on <cluster_size> nodes
    Given node-1 starts with state-inspection-read-timeout = 1s
    And node-2 starts with state-inspection-read-timeout = 1s
    And node-3 starts with state-inspection-read-timeout = 1s
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    # The function takes several milliseconds for every row it judges, so judging all of them takes
    # several times the time limit.
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE UDF slowly_is_last WITH ROTO_0_13 ARGS (value I64) RETURNS BOOL
        CODE $roto$
          fn slowly_is_last(value: I64Column) -> BoolColumn {
              let row = 0;
              let count = 0;
              while row < value.len() {
                  count = 0;
                  while count < 50000000 {
                      count = count + 1;
                  }
                  row = row + 1;
              }
              value.eq_s(399 + count - 50000000)
          }
        $roto$;
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE JAQ JSON CODEC event_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION
          'range(.count) | {tenant: (if . % 2 == 0 then "acme" else "beta" end), seq: .}';
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE SCHEMA summary ( samples I64 );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY summaries SCHEMA summary PARAMETRIZED BY by_tenant;
      CREATE VHOST edge slow-read-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR retained FROM events
        WIDTH 1000 MESSAGES 1h DURATION STEP 1000 MESSAGES MAX STATE SIZE 4MiB PARAMETRIZED BY by_tenant
        TO summaries SET samples = COUNT(input.seq);
      START;
      """
    # The even numbers go to one branch and the odd ones to the other, so 399 stands last of all.
    When http payload is posted to node "node-1" with host "slow-read-{{test_id}}.example.com" path "/events"
      """
      {"count":400}
      """
    Then within "30s" a client of every node sees window "retained" hold 400 rows
    Given client "reader" is connected to node "node-1"
    Then within "5m" client "reader" finds only the last row of this slow read, its seq 399, after replies that ended at their time limit without a row
      """
      SHOW WINDOW PROCESSOR retained STATE rows WHERE udf::slowly_is_last(state.seq) LIMIT 100
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # The request and its reply still need Commands room to cross the interconnect. The reader
  # keeps its position when either node holds its request up until the deadline.
  Scenario: A remote state read whose request has no room returns a continuation
    Given node-1 starts with state-inspection-read-timeout = 2s
    And node-2 starts with state-inspection-read-timeout = 2s
    And node-3 starts with state-inspection-read-timeout = 2s
    And runtime replication is configured with replica count 0 and snapshot interval "1h"
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE VHOST edge read-without-memory-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      RELOCATE RELAY events ONTO NODE node-1 IGNORE PREFERENCES;
      """
    And http payload is posted to node "node-1" with host "read-without-memory-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":1}
      """
    And http payload is posted to node "node-1" with host "read-without-memory-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","seq":2}
      """
    Then within "30s" a client of every node sees relay "events" hold 2 materialized rows
    When commands memory on node "node-1" keeps only "1" bytes free
    Then within "60s" the reply to this state read ends without a row on every reader away from "node-1" and can go on
      """
      SHOW RELAY events MATERIALIZED STATE record LIMIT 10
      """
    When commands memory on every node is released
    Then within "60s" each of those reads goes on and returns the rows of these branches in this order
      """
      {"tenant":"acme"}
      {"tenant":"beta"}
      """
    When commands memory on every node keeps only "1" bytes free
    Then within "60s" the reply to this state read ends without a row on every reader away from "node-1" and can go on
      """
      SHOW RELAY events MATERIALIZED STATE record LIMIT 10
      """
    When commands memory on every node is released
    Then within "60s" each of those reads goes on and returns the rows of these branches in this order
      """
      {"tenant":"acme"}
      {"tenant":"beta"}
      """

  # A reply asks one partition after the other, so a partition can move to another node before the
  # reply comes to it. The former owner may know of the move earlier than the node that puts the reply
  # together. The reply goes on where the partition lives now, and its reader notices nothing.
  Scenario Outline: A reply through <reader> finds a partition that moves to another node while it reads
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    # The reply waits while the partition moves, and that must not use up its time.
    And node-1 starts with state-inspection-read-timeout = 5m
    And node-2 starts with state-inspection-read-timeout = 5m
    And node-3 starts with state-inspection-read-timeout = 5m
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE JAQ JSON CODEC event_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE VHOST edge moving-partition-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      START;
      RELOCATE RELAY events PARTITION 0 ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY events PARTITION 1 ONTO NODE node-1 IGNORE PREFERENCES;
      """
    When http payload is posted to node "node-1" with host "moving-partition-{{test_id}}.example.com" path "/events"
      """
      [
        {"tenant":"beta","seq":1}, {"tenant":"eta","seq":2}, {"tenant":"gamma","seq":3},
        {"tenant":"kappa","seq":4}, {"tenant":"lambda","seq":5}, {"tenant":"xi","seq":6}
      ]
      """
    Then within "30s" a client of every node sees relay "events" hold 6 materialized rows
    Given client "reader" is connected to node "<reader>"
    And the next page of partition 1 of RELAY "events" is held before a reply asks for it
    When client "reader" begins executing these Plexus commands in the background
      """
      SHOW RELAY events MATERIALIZED STATE record FORMAT JSON;
      """
    Then a reply is held before it asks for the page of partition 1 of RELAY "events"
    When these Plexus commands are executed on the leader node
      """
      RELOCATE RELAY events PARTITION 1 ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then within "60s" a client of every node sees relay "events" hold 6 materialized rows
    When the held page of partition 1 of RELAY "events" is released
    Then within "60s" the background Plexus execution reaches a successful outcome
    And the last command output is a state table with exactly these rows in this order
      | partition | branch.tenant | state.seq |
      | 0         | eta           | 2         |
      | 0         | lambda        | 5         |
      | 0         | xi            | 6         |
      | 1         | beta          | 1         |
      | 1         | gamma         | 3         |
      | 1         | kappa         | 4         |

    Examples:
      | reader |
      | node-1 |
      | node-2 |
      | node-3 |

  # A reply can have to wait for a partition. The operator need not: an interrupt stops the read at
  # once, changes nothing and leaves the session free for its next statement.
  Scenario Outline: An interrupted state read stops at once and frees its session on <cluster_size> nodes
    # The held page must not use up the time of the statement that follows it.
    Given node-1 starts with state-inspection-read-timeout = 5m
    And node-2 starts with state-inspection-read-timeout = 5m
    And node-3 starts with state-inspection-read-timeout = 5m
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE JAQ JSON CODEC event_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE VHOST edge interrupted-read-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      START;
      """
    When http payload is posted to node "node-1" with host "interrupted-read-{{test_id}}.example.com" path "/events"
      """
      [ {"tenant":"eta","seq":1}, {"tenant":"gamma","seq":2} ]
      """
    Then within "30s" a client of every node sees relay "events" hold 2 materialized rows
    Given client "reader" is connected to node "node-1"
    And the next page of partition 1 of RELAY "events" is held before a reply asks for it
    When client "reader" runs this state read in the background
      """
      SHOW RELAY events MATERIALIZED STATE record FORMAT JSON;
      """
    Then a reply is held before it asks for the page of partition 1 of RELAY "events"
    When the background state read is interrupted
    Then within "10s" the background state read ends as cancelled with nothing changed
    And within "10s" client "reader" completes these Plexus statements
      """
      SHOW RELAY events MATERIALIZED STATE record WHERE branch.tenant = 'eta';
      """
    When the held page of partition 1 of RELAY "events" is released

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A node learns that a partition is its own now before it has taken the partition over. A reply that
  # asks it meanwhile has to wait, for the node has none of the partition's rows yet and must not
  # answer that there are none. The same holds for a DESCRIBE that asks it for the number of rows.
  # Here node-2 already knows which branches the partition has, because it runs another relay of the
  # same branches.
  Scenario Outline: A reply through <reader> waits until a partition's new node has taken it over
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    # The reply waits while the partition moves, and that must not use up its time.
    And node-1 starts with state-inspection-read-timeout = 5m
    And node-2 starts with state-inspection-read-timeout = 5m
    And node-3 starts with state-inspection-read-timeout = 5m
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE JAQ JSON CODEC event_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY copied_events SCHEMA event PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE VHOST edge taken-over-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE JUNCTION copier FROM events PARAMETRIZED BY by_tenant
        TO copied_events INHERIT ALL FLUSH IMMEDIATE;
      START;
      RELOCATE RELAY events PARTITION 0 ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY events PARTITION 1 ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY copied_events PARTITION 1 ONTO NODE node-2 IGNORE PREFERENCES;
      """
    When http payload is posted to node "node-1" with host "taken-over-{{test_id}}.example.com" path "/events"
      """
      [
        {"tenant":"beta","seq":1}, {"tenant":"eta","seq":2}, {"tenant":"gamma","seq":3},
        {"tenant":"kappa","seq":4}, {"tenant":"lambda","seq":5}, {"tenant":"xi","seq":6}
      ]
      """
    Then within "30s" a client of every node sees relay "events" hold 6 materialized rows
    And within "30s" a client of every node sees relay "copied_events" hold 6 materialized rows
    Given client "reader" is connected to node "<reader>"
    And the next page of partition 1 of RELAY "events" is held before a reply asks for it
    When client "reader" begins executing these Plexus commands in the background
      """
      SHOW RELAY events MATERIALIZED STATE record FORMAT JSON;
      """
    Then a reply is held before it asks for the page of partition 1 of RELAY "events"
    Given ownership handoff for domain "{{domain}}" pauses before its schedule commit
    When these Plexus commands begin executing in the background as "move"
      """
      RELOCATE RELAY events PARTITION 1 ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then the ownership handoff commit pause for domain "{{domain}}" is reached
    When runtime installation on node "node-2" is paused
    And the ownership handoff commit pause for domain "{{domain}}" is released
    Then node "node-2" reaches its runtime installation pause
    Given client "observer" is connected to node "<reader>"
    When client "observer" runs this DESCRIBE in the background
      """
      DESCRIBE RELAY events;
      """
    Then within "30s" the background DESCRIBE has streamed these lines
      """
      partition 0: rows: 3
      """
    When the held page of partition 1 of RELAY "events" is released
    Then the background Plexus execution is still running after "2s"
    And the background DESCRIBE has streamed no line starting with "partition 1: rows:"
    When runtime installation on node "node-2" is released
    Then within "60s" background Plexus execution "move" reaches a successful outcome
    And within "60s" the background DESCRIBE completes with every unit in order
      """
      partition 0: rows: 3
      partition 1: rows: 3
      """
    And within "60s" the background Plexus execution reaches a successful outcome
    And the last command output is a state table with exactly these rows in this order
      | partition | branch.tenant | state.seq |
      | 0         | eta           | 2         |
      | 0         | lambda        | 5         |
      | 0         | xi            | 6         |
      | 1         | beta          | 1         |
      | 1         | gamma         | 3         |
      | 1         | kappa         | 4         |

    Examples:
      | reader |
      | node-1 |
      | node-2 |

  # A node that has just started takes statements before it runs its domains again. Until then it has
  # neither their state nor the functions that a condition calls.
  Scenario Outline: A reply through node "<reader>" waits until a node that has just started runs its state again on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    # The reply waits until the node goes on, and that must not use up its time.
    And node-1 starts with state-inspection-read-timeout = 5m
    And node-2 starts with state-inspection-read-timeout = 5m
    And node-3 starts with state-inspection-read-timeout = 5m
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE UDF is_late
        WITH ROTO_0_13
        ARGS (seq I64)
        RETURNS BOOL
        CODE $roto$
          fn is_late(seq: I64Column) -> BoolColumn {
              seq.gt_s(1)
          }
        $roto$;
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE JAQ JSON CODEC event_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 1 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE VHOST edge just-started-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      START;
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "relay" "events" is saved as placeholder "owner"
    When a node other than "{{owner}}", when the cluster has one, is saved as placeholder "other"
    And http payload is posted to node "node-1" with host "just-started-{{test_id}}.example.com" path "/events"
      """
      [ {"tenant":"gamma","seq":3}, {"tenant":"beta","seq":1}, {"tenant":"eta","seq":2} ]
      """
    Then within "30s" a client of every node sees relay "events" hold 3 materialized rows
    When the cluster is restarted while runtime installation on node "{{owner}}" waits
    Then node "{{owner}}" reaches its runtime installation pause
    Given client "reader" is connected to node "<reader>"
    When client "reader" begins executing these Plexus commands in the background
      """
      SHOW RELAY events MATERIALIZED STATE record WHERE udf::is_late(state.seq) FORMAT JSON;
      """
    Then the background Plexus execution is still running after "2s"
    When runtime installation on node "{{owner}}" is released
    Then within "60s" the background Plexus execution reaches a successful outcome
    And the last command output is a state table with exactly these rows in this order
      | partition | branch.tenant | state.seq |
      | 0         | eta           | 2         |
      | 0         | gamma         | 3         |

    Examples:
      | cluster_size | reader    |
      | 1            | {{owner}} |
      | 3            | {{owner}} |
      | 3            | {{other}} |

  # While a partition count changes, some keys still lie in partitions that only the former count
  # had. Once the last of them has moved those partitions are gone, also for a reply that was about
  # to ask one of them. It goes on by the partitions there are and reads every key once.
  Scenario Outline: A reply goes on when the change of the partition count it began under ends on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    # The reply waits while a key moves, and that must not use up its time.
    And node-1 starts with state-inspection-read-timeout = 5m
    And node-2 starts with state-inspection-read-timeout = 5m
    And node-3 starts with state-inspection-read-timeout = 5m
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE SCHEMA event_id ( seq I64 );
      CREATE JAQ JSON CODEC event_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY first_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge ending-change-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE DEDUPLICATOR remembered FROM events
        DEDUPLICATE ON SCHEMA event_id INHERIT seq MAX TIME 1h
        PARAMETRIZED BY by_tenant
        TO first_events INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    # Under four partitions eta and xi lie in 0, beta and gamma in 1, and kappa in 3. Under two only
    # kappa has to move, to 1.
    When http payload is posted to node "node-1" with host "ending-change-{{test_id}}.example.com" path "/events"
      """
      [
        {"tenant":"beta","seq":1}, {"tenant":"eta","seq":2}, {"tenant":"gamma","seq":3},
        {"tenant":"kappa","seq":4}, {"tenant":"xi","seq":6}
      ]
      """
    Given client "reader" is connected to node "node-1"
    And client "observer" is connected to node "node-1"
    Then within "30s" client "observer" sees deduplicator "remembered" hold 5 rows
    # The next record of a key takes what a deduplicator remembers of it to the new partition.
    Given the deduplicator key claim is paused before install and before forget
    When these Plexus commands are executed on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 2;
      """
    And http payload is posted to node "node-1" with host "ending-change-{{test_id}}.example.com" path "/events"
      """
      [ {"tenant":"kappa","seq":14} ]
      """
    Then the deduplicator key claim reaches the install pause
    Given the next page of partition 3 of DEDUPLICATOR "remembered" is held before a reply asks for it
    When client "reader" begins executing these Plexus commands in the background
      """
      SHOW DEDUPLICATOR remembered STATE keys FORMAT JSON;
      """
    Then a reply is held before it asks for the page of partition 3 of DEDUPLICATOR "remembered"
    When the deduplicator key claim's install pause is released
    Then the deduplicator key claim reaches the forget pause
    And within "30s" client "observer" sees deduplicator "remembered" hold 6 rows
    # The last key that moves ends the change.
    When the deduplicator key claim's forget pause is released
    Then within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" reports no partition transition
    When the held page of partition 3 of DEDUPLICATOR "remembered" is released
    Then within "60s" the background Plexus execution reaches a successful outcome
    And the last command output is a state table with exactly these rows in this order
      | partition | branch.tenant | state.seq |
      | 0         | eta           | 2         |
      | 0         | xi            | 6         |
      | 1         | beta          | 1         |
      | 1         | gamma         | 3         |
      | 1         | kappa         | 4         |
      | 1         | kappa         | 14        |

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A delete takes keys out of the middle of what a branch remembers. One of them is the key the
  # token names, another one no reply has shown yet. The keys around them keep their places, so the
  # next reply starts with the first key that was not shown. A forgotten key that comes again is a new
  # key and stands behind all others.
  Scenario Outline: A reply goes on behind a key that a DELETE took away in between on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( tenant STRING, txn_id I64 );
      CREATE SCHEMA dedup_key ( txn_id I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, txn_id integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY unique_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge deleted-between-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT event_ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM event_ingress MODE ACK MAX 64 ACK TIMEOUT 60s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING event_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE DEDUPLICATOR seen_txns FROM incoming
        DEDUPLICATE ON SCHEMA dedup_key INHERIT txn_id
        MAX TIME 1h PARAMETRIZED BY by_tenant
        TO unique_events INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    # Eta lies in partition 0 and gamma in 1. Each event waits for the one before it, so the keys of
    # a branch are first seen one after another.
    When these events are acknowledged within "60s" by node "node-1" host "deleted-between-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"eta","txn_id":1}
      {"tenant":"gamma","txn_id":1}
      {"tenant":"eta","txn_id":2}
      {"tenant":"gamma","txn_id":2}
      {"tenant":"eta","txn_id":3}
      {"tenant":"gamma","txn_id":3}
      {"tenant":"eta","txn_id":4}
      """
    Given client "reader" is connected to node "node-1"
    Then within "30s" client "reader" sees deduplicator "seen_txns" hold 7 rows
    When client "reader" saves a one row page of deduplicator "seen_txns" state
    And client "reader" executes these Plexus commands
      """
      DELETE DEDUPLICATOR seen_txns STATE keys WHERE state.txn_id = 1 OR state.txn_id = 3;
      """
    Then the typed state change report is
      """
      delete keys of deduplicator seen_txns
      partition 0: applied, examined 1, changed 1, rows 2, in flight 0
      partition 1: applied, examined 1, changed 1, rows 2, in flight 0
      """
    When these events are acknowledged within "60s" by node "node-1" host "deleted-between-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"eta","txn_id":1}
      """
    Then within "30s" client "reader" sees deduplicator "seen_txns" hold 4 rows
    When client "reader" reads everything behind the saved deduplicator "seen_txns" state page
    Then the last command output is a state table with exactly these rows in this order
      | partition | branch.tenant | state.txn_id |
      | 0         | eta           | 2            |
      | 0         | eta           | 4            |
      | 0         | eta           | 1            |
      | 1         | gamma         | 2            |

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @client_ingestor
  Scenario Outline: Branches stand in the order of their numbers and texts, a DECIMAL by its number, on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA trade ( desk STRING, price DECIMAL< 10, 2 >, lot I64 );
      CREATE PARAMETRIZER by_trade SCHEMA trade TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY trades SCHEMA trade PARAMETRIZED BY by_trade WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE CLIENT PRODUCER INGESTOR trades_in
        FROM SCHEMA trade
          MODE ACK PARALLEL MAX 4 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO trades INHERIT ALL
        PARAMETRIZED BY by_trade
          SET desk = message.desk, price = message.price, lot = message.lot
          FLUSH IMMEDIATE;
      START;
      """
    And client "app" is connected to the leader node
    When client "app" opens producer "trades" on ingestor "trades_in" expecting fields "desk STRING, price DECIMAL< 10, 2 >, lot I64"
    And producer "trades" submits batch "first" with rows
      | desk | price | lot |
      | b    | 1     | 1   |
      | a    | 100   | 1   |
      | a-1  | -3    | 1   |
      | a    | 0     | 10  |
      | a    | 19.90 | 7   |
      | a    | 0     | -3  |
      | a    | -0.05 | 10  |
      | a    | 0     | 2   |
    Then batch "first" completes
    And within "30s" a client of every node sees relay "trades" hold 8 materialized rows
    When client "app" executes these Plexus commands
      """
      SHOW RELAY trades MATERIALIZED STATE record FORMAT JSON;
      """
    Then the last state read returns the rows of these branches in this order
      """
      {"desk":"a","price":"-0.05","lot":10}
      {"desk":"a","price":"0.00","lot":-3}
      {"desk":"a","price":"0.00","lot":2}
      {"desk":"a","price":"0.00","lot":10}
      {"desk":"a","price":"19.90","lot":7}
      {"desk":"a","price":"100.00","lot":1}
      {"desk":"a-1","price":"-3.00","lot":1}
      {"desk":"b","price":"1.00","lot":1}
      """
    And these state tables are read to their end in replies of 1 rows through every node in turn
      | state table                            | row | follows |
      | RELAY trades MATERIALIZED STATE record |     |         |
    # A decimal compares by its number, whatever digits the constant is written with.
    And client "app" reads these state tables by examining only the branches listed
      | state table                            | condition                                                                                                                                   | rows | branches |
      | RELAY trades MATERIALIZED STATE record | branch.desk = 'a' AND branch.price = PARSE::< DECIMAL< 10, 2 > >('0')                                                                       | 3    | 3        |
      | RELAY trades MATERIALIZED STATE record | branch.desk = 'a' AND branch.price > PARSE::< DECIMAL< 40, 3 > >('-0.050') AND branch.price < CAST::< DECIMAL< 10, 2 > >(100)               | 4    | 4        |
      | RELAY trades MATERIALIZED STATE record | branch.desk = 'a' AND branch.price BETWEEN PARSE::< DECIMAL< 10, 2 > >('19.90') AND PARSE::< DECIMAL< 10, 2 > >('100.00') AND state.lot = 7 | 1    | 2        |

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
