@drained_branch_ttl
Feature: A branch's TTL counts from the moment the branch is drained
  A branch is drained once none of its parts holds a message in motion or waits for an answer. Its
  TTL starts there, so neither a quiet period nor a destination outage ends a branch that still has
  accepted work, and the branch expires one TTL after it let go of the last of it. State keeps no
  branch alive: the rows resting in a window go with it. Neither does what the branch's own
  generator makes, which is still delivered before the branch is removed, nor a session that reads
  slowly or not at all.

  # Each holder keeps its records for nine seconds, nearly twice the TTL, and then lets them go. A
  # reorderer lets go at its MAX TIME or its route's flush, whichever is first, so its flush is later.
  # In a cluster the processor runs on another node than the HTTP entry point.
  Scenario Outline: A branch whose records wait in <holder> outlives its TTL and expires one TTL after they are through on <cluster_size> nodes
    Given branch expiration scan interval is configured as "100ms"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA parcel (tenant STRING, seq I64);
      CREATE JAQ JSON CODEC parcel_codec TO SCHEMA parcel WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE SCHEMA parcel_order (seq I64);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5s MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY parcels SCHEMA parcel PARAMETRIZED BY by_tenant;
      CREATE RELAY released SCHEMA parcel PARAMETRIZED BY by_tenant;
      CREATE VHOST edge drained-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/parcels';
      CREATE HTTP ENDPOINT INGESTOR parcel_ingestor FROM ingress MODE ACK MAX 8 ACK TIMEOUT 2m
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING parcel_codec
        TO parcels INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH <ingestor_flush>;
      CREATE <processor>
        PARAMETRIZED BY by_tenant
        TO released INHERIT ALL FLUSH <processor_flush>;
      CREATE PLACEMENT holder FOR hold REQUIRE NODES WHERE node.name = '<holder_node>';
      START;
      """
    And these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION released_seen TO released;
      """
    And one http payload begins posting in the background with a completed graph acknowledgement to node "node-1" host "drained-{{test_id}}.example.com" path "/parcels"
      """
      [{"tenant":"acme","seq":1},{"tenant":"beta","seq":1},{"tenant":"acme","seq":2},{"tenant":"beta","seq":2}]
      """
    Then cluster observability metric "nervix_branches" with labels eventually totals 2
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      """
    And cluster observability metric "nervix_branches" with labels totals 2 throughout "7s"
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      """
    And within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"acme" | "seq":1
      "tenant":"beta" | "seq":1
      "tenant":"acme" | "seq":2
      "tenant":"beta" | "seq":2
      """
    And the background http publish succeeds
    # The records are through, and only now the TTL counts. The window ends long before the TTL, so a
    # read that a busy machine delays still finds the branches.
    And cluster observability metric "nervix_branches" with labels totals 2 throughout "1s"
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      """
    And cluster observability metric "nervix_branches" with labels eventually totals 0
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      """
    And cluster observability metric "nervix_branch_evictions_total" with labels eventually totals 2
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      reason="ttl"
      """

    Examples:
      | cluster_size | holder_node | holder                      | ingestor_flush              | processor                                                                  | processor_flush             |
      | 1            | node-1      | the ingestor's route buffer | EACH 9s MAX BATCH SIZE 1MiB | JUNCTION hold FROM parcels                                                 | IMMEDIATE                   |
      | 3            | node-2      | the ingestor's route buffer | EACH 9s MAX BATCH SIZE 1MiB | JUNCTION hold FROM parcels                                                 | IMMEDIATE                   |
      | 1            | node-1      | a collected batch           | IMMEDIATE                   | JUNCTION hold FROM parcels COLLECT FOR 9s                                  | IMMEDIATE                   |
      | 3            | node-2      | a collected batch           | IMMEDIATE                   | JUNCTION hold FROM parcels COLLECT FOR 9s                                  | IMMEDIATE                   |
      | 1            | node-1      | a detached junction's batch | IMMEDIATE                   | JUNCTION hold FROM parcels COLLECT FOR 9s DETACHED                         | IMMEDIATE                   |
      | 3            | node-2      | a detached junction's batch | IMMEDIATE                   | JUNCTION hold FROM parcels COLLECT FOR 9s DETACHED                         | IMMEDIATE                   |
      | 1            | node-1      | a junction's route buffer   | IMMEDIATE                   | JUNCTION hold FROM parcels                                                 | EACH 9s MAX BATCH SIZE 1MiB |
      | 3            | node-2      | a junction's route buffer   | IMMEDIATE                   | JUNCTION hold FROM parcels                                                 | EACH 9s MAX BATCH SIZE 1MiB |
      | 1            | node-1      | a reorderer                 | IMMEDIATE                   | REORDERER hold FROM parcels BY SCHEMA parcel_order INHERIT seq MAX TIME 9s | EACH 1m MAX BATCH SIZE 1MiB |
      | 3            | node-2      | a reorderer                 | IMMEDIATE                   | REORDERER hold FROM parcels BY SCHEMA parcel_order INHERIT seq MAX TIME 9s | EACH 1m MAX BATCH SIZE 1MiB |

  Scenario Outline: Records parked on REQUIRED WAIT keep their branches until the state they need arrives on <cluster_size> nodes
    Given branch expiration scan interval is configured as "100ms"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA parcel (tenant STRING, seq I64);
      CREATE JAQ JSON CODEC parcel_codec TO SCHEMA parcel WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE SCHEMA assignment (tenant STRING, dock STRING);
      CREATE JAQ JSON CODEC assignment_codec TO SCHEMA assignment WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE SCHEMA docked_parcel (tenant STRING, seq I64, dock STRING);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5s MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY parcels SCHEMA parcel PARAMETRIZED BY by_tenant;
      CREATE RELAY assignments SCHEMA assignment PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY docked SCHEMA docked_parcel PARAMETRIZED BY by_tenant;
      CREATE VHOST edge parked-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT parcel_ingress ON edge PATH '/parcels';
      CREATE HTTP ENDPOINT assignment_ingress ON edge PATH '/assignments';
      CREATE HTTP ENDPOINT INGESTOR parcel_ingestor FROM parcel_ingress MODE ACK MAX 8 ACK TIMEOUT 2m
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING parcel_codec
        TO parcels INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR assignment_ingestor FROM assignment_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING assignment_codec
        TO assignments INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE JUNCTION hold FROM parcels PARAMETRIZED BY by_tenant
        USING MATERIALIZED STATE assignments REQUIRED WAIT
        TO docked INHERIT ALL SET dock = relay_state.assignments.dock FLUSH IMMEDIATE;
      CREATE PLACEMENT holder FOR hold REQUIRE NODES WHERE node.name = '<holder_node>';
      START;
      """
    And these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION docked_seen TO docked;
      """
    And one http payload begins posting in the background with a completed graph acknowledgement to node "node-1" host "parked-{{test_id}}.example.com" path "/parcels"
      """
      [{"tenant":"acme","seq":1},{"tenant":"beta","seq":1},{"tenant":"acme","seq":2},{"tenant":"beta","seq":2}]
      """
    Then cluster observability metric "nervix_branches" with labels eventually totals 2
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      """
    And cluster observability metric "nervix_branches" with labels totals 2 throughout "7s"
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      """
    When http payload is posted to node "node-1" with host "parked-{{test_id}}.example.com" path "/assignments"
      """
      [{"tenant":"acme","dock":"north"},{"tenant":"beta","dock":"south"}]
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"acme" | "seq":1 | "dock":"north"
      "tenant":"beta" | "seq":1 | "dock":"south"
      "tenant":"acme" | "seq":2 | "dock":"north"
      "tenant":"beta" | "seq":2 | "dock":"south"
      """
    And the background http publish succeeds
    And cluster observability metric "nervix_branches" with labels totals 2 throughout "1s"
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      """
    And cluster observability metric "nervix_branches" with labels eventually totals 0
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      """

    Examples:
      | cluster_size | holder_node |
      | 1            | node-1      |
      | 3            | node-2      |

  # An emitter belongs to no branch. The records it cannot deliver reach the branches before it as
  # the answers their last parts wait for, across the reingestor as well.
  Scenario Outline: A destination down for longer than the TTL ends no branch before it and gets every record once it returns on <cluster_size> nodes
    Given branch expiration scan interval is configured as "100ms"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the ZeroMQ emission endpoint refuses connections
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA parcel (tenant STRING, region STRING, seq I64);
      CREATE JAQ JSON CODEC parcel_codec TO SCHEMA parcel WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE WIRE JSON SCHEMA parcel_wire MODE STRICT (tenant string, region string, seq integer);
      CREATE WIRE JSON CODEC parcel_wire_codec FROM WIRE SCHEMA parcel_wire TO SCHEMA parcel;
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE SCHEMA region_key (region STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 3s MAX BRANCHES 1024 EVICT LRU;
      CREATE PARAMETRIZER by_region SCHEMA region_key TTL 3s MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY parcels SCHEMA parcel PARAMETRIZED BY by_tenant;
      CREATE RELAY shipments SCHEMA parcel PARAMETRIZED BY by_region;
      CREATE VHOST edge outage-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/parcels';
      CREATE HTTP ENDPOINT INGESTOR parcel_ingestor FROM ingress MODE ACK MAX 8 ACK TIMEOUT 2m
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING parcel_codec
        TO parcels INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE REINGESTOR regroup FROM parcels ATTACHED
        TO shipments INHERIT ALL PARAMETRIZED BY by_region SET region = message.region
        FLUSH IMMEDIATE;
      CREATE ZEROMQ CLIENT warehouse CONFIG {
        'addr' = '{{zeromq_emit_addr}}',
        'bind' = 'false',
        'connect_timeout_ms' = '1000',
        'max_message_size' = '16777216'
      };
      CREATE ZEROMQ PUSH EMITTER published FROM shipments ATTACHED
        TO warehouse MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 1s
        ENCODE USING parcel_wire_codec INHERIT ALL FLUSH IMMEDIATE;
      CREATE PLACEMENT publisher FOR published REQUIRE NODES WHERE node.name = '<emitter_node>';
      START;
      """
    And one http payload begins posting in the background with a completed graph acknowledgement to node "node-1" host "outage-{{test_id}}.example.com" path "/parcels"
      """
      [{"tenant":"acme","region":"north","seq":1},{"tenant":"beta","region":"south","seq":1},
       {"tenant":"acme","region":"south","seq":2},{"tenant":"beta","region":"north","seq":2}]
      """
    Then cluster observability metric "nervix_branches" with labels eventually totals 2
      """
      domain="{{domain}}"
      parametrizer="by_region"
      """
    And cluster observability metric "nervix_branches" with labels totals 2 throughout "7s"
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      """
    And cluster observability metric "nervix_branches" with labels totals 2 throughout "1s"
      """
      domain="{{domain}}"
      parametrizer="by_region"
      """
    When a ZeroMQ peer starts listening on the emission endpoint
    Then within "30s" the observed broker receives exactly these payloads
      """
      {"tenant":"acme","region":"north","seq":1}
      {"tenant":"beta","region":"south","seq":1}
      {"tenant":"acme","region":"south","seq":2}
      {"tenant":"beta","region":"north","seq":2}
      """
    And the background http publish succeeds
    And cluster observability metric "nervix_branches" with labels eventually totals 0
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      """
    And cluster observability metric "nervix_branches" with labels eventually totals 0
      """
      domain="{{domain}}"
      parametrizer="by_region"
      """

    Examples:
      | cluster_size | emitter_node |
      | 1            | node-1       |
      | 3            | node-2       |

  # The detached reingestor sends no answer back, so by_tenant's branches are done when it has taken
  # their records. From there on the records are by_region's work, whose branches wait for the
  # destination's answer.
  Scenario Outline: A detached reingestor ends its producer's wait, and the branches it feeds count for themselves on <cluster_size> nodes
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers unscripted requests with "hold response until released"
    And branch expiration scan interval is configured as "100ms"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA parcel (region STRING, seq I64, tenant STRING);
      CREATE JAQ JSON CODEC parcel_codec TO SCHEMA parcel
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]' ON EMITTING '.';
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE SCHEMA region_key (region STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 3s MAX BRANCHES 1024 EVICT LRU;
      CREATE PARAMETRIZER by_region SCHEMA region_key TTL 3s MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY parcels SCHEMA parcel PARAMETRIZED BY by_tenant;
      CREATE RELAY shipments SCHEMA parcel PARAMETRIZED BY by_region;
      CREATE VHOST edge detached-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/parcels';
      CREATE HTTP ENDPOINT INGESTOR parcel_ingestor FROM ingress MODE ACK MAX 8 ACK TIMEOUT 2m
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING parcel_codec
        TO parcels INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE REINGESTOR regroup FROM parcels DETACHED
        TO shipments INHERIT ALL PARAMETRIZED BY by_region SET region = message.region
        FLUSH IMMEDIATE;
      CREATE HTTP CLIENT api CONFIG {
        'endpoint' = '{{http_receiver.api}}', 'timeout_ms' = 60000
      };
      CREATE HTTP REQUEST EMITTER published FROM shipments ATTACHED
        TO api METHOD 'POST' PATH '/shipments'
          ON RESPONSE 2xx OK
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING parcel_codec
        INHERIT ALL FLUSH IMMEDIATE;
      CREATE PLACEMENT publisher FOR published REQUIRE NODES WHERE node.name = '<emitter_node>';
      START;
      """
    And http payload is acknowledged within "60s" by node "node-1" with host "detached-{{test_id}}.example.com" path "/parcels"
      """
      [{"tenant":"acme","region":"north","seq":1},{"tenant":"beta","region":"south","seq":1}]
      """
    Then cluster observability metric "nervix_branches" with labels eventually totals 2
      """
      domain="{{domain}}"
      parametrizer="by_region"
      """
    And cluster observability metric "nervix_branches" with labels totals 2 throughout "7s"
      """
      domain="{{domain}}"
      parametrizer="by_region"
      """
    And cluster observability metric "nervix_branches" with labels eventually totals 0
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      """
    And cluster observability metric "nervix_branches" with labels totals 2 throughout "500ms"
      """
      domain="{{domain}}"
      parametrizer="by_region"
      """
    When HTTP receiver "api" releases its held responses with "respond 204"
    Then HTTP receiver "api" eventually captures requests that are
      """
      POST /shipments

      {"region": "north", "seq": 1, "tenant": "acme"}
      """
    And HTTP receiver "api" eventually captures requests that are
      """
      POST /shipments

      {"region": "south", "seq": 1, "tenant": "beta"}
      """
    And cluster observability metric "nervix_branches" with labels eventually totals 0
      """
      domain="{{domain}}"
      parametrizer="by_region"
      """
    And HTTP receiver "api" has captured exactly 2 requests

    Examples:
      | cluster_size | emitter_node |
      | 1            | node-1       |
      | 3            | node-2       |

  # Logical time runs at half the speed of the wall clock, so the TTL of five logical seconds takes ten
  # physical ones.
  Scenario Outline: A paced domain counts the TTL of a drained branch in logical time on <cluster_size> nodes
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers unscripted requests with "hold response until released"
    And branch expiration scan interval is configured as "100ms"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    # SKEW equals PERIOD, so every TIMESTAMP NOW row lies within SKEW of a reached tick center and
    # is admitted.
    And the leader node is configured with these Plexus commands
      """
      CREATE PACED DOMAIN {{domain}} WITH PERIOD 100ms SKEW 100ms;
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA parcel (tenant STRING, seq I64);
      CREATE JAQ JSON CODEC parcel_codec TO SCHEMA parcel
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]' ON EMITTING '.';
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5s MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY parcels SCHEMA parcel PARAMETRIZED BY by_tenant;
      CREATE VHOST edge paced-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/parcels';
      CREATE HTTP ENDPOINT INGESTOR parcel_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING parcel_codec TIMESTAMP NOW
        TO parcels INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP CLIENT api CONFIG {
        'endpoint' = '{{http_receiver.api}}', 'timeout_ms' = 60000
      };
      CREATE HTTP REQUEST EMITTER published FROM parcels ATTACHED
        TO api METHOD 'POST' PATH '/parcels'
          ON RESPONSE 2xx OK
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING parcel_codec
        INHERIT ALL FLUSH IMMEDIATE;
      CREATE PLACEMENT publisher FOR published REQUIRE NODES WHERE node.name = '<emitter_node>';
      START AT NOW TIME RATE 0.5;
      """
    And http payload is posted to node "node-1" with host "paced-{{test_id}}.example.com" path "/parcels"
      """
      [{"tenant":"acme","seq":1},{"tenant":"beta","seq":1}]
      """
    Then cluster observability metric "nervix_branches" with labels eventually totals 2
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      """
    And cluster observability metric "nervix_branches" with labels totals 2 throughout "12s"
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      """
    When HTTP receiver "api" releases its held responses with "respond 204"
    # Six physical seconds are only three logical ones.
    Then cluster observability metric "nervix_branches" with labels totals 2 throughout "6s"
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      """
    And cluster observability metric "nervix_branches" with labels eventually totals 0
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      """
    And HTTP receiver "api" has captured exactly 2 requests

    Examples:
      | cluster_size | emitter_node |
      | 1            | node-1       |
      | 3            | node-2       |

  # A window confirms a row when it takes it, so a row resting there is state: it keeps no branch
  # alive, and no source sends it again.
  Scenario Outline: A quiet key's branch expires with the rows resting in its window on <cluster_size> nodes
    Given branch expiration scan interval is configured as "100ms"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA parcel (tenant STRING, weight I64);
      CREATE JAQ JSON CODEC parcel_codec TO SCHEMA parcel WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE SCHEMA load (tenant STRING, parcels I64, weight I64);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 3s MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY parcels SCHEMA parcel PARAMETRIZED BY by_tenant;
      CREATE RELAY loads SCHEMA load PARAMETRIZED BY by_tenant;
      CREATE VHOST edge quiet-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/parcels';
      CREATE HTTP ENDPOINT INGESTOR parcel_ingestor FROM ingress MODE ACK MAX 8 ACK TIMEOUT 2m
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING parcel_codec
        TO parcels INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR triples FROM parcels WIDTH 3 MESSAGES STEP 3 MESSAGES
        PARAMETRIZED BY by_tenant
        TO loads SET tenant = FIRST(input.tenant), parcels = COUNT(input.weight),
          weight = SUM(input.weight);
      CREATE PLACEMENT holder FOR triples REQUIRE NODES WHERE node.name = '<holder_node>';
      START;
      """
    And these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION loads_seen TO loads;
      """
    And http payload is acknowledged within "60s" by node "node-1" with host "quiet-{{test_id}}.example.com" path "/parcels"
      """
      [{"tenant":"acme","weight":1},{"tenant":"beta","weight":5},{"tenant":"acme","weight":2},{"tenant":"beta","weight":6}]
      """
    Then cluster observability metric "nervix_branch_evictions_total" with labels eventually totals 2
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      reason="ttl"
      """
    And cluster observability metric "nervix_window_dropped_rows_total" with labels eventually totals 4
      """
      domain="{{domain}}"
      window="triples"
      """
    # Each key's next window starts empty: two rows from before would close it on the first new one.
    When http payload is acknowledged within "60s" by node "node-1" with host "quiet-{{test_id}}.example.com" path "/parcels"
      """
      [{"tenant":"acme","weight":10},{"tenant":"beta","weight":50},{"tenant":"acme","weight":20},
       {"tenant":"beta","weight":60},{"tenant":"acme","weight":30},{"tenant":"beta","weight":70}]
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"acme" | "parcels":3 | "weight":60
      "tenant":"beta" | "parcels":3 | "weight":180
      """
    And cluster observability metric "nervix_branch_evictions_total" with labels eventually totals 4
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      reason="ttl"
      """
    # Nothing rested in the windows that closed.
    And cluster observability metric "nervix_window_dropped_rows_total" with labels eventually totals 4
      """
      domain="{{domain}}"
      window="triples"
      """

    Examples:
      | cluster_size | holder_node |
      | 1            | node-1      |
      | 3            | node-2      |

  # The generator runs for as long as its branch lives, so its own output must not keep the branch
  # alive. Its route would hold a row for ten minutes, so only the end of the branch can send what
  # waits there when the TTL passes.
  Scenario Outline: A branch without input expires although its generator runs, and what that made is delivered on <cluster_size> nodes
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers unscripted requests with "respond 204"
    And branch expiration scan interval is configured as "100ms"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA reading (amount I64, tenant STRING);
      CREATE JAQ JSON CODEC reading_codec TO SCHEMA reading
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]' ON EMITTING '.';
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 3s MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY heartbeats SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE VHOST edge heartbeat-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec TIMESTAMP NOW
        TO readings INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE GENERATOR beat USING MATERIALIZED STATE readings EACH 500ms PARAMETRIZED BY by_tenant
        TO heartbeats SET tenant = branch.tenant, amount = relay_state.readings.amount
        FLUSH EACH 10m MAX BATCH SIZE 1MiB;
      CREATE HTTP CLIENT api CONFIG {
        'endpoint' = '{{http_receiver.api}}', 'timeout_ms' = 60000
      };
      CREATE HTTP REQUEST EMITTER published FROM heartbeats ATTACHED
        TO api METHOD 'POST' PATH '/heartbeats'
          ON RESPONSE 2xx OK
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING reading_codec
        INHERIT ALL FLUSH IMMEDIATE;
      CREATE PLACEMENT generator_owner FOR beat REQUIRE NODES WHERE node.name = '<generator_node>';
      START;
      """
    And http payload is posted to node "node-1" with host "heartbeat-{{test_id}}.example.com" path "/readings"
      """
      [{"tenant":"acme","amount":10},{"tenant":"beta","amount":20}]
      """
    Then cluster observability metric "nervix_branch_evictions_total" with labels eventually totals 2
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      reason="ttl"
      """
    And cluster observability metric "nervix_branches" with labels eventually totals 0
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      """
    And HTTP receiver "api" eventually captures requests that are
      """
      POST /heartbeats

      {"amount": 10, "tenant": "acme"}
      """
    And HTTP receiver "api" eventually captures requests that are
      """
      POST /heartbeats

      {"amount": 20, "tenant": "beta"}
      """

    Examples:
      | cluster_size | generator_node |
      | 1            | node-1         |
      | 3            | node-2         |

  # The destination takes the first generated row and answers nothing, so the emitter holds the rest.
  # The TTL passes meanwhile: the branches drain, which stops their generator, and they are removed
  # once the destination has answered.
  Scenario Outline: A branch whose generated output cannot be delivered drains until it is on <cluster_size> nodes
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers unscripted requests with "hold response until released"
    And branch expiration scan interval is configured as "100ms"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA reading (amount I64, tenant STRING);
      CREATE JAQ JSON CODEC reading_codec TO SCHEMA reading
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]' ON EMITTING '.';
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 3s MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY heartbeats SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE VHOST edge draining-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec TIMESTAMP NOW
        TO readings INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE GENERATOR beat USING MATERIALIZED STATE readings EACH 500ms PARAMETRIZED BY by_tenant
        TO heartbeats SET tenant = branch.tenant, amount = relay_state.readings.amount
        FLUSH IMMEDIATE;
      CREATE HTTP CLIENT api CONFIG {
        'endpoint' = '{{http_receiver.api}}', 'timeout_ms' = 60000
      };
      CREATE HTTP REQUEST EMITTER published FROM heartbeats ATTACHED
        TO api METHOD 'POST' PATH '/heartbeats'
          ON RESPONSE 2xx OK
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING reading_codec
        INHERIT ALL FLUSH IMMEDIATE;
      CREATE PLACEMENT generator_owner FOR beat REQUIRE NODES WHERE node.name = '<generator_node>';
      START;
      """
    And http payload is posted to node "node-1" with host "draining-{{test_id}}.example.com" path "/readings"
      """
      [{"tenant":"acme","amount":10},{"tenant":"beta","amount":20}]
      """
    Then HTTP receiver "api" eventually receives at least 1 request
    And cluster observability metric "nervix_branches" with labels totals 2 throughout "7s"
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      """
    # A subscription shows only what is made from now on. A living branch's generator would make a
    # row every half second.
    When these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION heartbeats_seen TO heartbeats;
      """
    Then the relay subscription does not receive a payload within "2s"
    # A new record of a draining branch's key waits until that branch is gone and starts a new one.
    When http payload is posted to node "node-1" with host "draining-{{test_id}}.example.com" path "/readings"
      """
      [{"tenant":"acme","amount":30}]
      """
    Then the relay subscription does not receive a payload within "1s"
    When HTTP receiver "api" releases its held responses with "respond 204"
    Then cluster observability metric "nervix_branch_evictions_total" with labels eventually totals 3
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      reason="ttl"
      """
    And within "30s" the relay subscription receives a payload
      """
      {"amount":30,"tenant":"acme"}
      """
    And HTTP receiver "api" eventually captures requests that are
      """
      POST /heartbeats

      {"amount": 30, "tenant": "acme"}
      """
    And cluster observability metric "nervix_branches" with labels eventually totals 0
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      """

    Examples:
      | cluster_size | generator_node |
      | 1            | node-1         |
      | 3            | node-2         |

  # The filler keeps the session's queue full while the scenario reads nothing from the session, so
  # the rows of the blocking subscription find no room there. The first record waits at the session,
  # and the others wait behind it in the relay, which answers for a record once it hands it on.
  Scenario Outline: A branch whose blocking subscription on <session_place> stopped reading expires, and the session is told what it missed on <cluster_size> nodes
    Given branch expiration scan interval is configured as "100ms"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA seed (text STRING);
      CREATE WIRE JSON SCHEMA seed_wire MODE STRICT (text string);
      CREATE WIRE JSON CODEC seed_codec FROM WIRE SCHEMA seed_wire TO SCHEMA seed;
      CREATE RELAY seeds SCHEMA seed UNPARAMETRIZED WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY fillers SCHEMA seed UNPARAMETRIZED;
      CREATE SCHEMA parcel (tenant STRING, seq I64);
      CREATE JAQ JSON CODEC parcel_codec TO SCHEMA parcel WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 3s MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY parcels SCHEMA parcel PARAMETRIZED BY by_tenant;
      CREATE VHOST edge unread-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT seed_ingress ON edge PATH '/seeds';
      CREATE HTTP ENDPOINT parcel_ingress ON edge PATH '/parcels';
      CREATE HTTP ENDPOINT INGESTOR seed_ingestor FROM seed_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING seed_codec TIMESTAMP NOW
        TO seeds INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR parcel_ingestor FROM parcel_ingress MODE ACK MAX 8 ACK TIMEOUT 2m
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING parcel_codec
        TO parcels INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE GENERATOR filler USING MATERIALIZED STATE seeds EACH 10ms UNPARAMETRIZED
        TO fillers SET text = repeat(relay_state.seeds.text, 4096) FLUSH IMMEDIATE;
      CREATE PLACEMENT holder FOR parcels REQUIRE NODES WHERE node.name = '<relay_node>';
      START;
      """
    And these Plexus commands are executed on node "<session_node>"
      """
      CREATE SUBSCRIPTION parcels_seen TO parcels BLOCKING;
      """
    And these Plexus commands are executed on the active session
      """
      CREATE SUBSCRIPTION fillers_seen TO fillers DROPPING;
      """
    And http payload is posted to node "node-1" with host "unread-{{test_id}}.example.com" path "/seeds"
      """
      {"text":"x"}
      """
    Then within "60s" node "<session_node>" observability metric "nervix_session_subscription_dropped_rows_total" with labels eventually reaches at least 1
      """
      domain="{{domain}}"
      relay="fillers"
      """
    When http payload is acknowledged within "10s" by node "node-1" with host "unread-{{test_id}}.example.com" path "/parcels"
      """
      [{"tenant":"acme","seq":1}]
      """
    And one http payload begins posting in the background with a completed graph acknowledgement to node "node-1" host "unread-{{test_id}}.example.com" path "/parcels"
      """
      [{"tenant":"acme","seq":2},{"tenant":"beta","seq":1},{"tenant":"beta","seq":2}]
      """
    Then cluster observability metric "nervix_branch_evictions_total" with labels eventually totals 2
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      reason="ttl"
      """
    And the background http publish succeeds
    And node "<session_node>" observability metric "nervix_session_subscription_dropped_rows_total" with labels eventually equals 4
      """
      domain="{{domain}}"
      relay="parcels"
      """
    And within "60s" the active session is told that subscription "parcels_seen" dropped 4 rows

    Examples:
      | cluster_size | relay_node | session_node | session_place    |
      | 1            | node-1     | node-1       | the relay's node |
      | 3            | node-2     | node-2       | the relay's node |
      | 3            | node-2     | node-1       | another node     |

  # The session's node runs nothing of the graph, so it asks the partition's owner for nothing and the
  # schedule doesn't name it. Its session holds back the relay all the same until it hears that the
  # branches end, also from an owner that took the partition over in the meantime. Everything but the
  # partition is moved off node-2 before the domain starts, so draining node-2 moves the partition
  # alone.
  Scenario Outline: A blocking subscription on a node that runs no part of the graph lets go of the branches that expire although their partition <partition_fate>
    Given a mock Kafka broker serves topic "unread_seeds_{{test_id}}"
    And the mock Kafka broker also serves topic "unread_parcels_{{test_id}}"
    And branch expiration scan interval is configured as "100ms"
    And the production sticky scheduler is configured
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CORDON NODE node-1;
      CORDON NODE node-3;
      CREATE SCHEMA seed (text STRING);
      CREATE WIRE JSON SCHEMA seed_wire MODE STRICT (text string);
      CREATE WIRE JSON CODEC seed_codec FROM WIRE SCHEMA seed_wire TO SCHEMA seed;
      CREATE RELAY seeds SCHEMA seed UNPARAMETRIZED WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY fillers SCHEMA seed UNPARAMETRIZED;
      CREATE SCHEMA parcel (tenant STRING, seq I64);
      CREATE JAQ JSON CODEC parcel_codec TO SCHEMA parcel WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 10s MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY parcels SCHEMA parcel PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT unread_kafka CONFIG { 'bootstrap.servers' = '{{mock_kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR seed_ingestor
        FROM unread_kafka TOPIC 'unread_seeds_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'unread_seeds_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING seed_codec TIMESTAMP NOW
        TO seeds INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC INGESTOR parcel_ingestor
        FROM unread_kafka TOPIC 'unread_parcels_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'unread_parcels_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING parcel_codec
        TO parcels INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE GENERATOR filler USING MATERIALIZED STATE seeds EACH 10ms UNPARAMETRIZED
        TO fillers SET text = repeat(relay_state.seeds.text, 4096) FLUSH IMMEDIATE;
      UNCORDON NODE node-1;
      RELOCATE RELAY seeds ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY fillers ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY parcels ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE INGESTOR seed_ingestor ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE INGESTOR parcel_ingestor ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE GENERATOR filler ONTO NODE node-1 IGNORE PREFERENCES;
      START;
      """
    And these Plexus commands are executed on node "node-3"
      """
      CREATE SUBSCRIPTION parcels_seen TO parcels BLOCKING;
      """
    And these Plexus commands are executed on the active session
      """
      CREATE SUBSCRIPTION fillers_seen TO fillers DROPPING;
      """
    And mock Kafka message is published to topic "unread_seeds_{{test_id}}"
      """
      {"text":"x"}
      """
    Then within "60s" node "node-3" observability metric "nervix_session_subscription_dropped_rows_total" with labels eventually reaches at least 1
      """
      domain="{{domain}}"
      relay="fillers"
      """
    When mock Kafka message is published to topic "unread_parcels_{{test_id}}"
      """
      [{"tenant":"acme","seq":1},{"tenant":"beta","seq":1}]
      """
    Then node "node-2" observability metric "nervix_branches" with labels eventually equals 2
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      """
    When these Plexus commands begin executing in the background
      """
      <commands>
      """
    Then the background Plexus execution succeeds
    And cluster observability metric "nervix_branch_evictions_total" with labels eventually totals 2
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      reason="ttl"
      """
    And node "node-3" observability metric "nervix_session_subscription_dropped_rows_total" with labels eventually equals 2
      """
      domain="{{domain}}"
      relay="parcels"
      """
    And within "60s" the active session is told that subscription "parcels_seen" dropped 2 rows

    Examples:
      | commands             | partition_fate        |
      | SHOW CLUSTER STATUS; | stays where it is     |
      | DRAIN NODE node-2;   | moves to another node |

  # While its branch lives, a blocking subscription holds the producers back for as long as its
  # session does not read. The relay keeps two batches, so the later records cannot reach the emitter.
  Scenario Outline: A blocking subscription holds back the producers of a living branch on <cluster_size> nodes
    Given HTTP receiver "api" is running
    And HTTP receiver "api" answers unscripted requests with "respond 204"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA seed (text STRING);
      CREATE WIRE JSON SCHEMA seed_wire MODE STRICT (text string);
      CREATE WIRE JSON CODEC seed_codec FROM WIRE SCHEMA seed_wire TO SCHEMA seed;
      CREATE RELAY seeds SCHEMA seed UNPARAMETRIZED WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY fillers SCHEMA seed UNPARAMETRIZED;
      CREATE SCHEMA parcel (seq I64, tenant STRING);
      CREATE JAQ JSON CODEC parcel_codec TO SCHEMA parcel
        WITH JAQ TRANSFORMATIONS ON INGESTION '.' ON EMITTING '.';
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY parcels SCHEMA parcel PARAMETRIZED BY by_tenant CAPACITY 2;
      CREATE VHOST edge held-back-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT seed_ingress ON edge PATH '/seeds';
      CREATE HTTP ENDPOINT parcel_ingress ON edge PATH '/parcels';
      CREATE HTTP ENDPOINT INGESTOR seed_ingestor FROM seed_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING seed_codec TIMESTAMP NOW
        TO seeds INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR parcel_ingestor FROM parcel_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING parcel_codec
        TO parcels INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE GENERATOR filler USING MATERIALIZED STATE seeds EACH 10ms UNPARAMETRIZED
        TO fillers SET text = repeat(relay_state.seeds.text, 4096) FLUSH IMMEDIATE;
      CREATE HTTP CLIENT api CONFIG {
        'endpoint' = '{{http_receiver.api}}', 'timeout_ms' = 60000
      };
      CREATE HTTP REQUEST EMITTER published FROM parcels ATTACHED
        TO api METHOD 'POST' PATH '/parcels'
          ON RESPONSE 2xx OK
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING parcel_codec
        INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION parcels_seen TO parcels BLOCKING;
      """
    And these Plexus commands are executed on the active session
      """
      CREATE SUBSCRIPTION fillers_seen TO fillers DROPPING;
      """
    And http payload is posted to node "node-1" with host "held-back-{{test_id}}.example.com" path "/seeds"
      """
      {"text":"x"}
      """
    Then within "60s" node "node-1" observability metric "nervix_session_subscription_dropped_rows_total" with labels eventually reaches at least 1
      """
      domain="{{domain}}"
      relay="fillers"
      """
    When http payload is posted to node "node-1" with host "held-back-{{test_id}}.example.com" path "/parcels"
      """
      {"tenant":"acme","seq":1}
      """
    And http payload is posted to node "node-1" with host "held-back-{{test_id}}.example.com" path "/parcels"
      """
      {"tenant":"beta","seq":2}
      """
    And http payload is posted to node "node-1" with host "held-back-{{test_id}}.example.com" path "/parcels"
      """
      {"tenant":"acme","seq":3}
      """
    And http payload is posted to node "node-1" with host "held-back-{{test_id}}.example.com" path "/parcels"
      """
      {"tenant":"beta","seq":4}
      """
    And http payload is posted to node "node-1" with host "held-back-{{test_id}}.example.com" path "/parcels"
      """
      {"tenant":"acme","seq":5}
      """
    And http payload is posted to node "node-1" with host "held-back-{{test_id}}.example.com" path "/parcels"
      """
      {"tenant":"beta","seq":6}
      """
    And http payload is posted to node "node-1" with host "held-back-{{test_id}}.example.com" path "/parcels"
      """
      {"tenant":"acme","seq":7}
      """
    And http payload is posted to node "node-1" with host "held-back-{{test_id}}.example.com" path "/parcels"
      """
      {"tenant":"beta","seq":8}
      """
    Then HTTP receiver "api" eventually captures requests that are
      """
      POST /parcels

      {"seq": 1, "tenant": "acme"}
      """
    When physical time passes for "3s"
    Then HTTP receiver "api" captured no request whose body contains '"seq": 8'
    When the active session reads its frames for "10s"
    Then HTTP receiver "api" eventually captures requests that are
      """
      POST /parcels

      {"seq": 7, "tenant": "acme"}
      """
    And HTTP receiver "api" eventually captures requests that are
      """
      POST /parcels

      {"seq": 8, "tenant": "beta"}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # Under four partitions eta stays where it is, and xi moves under eight. The deduplicator keeps both
  # keys and parks their records, whose state is missing. xi gets no further record, so its old
  # partition holds it until the parked record is through and one TTL has passed.
  Scenario Outline: A retired partition epoch waits for a parked record and retires one TTL after it on <cluster_size> nodes
    Given branch expiration scan interval is configured as "100ms"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA parcel (tenant STRING, seq I64);
      CREATE JAQ JSON CODEC parcel_codec TO SCHEMA parcel WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE SCHEMA assignment (tenant STRING, dock STRING);
      CREATE JAQ JSON CODEC assignment_codec TO SCHEMA assignment WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE SCHEMA docked_parcel (tenant STRING, seq I64, dock STRING);
      CREATE SCHEMA parcel_key (seq I64);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 3s PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY parcels SCHEMA parcel PARAMETRIZED BY by_tenant;
      CREATE RELAY assignments SCHEMA assignment PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY docked SCHEMA docked_parcel PARAMETRIZED BY by_tenant;
      CREATE VHOST edge epoch-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT parcel_ingress ON edge PATH '/parcels';
      CREATE HTTP ENDPOINT assignment_ingress ON edge PATH '/assignments';
      CREATE HTTP ENDPOINT INGESTOR parcel_ingestor FROM parcel_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING parcel_codec
        TO parcels INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR assignment_ingestor FROM assignment_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING assignment_codec
        TO assignments INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE DEDUPLICATOR distinct_parcels FROM parcels
        DEDUPLICATE ON SCHEMA parcel_key INHERIT seq MAX TIME 10m PARAMETRIZED BY by_tenant
        USING MATERIALIZED STATE assignments REQUIRED WAIT
        TO docked INHERIT ALL SET dock = relay_state.assignments.dock FLUSH IMMEDIATE;
      START;
      """
    And these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION docked_seen TO docked;
      """
    And http payload is posted to node "node-1" with host "epoch-{{test_id}}.example.com" path "/parcels"
      """
      [{"tenant":"eta","seq":1},{"tenant":"xi","seq":1}]
      """
    Then cluster observability metric "nervix_branches" with labels eventually totals 2
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;
      """
    # The TTL passes twice while the records are parked.
    And physical time passes for "7s"
    Then within "10s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" contains
      """
      previous partitions: 4
      """
    When http payload is posted to node "node-1" with host "epoch-{{test_id}}.example.com" path "/assignments"
      """
      [{"tenant":"eta","dock":"north"},{"tenant":"xi","dock":"south"}]
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"eta" | "seq":1 | "dock":"north"
      "tenant":"xi" | "seq":1 | "dock":"south"
      """
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "node-1" reports no partition transition
    And cluster observability metric "nervix_branches" with labels eventually totals 0
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A node that started again follows no partition's table until the owner sends it one, so it cannot
  # say what it has in motion. No record comes after it returned, so the owner publishes nothing and
  # has to notice that by itself. In a cluster the processor runs on the node that starts again, and
  # the partition of its branches follows the relays to another one.
  Scenario Outline: Branches expire one TTL after their last record although a node that runs a part of them started again on <cluster_size> nodes
    Given branch expiration scan interval is configured as "100ms"
    And the production sticky scheduler is configured
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA parcel (tenant STRING, seq I64);
      CREATE JAQ JSON CODEC parcel_codec TO SCHEMA parcel WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 15s MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY parcels SCHEMA parcel PARAMETRIZED BY by_tenant;
      CREATE RELAY passed SCHEMA parcel PARAMETRIZED BY by_tenant;
      CREATE VHOST edge restarted-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/parcels';
      CREATE HTTP ENDPOINT INGESTOR parcel_ingestor FROM ingress MODE ACK MAX 8 ACK TIMEOUT 2m
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING parcel_codec
        TO parcels INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE JUNCTION pass FROM parcels
        PARAMETRIZED BY by_tenant
        TO passed INHERIT ALL FLUSH IMMEDIATE;
      CREATE PLACEMENT parcels_home FOR parcels REQUIRE NODES WHERE node.name = 'node-1';
      CREATE PLACEMENT passed_home FOR passed REQUIRE NODES WHERE node.name = 'node-1';
      CREATE PLACEMENT pass_home FOR pass REQUIRE NODES WHERE node.name = '<restarted_node>';
      START;
      """
    And http payload is acknowledged within "30s" by node "node-1" with host "restarted-{{test_id}}.example.com" path "/parcels"
      """
      [{"tenant":"acme","seq":1},{"tenant":"beta","seq":1}]
      """
    Then cluster observability metric "nervix_branches" with labels eventually totals 2
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      """
    When node "<restarted_node>" is stopped
    And node "<restarted_node>" is started
    Then cluster observability metric "nervix_branch_evictions_total" with labels eventually totals 2
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      reason="ttl"
      """
    And cluster observability metric "nervix_branches" with labels eventually totals 0
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      """

    Examples:
      | cluster_size | restarted_node |
      | 1            | node-1         |
      | 3            | node-3         |

  # An HTTP entry point takes input on every node, and a record can rest in its route's buffer on a
  # node that runs nothing else. The partition's owner forgets who placed a branch when it starts
  # again, and a new owner never knew. It has to ask that node all the same before it ends a branch.
  # The record rests for much longer than the TTL.
  Scenario: A record that rests on a node which only takes input keeps its branch although the owner of its partition starts again
    Given branch expiration scan interval is configured as "100ms"
    And the production sticky scheduler is configured
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CORDON NODE node-1;
      CORDON NODE node-3;
      CREATE SCHEMA parcel (tenant STRING, seq I64);
      CREATE JAQ JSON CODEC parcel_codec TO SCHEMA parcel WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5s MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY parcels SCHEMA parcel PARAMETRIZED BY by_tenant;
      CREATE VHOST edge listened-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/parcels';
      CREATE HTTP ENDPOINT INGESTOR parcel_ingestor FROM ingress MODE ACK MAX 8 ACK TIMEOUT 2m
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING parcel_codec
        TO parcels INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH EACH 45s MAX BATCH SIZE 1MiB;
      START;
      """
    And these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION parcels_seen TO parcels;
      """
    And one http payload begins posting in the background with a completed graph acknowledgement to node "node-3" host "listened-{{test_id}}.example.com" path "/parcels"
      """
      [{"tenant":"acme","seq":1}]
      """
    Then node "node-2" observability metric "nervix_branches" with labels eventually equals 1
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      """
    When node "node-2" is stopped
    And node "node-2" is started
    Then node "node-2" observability metric "nervix_branches" with labels eventually equals 1
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      """
    And cluster observability metric "nervix_branches" with labels eventually totals 1
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      """
    And cluster observability metric "nervix_branches" with labels totals 1 throughout "8s"
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      """
    And within "90s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"acme" | "seq":1
      """
    And the background http publish succeeds
    And cluster observability metric "nervix_branch_evictions_total" with labels eventually totals 1
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      reason="ttl"
      """

  Scenario: A record that rests on a node which only takes input keeps its branch although its partition moves to another node
    Given branch expiration scan interval is configured as "100ms"
    And the production sticky scheduler is configured
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CORDON NODE node-1;
      CORDON NODE node-3;
      CREATE SCHEMA parcel (tenant STRING, seq I64);
      CREATE JAQ JSON CODEC parcel_codec TO SCHEMA parcel WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5s MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY parcels SCHEMA parcel PARAMETRIZED BY by_tenant;
      CREATE VHOST edge listened-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/parcels';
      CREATE HTTP ENDPOINT INGESTOR parcel_ingestor FROM ingress MODE ACK MAX 8 ACK TIMEOUT 2m
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING parcel_codec
        TO parcels INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH EACH 45s MAX BATCH SIZE 1MiB;
      START;
      """
    And these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION parcels_seen TO parcels;
      """
    And one http payload begins posting in the background with a completed graph acknowledgement to node "node-3" host "listened-{{test_id}}.example.com" path "/parcels"
      """
      [{"tenant":"acme","seq":1}]
      """
    Then node "node-2" observability metric "nervix_branches" with labels eventually equals 1
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      """
    When these Plexus commands begin executing in the background
      """
      UNCORDON NODE node-1;
      DRAIN NODE node-2;
      """
    Then the background Plexus execution succeeds
    And node "node-1" observability metric "nervix_branches" with labels eventually equals 1
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      """
    And cluster observability metric "nervix_branches" with labels eventually totals 1
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      """
    And cluster observability metric "nervix_branches" with labels totals 1 throughout "8s"
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      """
    And within "90s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"acme" | "seq":1
      """
    And the background http publish succeeds
    And cluster observability metric "nervix_branch_evictions_total" with labels eventually totals 1
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      reason="ttl"
      """

  # After a crash a reorderer has its rows only from the copy it saved. The servers return after the
  # TTL has passed, so a branch would end, and its rows with it, if the rows of that copy did not
  # count, or if a server looked for quiet branches before the reorderer had them back. In a cluster
  # the reorderer runs on another server than the relays, whose server decides about the branches.
  Scenario Outline: The rows a reorderer had saved before a crash keep their branches until they are through on <cluster_size> nodes
    Given a mock Kafka broker serves topic "crashed_released_{{test_id}}"
    And mock Kafka topic "crashed_released_{{test_id}}" is observed
    And a <cluster_size> node nervix-server process cluster is started with state snapshot interval "100ms" and branch expiration scan interval "100ms"
    And the server process cluster is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA parcel (tenant STRING, seq I64);
      CREATE WIRE JSON SCHEMA parcel_wire MODE STRICT (tenant string, seq integer);
      CREATE WIRE JSON CODEC parcel_codec FROM WIRE SCHEMA parcel_wire TO SCHEMA parcel;
      CREATE SCHEMA parcel_order (seq I64);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 3s MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY parcels SCHEMA parcel PARAMETRIZED BY by_tenant;
      CREATE RELAY released SCHEMA parcel PARAMETRIZED BY by_tenant;
      CREATE VHOST edge crashed-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/parcels';
      CREATE HTTP ENDPOINT INGESTOR parcel_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING parcel_codec
        TO parcels INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE REORDERER hold FROM parcels BY SCHEMA parcel_order INHERIT seq MAX TIME 30s
        PARAMETRIZED BY by_tenant
        TO released INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      CREATE KAFKA CLIENT released_kafka CONFIG { 'bootstrap.servers' = '{{mock_kafka_addr}}' };
      CREATE KAFKA TOPIC EMITTER released_parcels FROM released
        TO released_kafka TOPIC 'crashed_released_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
          ENCODE USING parcel_codec
        INHERIT ALL FLUSH IMMEDIATE;
      CREATE PLACEMENT parcels_home FOR parcels REQUIRE NODES WHERE node.name = 'node-1';
      CREATE PLACEMENT released_home FOR released REQUIRE NODES WHERE node.name = 'node-1';
      CREATE PLACEMENT hold_home FOR hold REQUIRE NODES WHERE node.name = '<holder_node>';
      START;
      """
    When http payload is posted to server process node "node-1" with host "crashed-{{test_id}}.example.com" path "/parcels"
      """
      {"tenant":"acme","seq":3}
      """
    And http payload is posted to server process node "node-1" with host "crashed-{{test_id}}.example.com" path "/parcels"
      """
      {"tenant":"beta","seq":6}
      """
    And http payload is posted to server process node "node-1" with host "crashed-{{test_id}}.example.com" path "/parcels"
      """
      {"tenant":"acme","seq":1}
      """
    And http payload is posted to server process node "node-1" with host "crashed-{{test_id}}.example.com" path "/parcels"
      """
      {"tenant":"beta","seq":4}
      """
    # The reorderer saves what it holds within little more than a second.
    And physical time passes for "4s"
    And all server processes receive SIGKILL
    And all server processes restart from their existing databases
    Then within "90s" the observed broker receives payloads keeping the order of each key
      """
      "tenant":"acme" | "seq":1
      "tenant":"acme" | "seq":3
      "tenant":"beta" | "seq":4
      "tenant":"beta" | "seq":6
      """
    # The rows are through, and now the TTL counts.
    And within "60s" the server process cluster describes the relay "parcels WHERE (tenant = 'acme')" with
      """
      not exists
      """
    And within "60s" the server process cluster describes the relay "parcels WHERE (tenant = 'beta')" with
      """
      not exists
      """
    And the observed broker does not receive a payload within "3s"

    Examples:
      | cluster_size | holder_node |
      | 1            | node-1      |
      | 3            | node-3      |
