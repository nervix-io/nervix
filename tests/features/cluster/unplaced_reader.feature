@unplaced_reader
Feature: A relay whose reader is placed on no node pauses via backpressure and never falsely confirms delivery

  # While internal reconfiguration (such as CORDON NODE plus a node stopping) leaves a relay's
  # consumer assigned to no node (owner=-), the relay's owner pauses via backpressure without
  # holding its dispatch gate, so schedule installation never deadlocks and no accepted record is
  # lost or prematurely acknowledged (for both MODE ACK and MODE NO ACK sources). Once a node runs
  # the consumer again, the original held record arrives once. During a whole-cluster stop while a
  # destination is down, stopping nodes never confirm paused records as delivered, so Kafka keeps
  # its offset and redelivers them after restart. A dropped consumer still releases records as done.

  Scenario: An HTTP MODE ACK request pauses while its emitter is unplaced and delivers once placed
    Given HTTP receiver "sink" is running
    And HTTP receiver "sink" answers unscripted requests with "respond 200"
    And runtime replication is configured with replica count 0 and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    Then the current leader node is saved as placeholder "leader"
    And a node other than placeholder "leader" is saved as placeholder "owner"
    And a node other than placeholders "leader" and "owner" is saved as placeholder "survivor"
    When these Plexus statements are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( id STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( id string );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge unplaced-emitter-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT intake ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR source FROM intake MODE ACK MAX 2 ACK TIMEOUT 2m
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT sink_api CONFIG {
        endpoint = '{{http_receiver.sink}}', timeout_ms = 5000
      };
      CREATE HTTP REQUEST EMITTER published FROM events
        TO sink_api
          METHOD 'POST' PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
          ENCODE USING event_codec
        INHERIT ALL FLUSH IMMEDIATE;
      RELOCATE RELAY events ONTO NODE {{leader}} IGNORE PREFERENCES;
      RELOCATE EMITTER published ONTO NODE {{owner}} IGNORE PREFERENCES;
      START;
      """
    And endpoint request "first" is posted on node "{{leader}}" host "unplaced-emitter-{{test_id}}.example.com" path "/events"
      """
      {"id":"first"}
      """
    Then endpoint request "first" answers HTTP 200
    And HTTP receiver "sink" request 1 carries this JSON value
      """
      {"id":"first"}
      """
    When these Plexus statements are executed through the client on node "{{leader}}"
      """
      CORDON NODE {{leader}};
      CORDON NODE {{survivor}};
      """
    And node "{{owner}}" is stopped
    Then within "60s" node "{{leader}}" eventually reports status containing "raft member '{{owner}}' is marked unavailable"
    And within "60s" node "{{leader}}" eventually reports status containing "- domain={{domain}} kind=emitter name=published owner=- replicas=-"
    When endpoint request "paused" is posted on node "{{leader}}" host "unplaced-emitter-{{test_id}}.example.com" path "/events"
      """
      {"id":"paused"}
      """
    Then endpoint request "paused" has not answered within "3s"
    # The relay is empty, and its one sender waits for the emitter to get a node.
    And node "{{leader}}" observability metric "nervix_relay_waiting_senders" with labels eventually equals 1
      """
      domain="{{domain}}"
      relay="events"
      """
    When these Plexus statements are executed through the client on node "{{leader}}"
      """
      UNCORDON NODE {{leader}};
      """
    Then within "60s" node "{{leader}}" eventually reports status containing "- domain={{domain}} kind=emitter name=published owner={{leader}}"
    And endpoint request "paused" answers HTTP 200
    And node "{{leader}}" observability metric "nervix_relay_waiting_senders" with labels eventually equals 0
      """
      domain="{{domain}}"
      relay="events"
      """
    And HTTP receiver "sink" request 2 carries this JSON value
      """
      {"id":"paused"}
      """
    When endpoint request "second" is posted on node "{{leader}}" host "unplaced-emitter-{{test_id}}.example.com" path "/events"
      """
      {"id":"second"}
      """
    Then endpoint request "second" answers HTTP 200
    And HTTP receiver "sink" request 3 carries this JSON value
      """
      {"id":"second"}
      """

  Scenario: An HTTP MODE ACK request pauses while its junction is unplaced and delivers once placed
    Given HTTP receiver "sink" is running
    And HTTP receiver "sink" answers unscripted requests with "respond 200"
    And runtime replication is configured with replica count 0 and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    Then the current leader node is saved as placeholder "leader"
    And a node other than placeholder "leader" is saved as placeholder "owner"
    And a node other than placeholders "leader" and "owner" is saved as placeholder "survivor"
    When these Plexus statements are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( id STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( id string );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE RELAY outgoing SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge unplaced-junction-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT intake ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR source FROM intake MODE ACK MAX 2 ACK TIMEOUT 2m
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE JUNCTION forward FROM events UNPARAMETRIZED TO outgoing INHERIT ALL FLUSH IMMEDIATE;
      CREATE HTTP CLIENT sink_api CONFIG {
        endpoint = '{{http_receiver.sink}}', timeout_ms = 5000
      };
      CREATE HTTP REQUEST EMITTER published FROM outgoing
        TO sink_api
          METHOD 'POST' PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
          ENCODE USING event_codec
        INHERIT ALL FLUSH IMMEDIATE;
      RELOCATE RELAY events ONTO NODE {{leader}} IGNORE PREFERENCES;
      RELOCATE RELAY outgoing ONTO NODE {{leader}} IGNORE PREFERENCES;
      RELOCATE EMITTER published ONTO NODE {{leader}} IGNORE PREFERENCES;
      RELOCATE JUNCTION forward ONTO NODE {{owner}} IGNORE PREFERENCES;
      START;
      """
    And endpoint request "first" is posted on node "{{leader}}" host "unplaced-junction-{{test_id}}.example.com" path "/events"
      """
      {"id":"first"}
      """
    Then endpoint request "first" answers HTTP 200
    And HTTP receiver "sink" request 1 carries this JSON value
      """
      {"id":"first"}
      """
    When these Plexus statements are executed through the client on node "{{leader}}"
      """
      CORDON NODE {{leader}};
      CORDON NODE {{survivor}};
      """
    And node "{{owner}}" is stopped
    Then within "60s" node "{{leader}}" eventually reports status containing "raft member '{{owner}}' is marked unavailable"
    And within "60s" node "{{leader}}" eventually reports status containing "- domain={{domain}} kind=junction name=forward owner=- replicas=-"
    When endpoint request "paused" is posted on node "{{leader}}" host "unplaced-junction-{{test_id}}.example.com" path "/events"
      """
      {"id":"paused"}
      """
    Then endpoint request "paused" has not answered within "3s"
    When these Plexus statements are executed through the client on node "{{leader}}"
      """
      UNCORDON NODE {{leader}};
      """
    Then within "60s" node "{{leader}}" eventually reports status containing "- domain={{domain}} kind=junction name=forward owner={{leader}}"
    And endpoint request "paused" answers HTTP 200
    And HTTP receiver "sink" request 2 carries this JSON value
      """
      {"id":"paused"}
      """

  Scenario: An HTTP MODE NO ACK record is kept while its emitter is unplaced and delivers once placed
    Given HTTP receiver "sink" is running
    And HTTP receiver "sink" answers unscripted requests with "respond 200"
    And runtime replication is configured with replica count 0 and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    Then the current leader node is saved as placeholder "leader"
    And a node other than placeholder "leader" is saved as placeholder "owner"
    And a node other than placeholders "leader" and "owner" is saved as placeholder "survivor"
    When these Plexus statements are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( id STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( id string );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge unplaced-noack-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT intake ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR source FROM intake MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT sink_api CONFIG {
        endpoint = '{{http_receiver.sink}}', timeout_ms = 5000
      };
      CREATE HTTP REQUEST EMITTER published FROM events
        TO sink_api
          METHOD 'POST' PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
          ENCODE USING event_codec
        INHERIT ALL FLUSH IMMEDIATE;
      RELOCATE RELAY events ONTO NODE {{leader}} IGNORE PREFERENCES;
      RELOCATE EMITTER published ONTO NODE {{owner}} IGNORE PREFERENCES;
      START;
      """
    And endpoint request "first" is posted on node "{{leader}}" host "unplaced-noack-{{test_id}}.example.com" path "/events"
      """
      {"id":"first"}
      """
    Then endpoint request "first" answers HTTP 202
    And HTTP receiver "sink" eventually receives at least 1 request
    And HTTP receiver "sink" request 1 carries this JSON value
      """
      {"id":"first"}
      """
    When these Plexus statements are executed through the client on node "{{leader}}"
      """
      CORDON NODE {{leader}};
      CORDON NODE {{survivor}};
      """
    And node "{{owner}}" is stopped
    Then within "60s" node "{{leader}}" eventually reports status containing "raft member '{{owner}}' is marked unavailable"
    And within "60s" node "{{leader}}" eventually reports status containing "- domain={{domain}} kind=emitter name=published owner=- replicas=-"
    When endpoint request "kept" is posted on node "{{leader}}" host "unplaced-noack-{{test_id}}.example.com" path "/events"
      """
      {"id":"kept"}
      """
    Then endpoint request "kept" answers HTTP 202
    When these Plexus statements are executed through the client on node "{{leader}}"
      """
      UNCORDON NODE {{leader}};
      """
    Then within "60s" node "{{leader}}" eventually reports status containing "- domain={{domain}} kind=emitter name=published owner={{leader}}"
    And HTTP receiver "sink" eventually receives at least 2 requests
    And HTTP receiver "sink" request 2 carries this JSON value
      """
      {"id":"kept"}
      """

  Scenario: A Kafka source keeps its offset while its emitter is unplaced and delivers once placed
    Given Kafka is running
    And HTTP receiver "sink" is running
    And HTTP receiver "sink" answers unscripted requests with "respond 200"
    And runtime replication is configured with replica count 0 and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And Kafka topic "unplaced_kafka_{{test_id}}" exists with 1 partitions
    And the active domain is "{{domain}}"
    Then the current leader node is saved as placeholder "leader"
    And a node other than placeholder "leader" is saved as placeholder "owner"
    And a node other than placeholders "leader" and "owner" is saved as placeholder "survivor"
    When these Plexus statements are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( id STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( id string );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR source
        FROM kafka_main TOPIC 'unplaced_kafka_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'unplaced_kafka_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 2m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT sink_api CONFIG {
        endpoint = '{{http_receiver.sink}}', timeout_ms = 5000
      };
      CREATE HTTP REQUEST EMITTER published FROM events
        TO sink_api
          METHOD 'POST' PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
          ENCODE USING event_codec
        INHERIT ALL FLUSH IMMEDIATE;
      RELOCATE INGESTOR source, RELAY events ONTO NODE {{leader}} IGNORE PREFERENCES;
      RELOCATE EMITTER published ONTO NODE {{owner}} IGNORE PREFERENCES;
      START;
      """
    Then Kafka consumer group "unplaced_kafka_group_{{test_id}}" is eventually stable with 1 consumers
    When Kafka message is published to topic "unplaced_kafka_{{test_id}}" partition 0
      """
      {"id":"first"}
      """
    Then HTTP receiver "sink" eventually receives at least 1 request
    And HTTP receiver "sink" request 1 carries this JSON value
      """
      {"id":"first"}
      """
    And within "30s" Kafka consumer group "unplaced_kafka_group_{{test_id}}" next offset for topic "unplaced_kafka_{{test_id}}" partition 0 is "at least 1"
    When these Plexus statements are executed through the client on node "{{leader}}"
      """
      CORDON NODE {{leader}};
      CORDON NODE {{survivor}};
      """
    And node "{{owner}}" is stopped
    Then within "60s" node "{{leader}}" eventually reports status containing "raft member '{{owner}}' is marked unavailable"
    And within "60s" node "{{leader}}" eventually reports status containing "- domain={{domain}} kind=emitter name=published owner=- replicas=-"
    When Kafka message is published to topic "unplaced_kafka_{{test_id}}" partition 0
      """
      {"id":"paused"}
      """
    Then node "{{leader}}" observability metric "nervix_ingestor_read_payloads_total" with labels eventually equals 2
      """
      domain="{{domain}}"
      ingestor="source"
      """
    And within "3s" Kafka consumer group "unplaced_kafka_group_{{test_id}}" next offset for topic "unplaced_kafka_{{test_id}}" partition 0 is "below 2"
    When these Plexus statements are executed through the client on node "{{leader}}"
      """
      UNCORDON NODE {{leader}};
      """
    Then within "60s" node "{{leader}}" eventually reports status containing "- domain={{domain}} kind=emitter name=published owner={{leader}}"
    And HTTP receiver "sink" eventually receives at least 2 requests
    And HTTP receiver "sink" request 2 carries this JSON value
      """
      {"id":"paused"}
      """
    And within "30s" Kafka consumer group "unplaced_kafka_group_{{test_id}}" next offset for topic "unplaced_kafka_{{test_id}}" partition 0 is "at least 2"

  Scenario: A relay with a healthy second reader still pauses when its other reader is unplaced
    Given HTTP receiver "healthy_sink" is running
    And HTTP receiver "healthy_sink" answers unscripted requests with "respond 200"
    And HTTP receiver "unplaced_sink" is running
    And HTTP receiver "unplaced_sink" answers unscripted requests with "respond 200"
    And runtime replication is configured with replica count 0 and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    Then the current leader node is saved as placeholder "leader"
    And a node other than placeholder "leader" is saved as placeholder "owner"
    And a node other than placeholders "leader" and "owner" is saved as placeholder "survivor"
    When these Plexus statements are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( id STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( id string );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge unplaced-two-readers-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT intake ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR source FROM intake MODE ACK MAX 2 ACK TIMEOUT 2m
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT healthy_api CONFIG {
        endpoint = '{{http_receiver.healthy_sink}}', timeout_ms = 5000
      };
      CREATE HTTP CLIENT unplaced_api CONFIG {
        endpoint = '{{http_receiver.unplaced_sink}}', timeout_ms = 5000
      };
      CREATE HTTP REQUEST EMITTER healthy_emitter FROM events
        TO healthy_api
          METHOD 'POST' PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
          ENCODE USING event_codec
        INHERIT ALL FLUSH IMMEDIATE;
      CREATE HTTP REQUEST EMITTER unplaced_emitter FROM events
        TO unplaced_api
          METHOD 'POST' PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
          ENCODE USING event_codec
        INHERIT ALL FLUSH IMMEDIATE;
      RELOCATE RELAY events, EMITTER healthy_emitter ONTO NODE {{leader}} IGNORE PREFERENCES;
      RELOCATE EMITTER unplaced_emitter ONTO NODE {{owner}} IGNORE PREFERENCES;
      START;
      """
    And endpoint request "first" is posted on node "{{leader}}" host "unplaced-two-readers-{{test_id}}.example.com" path "/events"
      """
      {"id":"first"}
      """
    Then endpoint request "first" answers HTTP 200
    And HTTP receiver "healthy_sink" request 1 carries this JSON value
      """
      {"id":"first"}
      """
    And HTTP receiver "unplaced_sink" request 1 carries this JSON value
      """
      {"id":"first"}
      """
    When these Plexus statements are executed through the client on node "{{leader}}"
      """
      CORDON NODE {{leader}};
      CORDON NODE {{survivor}};
      """
    And node "{{owner}}" is stopped
    Then within "60s" node "{{leader}}" eventually reports status containing "raft member '{{owner}}' is marked unavailable"
    And within "60s" node "{{leader}}" eventually reports status containing "- domain={{domain}} kind=emitter name=unplaced_emitter owner=- replicas=-"
    When endpoint request "paused" is posted on node "{{leader}}" host "unplaced-two-readers-{{test_id}}.example.com" path "/events"
      """
      {"id":"paused"}
      """
    Then endpoint request "paused" has not answered within "3s"
    When these Plexus statements are executed through the client on node "{{leader}}"
      """
      UNCORDON NODE {{leader}};
      """
    Then within "60s" node "{{leader}}" eventually reports status containing "- domain={{domain}} kind=emitter name=unplaced_emitter owner={{leader}}"
    And endpoint request "paused" answers HTTP 200
    And HTTP receiver "healthy_sink" request 2 carries this JSON value
      """
      {"id":"paused"}
      """
    And HTTP receiver "unplaced_sink" request 2 carries this JSON value
      """
      {"id":"paused"}
      """

  Scenario: On a two-partition relay only the partition whose reader is unplaced pauses
    Given HTTP receiver "sink" is running
    And HTTP receiver "sink" answers unscripted requests with "respond 200"
    And runtime replication is configured with replica count 0 and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    Then the current leader node is saved as placeholder "leader"
    And a node other than placeholder "leader" is saved as placeholder "owner"
    And a node other than placeholders "leader" and "owner" is saved as placeholder "survivor"
    # "eta" hashes to partition 0 (placed on leader) and "gamma" hashes to partition 1
    # (initially placed on owner, then left unplaced after owner stops while leader and survivor
    # are cordoned).
    When these Plexus statements are executed through the client on node "{{leader}}"
      """
      CORDON NODE {{owner}};
      CORDON NODE {{survivor}};
      """
    And these Plexus statements are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( id STRING, tenant STRING );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( id string, tenant string );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 10m PARTITIONS 2 MAX BRANCHES 64 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY outgoing SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge unplaced-part-{{test_id}}.example.com;
      // Use separate HTTP entry points for the two partitions: a single entry point stops reading
      // once its current batch waits for an unplaced partition, whereas separate senders show that
      // inside the two-partition relay only partition 1 pauses while partition 0 keeps flowing.
      CREATE HTTP ENDPOINT intake_p0 ON edge PATH '/p0';
      CREATE HTTP ENDPOINT intake_p1 ON edge PATH '/p1';
      CREATE HTTP ENDPOINT INGESTOR source_p0 FROM intake_p0 MODE ACK MAX 4 ACK TIMEOUT 2m
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR source_p1 FROM intake_p1 MODE ACK MAX 4 ACK TIMEOUT 2m
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE JUNCTION forward FROM events PARAMETRIZED BY by_tenant
        TO outgoing INHERIT ALL FLUSH IMMEDIATE;
      CREATE HTTP CLIENT sink_api CONFIG {
        endpoint = '{{http_receiver.sink}}', timeout_ms = 5000
      };
      CREATE HTTP REQUEST EMITTER published FROM outgoing
        TO sink_api
          METHOD 'POST' PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
          ENCODE USING event_codec
        INHERIT ALL FLUSH IMMEDIATE;
      UNCORDON NODE {{owner}};
      RELOCATE JUNCTION forward PARTITION 1 ONTO NODE {{owner}} IGNORE PREFERENCES;
      START;
      """
    When these Plexus statements are executed through the client on node "{{leader}}"
      """
      CORDON NODE {{leader}};
      CORDON NODE {{survivor}};
      """
    And node "{{owner}}" is stopped
    Then within "60s" node "{{leader}}" eventually reports status containing "raft member '{{owner}}' is marked unavailable"
    And within "60s" node "{{leader}}" eventually reports status containing "kind=junction name=forward unit=partition:1 owner=- replicas=-"
    When endpoint request "p1_paused" is posted on node "{{leader}}" host "unplaced-part-{{test_id}}.example.com" path "/p1"
      """
      {"id":"p1","tenant":"gamma"}
      """
    And endpoint request "p0_placed" is posted on node "{{leader}}" host "unplaced-part-{{test_id}}.example.com" path "/p0"
      """
      {"id":"p0","tenant":"eta"}
      """
    Then endpoint request "p0_placed" answers HTTP 200
    And HTTP receiver "sink" request 1 carries this JSON value
      """
      {"id":"p0","tenant":"eta"}
      """
    And endpoint request "p1_paused" has not answered within "3s"
    When these Plexus statements are executed through the client on node "{{leader}}"
      """
      UNCORDON NODE {{leader}};
      """
    Then within "60s" node "{{leader}}" eventually reports status containing "kind=junction name=forward unit=partition:1 owner={{leader}}"
    And endpoint request "p1_paused" answers HTTP 200
    And HTTP receiver "sink" request 2 carries this JSON value
      """
      {"id":"p1","tenant":"gamma"}
      """

  Scenario: All nodes stopping together while a destination is down never confirm paused records
    Given Kafka is running
    And HTTP receiver "down" is running
    And HTTP receiver "down" answers unscripted requests with "respond 503"
    And graceful shutdown drain is enabled
    And shutdown timeout is configured as "60s"
    And the production sticky scheduler is configured
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a 3 node nervix cluster is started
    And Kafka topic "unplaced_stop_{{test_id}}" exists with 4 partitions
    And the active domain is "{{domain}}"
    Then the current leader node is saved as placeholder "leader"
    And a node other than placeholder "leader" is saved as placeholder "owner"
    And a node other than placeholders "leader" and "owner" is saved as placeholder "survivor"
    When these Plexus statements are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( id STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( id string );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY incoming SCHEMA event UNPARAMETRIZED CAPACITY 1;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR ingestor
        FROM kafka_main TOPIC 'unplaced_stop_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'unplaced_stop_group_{{test_id}}' START AT EARLIEST
          INSTANCES 4
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO incoming INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT down_api CONFIG {
        endpoint = '{{http_receiver.down}}', timeout_ms = 5000
      };
      CREATE HTTP REQUEST EMITTER published FROM incoming
        ATTACHED
        TO down_api METHOD 'POST' PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 1s MAX 1m ENCODE USING event_codec
        INHERIT ALL FLUSH IMMEDIATE;
      RELOCATE INGESTOR ingestor, RELAY incoming ONTO NODE {{leader}} IGNORE PREFERENCES;
      RELOCATE EMITTER published ONTO NODE {{owner}} IGNORE PREFERENCES;
      START;
      """
    Then Kafka consumer group "unplaced_stop_group_{{test_id}}" is eventually stable with 4 consumers
    When Kafka message is published to topic "unplaced_stop_{{test_id}}" partition 0
      """
      {"id":"s0"}
      """
    Then HTTP receiver "down" eventually receives at least 1 request
    # Cordon leader and survivor and stop the emitter's node so the survivors install the plan
    # with published unplaced while the destination is down, then feed the remaining partitions
    # into incoming and gracefully stop all nodes together. Before the fix, incoming confirms
    # the paused records as delivered and Kafka commits their offsets.
    When these Plexus statements are executed through the client on node "{{leader}}"
      """
      CORDON NODE {{leader}};
      CORDON NODE {{survivor}};
      """
    And node "{{owner}}" is stopped
    Then within "60s" node "{{leader}}" eventually reports status containing "raft member '{{owner}}' is marked unavailable"
    And within "60s" node "{{leader}}" eventually reports status containing "- domain={{domain}} kind=emitter name=published owner=- replicas=-"
    When Kafka message is published to topic "unplaced_stop_{{test_id}}" partition 1
      """
      {"id":"s1"}
      """
    And Kafka message is published to topic "unplaced_stop_{{test_id}}" partition 2
      """
      {"id":"s2"}
      """
    And Kafka message is published to topic "unplaced_stop_{{test_id}}" partition 3
      """
      {"id":"s3"}
      """
    Then node "{{leader}}" observability metric "nervix_ingestor_read_payloads_total" with labels eventually reaches at least 1
      """
      domain="{{domain}}"
      ingestor="ingestor"
      instance="0"
      """
    And node "{{leader}}" observability metric "nervix_ingestor_read_payloads_total" with labels eventually reaches at least 1
      """
      domain="{{domain}}"
      ingestor="ingestor"
      instance="1"
      """
    And node "{{leader}}" observability metric "nervix_ingestor_read_payloads_total" with labels eventually reaches at least 1
      """
      domain="{{domain}}"
      ingestor="ingestor"
      instance="2"
      """
    And node "{{leader}}" observability metric "nervix_ingestor_read_payloads_total" with labels eventually reaches at least 1
      """
      domain="{{domain}}"
      ingestor="ingestor"
      instance="3"
      """
    When all nodes are gracefully stopped
    Then the last cluster operation completes within "30s"
    And within "1s" Kafka consumer group "unplaced_stop_group_{{test_id}}" next offset for topic "unplaced_stop_{{test_id}}" partition 0 is "below 1"
    And within "1s" Kafka consumer group "unplaced_stop_group_{{test_id}}" next offset for topic "unplaced_stop_{{test_id}}" partition 1 is "below 1"
    And within "1s" Kafka consumer group "unplaced_stop_group_{{test_id}}" next offset for topic "unplaced_stop_{{test_id}}" partition 2 is "below 1"
    And within "1s" Kafka consumer group "unplaced_stop_group_{{test_id}}" next offset for topic "unplaced_stop_{{test_id}}" partition 3 is "below 1"
    Given HTTP receiver "down" answers unscripted requests with "respond 200"
    When the cluster is restarted
    And these Plexus statements are executed on the leader node
      """
      UNCORDON NODE {{leader}};
      UNCORDON NODE {{survivor}};
      """
    Then within "60s" Kafka consumer group "unplaced_stop_group_{{test_id}}" next offset for topic "unplaced_stop_{{test_id}}" partition 0 is "at least 1"
    And within "60s" Kafka consumer group "unplaced_stop_group_{{test_id}}" next offset for topic "unplaced_stop_{{test_id}}" partition 1 is "at least 1"
    And within "60s" Kafka consumer group "unplaced_stop_group_{{test_id}}" next offset for topic "unplaced_stop_{{test_id}}" partition 2 is "at least 1"
    And within "60s" Kafka consumer group "unplaced_stop_group_{{test_id}}" next offset for topic "unplaced_stop_{{test_id}}" partition 3 is "at least 1"

  Scenario: A dropped emitter still releases records as done
    Given HTTP receiver "sink" is running
    And HTTP receiver "sink" answers unscripted requests with "respond 200"
    And runtime replication is configured with replica count 0 and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    Then the current leader node is saved as placeholder "leader"
    And a node other than placeholder "leader" is saved as placeholder "owner"
    When these Plexus statements are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( id STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( id string );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge unplaced-drop-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT intake ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR source FROM intake MODE ACK MAX 2 ACK TIMEOUT 2m
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT sink_api CONFIG {
        endpoint = '{{http_receiver.sink}}', timeout_ms = 5000
      };
      CREATE HTTP REQUEST EMITTER published FROM events
        TO sink_api
          METHOD 'POST' PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
          ENCODE USING event_codec
        INHERIT ALL FLUSH IMMEDIATE;
      RELOCATE RELAY events ONTO NODE {{leader}} IGNORE PREFERENCES;
      RELOCATE EMITTER published ONTO NODE {{owner}} IGNORE PREFERENCES;
      START;
      """
    When these Plexus statements are executed through the client on node "{{leader}}"
      """
      DROP EMITTER published;
      """
    And endpoint request "after_drop" is posted on node "{{leader}}" host "unplaced-drop-{{test_id}}.example.com" path "/events"
      """
      {"id":"after_drop"}
      """
    Then endpoint request "after_drop" answers HTTP 200
