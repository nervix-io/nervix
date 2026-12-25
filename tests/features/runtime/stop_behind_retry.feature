@stop_behind_retry
Feature: A STOP ends by itself when records wait behind one its destination refuses
  An emitter retries a record its destination does not take, and leaves its further input in the
  relay meanwhile, so the relay, the routes before it and the ingestors fill up behind that one
  record. None of that work can finish while the destination is down.

  A STOP, and the save of nodes that all turn off, do not wait for the destination. The emitter
  takes what waits behind the record it retries, every other consumer of the relay gets its share,
  and the answer lists what the stop cut. An acknowledged source delivers the cut records again
  after START. When one node turns off and the domain goes on elsewhere, the other nodes keep what
  they hold for the emitter instead, and deliver it.

  @stop_behind_retry_relay
  Scenario Outline: A STOP lists every record that waits in the relay behind the one being retried on <cluster_size> nodes
    Given HTTP receiver "down" is running
    And HTTP receiver "down" answers unscripted requests with "respond 503"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( id STRING );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      CREATE JAQ JSON CODEC sent_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON EMITTING '.';
      CREATE RELAY outgoing SCHEMA event UNPARAMETRIZED CAPACITY 1;
      CREATE VHOST edge stop-relay-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR intake FROM ingress MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING ingest_codec
        TO outgoing INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT down_api CONFIG {
        'endpoint' = '{{http_receiver.down}}', 'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST EMITTER published FROM outgoing
        ATTACHED
        TO down_api METHOD 'POST' PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 1s MAX 1m ENCODE USING sent_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    And endpoint request "one" is posted on node "node-1" host "stop-relay-{{test_id}}.example.com" path "/events"
      """
      {"id":"one"}
      """
    Then HTTP receiver "down" eventually receives at least 1 request
    When endpoint request "two" is posted on node "node-1" host "stop-relay-{{test_id}}.example.com" path "/events"
      """
      {"id":"two"}
      """
    And endpoint request "three" is posted on node "node-1" host "stop-relay-{{test_id}}.example.com" path "/events"
      """
      {"id":"three"}
      """
    Then endpoint request "two" answers HTTP 202
    And endpoint request "three" answers HTTP 202
    When within "60s" these Plexus commands complete on the leader node
      """
      STOP;
      """
    Then the last command output contains
      """
      every message in motion finished; cut because it cannot be saved yet
      """
    And the last command output contains
      """
      emitter 'published': an emitter's undelivered records (3)
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @stop_behind_retry_source
  Scenario Outline: A STOP ends by itself while records wait in every part between the source and the one being retried on <cluster_size> nodes
    # One record fits in each relay and one in front of each reader, so the others wait in the
    # junction and with the readers of the topic, one reader for each partition.
    Given Kafka is running
    And HTTP receiver "down" is running
    And HTTP receiver "down" answers unscripted requests with "respond 503"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "backlog_{{test_id}}" exists with 8 partitions
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( id STRING );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      CREATE JAQ JSON CODEC sent_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON EMITTING '.';
      CREATE RELAY incoming SCHEMA event UNPARAMETRIZED CAPACITY 1;
      CREATE RELAY outgoing SCHEMA event UNPARAMETRIZED CAPACITY 1;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR ingestor
        FROM kafka_main TOPIC 'backlog_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'backlog_group_{{test_id}}' START AT EARLIEST
          INSTANCES 8
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING ingest_codec
        TO incoming INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE JUNCTION forward FROM incoming UNPARAMETRIZED TO outgoing INHERIT ALL FLUSH IMMEDIATE;
      CREATE HTTP CLIENT down_api CONFIG {
        'endpoint' = '{{http_receiver.down}}', 'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST EMITTER published FROM outgoing
        ATTACHED
        TO down_api METHOD 'POST' PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 1s MAX 1m ENCODE USING sent_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    Then Kafka consumer group "backlog_group_{{test_id}}" is eventually stable with 8 consumers
    When Kafka message is published to topic "backlog_{{test_id}}" partition 0
      """
      {"id":"r1"}
      """
    Then HTTP receiver "down" eventually receives at least 1 request
    When Kafka message is published to topic "backlog_{{test_id}}" partition 1
      """
      {"id":"r2"}
      """
    And Kafka message is published to topic "backlog_{{test_id}}" partition 2
      """
      {"id":"r3"}
      """
    And Kafka message is published to topic "backlog_{{test_id}}" partition 3
      """
      {"id":"r4"}
      """
    And Kafka message is published to topic "backlog_{{test_id}}" partition 4
      """
      {"id":"r5"}
      """
    And Kafka message is published to topic "backlog_{{test_id}}" partition 5
      """
      {"id":"r6"}
      """
    And Kafka message is published to topic "backlog_{{test_id}}" partition 6
      """
      {"id":"r7"}
      """
    And Kafka message is published to topic "backlog_{{test_id}}" partition 7
      """
      {"id":"r8"}
      """
    Then cluster observability metric "nervix_ingestor_read_payloads_total" with labels eventually totals 8
      """
      domain="{{domain}}"
      ingestor="ingestor"
      """
    When within "60s" these Plexus commands complete on the leader node
      """
      STOP;
      """
    Then the last command output contains
      """
      emitter 'published': an emitter's undelivered records (8)
      """
    And within "1s" Kafka consumer group "backlog_group_{{test_id}}" next offset for topic "backlog_{{test_id}}" partition 0 is "below 1"
    And within "1s" Kafka consumer group "backlog_group_{{test_id}}" next offset for topic "backlog_{{test_id}}" partition 1 is "below 1"
    And within "1s" Kafka consumer group "backlog_group_{{test_id}}" next offset for topic "backlog_{{test_id}}" partition 2 is "below 1"
    And within "1s" Kafka consumer group "backlog_group_{{test_id}}" next offset for topic "backlog_{{test_id}}" partition 3 is "below 1"
    And within "1s" Kafka consumer group "backlog_group_{{test_id}}" next offset for topic "backlog_{{test_id}}" partition 4 is "below 1"
    And within "1s" Kafka consumer group "backlog_group_{{test_id}}" next offset for topic "backlog_{{test_id}}" partition 5 is "below 1"
    And within "1s" Kafka consumer group "backlog_group_{{test_id}}" next offset for topic "backlog_{{test_id}}" partition 6 is "below 1"
    And within "1s" Kafka consumer group "backlog_group_{{test_id}}" next offset for topic "backlog_{{test_id}}" partition 7 is "below 1"
    # The destination recovers, and the acknowledged source delivers every cut record again.
    Given HTTP receiver "down" answers unscripted requests with "respond 204"
    When within "60s" these Plexus commands complete on the leader node
      """
      START;
      """
    Then within "60s" Kafka consumer group "backlog_group_{{test_id}}" next offset for topic "backlog_{{test_id}}" partition 0 is "at least 1"
    And within "60s" Kafka consumer group "backlog_group_{{test_id}}" next offset for topic "backlog_{{test_id}}" partition 1 is "at least 1"
    And within "60s" Kafka consumer group "backlog_group_{{test_id}}" next offset for topic "backlog_{{test_id}}" partition 2 is "at least 1"
    And within "60s" Kafka consumer group "backlog_group_{{test_id}}" next offset for topic "backlog_{{test_id}}" partition 3 is "at least 1"
    And within "60s" Kafka consumer group "backlog_group_{{test_id}}" next offset for topic "backlog_{{test_id}}" partition 4 is "at least 1"
    And within "60s" Kafka consumer group "backlog_group_{{test_id}}" next offset for topic "backlog_{{test_id}}" partition 5 is "at least 1"
    And within "60s" Kafka consumer group "backlog_group_{{test_id}}" next offset for topic "backlog_{{test_id}}" partition 6 is "at least 1"
    And within "60s" Kafka consumer group "backlog_group_{{test_id}}" next offset for topic "backlog_{{test_id}}" partition 7 is "at least 1"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @stop_behind_retry_senders
  Scenario Outline: The sender of every request that waits behind the one being retried hears that a STOP cut it on <cluster_size> nodes
    Given HTTP receiver "down" is running
    And HTTP receiver "down" answers unscripted requests with "respond 503"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( id STRING );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      CREATE JAQ JSON CODEC sent_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON EMITTING '.';
      CREATE RELAY outgoing SCHEMA event UNPARAMETRIZED CAPACITY 1;
      CREATE VHOST edge stop-hand-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR intake FROM ingress MODE ACK MAX 16 ACK TIMEOUT 5m
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING ingest_codec
        TO outgoing INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SIGNALING PROTOCOL greeting FORMAT JSON
        ON CONNECT ACCEPT DATA SEND JAQ '{"ready":true}' WAIT JAQ '.ready == true' TIMEOUT 30s;
      CREATE WEBSOCKETS ENDPOINT frame_ingress ON edge PATH '/frames' WITH SIGNALING PROTOCOL greeting;
      CREATE WEBSOCKETS ENDPOINT INGESTOR frames FROM frame_ingress MODE ACK MAX 16 ACK TIMEOUT 5m
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING ingest_codec
        TO outgoing INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE CLIENT PRODUCER INGESTOR batches
        FROM SCHEMA event
          MODE ACK PARALLEL MAX 16 ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO outgoing INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT down_api CONFIG {
        'endpoint' = '{{http_receiver.down}}', 'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST EMITTER published FROM outgoing
        ATTACHED
        TO down_api METHOD 'POST' PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 1s MAX 1m ENCODE USING sent_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    And endpoint request "one" is posted on node "node-1" host "stop-hand-{{test_id}}.example.com" path "/events"
      """
      {"id":"one"}
      """
    Then HTTP receiver "down" eventually receives at least 1 request
    When endpoint request "two" is posted on node "node-1" host "stop-hand-{{test_id}}.example.com" path "/events"
      """
      {"id":"two"}
      """
    And endpoint request "three" is posted on node "node-1" host "stop-hand-{{test_id}}.example.com" path "/events"
      """
      {"id":"three"}
      """
    And endpoint request "four" is posted on node "node-1" host "stop-hand-{{test_id}}.example.com" path "/events"
      """
      {"id":"four"}
      """
    And endpoint request "five" is posted on node "node-1" host "stop-hand-{{test_id}}.example.com" path "/events"
      """
      {"id":"five"}
      """
    And endpoint websocket "frames" is opened on node "node-1" host "stop-hand-{{test_id}}.example.com" path "/frames"
    Then endpoint websocket "frames" receives a JSON frame
      """
      {"ready":true}
      """
    When a payload is sent on endpoint websocket "frames"
      """
      {"ready":true}
      """
    And a payload is sent on endpoint websocket "frames"
      """
      {"id":"six"}
      """
    Given client "app" is connected to node "node-1"
    When client "app" opens producer "input" on ingestor "batches" expecting fields "id STRING"
    And producer "input" submits batch "seven" with rows
      | id    |
      | seven |
    Then cluster observability metric "nervix_client_ingestor_outstanding_batches" with labels eventually totals 1
      """
      domain="{{domain}}"
      ingestor="batches"
      """
    When physical time passes for "2s"
    And within "60s" these Plexus commands complete on the leader node
      """
      STOP;
      """
    Then the last command output contains
      """
      emitter 'published': an emitter's undelivered records (7)
      """
    And endpoint request "one" answers HTTP 503
    And endpoint request "two" answers HTTP 503
    And endpoint request "three" answers HTTP 503
    And endpoint request "four" answers HTTP 503
    And endpoint request "five" answers HTTP 503
    And endpoint websocket "frames" acknowledges with "processing_failed" cause "rejected"
    And batch "seven" fails processing because "rejected"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @stop_behind_retry_sibling
  Scenario Outline: A STOP delivers to a healthy destination every record that waits behind the one its sibling retries on <cluster_size> nodes
    Given Kafka is running
    And HTTP receiver "down" is running
    And HTTP receiver "down" answers unscripted requests with "respond 503"
    And HTTP receiver "up" is running
    And HTTP receiver "up" answers unscripted requests with "respond 204"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "sibling_{{test_id}}" exists with 8 partitions
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( id STRING );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      CREATE JAQ JSON CODEC sent_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON EMITTING '.';
      CREATE RELAY outgoing SCHEMA event UNPARAMETRIZED CAPACITY 1;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR ingestor
        FROM kafka_main TOPIC 'sibling_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'sibling_group_{{test_id}}' START AT EARLIEST
          INSTANCES 8
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING ingest_codec
        TO outgoing INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE HTTP CLIENT down_api CONFIG {
        'endpoint' = '{{http_receiver.down}}', 'timeout_ms' = 5000
      };
      CREATE HTTP CLIENT up_api CONFIG {
        'endpoint' = '{{http_receiver.up}}', 'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST EMITTER stuck FROM outgoing
        ATTACHED
        TO down_api METHOD 'POST' PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 1s MAX 1m ENCODE USING sent_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      CREATE HTTP REQUEST EMITTER healthy FROM outgoing
        ATTACHED
        TO up_api METHOD 'POST' PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 1s MAX 1m ENCODE USING sent_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    Then Kafka consumer group "sibling_group_{{test_id}}" is eventually stable with 8 consumers
    When Kafka message is published to topic "sibling_{{test_id}}" partition 0
      """
      {"id":"r1"}
      """
    Then HTTP receiver "down" eventually receives at least 1 request
    When Kafka message is published to topic "sibling_{{test_id}}" partition 1
      """
      {"id":"r2"}
      """
    And Kafka message is published to topic "sibling_{{test_id}}" partition 2
      """
      {"id":"r3"}
      """
    And Kafka message is published to topic "sibling_{{test_id}}" partition 3
      """
      {"id":"r4"}
      """
    And Kafka message is published to topic "sibling_{{test_id}}" partition 4
      """
      {"id":"r5"}
      """
    And Kafka message is published to topic "sibling_{{test_id}}" partition 5
      """
      {"id":"r6"}
      """
    And Kafka message is published to topic "sibling_{{test_id}}" partition 6
      """
      {"id":"r7"}
      """
    And Kafka message is published to topic "sibling_{{test_id}}" partition 7
      """
      {"id":"r8"}
      """
    Then cluster observability metric "nervix_ingestor_read_payloads_total" with labels eventually totals 8
      """
      domain="{{domain}}"
      ingestor="ingestor"
      """
    When within "60s" these Plexus commands complete on the leader node
      """
      STOP;
      """
    Then the last command output contains
      """
      emitter 'stuck': an emitter's undelivered records (8)
      """
    And the last command output does not contain
      """
      emitter 'healthy'
      """
    And HTTP receiver "up" captured one request that is
      """
      POST /events

      {"id": "r1"}
      """
    And HTTP receiver "up" captured one request that is
      """
      POST /events

      {"id": "r2"}
      """
    And HTTP receiver "up" captured one request that is
      """
      POST /events

      {"id": "r3"}
      """
    And HTTP receiver "up" captured one request that is
      """
      POST /events

      {"id": "r4"}
      """
    And HTTP receiver "up" captured one request that is
      """
      POST /events

      {"id": "r5"}
      """
    And HTTP receiver "up" captured one request that is
      """
      POST /events

      {"id": "r6"}
      """
    And HTTP receiver "up" captured one request that is
      """
      POST /events

      {"id": "r7"}
      """
    And HTTP receiver "up" captured one request that is
      """
      POST /events

      {"id": "r8"}
      """
    And HTTP receiver "up" has captured exactly 8 requests

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @stop_behind_retry_recovers
  Scenario Outline: A destination that recovers while the STOP still waits for another one receives every record on <cluster_size> nodes
    Given HTTP receiver "destination" is running
    And HTTP receiver "destination" answers unscripted requests with "respond 204"
    And HTTP receiver "slow" is running
    And HTTP receiver "slow" answers unscripted requests with "hold response until released"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( id STRING );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      CREATE JAQ JSON CODEC sent_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON EMITTING '.';
      CREATE RELAY outgoing SCHEMA event UNPARAMETRIZED CAPACITY 1;
      CREATE RELAY side SCHEMA event UNPARAMETRIZED CAPACITY 1;
      CREATE VHOST edge stop-recovers-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR intake FROM ingress MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING ingest_codec
        TO outgoing INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT side_ingress ON edge PATH '/side';
      CREATE HTTP ENDPOINT INGESTOR side_intake FROM side_ingress MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING ingest_codec
        TO side INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT destination_api CONFIG {
        'endpoint' = '{{http_receiver.destination}}', 'timeout_ms' = 5000
      };
      CREATE HTTP CLIENT slow_api CONFIG {
        'endpoint' = '{{http_receiver.slow}}', 'timeout_ms' = 600000
      };
      CREATE HTTP REQUEST EMITTER published FROM outgoing
        ATTACHED
        TO destination_api METHOD 'POST' PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 1s MAX 1s ENCODE USING sent_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      CREATE HTTP REQUEST EMITTER held FROM side
        ATTACHED
        TO slow_api METHOD 'POST' PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 1s MAX 1s ENCODE USING sent_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    And emitter client for emitter "published" enters unavailable fault mode
    And endpoint request "one" is posted on node "node-1" host "stop-recovers-{{test_id}}.example.com" path "/events"
      """
      {"id":"one"}
      """
    Then within "30s" DESCRIBE EMITTER "published" on the leader node contains
      """
      reconnect backoff:
      """
    When endpoint request "two" is posted on node "node-1" host "stop-recovers-{{test_id}}.example.com" path "/events"
      """
      {"id":"two"}
      """
    Then endpoint request "two" answers HTTP 202
    When endpoint request "three" is posted on node "node-1" host "stop-recovers-{{test_id}}.example.com" path "/events"
      """
      {"id":"three"}
      """
    Then endpoint request "three" answers HTTP 202
    When endpoint request "held" is posted on node "node-1" host "stop-recovers-{{test_id}}.example.com" path "/side"
      """
      {"id":"held"}
      """
    Then HTTP receiver "slow" eventually receives at least 1 request
    When these Plexus commands begin executing in the background
      """
      STOP;
      """
    Then the background Plexus execution is still running after "3s"
    When emitter client for emitter "published" leaves fault mode
    Then HTTP receiver "destination" eventually receives at least 3 requests
    And HTTP receiver "destination" request 1 is
      """
      POST /events

      {"id": "one"}
      """
    And HTTP receiver "destination" request 2 is
      """
      POST /events

      {"id": "two"}
      """
    And HTTP receiver "destination" request 3 is
      """
      POST /events

      {"id": "three"}
      """
    When HTTP receiver "slow" releases its held responses with "respond 204"
    Then within "60s" the background Plexus execution reaches a successful outcome
    And the last command output contains
      """
      stopped domain '{{domain}}': every message in motion finished
      """
    And the last command output does not contain
      """
      cut
      """
    And HTTP receiver "destination" has captured exactly 3 requests

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @stop_behind_retry_cancelled
  Scenario Outline: A STOP that is called off leaves the records behind the one being retried in order and delivered once on <cluster_size> nodes
    Given HTTP receiver "destination" is running
    And HTTP receiver "destination" answers unscripted requests with "respond 204"
    And HTTP receiver "slow" is running
    And HTTP receiver "slow" answers unscripted requests with "hold response until released"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( id STRING );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      CREATE JAQ JSON CODEC sent_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON EMITTING '.';
      CREATE RELAY outgoing SCHEMA event UNPARAMETRIZED CAPACITY 1;
      CREATE RELAY side SCHEMA event UNPARAMETRIZED CAPACITY 1;
      CREATE VHOST edge stop-cancelled-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR intake FROM ingress MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING ingest_codec
        TO outgoing INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT side_ingress ON edge PATH '/side';
      CREATE HTTP ENDPOINT INGESTOR side_intake FROM side_ingress MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING ingest_codec
        TO side INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT destination_api CONFIG {
        'endpoint' = '{{http_receiver.destination}}', 'timeout_ms' = 5000
      };
      CREATE HTTP CLIENT slow_api CONFIG {
        'endpoint' = '{{http_receiver.slow}}', 'timeout_ms' = 600000
      };
      CREATE HTTP REQUEST EMITTER published FROM outgoing
        ATTACHED
        TO destination_api METHOD 'POST' PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 1s MAX 1s ENCODE USING sent_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      CREATE HTTP REQUEST EMITTER held FROM side
        ATTACHED
        TO slow_api METHOD 'POST' PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 1s MAX 1s ENCODE USING sent_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    And emitter client for emitter "published" enters unavailable fault mode
    And endpoint request "one" is posted on node "node-1" host "stop-cancelled-{{test_id}}.example.com" path "/events"
      """
      {"id":"one"}
      """
    Then within "30s" DESCRIBE EMITTER "published" on the leader node contains
      """
      reconnect backoff:
      """
    When endpoint request "two" is posted on node "node-1" host "stop-cancelled-{{test_id}}.example.com" path "/events"
      """
      {"id":"two"}
      """
    Then endpoint request "two" answers HTTP 202
    When endpoint request "three" is posted on node "node-1" host "stop-cancelled-{{test_id}}.example.com" path "/events"
      """
      {"id":"three"}
      """
    Then endpoint request "three" answers HTTP 202
    When endpoint request "held" is posted on node "node-1" host "stop-cancelled-{{test_id}}.example.com" path "/side"
      """
      {"id":"held"}
      """
    Then HTTP receiver "slow" eventually receives at least 1 request
    When these Plexus commands fail with "cancelled"
      """
      STOP CANCEL AFTER 3s;
      """
    And these Plexus commands are executed on the leader node
      """
      DESCRIBE DOMAIN;
      """
    Then the last command output contains
      """
      status: running
      """
    When emitter client for emitter "published" leaves fault mode
    Then HTTP receiver "destination" eventually receives at least 3 requests
    And HTTP receiver "destination" request 1 is
      """
      POST /events

      {"id": "one"}
      """
    And HTTP receiver "destination" request 2 is
      """
      POST /events

      {"id": "two"}
      """
    And HTTP receiver "destination" request 3 is
      """
      POST /events

      {"id": "three"}
      """
    When endpoint request "four" is posted on node "node-1" host "stop-cancelled-{{test_id}}.example.com" path "/events"
      """
      {"id":"four"}
      """
    Then HTTP receiver "destination" eventually receives at least 4 requests
    And HTTP receiver "destination" request 1 is
      """
      POST /events

      {"id": "one"}
      """
    And HTTP receiver "destination" request 2 is
      """
      POST /events

      {"id": "two"}
      """
    And HTTP receiver "destination" request 3 is
      """
      POST /events

      {"id": "three"}
      """
    And HTTP receiver "destination" request 4 is
      """
      POST /events

      {"id": "four"}
      """
    And HTTP receiver "destination" has captured exactly 4 requests

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @stop_behind_retry_last_attempt
  Scenario Outline: A retry attempt already on the wire when STOP runs is delivered, and the STOP does not list it as cut on <cluster_size> nodes
    Given HTTP receiver "destination" is running
    And HTTP receiver "destination" answers unscripted requests with "hold response until released"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( id STRING );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      CREATE JAQ JSON CODEC sent_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON EMITTING '.';
      CREATE RELAY outgoing SCHEMA event UNPARAMETRIZED CAPACITY 1;
      CREATE VHOST edge stop-final-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR intake FROM ingress MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING ingest_codec
        TO outgoing INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT destination_api CONFIG {
        'endpoint' = '{{http_receiver.destination}}', 'timeout_ms' = 60000
      };
      CREATE HTTP REQUEST EMITTER published FROM outgoing
        ATTACHED
        TO destination_api METHOD 'POST' PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 1s MAX 1s ENCODE USING sent_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    And emitter client for emitter "published" enters unavailable fault mode
    And endpoint request "one" is posted on node "node-1" host "stop-final-{{test_id}}.example.com" path "/events"
      """
      {"id":"one"}
      """
    Then within "30s" DESCRIBE EMITTER "published" on the leader node contains
      """
      reconnect backoff:
      """
    # The destination comes back before STOP rests emitters, so the retry puts the request on the
    # wire and holds its response while STOP runs.
    When emitter client for emitter "published" leaves fault mode
    Then HTTP receiver "destination" eventually receives at least 1 request
    When these Plexus commands begin executing in the background
      """
      STOP;
      """
    Then the background Plexus execution is still running after "3s"
    When HTTP receiver "destination" releases its held responses with "respond 204"
    Then within "60s" the background Plexus execution reaches a successful outcome
    And the last command output contains
      """
      stopped domain '{{domain}}': every message in motion finished
      """
    And the last command output does not contain
      """
      cut
      """
    And HTTP receiver "destination" has captured exactly 1 requests

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @stop_behind_retry_teardown_ack
  Scenario Outline: A retry that comes due while a STOP ends the domain never delivers a record without telling its source on <cluster_size> nodes
    Given Kafka is running
    And HTTP receiver "destination" is running
    And HTTP receiver "destination" answers unscripted requests with "respond 204"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "stop_retry_{{test_id}}" exists with 1 partitions
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( id STRING );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      CREATE JAQ JSON CODEC sent_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON EMITTING '.';
      CREATE RELAY outgoing SCHEMA event UNPARAMETRIZED CAPACITY 1;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR ingestor
        FROM kafka_main TOPIC 'stop_retry_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'stop_retry_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING ingest_codec
        TO outgoing INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE HTTP CLIENT destination_api CONFIG {
        'endpoint' = '{{http_receiver.destination}}', 'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST EMITTER published FROM outgoing
        ATTACHED
        TO destination_api METHOD 'POST' PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 200ms MAX 200ms ENCODE USING sent_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      RELOCATE INGESTOR ingestor, RELAY outgoing ONTO NODE <source_node> IGNORE PREFERENCES;
      RELOCATE EMITTER published ONTO NODE <emitter_node> IGNORE PREFERENCES;
      """
    Then Kafka consumer group "stop_retry_group_{{test_id}}" is eventually stable with 1 consumers
    When emitter client for emitter "published" enters unavailable fault mode
    And Kafka message is published to topic "stop_retry_{{test_id}}" partition 0
      """
      {"id":"order-7"}
      """
    Then within "30s" DESCRIBE EMITTER "published" on the leader node contains
      """
      reconnect backoff:
      """
    When the teardown of domain "{{domain}}" on node "<emitter_node>" holds
    And these Plexus commands begin executing in the background
      """
      STOP;
      """
    Then the teardown of domain "{{domain}}" on node "<emitter_node>" reaches its hold
    # The ingestor has already closed. The destination comes back while teardown is still running.
    When emitter client for emitter "published" leaves fault mode
    Then the background Plexus execution is still running after "2s"
    When the teardown of domain "{{domain}}" on node "<emitter_node>" leaves its hold
    Then within "60s" the background Plexus execution reaches a successful outcome
    And the last command output contains
      """
      emitter 'published': an emitter's undelivered records (1)
      """
    And HTTP receiver "destination" has captured exactly 0 requests
    When within "60s" these Plexus commands complete on the leader node
      """
      START;
      """
    Then within "60s" Kafka consumer group "stop_retry_group_{{test_id}}" next offset for topic "stop_retry_{{test_id}}" partition 0 is "at least 1"
    And HTTP receiver "destination" has captured exactly 1 request
    And HTTP receiver "destination" request 1 is
      """
      POST /events

      {"id": "order-7"}
      """

    Examples:
      | cluster_size | source_node | emitter_node |
      | 1            | node-1      | node-1       |
      | 3            | node-1      | node-2       |

  @stop_behind_retry_shutdown
  Scenario Outline: Nodes that stop together do not wait for a destination that is down, and the source sends the records again on <cluster_size> nodes
    Given Kafka is running
    And HTTP receiver "down" is running
    And HTTP receiver "down" answers unscripted requests with "respond 503"
    And graceful shutdown drain is enabled
    And shutdown timeout is configured as "60s"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "save_{{test_id}}" exists with 8 partitions
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( id STRING );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      CREATE JAQ JSON CODEC sent_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON EMITTING '.';
      CREATE RELAY incoming SCHEMA event UNPARAMETRIZED CAPACITY 1;
      CREATE RELAY outgoing SCHEMA event UNPARAMETRIZED CAPACITY 1;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR ingestor
        FROM kafka_main TOPIC 'save_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'save_group_{{test_id}}' START AT EARLIEST
          INSTANCES 8
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING ingest_codec
        TO incoming INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE JUNCTION forward FROM incoming UNPARAMETRIZED TO outgoing INHERIT ALL FLUSH IMMEDIATE;
      CREATE HTTP CLIENT down_api CONFIG {
        'endpoint' = '{{http_receiver.down}}', 'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST EMITTER published FROM outgoing
        ATTACHED
        TO down_api METHOD 'POST' PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 1s MAX 1m ENCODE USING sent_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    Then Kafka consumer group "save_group_{{test_id}}" is eventually stable with 8 consumers
    When Kafka message is published to topic "save_{{test_id}}" partition 0
      """
      {"id":"r1"}
      """
    Then HTTP receiver "down" eventually receives at least 1 request
    When Kafka message is published to topic "save_{{test_id}}" partition 1
      """
      {"id":"r2"}
      """
    And Kafka message is published to topic "save_{{test_id}}" partition 2
      """
      {"id":"r3"}
      """
    And Kafka message is published to topic "save_{{test_id}}" partition 3
      """
      {"id":"r4"}
      """
    And Kafka message is published to topic "save_{{test_id}}" partition 4
      """
      {"id":"r5"}
      """
    And Kafka message is published to topic "save_{{test_id}}" partition 5
      """
      {"id":"r6"}
      """
    And Kafka message is published to topic "save_{{test_id}}" partition 6
      """
      {"id":"r7"}
      """
    And Kafka message is published to topic "save_{{test_id}}" partition 7
      """
      {"id":"r8"}
      """
    Then cluster observability metric "nervix_ingestor_read_payloads_total" with labels eventually totals 8
      """
      domain="{{domain}}"
      ingestor="ingestor"
      """
    When all nodes are gracefully stopped
    Then the last cluster operation completes within "30s"
    And within "1s" Kafka consumer group "save_group_{{test_id}}" next offset for topic "save_{{test_id}}" partition 0 is "below 1"
    And within "1s" Kafka consumer group "save_group_{{test_id}}" next offset for topic "save_{{test_id}}" partition 1 is "below 1"
    And within "1s" Kafka consumer group "save_group_{{test_id}}" next offset for topic "save_{{test_id}}" partition 2 is "below 1"
    And within "1s" Kafka consumer group "save_group_{{test_id}}" next offset for topic "save_{{test_id}}" partition 3 is "below 1"
    And within "1s" Kafka consumer group "save_group_{{test_id}}" next offset for topic "save_{{test_id}}" partition 4 is "below 1"
    And within "1s" Kafka consumer group "save_group_{{test_id}}" next offset for topic "save_{{test_id}}" partition 5 is "below 1"
    And within "1s" Kafka consumer group "save_group_{{test_id}}" next offset for topic "save_{{test_id}}" partition 6 is "below 1"
    And within "1s" Kafka consumer group "save_group_{{test_id}}" next offset for topic "save_{{test_id}}" partition 7 is "below 1"
    Given HTTP receiver "down" answers unscripted requests with "respond 204"
    When the cluster is restarted
    Then within "60s" Kafka consumer group "save_group_{{test_id}}" next offset for topic "save_{{test_id}}" partition 0 is "at least 1"
    And within "60s" Kafka consumer group "save_group_{{test_id}}" next offset for topic "save_{{test_id}}" partition 1 is "at least 1"
    And within "60s" Kafka consumer group "save_group_{{test_id}}" next offset for topic "save_{{test_id}}" partition 2 is "at least 1"
    And within "60s" Kafka consumer group "save_group_{{test_id}}" next offset for topic "save_{{test_id}}" partition 3 is "at least 1"
    And within "60s" Kafka consumer group "save_group_{{test_id}}" next offset for topic "save_{{test_id}}" partition 4 is "at least 1"
    And within "60s" Kafka consumer group "save_group_{{test_id}}" next offset for topic "save_{{test_id}}" partition 5 is "at least 1"
    And within "60s" Kafka consumer group "save_group_{{test_id}}" next offset for topic "save_{{test_id}}" partition 6 is "at least 1"
    And within "60s" Kafka consumer group "save_group_{{test_id}}" next offset for topic "save_{{test_id}}" partition 7 is "at least 1"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @stop_behind_retry_nowhere_to_move
  Scenario: A node whose work no other node can take does not wait for a destination that is down
    Given Kafka is running
    And HTTP receiver "down" is running
    And HTTP receiver "down" answers unscripted requests with "respond 503"
    And graceful shutdown drain is enabled
    And shutdown timeout is configured as "60s"
    And the production sticky scheduler is configured
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a 3 node nervix cluster is started
    And Kafka topic "nowhere_{{test_id}}" exists with 8 partitions
    # The other nodes take no new work, so every part of the domain that runs on one node runs on
    # node-1 and stays there. The endpoint is open on each node, but the others have no relay to
    # bring its requests to once node-1 is gone.
    When these Plexus commands are executed through the client on node "node-1"
      """
      CORDON NODE node-2;
      CORDON NODE node-3;
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( id STRING );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      CREATE JAQ JSON CODEC sent_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON EMITTING '.';
      CREATE RELAY incoming SCHEMA event UNPARAMETRIZED CAPACITY 1;
      CREATE RELAY outgoing SCHEMA event UNPARAMETRIZED CAPACITY 1;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR ingestor
        FROM kafka_main TOPIC 'nowhere_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'nowhere_group_{{test_id}}' START AT EARLIEST
          INSTANCES 8
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING ingest_codec
        TO incoming INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE VHOST edge stop-nowhere-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR intake FROM ingress MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING ingest_codec
        TO incoming INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE JUNCTION forward FROM incoming UNPARAMETRIZED TO outgoing INHERIT ALL FLUSH IMMEDIATE;
      CREATE HTTP CLIENT down_api CONFIG {
        'endpoint' = '{{http_receiver.down}}', 'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST EMITTER published FROM outgoing
        ATTACHED
        TO down_api METHOD 'POST' PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 1s MAX 1m ENCODE USING sent_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    Then Kafka consumer group "nowhere_group_{{test_id}}" is eventually stable with 8 consumers
    When Kafka message is published to topic "nowhere_{{test_id}}" partition 0
      """
      {"id":"r1"}
      """
    Then HTTP receiver "down" eventually receives at least 1 request
    When Kafka message is published to topic "nowhere_{{test_id}}" partition 1
      """
      {"id":"r2"}
      """
    And Kafka message is published to topic "nowhere_{{test_id}}" partition 2
      """
      {"id":"r3"}
      """
    And Kafka message is published to topic "nowhere_{{test_id}}" partition 3
      """
      {"id":"r4"}
      """
    And Kafka message is published to topic "nowhere_{{test_id}}" partition 4
      """
      {"id":"r5"}
      """
    And Kafka message is published to topic "nowhere_{{test_id}}" partition 5
      """
      {"id":"r6"}
      """
    And Kafka message is published to topic "nowhere_{{test_id}}" partition 6
      """
      {"id":"r7"}
      """
    And Kafka message is published to topic "nowhere_{{test_id}}" partition 7
      """
      {"id":"r8"}
      """
    Then cluster observability metric "nervix_ingestor_read_payloads_total" with labels eventually totals 8
      """
      domain="{{domain}}"
      ingestor="ingestor"
      """
    When node "node-1" is gracefully stopped
    Then the last cluster operation completes within "30s"
    And the last shutdown of node "node-1" reports its moves "NowhereToMove"
    And within "1s" Kafka consumer group "nowhere_group_{{test_id}}" next offset for topic "nowhere_{{test_id}}" partition 0 is "below 1"
    And within "1s" Kafka consumer group "nowhere_group_{{test_id}}" next offset for topic "nowhere_{{test_id}}" partition 1 is "below 1"
    And within "1s" Kafka consumer group "nowhere_group_{{test_id}}" next offset for topic "nowhere_{{test_id}}" partition 2 is "below 1"
    And within "1s" Kafka consumer group "nowhere_group_{{test_id}}" next offset for topic "nowhere_{{test_id}}" partition 3 is "below 1"
    And within "1s" Kafka consumer group "nowhere_group_{{test_id}}" next offset for topic "nowhere_{{test_id}}" partition 4 is "below 1"
    And within "1s" Kafka consumer group "nowhere_group_{{test_id}}" next offset for topic "nowhere_{{test_id}}" partition 5 is "below 1"
    And within "1s" Kafka consumer group "nowhere_group_{{test_id}}" next offset for topic "nowhere_{{test_id}}" partition 6 is "below 1"
    And within "1s" Kafka consumer group "nowhere_group_{{test_id}}" next offset for topic "nowhere_{{test_id}}" partition 7 is "below 1"
    Given HTTP receiver "down" answers unscripted requests with "respond 204"
    When node "node-1" is started
    Then within "60s" Kafka consumer group "nowhere_group_{{test_id}}" next offset for topic "nowhere_{{test_id}}" partition 0 is "at least 1"
    And within "60s" Kafka consumer group "nowhere_group_{{test_id}}" next offset for topic "nowhere_{{test_id}}" partition 1 is "at least 1"
    And within "60s" Kafka consumer group "nowhere_group_{{test_id}}" next offset for topic "nowhere_{{test_id}}" partition 2 is "at least 1"
    And within "60s" Kafka consumer group "nowhere_group_{{test_id}}" next offset for topic "nowhere_{{test_id}}" partition 3 is "at least 1"
    And within "60s" Kafka consumer group "nowhere_group_{{test_id}}" next offset for topic "nowhere_{{test_id}}" partition 4 is "at least 1"
    And within "60s" Kafka consumer group "nowhere_group_{{test_id}}" next offset for topic "nowhere_{{test_id}}" partition 5 is "at least 1"
    And within "60s" Kafka consumer group "nowhere_group_{{test_id}}" next offset for topic "nowhere_{{test_id}}" partition 6 is "at least 1"
    And within "60s" Kafka consumer group "nowhere_group_{{test_id}}" next offset for topic "nowhere_{{test_id}}" partition 7 is "at least 1"

  @stop_behind_retry_beside_serving_nodes
  Scenario: A node that stops while others go on serving leaves them the records that wait for its emitter
    Given HTTP receiver "destination" is running
    And HTTP receiver "destination" answers unscripted requests with "respond 204"
    And graceful shutdown drain is enabled
    And shutdown timeout is configured as "5s"
    And the production sticky scheduler is configured
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a 3 node nervix cluster is started
    Then the current leader node is saved as placeholder "leader"
    And a node other than placeholder "leader" is saved as placeholder "holder"
    And a node other than placeholders "leader" and "holder" is saved as placeholder "stopping"
    Given the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( id STRING );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      CREATE JAQ JSON CODEC sent_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON EMITTING '.';
      CREATE RELAY outgoing SCHEMA event UNPARAMETRIZED CAPACITY 8;
      CREATE VHOST edge stop-beside-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR intake FROM ingress MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING ingest_codec
        TO outgoing INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT destination_api CONFIG {
        'endpoint' = '{{http_receiver.destination}}', 'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST EMITTER published FROM outgoing
        ATTACHED
        TO destination_api METHOD 'POST' PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 1s MAX 1s ENCODE USING sent_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    And these Plexus commands are executed on the leader node
      """
      RELOCATE RELAY outgoing ONTO NODE {{holder}} IGNORE PREFERENCES;
      RELOCATE EMITTER published ONTO NODE {{stopping}} IGNORE PREFERENCES;
      """
    And emitter client for emitter "published" enters unavailable fault mode
    And endpoint request "one" is posted on node "{{holder}}" host "stop-beside-{{test_id}}.example.com" path "/events"
      """
      {"id":"one"}
      """
    Then within "30s" DESCRIBE EMITTER "published" on the leader node contains
      """
      reconnect backoff:
      """
    When endpoint request "two" is posted on node "{{holder}}" host "stop-beside-{{test_id}}.example.com" path "/events"
      """
      {"id":"two"}
      """
    And endpoint request "three" is posted on node "{{holder}}" host "stop-beside-{{test_id}}.example.com" path "/events"
      """
      {"id":"three"}
      """
    And endpoint request "four" is posted on node "{{holder}}" host "stop-beside-{{test_id}}.example.com" path "/events"
      """
      {"id":"four"}
      """
    And endpoint request "five" is posted on node "{{holder}}" host "stop-beside-{{test_id}}.example.com" path "/events"
      """
      {"id":"five"}
      """
    Then endpoint request "two" answers HTTP 202
    And endpoint request "three" answers HTTP 202
    And endpoint request "four" answers HTTP 202
    And endpoint request "five" answers HTTP 202
    # The emitter cannot move while it holds a record it cannot deliver, so the node keeps it past
    # the shutdown timeout and saves. The relay runs on a node that goes on serving, and the records
    # it holds stay there: the stopping node takes none of them only to cut it.
    When node "{{stopping}}" begins stopping
    Then node "{{stopping}}" is still saving or moving its units after "15s"
    When emitter client for emitter "published" leaves fault mode
    And node "{{stopping}}" is gracefully stopped
    Then the last cluster operation completes within "60s"
    And HTTP receiver "destination" eventually receives at least 5 requests
    And HTTP receiver "destination" captured one request that is
      """
      POST /events

      {"id": "one"}
      """
    And HTTP receiver "destination" captured one request that is
      """
      POST /events

      {"id": "two"}
      """
    And HTTP receiver "destination" captured one request that is
      """
      POST /events

      {"id": "three"}
      """
    And HTTP receiver "destination" captured one request that is
      """
      POST /events

      {"id": "four"}
      """
    And HTTP receiver "destination" captured one request that is
      """
      POST /events

      {"id": "five"}
      """
    And HTTP receiver "destination" has captured exactly 5 requests

  @stop_behind_retry_commit
  Scenario Outline: A STOP ends by itself once the catalog refuses the commit it waited for on <cluster_size> nodes
    Given Iceberg dependencies are running
    And temporary files use a custom temp directory
    And a <cluster_size> node nervix cluster is started
    And Iceberg table "stop_refused_{{test_id}}" exists at "s3://nervix-iceberg/tables/stop_refused_{{test_id}}" with columns
      """
      user_id I64
      """
    And the Iceberg REST catalog is reached through a gate that holds every commit to table "stop_refused_{{test_id}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA notification (user_id I64);
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR notifications_in
        FROM SCHEMA notification
          MODE ACK PARALLEL MAX 4 ACK TIMEOUT 10m RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO notifications INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE S3 CLIENT s3_main CONFIG {
        'endpoint' = '{{rustfs_addr}}',
        'region' = 'us-east-1',
        'access_key_id' = 'rustfsadmin',
        'secret_access_key' = 'rustfsadmin',
        'path_style_access' = true
      };
      CREATE ICEBERG_REST CLIENT iceberg_catalog CONFIG {
        'uri' = '{{iceberg_catalog_gate}}',
        'warehouse' = 's3://nervix-iceberg/warehouse'
      };
      CREATE ICEBERG TABLE EMITTER iceberg_refused FROM notifications
        ATTACHED
        TO s3_main TABLE 'stop_refused_{{test_id}}' NAMESPACE '{{domain}}'
        LOCATION 's3://nervix-iceberg/tables/stop_refused_{{test_id}}' CATALOG iceberg_catalog
        COMMIT EACH 1h MAX SIZE 512MiB MODE ACK RETRY POLICY BACKOFF 10m MAX 10m
        VALUES { 'user_id' = input.user_id } FLUSH IMMEDIATE;
      START;
      """
    And client "app" is connected to node "node-1"
    When client "app" opens producer "input" on ingestor "notifications_in" expecting fields "user_id I64"
    And producer "input" submits batch "rows" with rows
      | user_id |
      | 71      |
      | 72      |
    Then the temp directory eventually contains an Iceberg staging file
    When these Plexus commands begin executing in the background
      """
      STOP;
      """
    Then within "60s" the Iceberg catalog gate holds a commit
    # The next attempt is ten minutes away, and the stop does not wait for it.
    When the Iceberg catalog gate refuses the commit it holds
    Then within "60s" the background Plexus execution reaches a successful outcome
    And the last command output contains
      """
      emitter 'iceberg_refused': an emitter's undelivered records (2)
      """
    And the Iceberg table "stop_refused_{{test_id}}" holds 0 rows

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
