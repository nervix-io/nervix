@stop_required_wait
Feature: A STOP and a node shutdown end by themselves while an emitter or a reingestor waits for required state
  An emitter or a reingestor configured with USING MATERIALIZED STATE … REQUIRED WAIT holds a batch
  until the materialized relay holds a row for that branch, keeping later records in arrival order
  behind it.

  A STOP, and the graceful shutdown of a node that has nowhere else to move the domain, do not wait
  for state that never arrives. While the domain stops everywhere, the waiting task answers flushes
  and takes in the records queued behind the waiting one, keeping them in arrival order until the
  state arrives or the stop cuts them. An acknowledged source delivers every cut record again after
  START. A state that arrives while the stop drains releases the waiting records in order with no
  record both delivered and cut, and a stop that is called off loses, repeats and reorders nothing.

  @stop_required_wait_emitter_queued
  Scenario Outline: A STOP ends by itself while an emitter waits for required state with records queued behind it on <cluster_size> nodes
    Given Kafka is running
    And HTTP receiver "destination" is running
    And HTTP receiver "destination" answers unscripted requests with "respond 204"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "rw_emit_{{test_id}}" exists with 4 partitions
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, id STRING );
      CREATE SCHEMA tenant_setting ( tenant STRING, limit_value I64 );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      CREATE JAQ JSON CODEC setting_codec TO SCHEMA tenant_setting
        WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      CREATE JAQ JSON CODEC sent_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON EMITTING '.';
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY outgoing SCHEMA event PARAMETRIZED BY by_tenant CAPACITY 1;
      CREATE RELAY settings SCHEMA tenant_setting PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE VHOST edge rw-emit-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT settings_ingress ON edge PATH '/settings';
      CREATE HTTP ENDPOINT INGESTOR settings_in FROM settings_ingress MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING setting_codec
        TO settings INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR ingestor
        FROM kafka_main TOPIC 'rw_emit_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'rw_emit_group_{{test_id}}' START AT EARLIEST
          INSTANCES 4
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING ingest_codec
        TO outgoing INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP CLIENT destination_api CONFIG {
        'endpoint' = '{{http_receiver.destination}}', 'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST EMITTER published FROM outgoing
        ATTACHED
        USING MATERIALIZED STATE settings REQUIRED WAIT
        TO destination_api METHOD 'POST' PATH '/events'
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
    Then Kafka consumer group "rw_emit_group_{{test_id}}" is eventually stable with 4 consumers
    When Kafka message is published to topic "rw_emit_{{test_id}}" partition 0
      """
      {"tenant":"acme","id":"r1"}
      """
    Then within "30s" DESCRIBE DOMAIN section "input_output" metric "messages_total" "received" relay "outgoing" across physical nodes totals 1
    When Kafka message is published to topic "rw_emit_{{test_id}}" partition 1
      """
      {"tenant":"acme","id":"r2"}
      """
    And Kafka message is published to topic "rw_emit_{{test_id}}" partition 2
      """
      {"tenant":"acme","id":"r3"}
      """
    And Kafka message is published to topic "rw_emit_{{test_id}}" partition 3
      """
      {"tenant":"acme","id":"r4"}
      """
    Then cluster observability metric "nervix_ingestor_read_payloads_total" with labels eventually totals 4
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
      every message in motion finished; cut because it cannot be saved yet
      """
    And the last command output contains
      """
      emitter 'published': messages a REQUIRED WAIT retains (4)
      """
    And within "1s" Kafka consumer group "rw_emit_group_{{test_id}}" next offset for topic "rw_emit_{{test_id}}" partition 0 is "below 1"
    And within "1s" Kafka consumer group "rw_emit_group_{{test_id}}" next offset for topic "rw_emit_{{test_id}}" partition 1 is "below 1"
    And within "1s" Kafka consumer group "rw_emit_group_{{test_id}}" next offset for topic "rw_emit_{{test_id}}" partition 2 is "below 1"
    And within "1s" Kafka consumer group "rw_emit_group_{{test_id}}" next offset for topic "rw_emit_{{test_id}}" partition 3 is "below 1"
    And HTTP receiver "destination" has captured exactly 0 requests
    When within "60s" these Plexus commands complete on the leader node
      """
      START;
      """
    And endpoint request "acme_state" is posted on node "node-1" host "rw-emit-{{test_id}}.example.com" path "/settings"
      """
      {"tenant":"acme","limit_value":10}
      """
    Then endpoint request "acme_state" answers HTTP 202
    And within "60s" Kafka consumer group "rw_emit_group_{{test_id}}" next offset for topic "rw_emit_{{test_id}}" partition 0 is "at least 1"
    And within "60s" Kafka consumer group "rw_emit_group_{{test_id}}" next offset for topic "rw_emit_{{test_id}}" partition 1 is "at least 1"
    And within "60s" Kafka consumer group "rw_emit_group_{{test_id}}" next offset for topic "rw_emit_{{test_id}}" partition 2 is "at least 1"
    And within "60s" Kafka consumer group "rw_emit_group_{{test_id}}" next offset for topic "rw_emit_{{test_id}}" partition 3 is "at least 1"
    And HTTP receiver "destination" eventually receives at least 4 requests
    And HTTP receiver "destination" has captured exactly 4 requests

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @stop_required_wait_reingestor_queued
  Scenario Outline: A STOP ends by itself while a reingestor waits for required state with records queued behind it on <cluster_size> nodes
    Given Kafka is running
    And HTTP receiver "destination" is running
    And HTTP receiver "destination" answers unscripted requests with "respond 204"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "rw_reing_{{test_id}}" exists with 4 partitions
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, id STRING );
      CREATE SCHEMA tenant_setting ( tenant STRING, limit_value I64 );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      CREATE JAQ JSON CODEC setting_codec TO SCHEMA tenant_setting
        WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      CREATE JAQ JSON CODEC sent_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON EMITTING '.';
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY outgoing SCHEMA event PARAMETRIZED BY by_tenant CAPACITY 1;
      CREATE RELAY settings SCHEMA tenant_setting PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY regrouped SCHEMA event UNPARAMETRIZED CAPACITY 1;
      CREATE VHOST edge rw-reing-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT settings_ingress ON edge PATH '/settings';
      CREATE HTTP ENDPOINT INGESTOR settings_in FROM settings_ingress MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING setting_codec
        TO settings INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR ingestor
        FROM kafka_main TOPIC 'rw_reing_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'rw_reing_group_{{test_id}}' START AT EARLIEST
          INSTANCES 4
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING ingest_codec
        TO outgoing INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE REINGESTOR regroup FROM outgoing
        USING MATERIALIZED STATE settings REQUIRED WAIT
        TO regrouped INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT destination_api CONFIG {
        'endpoint' = '{{http_receiver.destination}}', 'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST EMITTER published FROM regrouped
        ATTACHED
        TO destination_api METHOD 'POST' PATH '/events'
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
    Then Kafka consumer group "rw_reing_group_{{test_id}}" is eventually stable with 4 consumers
    When Kafka message is published to topic "rw_reing_{{test_id}}" partition 0
      """
      {"tenant":"acme","id":"r1"}
      """
    Then within "30s" DESCRIBE DOMAIN section "processed" metric "messages_total" "received" relay "outgoing" across physical nodes totals 1
    When Kafka message is published to topic "rw_reing_{{test_id}}" partition 1
      """
      {"tenant":"acme","id":"r2"}
      """
    And Kafka message is published to topic "rw_reing_{{test_id}}" partition 2
      """
      {"tenant":"acme","id":"r3"}
      """
    And Kafka message is published to topic "rw_reing_{{test_id}}" partition 3
      """
      {"tenant":"acme","id":"r4"}
      """
    Then cluster observability metric "nervix_ingestor_read_payloads_total" with labels eventually totals 4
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
      every message in motion finished; cut because it cannot be saved yet
      """
    And the last command output contains
      """
      reingestor 'regroup': messages a REQUIRED WAIT retains (4)
      """
    And within "1s" Kafka consumer group "rw_reing_group_{{test_id}}" next offset for topic "rw_reing_{{test_id}}" partition 0 is "below 1"
    And within "1s" Kafka consumer group "rw_reing_group_{{test_id}}" next offset for topic "rw_reing_{{test_id}}" partition 1 is "below 1"
    And within "1s" Kafka consumer group "rw_reing_group_{{test_id}}" next offset for topic "rw_reing_{{test_id}}" partition 2 is "below 1"
    And within "1s" Kafka consumer group "rw_reing_group_{{test_id}}" next offset for topic "rw_reing_{{test_id}}" partition 3 is "below 1"
    And HTTP receiver "destination" has captured exactly 0 requests
    When within "60s" these Plexus commands complete on the leader node
      """
      START;
      """
    And endpoint request "acme_state" is posted on node "node-1" host "rw-reing-{{test_id}}.example.com" path "/settings"
      """
      {"tenant":"acme","limit_value":10}
      """
    Then endpoint request "acme_state" answers HTTP 202
    And within "60s" Kafka consumer group "rw_reing_group_{{test_id}}" next offset for topic "rw_reing_{{test_id}}" partition 0 is "at least 1"
    And within "60s" Kafka consumer group "rw_reing_group_{{test_id}}" next offset for topic "rw_reing_{{test_id}}" partition 1 is "at least 1"
    And within "60s" Kafka consumer group "rw_reing_group_{{test_id}}" next offset for topic "rw_reing_{{test_id}}" partition 2 is "at least 1"
    And within "60s" Kafka consumer group "rw_reing_group_{{test_id}}" next offset for topic "rw_reing_{{test_id}}" partition 3 is "at least 1"
    And HTTP receiver "destination" eventually receives at least 4 requests
    And HTTP receiver "destination" has captured exactly 4 requests

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @stop_required_wait_shutdown_emitter
  Scenario: Graceful shutdown of the only node does not wait for an emitter waiting on required state
    Given Kafka is running
    And HTTP receiver "destination" is running
    And HTTP receiver "destination" answers unscripted requests with "respond 204"
    And graceful shutdown drain is enabled
    And shutdown timeout is configured as "60s"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a 1 node nervix cluster is started
    And Kafka topic "rw_shut_e_{{test_id}}" exists with 4 partitions
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, id STRING );
      CREATE SCHEMA tenant_setting ( tenant STRING, limit_value I64 );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      CREATE JAQ JSON CODEC setting_codec TO SCHEMA tenant_setting
        WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      CREATE JAQ JSON CODEC sent_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON EMITTING '.';
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY outgoing SCHEMA event PARAMETRIZED BY by_tenant CAPACITY 1;
      CREATE RELAY settings SCHEMA tenant_setting PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE VHOST edge rw-shut-e-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT settings_ingress ON edge PATH '/settings';
      CREATE HTTP ENDPOINT INGESTOR settings_in FROM settings_ingress MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING setting_codec
        TO settings INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR ingestor
        FROM kafka_main TOPIC 'rw_shut_e_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'rw_shut_e_group_{{test_id}}' START AT EARLIEST
          INSTANCES 4
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING ingest_codec
        TO outgoing INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP CLIENT destination_api CONFIG {
        'endpoint' = '{{http_receiver.destination}}', 'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST EMITTER published FROM outgoing
        ATTACHED
        USING MATERIALIZED STATE settings REQUIRED WAIT
        TO destination_api METHOD 'POST' PATH '/events'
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
    Then Kafka consumer group "rw_shut_e_group_{{test_id}}" is eventually stable with 4 consumers
    When Kafka message is published to topic "rw_shut_e_{{test_id}}" partition 0
      """
      {"tenant":"acme","id":"r1"}
      """
    Then within "30s" DESCRIBE DOMAIN section "input_output" metric "messages_total" "received" relay "outgoing" across physical nodes totals 1
    When Kafka message is published to topic "rw_shut_e_{{test_id}}" partition 1
      """
      {"tenant":"acme","id":"r2"}
      """
    And Kafka message is published to topic "rw_shut_e_{{test_id}}" partition 2
      """
      {"tenant":"acme","id":"r3"}
      """
    And Kafka message is published to topic "rw_shut_e_{{test_id}}" partition 3
      """
      {"tenant":"acme","id":"r4"}
      """
    Then cluster observability metric "nervix_ingestor_read_payloads_total" with labels eventually totals 4
      """
      domain="{{domain}}"
      ingestor="ingestor"
      """
    When all nodes are gracefully stopped
    Then the last cluster operation completes within "30s"
    And within "1s" Kafka consumer group "rw_shut_e_group_{{test_id}}" next offset for topic "rw_shut_e_{{test_id}}" partition 0 is "below 1"
    And within "1s" Kafka consumer group "rw_shut_e_group_{{test_id}}" next offset for topic "rw_shut_e_{{test_id}}" partition 1 is "below 1"
    And within "1s" Kafka consumer group "rw_shut_e_group_{{test_id}}" next offset for topic "rw_shut_e_{{test_id}}" partition 2 is "below 1"
    And within "1s" Kafka consumer group "rw_shut_e_group_{{test_id}}" next offset for topic "rw_shut_e_{{test_id}}" partition 3 is "below 1"
    When the cluster is restarted
    Then node "node-1" eventually observes a stable leader
    And node "node-1" eventually accepts http traffic for host "rw-shut-e-{{test_id}}.example.com" path "/settings"
      """
      {"tenant":"acme","limit_value":10}
      """
    And within "60s" Kafka consumer group "rw_shut_e_group_{{test_id}}" next offset for topic "rw_shut_e_{{test_id}}" partition 0 is "at least 1"
    And within "60s" Kafka consumer group "rw_shut_e_group_{{test_id}}" next offset for topic "rw_shut_e_{{test_id}}" partition 1 is "at least 1"
    And within "60s" Kafka consumer group "rw_shut_e_group_{{test_id}}" next offset for topic "rw_shut_e_{{test_id}}" partition 2 is "at least 1"
    And within "60s" Kafka consumer group "rw_shut_e_group_{{test_id}}" next offset for topic "rw_shut_e_{{test_id}}" partition 3 is "at least 1"
    And HTTP receiver "destination" eventually receives at least 4 requests
    And HTTP receiver "destination" has captured exactly 4 requests

  @stop_required_wait_shutdown_reingestor
  Scenario: Graceful shutdown of the only node does not wait for a reingestor waiting on required state
    Given Kafka is running
    And HTTP receiver "destination" is running
    And HTTP receiver "destination" answers unscripted requests with "respond 204"
    And graceful shutdown drain is enabled
    And shutdown timeout is configured as "60s"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a 1 node nervix cluster is started
    And Kafka topic "rw_shut_r_{{test_id}}" exists with 4 partitions
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, id STRING );
      CREATE SCHEMA tenant_setting ( tenant STRING, limit_value I64 );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      CREATE JAQ JSON CODEC setting_codec TO SCHEMA tenant_setting
        WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      CREATE JAQ JSON CODEC sent_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON EMITTING '.';
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY outgoing SCHEMA event PARAMETRIZED BY by_tenant CAPACITY 1;
      CREATE RELAY settings SCHEMA tenant_setting PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY regrouped SCHEMA event UNPARAMETRIZED CAPACITY 1;
      CREATE VHOST edge rw-shut-r-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT settings_ingress ON edge PATH '/settings';
      CREATE HTTP ENDPOINT INGESTOR settings_in FROM settings_ingress MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING setting_codec
        TO settings INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR ingestor
        FROM kafka_main TOPIC 'rw_shut_r_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'rw_shut_r_group_{{test_id}}' START AT EARLIEST
          INSTANCES 4
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING ingest_codec
        TO outgoing INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE REINGESTOR regroup FROM outgoing
        USING MATERIALIZED STATE settings REQUIRED WAIT
        TO regrouped INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT destination_api CONFIG {
        'endpoint' = '{{http_receiver.destination}}', 'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST EMITTER published FROM regrouped
        ATTACHED
        TO destination_api METHOD 'POST' PATH '/events'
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
    Then Kafka consumer group "rw_shut_r_group_{{test_id}}" is eventually stable with 4 consumers
    When Kafka message is published to topic "rw_shut_r_{{test_id}}" partition 0
      """
      {"tenant":"acme","id":"r1"}
      """
    Then within "30s" DESCRIBE DOMAIN section "processed" metric "messages_total" "received" relay "outgoing" across physical nodes totals 1
    When Kafka message is published to topic "rw_shut_r_{{test_id}}" partition 1
      """
      {"tenant":"acme","id":"r2"}
      """
    And Kafka message is published to topic "rw_shut_r_{{test_id}}" partition 2
      """
      {"tenant":"acme","id":"r3"}
      """
    And Kafka message is published to topic "rw_shut_r_{{test_id}}" partition 3
      """
      {"tenant":"acme","id":"r4"}
      """
    Then cluster observability metric "nervix_ingestor_read_payloads_total" with labels eventually totals 4
      """
      domain="{{domain}}"
      ingestor="ingestor"
      """
    When all nodes are gracefully stopped
    Then the last cluster operation completes within "30s"
    And within "1s" Kafka consumer group "rw_shut_r_group_{{test_id}}" next offset for topic "rw_shut_r_{{test_id}}" partition 0 is "below 1"
    And within "1s" Kafka consumer group "rw_shut_r_group_{{test_id}}" next offset for topic "rw_shut_r_{{test_id}}" partition 1 is "below 1"
    And within "1s" Kafka consumer group "rw_shut_r_group_{{test_id}}" next offset for topic "rw_shut_r_{{test_id}}" partition 2 is "below 1"
    And within "1s" Kafka consumer group "rw_shut_r_group_{{test_id}}" next offset for topic "rw_shut_r_{{test_id}}" partition 3 is "below 1"
    When the cluster is restarted
    Then node "node-1" eventually observes a stable leader
    And node "node-1" eventually accepts http traffic for host "rw-shut-r-{{test_id}}.example.com" path "/settings"
      """
      {"tenant":"acme","limit_value":10}
      """
    And within "60s" Kafka consumer group "rw_shut_r_group_{{test_id}}" next offset for topic "rw_shut_r_{{test_id}}" partition 0 is "at least 1"
    And within "60s" Kafka consumer group "rw_shut_r_group_{{test_id}}" next offset for topic "rw_shut_r_{{test_id}}" partition 1 is "at least 1"
    And within "60s" Kafka consumer group "rw_shut_r_group_{{test_id}}" next offset for topic "rw_shut_r_{{test_id}}" partition 2 is "at least 1"
    And within "60s" Kafka consumer group "rw_shut_r_group_{{test_id}}" next offset for topic "rw_shut_r_{{test_id}}" partition 3 is "at least 1"
    And HTTP receiver "destination" eventually receives at least 4 requests
    And HTTP receiver "destination" has captured exactly 4 requests

  @stop_required_wait_behind_retry
  Scenario Outline: A STOP ends by itself when an emitter with REQUIRED WAIT has its state present and its destination is down on <cluster_size> nodes
    Given Kafka is running
    And HTTP receiver "down" is running
    And HTTP receiver "down" answers unscripted requests with "respond 503"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "rw_retry_{{test_id}}" exists with 4 partitions
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, id STRING );
      CREATE SCHEMA tenant_setting ( tenant STRING, limit_value I64 );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      CREATE JAQ JSON CODEC setting_codec TO SCHEMA tenant_setting
        WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      CREATE JAQ JSON CODEC sent_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON EMITTING '.';
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY outgoing SCHEMA event PARAMETRIZED BY by_tenant CAPACITY 1;
      CREATE RELAY settings SCHEMA tenant_setting PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE VHOST edge rw-retry-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT settings_ingress ON edge PATH '/settings';
      CREATE HTTP ENDPOINT INGESTOR settings_in FROM settings_ingress MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING setting_codec
        TO settings INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR ingestor
        FROM kafka_main TOPIC 'rw_retry_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'rw_retry_group_{{test_id}}' START AT EARLIEST
          INSTANCES 4
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING ingest_codec
        TO outgoing INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP CLIENT down_api CONFIG {
        'endpoint' = '{{http_receiver.down}}', 'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST EMITTER published FROM outgoing
        ATTACHED
        USING MATERIALIZED STATE settings REQUIRED WAIT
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
    Then Kafka consumer group "rw_retry_group_{{test_id}}" is eventually stable with 4 consumers
    When endpoint request "acme_state" is posted on node "node-1" host "rw-retry-{{test_id}}.example.com" path "/settings"
      """
      {"tenant":"acme","limit_value":10}
      """
    Then endpoint request "acme_state" answers HTTP 202
    And within "30s" DESCRIBE DOMAIN section "input_output" metric "messages_total" "sent" relay "settings" across physical nodes totals 1
    When Kafka message is published to topic "rw_retry_{{test_id}}" partition 0
      """
      {"tenant":"acme","id":"r1"}
      """
    Then HTTP receiver "down" eventually receives at least 1 request
    When Kafka message is published to topic "rw_retry_{{test_id}}" partition 1
      """
      {"tenant":"acme","id":"r2"}
      """
    And Kafka message is published to topic "rw_retry_{{test_id}}" partition 2
      """
      {"tenant":"acme","id":"r3"}
      """
    And Kafka message is published to topic "rw_retry_{{test_id}}" partition 3
      """
      {"tenant":"acme","id":"r4"}
      """
    Then cluster observability metric "nervix_ingestor_read_payloads_total" with labels eventually totals 4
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
      emitter 'published': an emitter's undelivered records (4)
      """
    And within "1s" Kafka consumer group "rw_retry_group_{{test_id}}" next offset for topic "rw_retry_{{test_id}}" partition 0 is "below 1"
    And within "1s" Kafka consumer group "rw_retry_group_{{test_id}}" next offset for topic "rw_retry_{{test_id}}" partition 1 is "below 1"
    And within "1s" Kafka consumer group "rw_retry_group_{{test_id}}" next offset for topic "rw_retry_{{test_id}}" partition 2 is "below 1"
    And within "1s" Kafka consumer group "rw_retry_group_{{test_id}}" next offset for topic "rw_retry_{{test_id}}" partition 3 is "below 1"
    Given HTTP receiver "down" answers unscripted requests with "respond 204"
    When within "60s" these Plexus commands complete on the leader node
      """
      START;
      """
    When endpoint request "acme_state_after_start" is posted on node "node-1" host "rw-retry-{{test_id}}.example.com" path "/settings"
      """
      {"tenant":"acme","limit_value":10}
      """
    Then endpoint request "acme_state_after_start" answers HTTP 202
    And within "60s" Kafka consumer group "rw_retry_group_{{test_id}}" next offset for topic "rw_retry_{{test_id}}" partition 0 is "at least 1"
    And within "60s" Kafka consumer group "rw_retry_group_{{test_id}}" next offset for topic "rw_retry_{{test_id}}" partition 1 is "at least 1"
    And within "60s" Kafka consumer group "rw_retry_group_{{test_id}}" next offset for topic "rw_retry_{{test_id}}" partition 2 is "at least 1"
    And within "60s" Kafka consumer group "rw_retry_group_{{test_id}}" next offset for topic "rw_retry_{{test_id}}" partition 3 is "at least 1"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @stop_required_wait_state_arrives_emitter
  Scenario Outline: Required state arriving during a STOP releases waiting emitter records in order without cutting them on <cluster_size> nodes
    Given HTTP receiver "destination" is running
    And HTTP receiver "destination" answers unscripted requests with "respond 204"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, id STRING );
      CREATE SCHEMA tenant_setting ( tenant STRING, limit_value I64 );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      CREATE JAQ JSON CODEC setting_codec TO SCHEMA tenant_setting
        WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      CREATE JAQ JSON CODEC sent_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON EMITTING '.';
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY outgoing SCHEMA event PARAMETRIZED BY by_tenant CAPACITY 4;
      CREATE RELAY settings SCHEMA tenant_setting PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE VHOST edge rw-arrives-e-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR intake FROM ingress MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING ingest_codec
        TO outgoing INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT settings_ingress ON edge PATH '/settings';
      CREATE HTTP ENDPOINT INGESTOR settings_in FROM settings_ingress MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING setting_codec
        TO settings INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP CLIENT destination_api CONFIG {
        'endpoint' = '{{http_receiver.destination}}', 'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST EMITTER published FROM outgoing
        ATTACHED
        USING MATERIALIZED STATE settings REQUIRED WAIT
        TO destination_api METHOD 'POST' PATH '/events'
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
    Given ingestor "settings_in" pauses before buffering branch '{"tenant":"acme"}'
    When endpoint request "one" is posted on node "node-1" host "rw-arrives-e-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","id":"one"}
      """
    Then endpoint request "one" answers HTTP 202
    And within "30s" DESCRIBE DOMAIN section "input_output" metric "messages_total" "sent" relay "outgoing" across physical nodes totals 1
    When endpoint request "two" is posted on node "node-1" host "rw-arrives-e-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","id":"two"}
      """
    Then endpoint request "two" answers HTTP 202
    And within "30s" DESCRIBE DOMAIN section "input_output" metric "messages_total" "sent" relay "outgoing" across physical nodes totals 2
    When endpoint request "three" is posted on node "node-1" host "rw-arrives-e-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","id":"three"}
      """
    Then endpoint request "three" answers HTTP 202
    And within "30s" DESCRIBE DOMAIN section "input_output" metric "messages_total" "sent" relay "outgoing" across physical nodes totals 3
    When endpoint request "acme_state" is posted on node "node-1" host "rw-arrives-e-{{test_id}}.example.com" path "/settings"
      """
      {"tenant":"acme","limit_value":10}
      """
    Then ingestor "settings_in" reaches its buffer pause for branch '{"tenant":"acme"}'
    When these Plexus commands begin executing in the background
      """
      STOP;
      """
    Then the background Plexus execution is still running after "3s"
    When ingestor "settings_in" releases its buffer pause for branch '{"tenant":"acme"}'
    Then within "60s" the background Plexus execution reaches a successful outcome
    And the last command output contains
      """
      stopped domain '{{domain}}': every message in motion finished
      """
    And the last command output does not contain
      """
      cut
      """
    And HTTP receiver "destination" eventually receives at least 3 requests
    And HTTP receiver "destination" request 1 is
      """
      POST /events

      {"tenant": "acme", "id": "one"}
      """
    And HTTP receiver "destination" request 2 is
      """
      POST /events

      {"tenant": "acme", "id": "two"}
      """
    And HTTP receiver "destination" request 3 is
      """
      POST /events

      {"tenant": "acme", "id": "three"}
      """
    And HTTP receiver "destination" has captured exactly 3 requests

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @stop_required_wait_state_arrives_reingestor
  Scenario Outline: Required state arriving during a STOP releases waiting reingestor records in order without cutting them on <cluster_size> nodes
    Given HTTP receiver "destination" is running
    And HTTP receiver "destination" answers unscripted requests with "respond 204"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, id STRING );
      CREATE SCHEMA tenant_setting ( tenant STRING, limit_value I64 );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      CREATE JAQ JSON CODEC setting_codec TO SCHEMA tenant_setting
        WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      CREATE JAQ JSON CODEC sent_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON EMITTING '.';
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY outgoing SCHEMA event PARAMETRIZED BY by_tenant CAPACITY 4;
      CREATE RELAY settings SCHEMA tenant_setting PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY regrouped SCHEMA event UNPARAMETRIZED CAPACITY 4;
      CREATE VHOST edge rw-arrives-r-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR intake FROM ingress MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING ingest_codec
        TO outgoing INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT settings_ingress ON edge PATH '/settings';
      CREATE HTTP ENDPOINT INGESTOR settings_in FROM settings_ingress MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING setting_codec
        TO settings INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE REINGESTOR regroup FROM outgoing
        USING MATERIALIZED STATE settings REQUIRED WAIT
        TO regrouped INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT destination_api CONFIG {
        'endpoint' = '{{http_receiver.destination}}', 'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST EMITTER published FROM regrouped
        ATTACHED
        TO destination_api METHOD 'POST' PATH '/events'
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
    Given ingestor "settings_in" pauses before buffering branch '{"tenant":"acme"}'
    When endpoint request "one" is posted on node "node-1" host "rw-arrives-r-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","id":"one"}
      """
    Then endpoint request "one" answers HTTP 202
    And within "30s" DESCRIBE DOMAIN section "input_output" metric "messages_total" "sent" relay "outgoing" across physical nodes totals 1
    When endpoint request "two" is posted on node "node-1" host "rw-arrives-r-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","id":"two"}
      """
    Then endpoint request "two" answers HTTP 202
    And within "30s" DESCRIBE DOMAIN section "input_output" metric "messages_total" "sent" relay "outgoing" across physical nodes totals 2
    When endpoint request "three" is posted on node "node-1" host "rw-arrives-r-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","id":"three"}
      """
    Then endpoint request "three" answers HTTP 202
    And within "30s" DESCRIBE DOMAIN section "input_output" metric "messages_total" "sent" relay "outgoing" across physical nodes totals 3
    When endpoint request "acme_state" is posted on node "node-1" host "rw-arrives-r-{{test_id}}.example.com" path "/settings"
      """
      {"tenant":"acme","limit_value":10}
      """
    Then ingestor "settings_in" reaches its buffer pause for branch '{"tenant":"acme"}'
    When these Plexus commands begin executing in the background
      """
      STOP;
      """
    Then the background Plexus execution is still running after "3s"
    When ingestor "settings_in" releases its buffer pause for branch '{"tenant":"acme"}'
    Then within "60s" the background Plexus execution reaches a successful outcome
    And the last command output contains
      """
      stopped domain '{{domain}}': every message in motion finished
      """
    And the last command output does not contain
      """
      cut
      """
    And HTTP receiver "destination" eventually receives at least 3 requests
    And HTTP receiver "destination" request 1 is
      """
      POST /events

      {"tenant": "acme", "id": "one"}
      """
    And HTTP receiver "destination" request 2 is
      """
      POST /events

      {"tenant": "acme", "id": "two"}
      """
    And HTTP receiver "destination" request 3 is
      """
      POST /events

      {"tenant": "acme", "id": "three"}
      """
    And HTTP receiver "destination" has captured exactly 3 requests

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @stop_required_wait_cancelled_emitter
  Scenario Outline: A STOP that is called off preserves emitter REQUIRED WAIT records and their order on <cluster_size> nodes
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
      CREATE SCHEMA event ( tenant STRING, id STRING );
      CREATE SCHEMA tenant_setting ( tenant STRING, limit_value I64 );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      CREATE JAQ JSON CODEC setting_codec TO SCHEMA tenant_setting
        WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      CREATE JAQ JSON CODEC sent_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON EMITTING '.';
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY outgoing SCHEMA event PARAMETRIZED BY by_tenant CAPACITY 4;
      CREATE RELAY settings SCHEMA tenant_setting PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY side SCHEMA event UNPARAMETRIZED CAPACITY 1;
      CREATE VHOST edge rw-cancel-e-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR intake FROM ingress MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING ingest_codec
        TO outgoing INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT settings_ingress ON edge PATH '/settings';
      CREATE HTTP ENDPOINT INGESTOR settings_in FROM settings_ingress MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING setting_codec
        TO settings INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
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
        USING MATERIALIZED STATE settings REQUIRED WAIT
        TO destination_api METHOD 'POST' PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 1s MAX 1m ENCODE USING sent_codec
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
          MODE ACK RETRY POLICY BACKOFF 1s MAX 1m ENCODE USING sent_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    When endpoint request "one" is posted on node "node-1" host "rw-cancel-e-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","id":"one"}
      """
    Then endpoint request "one" answers HTTP 202
    And within "30s" DESCRIBE DOMAIN section "input_output" metric "messages_total" "sent" relay "outgoing" across physical nodes totals 1
    When endpoint request "two" is posted on node "node-1" host "rw-cancel-e-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","id":"two"}
      """
    Then endpoint request "two" answers HTTP 202
    And within "30s" DESCRIBE DOMAIN section "input_output" metric "messages_total" "sent" relay "outgoing" across physical nodes totals 2
    When endpoint request "three" is posted on node "node-1" host "rw-cancel-e-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","id":"three"}
      """
    Then endpoint request "three" answers HTTP 202
    And within "30s" DESCRIBE DOMAIN section "input_output" metric "messages_total" "sent" relay "outgoing" across physical nodes totals 3
    When endpoint request "held" is posted on node "node-1" host "rw-cancel-e-{{test_id}}.example.com" path "/side"
      """
      {"tenant":"acme","id":"held"}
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
    When endpoint request "four" is posted on node "node-1" host "rw-cancel-e-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","id":"four"}
      """
    Then endpoint request "four" answers HTTP 202
    When endpoint request "acme_state" is posted on node "node-1" host "rw-cancel-e-{{test_id}}.example.com" path "/settings"
      """
      {"tenant":"acme","limit_value":10}
      """
    Then endpoint request "acme_state" answers HTTP 202
    And HTTP receiver "destination" eventually receives at least 4 requests
    And HTTP receiver "destination" request 1 is
      """
      POST /events

      {"tenant": "acme", "id": "one"}
      """
    And HTTP receiver "destination" request 2 is
      """
      POST /events

      {"tenant": "acme", "id": "two"}
      """
    And HTTP receiver "destination" request 3 is
      """
      POST /events

      {"tenant": "acme", "id": "three"}
      """
    And HTTP receiver "destination" request 4 is
      """
      POST /events

      {"tenant": "acme", "id": "four"}
      """
    And HTTP receiver "destination" has captured exactly 4 requests

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @stop_required_wait_cancelled_reingestor
  Scenario Outline: A STOP that is called off preserves reingestor REQUIRED WAIT records and their order on <cluster_size> nodes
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
      CREATE SCHEMA event ( tenant STRING, id STRING );
      CREATE SCHEMA tenant_setting ( tenant STRING, limit_value I64 );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      CREATE JAQ JSON CODEC setting_codec TO SCHEMA tenant_setting
        WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      CREATE JAQ JSON CODEC sent_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON EMITTING '.';
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY outgoing SCHEMA event PARAMETRIZED BY by_tenant CAPACITY 4;
      CREATE RELAY settings SCHEMA tenant_setting PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY regrouped SCHEMA event UNPARAMETRIZED CAPACITY 4;
      CREATE RELAY side SCHEMA event UNPARAMETRIZED CAPACITY 1;
      CREATE VHOST edge rw-cancel-r-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR intake FROM ingress MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING ingest_codec
        TO outgoing INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT settings_ingress ON edge PATH '/settings';
      CREATE HTTP ENDPOINT INGESTOR settings_in FROM settings_ingress MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING setting_codec
        TO settings INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT side_ingress ON edge PATH '/side';
      CREATE HTTP ENDPOINT INGESTOR side_intake FROM side_ingress MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING ingest_codec
        TO side INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE REINGESTOR regroup FROM outgoing
        USING MATERIALIZED STATE settings REQUIRED WAIT
        TO regrouped INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT destination_api CONFIG {
        'endpoint' = '{{http_receiver.destination}}', 'timeout_ms' = 5000
      };
      CREATE HTTP CLIENT slow_api CONFIG {
        'endpoint' = '{{http_receiver.slow}}', 'timeout_ms' = 600000
      };
      CREATE HTTP REQUEST EMITTER published FROM regrouped
        ATTACHED
        TO destination_api METHOD 'POST' PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 1s MAX 1m ENCODE USING sent_codec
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
          MODE ACK RETRY POLICY BACKOFF 1s MAX 1m ENCODE USING sent_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    When endpoint request "one" is posted on node "node-1" host "rw-cancel-r-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","id":"one"}
      """
    Then endpoint request "one" answers HTTP 202
    And within "30s" DESCRIBE DOMAIN section "input_output" metric "messages_total" "sent" relay "outgoing" across physical nodes totals 1
    When endpoint request "two" is posted on node "node-1" host "rw-cancel-r-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","id":"two"}
      """
    Then endpoint request "two" answers HTTP 202
    And within "30s" DESCRIBE DOMAIN section "input_output" metric "messages_total" "sent" relay "outgoing" across physical nodes totals 2
    When endpoint request "three" is posted on node "node-1" host "rw-cancel-r-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","id":"three"}
      """
    Then endpoint request "three" answers HTTP 202
    And within "30s" DESCRIBE DOMAIN section "input_output" metric "messages_total" "sent" relay "outgoing" across physical nodes totals 3
    When endpoint request "held" is posted on node "node-1" host "rw-cancel-r-{{test_id}}.example.com" path "/side"
      """
      {"tenant":"acme","id":"held"}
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
    When endpoint request "four" is posted on node "node-1" host "rw-cancel-r-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","id":"four"}
      """
    Then endpoint request "four" answers HTTP 202
    When endpoint request "acme_state" is posted on node "node-1" host "rw-cancel-r-{{test_id}}.example.com" path "/settings"
      """
      {"tenant":"acme","limit_value":10}
      """
    Then endpoint request "acme_state" answers HTTP 202
    And HTTP receiver "destination" eventually receives at least 4 requests
    And HTTP receiver "destination" request 1 is
      """
      POST /events

      {"tenant": "acme", "id": "one"}
      """
    And HTTP receiver "destination" request 2 is
      """
      POST /events

      {"tenant": "acme", "id": "two"}
      """
    And HTTP receiver "destination" request 3 is
      """
      POST /events

      {"tenant": "acme", "id": "three"}
      """
    And HTTP receiver "destination" request 4 is
      """
      POST /events

      {"tenant": "acme", "id": "four"}
      """
    And HTTP receiver "destination" has captured exactly 4 requests

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
