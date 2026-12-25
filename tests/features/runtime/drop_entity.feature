@drop_entity
Feature: DROP removes an entity at once, discards what it holds and reports it

  A change whose diff only removes entities pauses and drains nothing. Every node disconnects each
  dropped entity from its relays first, destroys it at once with what it holds, releases its share
  of every held message as done, and the statement's answer reports what was discarded.

  @drop_entity_unavailable_destination
  Scenario Outline: DROP EMITTER removes an emitter whose destination is down at once, while another consumer of its relay keeps receiving, on <cluster_size> nodes
    Given Kafka is running
    And HTTP receiver "down" is running
    And HTTP receiver "down" answers unscripted requests with "respond 503"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "drop_down_{{test_id}}" exists with 1 partitions
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, id STRING );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY outgoing SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY copied SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR ingestor
        FROM kafka_main TOPIC 'drop_down_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'drop_down_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING ingest_codec
        TO outgoing INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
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
          MODE ACK RETRY POLICY BACKOFF 1s MAX 1m WITHOUT BODY
        FLUSH IMMEDIATE;
      CREATE JUNCTION copy FROM outgoing PARAMETRIZED BY by_tenant
        TO copied INHERIT ALL FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION copied_events TO copied;
      START;
      """
    Then Kafka consumer group "drop_down_group_{{test_id}}" eventually has 1 consumers
    When Kafka message is published to topic "drop_down_{{test_id}}"
      """
      [{"tenant":"acme","id":"1"},{"tenant":"globex","id":"2"}]
      """
    Then HTTP receiver "down" eventually receives at least 1 request
    And within "30s" the relay subscription receives payloads
      """
      {"id":"1","tenant":"acme"}
      {"id":"2","tenant":"globex"}
      """
    # The destination refuses every attempt, so the emitter keeps both records waiting for a
    # retry, and the source's acknowledgement waits for the emitter's share.
    And within "2s" Kafka consumer group "drop_down_group_{{test_id}}" next offset for topic "drop_down_{{test_id}}" partition 0 is "below 1"
    # The drop disconnects the emitter and destroys it at once: it waits for no retry and no pause.
    # A second session runs the drop, so the subscription stays open across it.
    Given client "operator" is connected to the leader node
    When client "operator" selects domain "{{domain}}"
    And within "15s" client "operator" executes these Plexus commands
      """
      DROP EMITTER published;
      """
    Then the last command output contains
      """
      quiesce level: DYNAMIC
      """
    And the last command output contains
      """
      emitter 'published' discarded
      """
    And the last command output contains
      """
      undelivered records (2)
      """
    # The emitter's share of each record counts as done, and the junction delivered its own, so the
    # source hears "acknowledged".
    And within "15s" Kafka consumer group "drop_down_group_{{test_id}}" next offset for topic "drop_down_{{test_id}}" partition 0 is "at least 1"
    When Kafka message is published to topic "drop_down_{{test_id}}"
      """
      [{"tenant":"globex","id":"3"},{"tenant":"acme","id":"4"}]
      """
    Then within "15s" the relay subscription receives payloads
      """
      {"id":"3","tenant":"globex"}
      {"id":"4","tenant":"acme"}
      """
    And within "15s" Kafka consumer group "drop_down_group_{{test_id}}" next offset for topic "drop_down_{{test_id}}" partition 0 is "at least 2"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # No setting exists for the tenant, so the emitter holds the batch it took for its REQUIRED WAIT:
  # it has neither buffered nor sent the batch when the drop arrives.
  @drop_entity_emitter_required_wait
  Scenario Outline: DROP EMITTER discards the records its REQUIRED WAIT holds at once and the source hears them acknowledged on <cluster_size> nodes
    Given Kafka is running
    And HTTP receiver "unreached" is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "drop_held_{{test_id}}" exists with 1 partitions
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, id STRING );
      CREATE SCHEMA tenant_setting ( tenant STRING, limit_value I64 );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY outgoing SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY settings SCHEMA tenant_setting PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR ingestor
        FROM kafka_main TOPIC 'drop_held_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'drop_held_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING ingest_codec
        TO outgoing INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP CLIENT unreached_api CONFIG {
        'endpoint' = '{{http_receiver.unreached}}', 'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST EMITTER published FROM outgoing
        USING MATERIALIZED STATE settings REQUIRED WAIT
        TO unreached_api METHOD 'POST' PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE ANY RETRY
          MODE ACK RETRY POLICY BACKOFF 1s MAX 1m WITHOUT BODY
        FLUSH IMMEDIATE;
      START;
      """
    Then Kafka consumer group "drop_held_group_{{test_id}}" eventually has 1 consumers
    When Kafka message is published to topic "drop_held_{{test_id}}"
      """
      [{"tenant":"acme","id":"1"},{"tenant":"acme","id":"2"}]
      """
    # The emitter counts a record received as it takes its batch, before it looks for the setting.
    Then within "30s" DESCRIBE DOMAIN section "input_output" metric "messages_total" "received" relay "outgoing" across physical nodes totals 2
    And within "2s" Kafka consumer group "drop_held_group_{{test_id}}" next offset for topic "drop_held_{{test_id}}" partition 0 is "below 1"
    Given client "operator" is connected to the leader node
    When client "operator" selects domain "{{domain}}"
    And within "15s" client "operator" executes these Plexus commands
      """
      DROP EMITTER published;
      """
    Then the last command output contains
      """
      emitter 'published' discarded undelivered records (2), state removed
      """
    And within "15s" Kafka consumer group "drop_held_group_{{test_id}}" next offset for topic "drop_held_{{test_id}}" partition 0 is "at least 1"
    # The source heard both records done rather than refused: it sent neither of them again.
    And within "5s" DESCRIBE DOMAIN section "input_output" metric "messages_total" "sent" relay "outgoing" across physical nodes totals 2
    And HTTP receiver "unreached" has captured exactly 0 requests

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # Every program of the nodes runs behind the data-path semaphore here. The emitter's batch pauses
  # until every node's permits are held, so its filter then waits for a permit that never frees
  # while the drop runs.
  @drop_entity_emitter_waiting_batch
  Scenario Outline: DROP EMITTER ends the wait of a batch for a data-path permit and the source hears its records acknowledged on <cluster_size> nodes
    Given node-1 starts with vm-inline-row-limit = 0
    And node-2 starts with vm-inline-row-limit = 0
    And node-3 starts with vm-inline-row-limit = 0
    And Kafka is running
    And HTTP receiver "unreached" is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "drop_evaluated_{{test_id}}" exists with 1 partitions
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, id STRING );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY outgoing SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR ingestor
        FROM kafka_main TOPIC 'drop_evaluated_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'drop_evaluated_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING ingest_codec
        TO outgoing INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP CLIENT unreached_api CONFIG {
        'endpoint' = '{{http_receiver.unreached}}', 'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST EMITTER published FROM outgoing WHERE input.id != '0'
        TO unreached_api METHOD 'POST' PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE ANY RETRY
          MODE ACK RETRY POLICY BACKOFF 1s MAX 1m WITHOUT BODY
        FLUSH IMMEDIATE;
      START;
      """
    Then Kafka consumer group "drop_evaluated_group_{{test_id}}" eventually has 1 consumers
    Given processor "emitter" "published" pauses around its accepted input's first poll
    When Kafka message is published to topic "drop_evaluated_{{test_id}}"
      """
      [{"tenant":"acme","id":"1"},{"tenant":"acme","id":"2"}]
      """
    Then processor "emitter" "published" has accepted its paused input
    When accepted-work CPU place "data-path" is full on every node
    And processor "emitter" "published" first polls its paused input
    And processor "emitter" "published" resumes its paused input
    # The batch waits for a data-path permit, so the source's acknowledgement waits with it.
    Then within "2s" Kafka consumer group "drop_evaluated_group_{{test_id}}" next offset for topic "drop_evaluated_{{test_id}}" partition 0 is "below 1"
    Given client "operator" is connected to the leader node
    When client "operator" selects domain "{{domain}}"
    And within "15s" client "operator" executes these Plexus commands
      """
      DROP EMITTER published;
      """
    Then the last command output contains
      """
      emitter 'published' discarded undelivered records (2), state removed
      """
    When accepted-work CPU places are released on every node
    Then within "15s" Kafka consumer group "drop_evaluated_group_{{test_id}}" next offset for topic "drop_evaluated_{{test_id}}" partition 0 is "at least 1"
    # The source heard both records done rather than refused: it sent neither of them again.
    And within "5s" DESCRIBE DOMAIN section "input_output" metric "messages_total" "sent" relay "outgoing" across physical nodes totals 2
    # The waiting batch is destroyed, not sent once the permits free.
    And HTTP receiver "unreached" has captured exactly 0 requests

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @drop_entity_reorderer_rows
  Scenario Outline: DROP REORDERER discards the rows it holds at once and the source hears them acknowledged on <cluster_size> nodes
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "drop_reorder_{{test_id}}" exists with 1 partitions
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY ordered SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY copied SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR ingestor
        FROM kafka_main TOPIC 'drop_reorder_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'drop_reorder_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING ingest_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE SCHEMA order_rows_key ( seq I64 );
      CREATE REORDERER order_rows FROM incoming BY SCHEMA order_rows_key INHERIT seq MAX TIME 10m
        PARAMETRIZED BY by_tenant TO ordered INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      CREATE JUNCTION copy FROM incoming PARAMETRIZED BY by_tenant
        TO copied INHERIT ALL FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION copied_rows TO copied;
      START;
      """
    Then Kafka consumer group "drop_reorder_group_{{test_id}}" eventually has 1 consumers
    When Kafka message is published to topic "drop_reorder_{{test_id}}"
      """
      [{"tenant":"acme","seq":2},{"tenant":"globex","seq":4},{"tenant":"acme","seq":1},{"tenant":"globex","seq":3}]
      """
    Then within "30s" the relay subscription receives payloads
      """
      {"seq":2,"tenant":"acme"}
      {"seq":4,"tenant":"globex"}
      {"seq":1,"tenant":"acme"}
      {"seq":3,"tenant":"globex"}
      """
    # The reorderer holds the rows for up to ten minutes, so the source's acknowledgement waits.
    And within "2s" Kafka consumer group "drop_reorder_group_{{test_id}}" next offset for topic "drop_reorder_{{test_id}}" partition 0 is "below 1"
    # A second session runs the drop, so the subscription stays open across it.
    Given client "operator" is connected to the leader node
    When client "operator" selects domain "{{domain}}"
    And within "15s" client "operator" executes these Plexus commands
      """
      DROP REORDERER order_rows;
      """
    Then the last command output contains
      """
      quiesce level: DYNAMIC
      """
    And the last command output contains
      """
      reorderer 'order_rows' discarded
      """
    And the last command output contains
      """
      held rows (4)
      """
    And within "15s" Kafka consumer group "drop_reorder_group_{{test_id}}" next offset for topic "drop_reorder_{{test_id}}" partition 0 is "at least 1"
    # Nothing is sent again: the relay subscription receives no copy of the four rows.
    And the relay subscription does not receive a payload within "3s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @drop_entity_correlator_records
  Scenario Outline: DROP CORRELATOR discards the records waiting for a partner at once on <cluster_size> nodes
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "drop_left_{{test_id}}" exists with 1 partitions
    And Kafka topic "drop_right_{{test_id}}" exists with 1 partitions
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, id STRING );
      CREATE SCHEMA pair ( tenant STRING, id STRING, matched STRING );
      CREATE SCHEMA pair_key ( id STRING );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY left_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY right_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY pairs SCHEMA pair PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR left_ingestor
        FROM kafka_main TOPIC 'drop_left_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'drop_left_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING ingest_codec
        TO left_events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC INGESTOR right_ingestor
        FROM kafka_main TOPIC 'drop_right_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'drop_right_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING ingest_codec
        TO right_events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE CORRELATOR match_pairs
        LEFT FROM left_events
        RIGHT FROM right_events
        CORRELATE BY SCHEMA pair_key LEFT INHERIT id RIGHT INHERIT id
        MATCH EARLIEST
        MAX TIME 10m
        ON CORRELATION TIMEOUT DROP, DROP
        PARAMETRIZED BY by_tenant
        TO pairs SET tenant = left.tenant, id = left.id, matched = right.id
          FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION matched_pairs TO pairs;
      START;
      """
    Then Kafka consumer group "drop_left_group_{{test_id}}" eventually has 1 consumers
    When Kafka message is published to topic "drop_left_{{test_id}}"
      """
      [{"tenant":"acme","id":"l1"},{"tenant":"globex","id":"l2"}]
      """
    Then within "30s" DESCRIBE DOMAIN section "input_output" metric "messages_total" "sent" relay "left_events" across physical nodes totals 2
    # No right record arrives, so the correlator keeps both left records waiting for a partner.
    And within "2s" Kafka consumer group "drop_left_group_{{test_id}}" next offset for topic "drop_left_{{test_id}}" partition 0 is "below 1"
    # A second session runs the drop, so the subscription stays open across it.
    Given client "operator" is connected to the leader node
    When client "operator" selects domain "{{domain}}"
    And within "15s" client "operator" executes these Plexus commands
      """
      DROP CORRELATOR match_pairs;
      """
    Then the last command output contains
      """
      correlator 'match_pairs' discarded
      """
    And the last command output contains
      """
      waiting records (2)
      """
    And within "15s" Kafka consumer group "drop_left_group_{{test_id}}" next offset for topic "drop_left_{{test_id}}" partition 0 is "at least 1"
    And the relay subscription does not receive a payload within "3s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @drop_entity_required_wait
  Scenario Outline: DROP JUNCTION discards the messages its REQUIRED WAIT retains at once on <cluster_size> nodes
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "drop_wait_{{test_id}}" exists with 1 partitions
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And junction "resolve" takes "0s" to read its materialized state
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, id STRING );
      CREATE SCHEMA tenant_setting ( tenant STRING, limit_value I64 );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY settings SCHEMA tenant_setting PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY resolved SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR ingestor
        FROM kafka_main TOPIC 'drop_wait_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'drop_wait_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING ingest_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE JUNCTION resolve FROM incoming
        PARAMETRIZED BY by_tenant
        USING MATERIALIZED STATE settings REQUIRED WAIT
        TO resolved INHERIT ALL FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION resolved_events TO resolved;
      START;
      """
    Then Kafka consumer group "drop_wait_group_{{test_id}}" eventually has 1 consumers
    When Kafka message is published to topic "drop_wait_{{test_id}}"
      """
      [{"tenant":"acme","id":"1"},{"tenant":"globex","id":"2"}]
      """
    Then within "30s" DESCRIBE DOMAIN section "input_output" metric "messages_total" "sent" relay "incoming" across physical nodes totals 2
    # No setting exists for either tenant, so the junction retains both messages on REQUIRED WAIT.
    # The relay counts a message as sent before the junction holds it, so this waits for the park.
    And junction "resolve" has parked 2 messages on its materialized state
    And within "2s" Kafka consumer group "drop_wait_group_{{test_id}}" next offset for topic "drop_wait_{{test_id}}" partition 0 is "below 1"
    # A second session runs the drop, so the subscription stays open across it.
    Given client "operator" is connected to the leader node
    When client "operator" selects domain "{{domain}}"
    And within "15s" client "operator" executes these Plexus commands
      """
      DROP JUNCTION resolve;
      """
    Then the last command output contains
      """
      junction 'resolve' discarded waiting messages (2), state removed
      """
    And within "15s" Kafka consumer group "drop_wait_group_{{test_id}}" next offset for topic "drop_wait_{{test_id}}" partition 0 is "at least 1"
    # A refused message comes back from its source, and the relay would send it again.
    And within "5s" DESCRIBE DOMAIN section "input_output" metric "messages_total" "sent" relay "incoming" across physical nodes totals 2
    And the relay subscription does not receive a payload within "3s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A branch reads the state a parked message waits for again once that state changes: here the first
  # setting of another tenant in the unit that holds both parked tenants' rows. On several nodes that
  # read goes to the node that owns the state. The message still waits while it is read for, so a
  # drop that arrives then counts it like any other.
  @drop_entity_required_wait_read
  Scenario Outline: DROP JUNCTION discards the messages whose required state it is reading again on <cluster_size> nodes
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "drop_reread_{{test_id}}" exists with 1 partitions
    And Kafka topic "drop_reread_settings_{{test_id}}" exists with 1 partitions
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And junction "resolve" takes "0s" to read its materialized state
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, id STRING );
      CREATE SCHEMA tenant_setting ( tenant STRING, limit_value I64 );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE JAQ JSON CODEC settings_codec TO SCHEMA tenant_setting
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY settings SCHEMA tenant_setting PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY resolved SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR ingestor
        FROM kafka_main TOPIC 'drop_reread_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'drop_reread_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING ingest_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC INGESTOR settings_ingestor
        FROM kafka_main TOPIC 'drop_reread_settings_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'drop_reread_settings_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING settings_codec
        TO settings INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE JUNCTION resolve FROM incoming
        PARAMETRIZED BY by_tenant
        USING MATERIALIZED STATE settings REQUIRED WAIT
        TO resolved INHERIT ALL FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION resolved_events TO resolved;
      START;
      """
    Then Kafka consumer group "drop_reread_group_{{test_id}}" eventually has 1 consumers
    And Kafka consumer group "drop_reread_settings_group_{{test_id}}" eventually has 1 consumers
    When Kafka message is published to topic "drop_reread_{{test_id}}"
      """
      [{"tenant":"acme","id":"1"},{"tenant":"globex","id":"2"}]
      """
    Then within "30s" DESCRIBE DOMAIN section "input_output" metric "messages_total" "sent" relay "incoming" across physical nodes totals 2
    # No setting exists for either tenant, so the junction retains both messages on REQUIRED WAIT.
    # The relay counts a message as sent before the junction holds it, so this waits for the park.
    And junction "resolve" has parked 2 messages on its materialized state
    And within "2s" Kafka consumer group "drop_reread_group_{{test_id}}" next offset for topic "drop_reread_{{test_id}}" partition 0 is "below 1"
    Given junction "resolve" takes "1h" to read its materialized state
    # Another tenant's first setting changes which tenants hold a row in the unit, so both parked
    # messages read their own rows again, which are still missing.
    When Kafka message is published to topic "drop_reread_settings_{{test_id}}"
      """
      [{"tenant":"initech","limit_value":1}]
      """
    Then junction "resolve" is reading its materialized state for 2 parked messages
    # A second session runs the drop, so the subscription stays open across it.
    Given client "operator" is connected to the leader node
    When client "operator" selects domain "{{domain}}"
    And within "15s" client "operator" executes these Plexus commands
      """
      DROP JUNCTION resolve;
      """
    Then the last command output contains
      """
      junction 'resolve' discarded waiting messages (2), state removed
      """
    And within "15s" Kafka consumer group "drop_reread_group_{{test_id}}" next offset for topic "drop_reread_{{test_id}}" partition 0 is "at least 1"
    # A refused message comes back from its source, and the relay would send it again.
    And within "5s" DESCRIBE DOMAIN section "input_output" metric "messages_total" "sent" relay "incoming" across physical nodes totals 2
    And the relay subscription does not receive a payload within "3s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A window confirms each row as it takes it in, so its rows are state rather than held work:
  # dropping the window removes them and releases nothing.
  @drop_entity_window_rows
  Scenario Outline: DROP WINDOW PROCESSOR removes the rows its window confirmed when it took them in on <cluster_size> nodes
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "drop_window_{{test_id}}" exists with 1 partitions
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, value I64 );
      CREATE SCHEMA summary ( tenant STRING, samples I64 );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY summaries SCHEMA summary PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR ingestor
        FROM kafka_main TOPIC 'drop_window_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'drop_window_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING ingest_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR counted FROM incoming
        WIDTH 3 MESSAGES STEP 3 MESSAGES PARAMETRIZED BY by_tenant
        TO summaries SET tenant = FIRST(input.tenant), samples = COUNT(input.value);
      CREATE SUBSCRIPTION summary_rows TO summaries;
      START;
      """
    Then Kafka consumer group "drop_window_group_{{test_id}}" eventually has 1 consumers
    When Kafka message is published to topic "drop_window_{{test_id}}"
      """
      [{"tenant":"acme","value":1},{"tenant":"globex","value":2},{"tenant":"acme","value":3},{"tenant":"globex","value":4}]
      """
    Then within "30s" DESCRIBE DOMAIN section "input_output" metric "messages_total" "sent" relay "incoming" across physical nodes totals 4
    # Each window needs three rows, so both windows keep their two, each confirmed as it was taken in.
    And within "30s" Kafka consumer group "drop_window_group_{{test_id}}" next offset for topic "drop_window_{{test_id}}" partition 0 is "at least 1"
    # A second session runs the drop, so the subscription stays open across it.
    Given client "operator" is connected to the leader node
    When client "operator" selects domain "{{domain}}"
    And within "15s" client "operator" executes these Plexus commands
      """
      DROP WINDOW PROCESSOR counted;
      """
    Then the last command output contains
      """
      window_processor 'counted' discarded nothing, state removed
      """
    And the relay subscription does not receive a payload within "3s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @drop_entity_reingestor_buffers
  Scenario Outline: DROP REINGESTOR discards the messages its route buffers hold at once and the source hears them acknowledged on <cluster_size> nodes
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "drop_reingest_{{test_id}}" exists with 1 partitions
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, id STRING );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA event UNPARAMETRIZED;
      CREATE RELAY regrouped SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR ingestor
        FROM kafka_main TOPIC 'drop_reingest_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'drop_reingest_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING ingest_codec
        TO incoming INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE REINGESTOR regroup FROM incoming
        TO regrouped INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      CREATE SUBSCRIPTION regrouped_events TO regrouped;
      START;
      """
    Then Kafka consumer group "drop_reingest_group_{{test_id}}" eventually has 1 consumers
    When Kafka message is published to topic "drop_reingest_{{test_id}}"
      """
      [{"tenant":"acme","id":"1"},{"tenant":"globex","id":"2"}]
      """
    Then within "30s" DESCRIBE DOMAIN section "input_output" metric "messages_total" "sent" relay "incoming" across physical nodes totals 2
    # The reingestor's route holds both messages for an hour, so the source's acknowledgement waits.
    And within "2s" Kafka consumer group "drop_reingest_group_{{test_id}}" next offset for topic "drop_reingest_{{test_id}}" partition 0 is "below 1"
    # A second session runs the drop, so the subscription stays open across it.
    Given client "operator" is connected to the leader node
    When client "operator" selects domain "{{domain}}"
    And within "15s" client "operator" executes these Plexus commands
      """
      DROP REINGESTOR regroup;
      """
    Then the last command output contains
      """
      reingestor 'regroup' discarded
      """
    And the last command output contains
      """
      unprocessed messages (2)
      """
    And within "15s" Kafka consumer group "drop_reingest_group_{{test_id}}" next offset for topic "drop_reingest_{{test_id}}" partition 0 is "at least 1"
    # The held messages are destroyed, not flushed: the subscription receives neither of them.
    And the relay subscription does not receive a payload within "3s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @drop_entity_reingestor_shared_message
  Scenario Outline: DROP REINGESTOR counts a message buffered by two routes once on <cluster_size> nodes
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "drop_shared_{{test_id}}" exists with 1 partitions
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, id STRING );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA event UNPARAMETRIZED;
      CREATE RELAY first_buffered SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY second_buffered SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY forwarded SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR ingestor
        FROM kafka_main TOPIC 'drop_shared_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'drop_shared_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING ingest_codec
        TO incoming INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE REINGESTOR regroup FROM incoming
        TO first_buffered INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
          FLUSH EACH 1h MAX BATCH SIZE 1MiB
        TO second_buffered INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
          FLUSH EACH 1h MAX BATCH SIZE 1MiB
        TO forwarded INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION forwarded_events TO forwarded;
      START;
      """
    Then Kafka consumer group "drop_shared_group_{{test_id}}" eventually has 1 consumers
    When Kafka message is published to topic "drop_shared_{{test_id}}"
      """
      [{"tenant":"acme","id":"1"}]
      """
    # The third route sends only after the first two routes have buffered their copies.
    Then within "30s" the relay subscription receives a payload
      """
      {"id":"1","tenant":"acme"}
      """
    And within "2s" Kafka consumer group "drop_shared_group_{{test_id}}" next offset for topic "drop_shared_{{test_id}}" partition 0 is "below 1"
    Given client "operator" is connected to the leader node
    When client "operator" selects domain "{{domain}}"
    And within "15s" client "operator" executes these Plexus commands
      """
      DROP REINGESTOR regroup;
      """
    Then within "15s" Kafka consumer group "drop_shared_group_{{test_id}}" next offset for topic "drop_shared_{{test_id}}" partition 0 is "at least 1"
    And the last command output contains
      """
      reingestor 'regroup' discarded unprocessed messages (1)
      """
    And the typed drop report is
      """
      reingestor regroup: unprocessed_messages 1
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # The reingestor's route program runs behind the data-path semaphore. Its batch is held at its first poll
  # until every node's data-path permits are held, so the batch then waits for a permit that never frees
  # while the drop runs.
  @drop_entity_reingestor_waiting_batch
  Scenario Outline: DROP REINGESTOR ends the wait of a batch for a data-path permit and the source hears its messages acknowledged on <cluster_size> nodes
    Given node-1 starts with vm-inline-row-limit = 0
    And node-2 starts with vm-inline-row-limit = 0
    And node-3 starts with vm-inline-row-limit = 0
    And Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "drop_waiting_{{test_id}}" exists with 1 partitions
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, id STRING );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA event UNPARAMETRIZED;
      CREATE RELAY regrouped SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR ingestor
        FROM kafka_main TOPIC 'drop_waiting_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'drop_waiting_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING ingest_codec
        TO incoming INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE REINGESTOR regroup FROM incoming
        TO regrouped INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION regrouped_events TO regrouped;
      START;
      """
    Then Kafka consumer group "drop_waiting_group_{{test_id}}" eventually has 1 consumers
    Given processor "reingestor" "regroup" pauses around its accepted input's first poll
    When Kafka message is published to topic "drop_waiting_{{test_id}}"
      """
      [{"tenant":"acme","id":"1"},{"tenant":"globex","id":"2"}]
      """
    Then processor "reingestor" "regroup" has accepted its paused input
    When accepted-work CPU place "data-path" is full on every node
    And processor "reingestor" "regroup" first polls its paused input
    And processor "reingestor" "regroup" resumes its paused input
    # The batch waits for a data-path permit, so the source's acknowledgement waits with it.
    Then within "2s" Kafka consumer group "drop_waiting_group_{{test_id}}" next offset for topic "drop_waiting_{{test_id}}" partition 0 is "below 1"
    # A second session runs the drop, so the subscription stays open across it.
    Given client "operator" is connected to the leader node
    When client "operator" selects domain "{{domain}}"
    And within "15s" client "operator" executes these Plexus commands
      """
      DROP REINGESTOR regroup;
      """
    Then the last command output contains
      """
      reingestor 'regroup' discarded
      """
    And the last command output contains
      """
      unprocessed messages (2)
      """
    When accepted-work CPU places are released on every node
    Then within "15s" Kafka consumer group "drop_waiting_group_{{test_id}}" next offset for topic "drop_waiting_{{test_id}}" partition 0 is "at least 1"
    # The source heard both messages done rather than refused: it sent neither of them again.
    And within "5s" DESCRIBE DOMAIN section "input_output" metric "messages_total" "sent" relay "incoming" across physical nodes totals 2
    # The waiting batch is destroyed, not finished once the permits free: the subscription receives
    # neither message.
    And the relay subscription does not receive a payload within "3s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @drop_entity_reorderer_waiting
  Scenario Outline: DROP REORDERER throws away a batch waiting for a data-path permit at once and releases the rows it held on <cluster_size> nodes
    Given node-1 starts with vm-inline-row-limit = 0
    And node-2 starts with vm-inline-row-limit = 0
    And node-3 starts with vm-inline-row-limit = 0
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification ( region STRING, sequence I64 );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( region string, sequence integer );
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE SCHEMA region_key ( region STRING );
      CREATE PARAMETRIZER by_region SCHEMA region_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA notification PARAMETRIZED BY by_region;
      CREATE RELAY ordered SCHEMA notification PARAMETRIZED BY by_region;
      CREATE VHOST edge drop-waiting-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/notifications';
      CREATE HTTP ENDPOINT INGESTOR notifications FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_region SET region = message.region
        FLUSH IMMEDIATE;
      CREATE SCHEMA held_order ( sequence I64 );
      CREATE REORDERER held_notifications
        FROM incoming
        BY SCHEMA held_order INHERIT sequence
        MAX TIME 10m
        PARAMETRIZED BY by_region
        TO ordered INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      CREATE SUBSCRIPTION ordered_evidence TO ordered;
      START;
      """
    And http payload is posted to node "node-1" with host "drop-waiting-{{test_id}}.example.com" path "/notifications"
      """
      {"region":"east","sequence":3}
      """
    And http payload is posted to node "node-1" with host "drop-waiting-{{test_id}}.example.com" path "/notifications"
      """
      {"region":"west","sequence":2}
      """
    # A second session reads the reorderer and runs the drop, so the subscription stays open.
    Given client "operator" is connected to the leader node
    When client "operator" selects domain "{{domain}}"
    Then within "30s" client "operator" sees reorderer "held_notifications" hold 2 rows
    Given processor "reorderer" "held_notifications" pauses around its accepted input's first poll
    When http payload is posted to node "node-1" with host "drop-waiting-{{test_id}}.example.com" path "/notifications"
      """
      {"region":"east","sequence":1}
      """
    Then processor "reorderer" "held_notifications" has accepted its paused input
    When accepted-work CPU place "data-path" is full on every node
    And processor "reorderer" "held_notifications" first polls its paused input
    And processor "reorderer" "held_notifications" resumes its paused input
    # The east branch's batch waits for a data-path permit for its order key. The drop waits for
    # nothing: it throws that batch away while the permits stay held, and releases the two rows the
    # reorderer held.
    When within "15s" client "operator" executes these Plexus commands
      """
      DROP REORDERER held_notifications;
      """
    Then the last command output contains
      """
      reorderer 'held_notifications' discarded
      """
    And the last command output contains
      """
      held rows (2)
      """
    And the last command output does not contain
      """
      unprocessed messages
      """
    When accepted-work CPU places are released on every node
    # The thrown-away batch never finishes: nothing reaches the reorderer's output.
    Then the relay subscription does not receive a payload within "3s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @drop_entity_generator
  Scenario Outline: DROP GENERATOR ends a running generator at once on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA amount ( tenant STRING, amount I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY amounts SCHEMA amount PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY totals SCHEMA amount PARAMETRIZED BY by_tenant;
      CREATE GENERATOR tenant_totals
        USING MATERIALIZED STATE amounts
        EACH 100ms
        PARAMETRIZED BY by_tenant
        TO totals
          SET tenant = relay_state.amounts.tenant,
              amount = relay_state.amounts.amount
          FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      START;
      """
    Given client "operator" is connected to the leader node
    When client "operator" selects domain "{{domain}}"
    And within "15s" client "operator" executes these Plexus commands
      """
      DROP GENERATOR tenant_totals;
      """
    Then the last command output contains
      """
      quiesce level: DYNAMIC
      """
    And the last command output contains
      """
      generator 'tenant_totals' discarded nothing, state removed
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # Every node answers what it discarded once it applied the drop, and the leader asks every node
  # at once, so no timer paces the report within the bound.
  @drop_entity_report_answer
  Scenario Outline: DROP reports what each node discarded as soon as the node applied it on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA amount ( tenant STRING, amount I64 );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY amounts SCHEMA amount PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY totals SCHEMA amount PARAMETRIZED BY by_tenant;
      CREATE GENERATOR tenant_totals
        USING MATERIALIZED STATE amounts
        EACH 100ms
        PARAMETRIZED BY by_tenant
        TO totals
          SET tenant = relay_state.amounts.tenant,
              amount = relay_state.amounts.amount
          FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      START;
      """
    Given client "operator" is connected to the leader node
    When client "operator" selects domain "{{domain}}"
    And within "10s" client "operator" executes these Plexus commands
      """
      DROP GENERATOR tenant_totals;
      """
    Then the last command output contains
      """
      generator 'tenant_totals' discarded nothing, state removed
      """
    And the last command output does not contain
      """
      not reported by
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @drop_entity_configuration
  Scenario: A parametrizer and a signaling protocol are refused while something names them and dropped once nothing does
    Given a 1 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge drop-config-{{test_id}}.example.com;
      CREATE SIGNALING PROTOCOL subscribe_first
        FORMAT JSON
        ON CONNECT
        SEND JAQ '{method: "SUBSCRIBE", id: 1}'
        WAIT JAQ '.id == 1 and .result == null' FAIL JAQ '.error'
        TIMEOUT 5s;
      CREATE WEBSOCKETS ENDPOINT stream_endpoint
        ON edge
        PATH '/ws' WITH SIGNALING PROTOCOL subscribe_first;
      """
    When these Plexus commands fail with "cannot delete model 'by_tenant'"
      """
      DROP PARAMETRIZER by_tenant;
      """
    And these Plexus commands fail with "cannot delete model 'subscribe_first'"
      """
      DROP SIGNALING PROTOCOL subscribe_first;
      """
    When these Plexus commands are executed on the leader node
      """
      DROP RELAY events;
      DROP PARAMETRIZER by_tenant;
      DROP ENDPOINT stream_endpoint;
      DROP SIGNALING PROTOCOL subscribe_first;
      """
    Then the last command output contains
      """
      dropped model 'subscribe_first'
      """

  @drop_entity_relay_batches
  Scenario Outline: A transaction that drops an ingestor, its relay and the emitter reading it discards the batches the relay holds at once on <cluster_size> nodes
    Given Kafka is running
    And HTTP receiver "down" is running
    And HTTP receiver "down" answers unscripted requests with "respond 503"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "drop_relay_{{test_id}}" exists with 1 partitions
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, id STRING );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY outgoing SCHEMA event UNPARAMETRIZED CAPACITY 1;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR ingestor
        FROM kafka_main TOPIC 'drop_relay_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'drop_relay_group_{{test_id}}' START AT EARLIEST
          MODE ACK PARALLEL MAX 16 BATCH TIMEOUT 100ms ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING ingest_codec
        TO outgoing INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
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
          MODE ACK RETRY POLICY BACKOFF 1s MAX 1m WITHOUT BODY
        FLUSH IMMEDIATE;
      START;
      """
    Then Kafka consumer group "drop_relay_group_{{test_id}}" eventually has 1 consumers
    # Each Kafka message becomes one batch. The emitter retries the first one, so the relay keeps
    # the batches after it: one in the emitter's queue, the rest in the relay's own buffer.
    When Kafka message is published to topic "drop_relay_{{test_id}}"
      """
      [{"tenant":"acme","id":"1"}]
      """
    And Kafka message is published to topic "drop_relay_{{test_id}}"
      """
      [{"tenant":"acme","id":"2"}]
      """
    And Kafka message is published to topic "drop_relay_{{test_id}}"
      """
      [{"tenant":"acme","id":"3"}]
      """
    And Kafka message is published to topic "drop_relay_{{test_id}}"
      """
      [{"tenant":"acme","id":"4"}]
      """
    # The emitter retries the first batch it took, so the relay and the emitter's queue hold what
    # came after it.
    Then HTTP receiver "down" eventually receives at least 2 requests
    When within "15s" these Plexus commands complete on the leader node
      """
      BEGIN;
      DROP EMITTER published;
      DROP INGESTOR ingestor;
      DROP RELAY outgoing;
      COMMIT;
      """
    Then the last command output contains
      """
      emitter 'published' discarded
      """
    And the last command output contains
      """
      relay 'outgoing' discarded
      """
    And Kafka consumer group "drop_relay_group_{{test_id}}" eventually has 0 consumers

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @drop_entity_relay_messages
  Scenario Outline: DROP counts the messages that a relay still holds for its consumers on <cluster_size> nodes
    Given HTTP receiver "delivery" is running
    And HTTP receiver "delivery" answers unscripted requests with "respond 204"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( id STRING );
      CREATE JAQ JSON CODEC event_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY outgoing SCHEMA event UNPARAMETRIZED CAPACITY 1;
      CREATE VHOST edge drop-relay-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT intake ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR incoming FROM intake MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO outgoing INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT delivery_api CONFIG {
        'endpoint' = '{{http_receiver.delivery}}', 'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST EMITTER confirming FROM outgoing ATTACHED
        TO delivery_api METHOD 'POST' PATH '/confirming'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 1s MAX 1m WITHOUT BODY
        FLUSH IMMEDIATE;
      CREATE HTTP REQUEST EMITTER observing FROM outgoing DETACHED
        TO delivery_api METHOD 'POST' PATH '/observing'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 1s MAX 1m WITHOUT BODY
        FLUSH IMMEDIATE;
      START;
      RELOCATE RELAY outgoing ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE EMITTER confirming ONTO NODE <confirming_node> IGNORE PREFERENCES;
      RELOCATE EMITTER observing ONTO NODE <observing_node> IGNORE PREFERENCES;
      """
    Given client "operator" is connected to the leader node
    When client "operator" selects domain "{{domain}}"
    # On one node the relay keeps the batch for both emitters. On three, the relay's owner has
    # handed it on, and the relay keeps one copy for each emitter on that emitter's node.
    Given emitters of domain "{{domain}}" take nothing from their relays
    When http payload is posted to node "node-1" with host "drop-relay-{{test_id}}.example.com" path "/events"
      """
      [{"id":"one"},{"id":"two"},{"id":"three"}]
      """
    Then node "<confirming_node>" eventually reports held memory "relays" between 1 and 4095 bytes
    And node "<observing_node>" eventually reports held memory "relays" between 1 and 4095 bytes
    When within "75s" client "operator" executes these Plexus commands
      """
      BEGIN;
      DROP EMITTER confirming;
      DROP EMITTER observing;
      DROP INGESTOR incoming;
      DROP RELAY outgoing;
      COMMIT;
      """
    Then the last command output contains
      """
      relay 'outgoing' discarded messages the relay held (3), state removed
      """
    And the typed drop report is
      """
      emitter confirming: nothing
      emitter observing: nothing
      ingestor incoming: nothing
      relay outgoing: relay_messages 3
      """

    Examples:
      | cluster_size | confirming_node | observing_node |
      | 1            | node-1          | node-1         |
      | 3            | node-2          | node-3         |

  @drop_entity_retained_payloads
  Scenario Outline: An ingestor dropped inside a domain pause discards the payloads it retained for the pause on <cluster_size> nodes
    Given HTTP receiver "held" is running
    And HTTP receiver "held" answers unscripted requests with "hold response until released"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( value I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( value integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE RELAY replayed SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge drop-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT intake ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR incoming
        FROM intake MODE ACK MAX 8 ACK TIMEOUT 2m
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND AFTER RESUME DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT held_api CONFIG {
        'endpoint' = '{{http_receiver.held}}', 'timeout_ms' = 120000
      };
      CREATE HTTP REQUEST EMITTER published FROM events
        ATTACHED
        TO held_api METHOD 'POST' PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 1s MAX 1m WITHOUT BODY
        FLUSH IMMEDIATE;
      START;
      """
    When endpoint request "first" is posted on node "node-1" host "drop-{{test_id}}.example.com" path "/events"
      """
      {"value":1}
      """
    Then HTTP receiver "held" eventually receives at least 1 request
    # A new input of the emitter changes the topology, which pauses the domain, and its drain waits
    # for the publish the receiver holds. The ingestor dropped in the same run lies inside that
    # pause, so it retains what arrives meanwhile.
    When these Plexus commands begin executing in the background as "drop"
      """
      BEGIN;
      ALTER HTTP REQUEST EMITTER published ADD FROM replayed;
      DROP INGESTOR incoming;
      COMMIT;
      """
    Then background Plexus execution "drop" is still running after "2s"
    And within "30s" node "node-1" eventually reports describe ingestor "incoming" as "status: quiesced"
    When endpoint request "waiting" is posted on node "node-1" host "drop-{{test_id}}.example.com" path "/events"
      """
      {"value":2}
      """
    Then within "15s" node "node-1" eventually reports describe ingestor "incoming" as "nervix_ingestor_quiesce_buffered_records: 1"
    When endpoint request "also_waiting" is posted on node "node-1" host "drop-{{test_id}}.example.com" path "/events"
      """
      {"value":3}
      """
    Then within "15s" node "node-1" eventually reports describe ingestor "incoming" as "nervix_ingestor_quiesce_buffered_records: 2"
    When HTTP receiver "held" releases its held responses with "respond 204"
    Then within "60s" background Plexus execution "drop" reaches a successful outcome
    And the last command output contains
      """
      ingestor 'incoming' discarded retained payloads (2), state removed
      """
    # The senders of the discarded payloads learn it from the drop, not from their ACK TIMEOUT.
    And endpoint request "waiting" answers HTTP 503
    And endpoint request "also_waiting" answers HTTP 503

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A name can pass from a polling ingestor to an endpoint's in one transaction. What a pause kept for
  # the polling one is written for it alone, so the endpoint's starts with nothing kept, and at once.
  @drop_entity_name_taken_by_another_kind
  Scenario Outline: An endpoint's ingestor that takes the name of a polling one dropped with it serves its endpoint at once on <cluster_size> nodes
    Given HTTP receiver "polled" is running
    And HTTP receiver "polled" answers unscripted requests with "respond 204"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE HTTP CLIENT polled_api CONFIG {
        'endpoint' = '{{http_receiver.polled}}/readings', 'timeout_ms' = 5000
      };
      CREATE HTTP REQUEST INGESTOR readings FROM polled_api METHOD 'GET'
        ON RESPONSE 2xx OK ON RESPONSE ANY RETRY EVERY 1s
        MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB ON OVERFLOW DROP OLDEST
        DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE VHOST edge drop-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT posted ON edge PATH '/readings';
      START;
      """
    Then HTTP receiver "polled" eventually receives at least 1 request
    And within "20s" these Plexus commands complete on node "node-1"
      """
      CREATE SUBSCRIPTION observed TO events;
      BEGIN;
      DROP INGESTOR readings;
      CREATE HTTP ENDPOINT INGESTOR readings FROM posted MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      COMMIT;
      """
    When endpoint request "first" is posted on node "<intake>" host "drop-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","seq":1}
      """
    Then endpoint request "first" answers HTTP 202
    When endpoint request "second" is posted on node "<intake>" host "drop-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"globex","seq":1}
      """
    Then endpoint request "second" answers HTTP 202
    When endpoint request "third" is posted on node "<intake>" host "drop-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"acme","seq":2}
      """
    Then endpoint request "third" answers HTTP 202
    And within "60s" the relay subscription receives the "seq" values of each "tenant" exactly once in order
      """
      acme: 1 2
      globex: 1
      """

    Examples:
      | cluster_size | intake |
      | 1            | node-1 |
      | 3            | node-3 |

  @drop_entity_cancelled
  Scenario Outline: A transaction that drops an entity and creates it again unchanged reports no drop and waits for nothing on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, id STRING );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY unique_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE IF NOT EXISTS SCHEMA dedup_events_key (id STRING);
      CREATE DEDUPLICATOR dedup_events FROM incoming
        DEDUPLICATE ON SCHEMA dedup_events_key INHERIT id
        MAX TIME 10m
        PARAMETRIZED BY by_tenant
        TO unique_events INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    Given client "operator" is connected to the leader node
    When client "operator" selects domain "{{domain}}"
    # The run leaves the graph as it was: the deduplicator is neither destroyed nor emptied, so the
    # answer claims no drop, and it does not wait for a revision that dropped one.
    And within "15s" client "operator" executes these Plexus commands
      """
      BEGIN;
      DROP DEDUPLICATOR dedup_events;
      CREATE IF NOT EXISTS SCHEMA dedup_events_key (id STRING);
      CREATE DEDUPLICATOR dedup_events FROM incoming
        DEDUPLICATE ON SCHEMA dedup_events_key INHERIT id
        MAX TIME 10m
        PARAMETRIZED BY by_tenant
        TO unique_events INHERIT ALL FLUSH IMMEDIATE;
      COMMIT;
      """
    Then the last command output contains
      """
      quiesce level: DYNAMIC
      """
    And the last command output does not contain
      """
      dedup_events
      """
    And the last command carries no drop report

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @drop_entity_changed
  Scenario Outline: A transaction that drops an entity and creates it again with another setting keeps its state and reports no drop on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, id STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, id string );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY unique_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge changed-drop-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA dedup_events_key (id STRING);
      CREATE DEDUPLICATOR dedup_events FROM incoming
        DEDUPLICATE ON SCHEMA dedup_events_key INHERIT id
        MAX TIME 10m
        PARAMETRIZED BY by_tenant
        TO unique_events INHERIT ALL FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION unique_rows TO unique_events;
      START;
      """
    And http payload is posted to node "node-1" with host "changed-drop-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","id":"1"}
      """
    And http payload is posted to node "node-1" with host "changed-drop-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"globex","id":"1"}
      """
    Then within "30s" the relay subscription receives payloads
      """
      {"id":"1","tenant":"acme"}
      {"id":"1","tenant":"globex"}
      """
    # A second session commits the transaction, so the subscription stays open across it.
    Given client "operator" is connected to the leader node
    When client "operator" selects domain "{{domain}}"
    And client "operator" executes these Plexus commands
      """
      BEGIN;
      DROP DEDUPLICATOR dedup_events;
      CREATE IF NOT EXISTS SCHEMA dedup_events_key (id STRING);
      CREATE DEDUPLICATOR dedup_events FROM incoming
        DEDUPLICATE ON SCHEMA dedup_events_key INHERIT id
        MAX TIME 20m
        PARAMETRIZED BY by_tenant
        TO unique_events INHERIT ALL FLUSH IMMEDIATE;
      COMMIT;
      """
    Then the last command carries no drop report
    And the last command output does not contain
      """
      dedup_events
      """
    # The run changed the deduplicator and dropped nothing: each branch still knows the id it saw.
    When http payload is posted to node "node-1" with host "changed-drop-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","id":"1"}
      """
    And http payload is posted to node "node-1" with host "changed-drop-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"globex","id":"1"}
      """
    And http payload is posted to node "node-1" with host "changed-drop-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","id":"2"}
      """
    And http payload is posted to node "node-1" with host "changed-drop-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"globex","id":"2"}
      """
    Then within "30s" the relay subscription receives payloads
      """
      {"id":"2","tenant":"acme"}
      {"id":"2","tenant":"globex"}
      """
    And the relay subscription does not receive a payload within "3s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @drop_entity_recreated_empty
  Scenario: A deduplicator dropped while a node is down and created again starts empty on every node
    Given Kafka is running
    And runtime replication is configured with replica count 2 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And Kafka topic "drop_dedup_{{test_id}}" exists with 1 partitions
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA txn ( tenant STRING, transaction_id STRING );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA txn
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA txn PARAMETRIZED BY by_tenant;
      CREATE RELAY unique_txns SCHEMA txn PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR ingestor
        FROM kafka_main TOPIC 'drop_dedup_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'drop_dedup_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING ingest_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA dedup_txns_key (transaction_id STRING);
      CREATE DEDUPLICATOR dedup_txns FROM incoming
        DEDUPLICATE ON SCHEMA dedup_txns_key INHERIT transaction_id
        MAX TIME 10m
        PARAMETRIZED BY by_tenant
        TO unique_txns INHERIT ALL FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION unique_rows TO unique_txns;
      START;
      """
    Then Kafka consumer group "drop_dedup_group_{{test_id}}" eventually has 1 consumers
    When Kafka message is published to topic "drop_dedup_{{test_id}}"
      """
      [{"tenant":"acme","transaction_id":"t1"},{"tenant":"globex","transaction_id":"t2"}]
      """
    Then within "30s" the relay subscription receives payloads
      """
      {"tenant":"acme","transaction_id":"t1"}
      {"tenant":"globex","transaction_id":"t2"}
      """
    # Every node keeps a copy of the deduplicator's keys: its owner and both replicas.
    When node "node-3" is stopped
    Then within "15s" these Plexus commands complete on node "node-1"
      """
      DROP DEDUPLICATOR dedup_txns;
      """
    And the last command output contains
      """
      deduplicator 'dedup_txns' discarded nothing
      """
    When node "node-3" is started
    # The session that ran the drop is the one the subscription reads from now.
    Then within "60s" these Plexus commands complete on node "node-1"
      """
      CREATE IF NOT EXISTS SCHEMA dedup_txns_key (transaction_id STRING);
      CREATE DEDUPLICATOR dedup_txns FROM incoming
        DEDUPLICATE ON SCHEMA dedup_txns_key INHERIT transaction_id
        MAX TIME 10m
        PARAMETRIZED BY by_tenant
        TO unique_txns INHERIT ALL FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION unique_rows_again TO unique_txns;
      """
    When Kafka message is published to topic "drop_dedup_{{test_id}}"
      """
      [{"tenant":"acme","transaction_id":"t1"},{"tenant":"globex","transaction_id":"t2"}]
      """
    # The new deduplicator remembers no key of the dropped one, wherever it runs, so both repeated
    # keys pass again.
    Then within "30s" the relay subscription receives payloads
      """
      {"tenant":"acme","transaction_id":"t1"}
      {"tenant":"globex","transaction_id":"t2"}
      """
