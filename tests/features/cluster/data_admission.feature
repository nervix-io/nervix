@data_admission
Feature: Data limits the work a node holds in motion
  A node counts everything its graphs hold in one total, and Data is the limit for new work. A
  source that finds no room in Data stops reading and takes nothing further until room returns,
  while the work the node has already accepted goes on within its own extra. Nothing is dropped,
  refused or failed because the total is at Data.

  Scenario Outline: A node filled to Data stops its <delivery> ingestor and delivers every record once room returns on a cluster of <cluster_size>
    Given Kafka is running
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "data_in_{{test_id}}" exists with 1 partitions
    And Kafka topic "data_out_{{test_id}}" is observed
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA data_event ( tenant STRING, event_id STRING );
      CREATE WIRE JSON SCHEMA data_wire MODE STRICT ( tenant string, event_id string );
      CREATE WIRE JSON CODEC data_codec FROM WIRE SCHEMA data_wire TO SCHEMA data_event;
      CREATE SCHEMA data_key ( tenant STRING );
      CREATE PARAMETRIZER data_branch SCHEMA data_key TTL 5m MAX BRANCHES 16 EVICT LRU;
      CREATE RELAY data_records SCHEMA data_event PARAMETRIZED BY data_branch;
      CREATE KAFKA CLIENT data_kafka CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR data_ingestor
        FROM data_kafka TOPIC 'data_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'data_group_{{test_id}}' START AT EARLIEST INSTANCES 1
          <mode>
          ON QUIESCE SUSPEND DECODE USING data_codec
        TO data_records INHERIT ALL
          PARAMETRIZED BY data_branch SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER data_emitter FROM data_records
        TO data_kafka TOPIC 'data_out_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
          ENCODE USING data_codec
        INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And the leader node is configured with these Plexus statements
      """
      RELOCATE INGESTOR data_ingestor ONTO NODE node-1 IGNORE PREFERENCES;
      """
    When node "node-1" fills its Data
    And these Kafka messages are rapidly published to topic "data_in_{{test_id}}"
      """
      {"tenant":"a","event_id":"a-1"}
      {"tenant":"b","event_id":"b-1"}
      {"tenant":"a","event_id":"a-2"}
      {"tenant":"b","event_id":"b-2"}
      {"tenant":"a","event_id":"a-3"}
      {"tenant":"b","event_id":"b-3"}
      """
    # Decoding what the ingestor read is a source's new work: it waits in line for room in Data,
    # holding nothing, and the ingestor takes nothing further from its topic meanwhile.
    Then within "60s" node "node-1" observability metric "nervix_data_requests_waiting" with labels eventually reaches at least 1
      """
      kind="source"
      """
    When node "node-1" keeps the room it filled for "3s" before releasing it
    Then within "60s" the observed broker receives exactly these payloads
      """
      {"tenant":"a","event_id":"a-1"}
      {"tenant":"b","event_id":"b-1"}
      {"tenant":"a","event_id":"a-2"}
      {"tenant":"b","event_id":"b-2"}
      {"tenant":"a","event_id":"a-3"}
      {"tenant":"b","event_id":"b-3"}
      """
    And within "30s" node "node-1" observability metric "nervix_data_requests_waiting" with labels eventually equals 0
      """
      kind="source"
      """
    And node "node-1" observability metric "nervix_data_waits_total" with labels eventually reaches at least 1
      """
      kind="source"
      """
    And node "node-1" observability metric "nervix_data_rejections_total" with labels eventually equals 0
      """
      """

    Examples:
      | cluster_size | delivery       | mode                                                                 |
      | 1            | acknowledging  | MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s |
      | 3            | acknowledging  | MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s |
      | 1            | unacknowledged | MODE NO ACK                                                          |
      | 3            | unacknowledged | MODE NO ACK                                                          |

  Scenario Outline: Work a node accepted before its Data filled finishes within the Completion and <moving_extra> Extras and gives them back on a cluster of <cluster_size>
    Given Kafka is running
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "extras_in_{{test_id}}" exists with 1 partitions
    And Kafka topic "extras_out_{{test_id}}" is observed
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA extras_event ( tenant STRING, event_id STRING );
      CREATE WIRE JSON SCHEMA extras_wire MODE STRICT ( tenant string, event_id string );
      CREATE WIRE JSON CODEC extras_codec FROM WIRE SCHEMA extras_wire TO SCHEMA extras_event;
      CREATE JAQ JSON CODEC extras_emitting_codec TO SCHEMA extras_event
        WITH JAQ TRANSFORMATIONS ON EMITTING '.';
      CREATE SCHEMA extras_key ( tenant STRING );
      CREATE PARAMETRIZER extras_branch SCHEMA extras_key TTL 5m MAX BRANCHES 16 EVICT LRU;
      CREATE RELAY extras_records SCHEMA extras_event PARAMETRIZED BY extras_branch;
      CREATE KAFKA CLIENT extras_kafka CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR extras_ingestor
        FROM extras_kafka TOPIC 'extras_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'extras_group_{{test_id}}' START AT EARLIEST INSTANCES 1
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND DECODE USING extras_codec
        TO extras_records INHERIT ALL
          PARAMETRIZED BY extras_branch SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER extras_emitter FROM extras_records
        TO extras_kafka TOPIC 'extras_out_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
          ENCODE USING extras_emitting_codec
        INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And the leader node is configured with these Plexus statements
      """
      RELOCATE INGESTOR extras_ingestor ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY extras_records ONTO NODE <consumer_node> IGNORE PREFERENCES;
      RELOCATE EMITTER extras_emitter ONTO NODE <consumer_node> IGNORE PREFERENCES;
      """
    And ingestor "extras_ingestor" pauses inside dispatch
    When these Kafka messages are rapidly published to topic "extras_in_{{test_id}}"
      """
      {"tenant":"a","event_id":"a-1"}
      {"tenant":"b","event_id":"b-1"}
      """
    Then ingestor "extras_ingestor" reaches the dispatch pause
    # The records are decoded and accepted. Filling Data now leaves the work that carries them on
    # nothing but its own extra: preparing the group's batches on the Completion Extra, and then
    # encoding them for an emitter on this node on the Emitting Extra, or sending them to the
    # relay's owner on another node on the Transfer Extra. The emitter's codec runs a JAQ program,
    # so its encoding runs behind the data path under a reservation of its own.
    When node "node-1" fills its Data
    And ingestor "extras_ingestor" leaves the dispatch pause
    Then within "60s" the observed broker receives exactly these payloads
      """
      {"tenant":"a","event_id":"a-1"}
      {"tenant":"b","event_id":"b-1"}
      """
    And node "node-1" observability metric "nervix_data_extra_grants_total" with labels eventually reaches at least 1
      """
      extra="completion"
      """
    And node "node-1" observability metric "nervix_data_extra_grants_total" with labels eventually reaches at least 1
      """
      extra="<moving_extra_label>"
      """
    # Each reservation gave back what its extra let it take, and Data itself is still full.
    And within "30s" node "node-1" observability metric "nervix_data_extra_used_bytes" with labels eventually equals 0
      """
      extra="completion"
      """
    And within "30s" node "node-1" observability metric "nervix_data_extra_used_bytes" with labels eventually equals 0
      """
      extra="<moving_extra_label>"
      """
    When node "node-1" releases the room it filled

    Examples:
      | cluster_size | consumer_node | moving_extra | moving_extra_label |
      | 1            | node-1        | Emitting     | emitting           |
      | 3            | node-2        | Transfer     | transfer           |

  Scenario Outline: A pause on a node whose Data is full completes on the Quiesce Extra on a cluster of <cluster_size>
    # The Completion Extra holds a single byte, so the junction's work stalls once Data is full,
    # until the alteration's pause lets the work it waits for into the Quiesce Extra.
    Given Kafka is running
    And node-1 starts with execution-completion-extra-bytes = 1B
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "pause_in_{{test_id}}" exists with 1 partitions
    And Kafka topic "pause_out_{{test_id}}" is observed
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA pause_event ( event_id STRING );
      CREATE WIRE JSON SCHEMA pause_wire MODE STRICT ( event_id string );
      CREATE WIRE JSON CODEC pause_codec FROM WIRE SCHEMA pause_wire TO SCHEMA pause_event;
      CREATE RELAY pause_in SCHEMA pause_event UNPARAMETRIZED;
      CREATE RELAY pause_out SCHEMA pause_event UNPARAMETRIZED;
      CREATE KAFKA CLIENT pause_kafka CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR pause_ingestor
        FROM pause_kafka TOPIC 'pause_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'pause_group_{{test_id}}' START AT EARLIEST INSTANCES 1
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND DECODE USING pause_codec
        TO pause_in INHERIT ALL UNPARAMETRIZED
          FLUSH IMMEDIATE;
      CREATE JUNCTION pause_junction FROM pause_in
        DETACHED FILTER WHERE input.event_id != '' UNPARAMETRIZED
        TO pause_out INHERIT ALL FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER pause_emitter FROM pause_out
        TO pause_kafka TOPIC 'pause_out_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
          ENCODE USING pause_codec
        INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And the leader node is configured with these Plexus statements
      """
      RELOCATE INGESTOR pause_ingestor ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY pause_in ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE JUNCTION pause_junction ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY pause_out ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE EMITTER pause_emitter ONTO NODE node-1 IGNORE PREFERENCES;
      """
    And relay owner fan-out for domain "{{domain}}" is paused before dispatch
    When Kafka message is published to topic "pause_in_{{test_id}}"
      """
      {"event_id":"held-1"}
      """
    Then the relay owner fan-out pause for domain "{{domain}}" is reached
    When node "node-1" fills its Data
    And the relay owner fan-out pause for domain "{{domain}}" is released
    # The junction has accepted the batch, but neither Data nor its one-byte extra has room for the
    # program that filters it.
    Then within "60s" node "node-1" observability metric "nervix_data_requests_waiting" with labels eventually reaches at least 1
      """
      kind="completion"
      """
    When these Plexus statements are executed on the leader node
      """
      ALTER JUNCTION pause_junction SET ATTACHED;
      """
    Then within "60s" the observed broker receives exactly these payloads
      """
      {"event_id":"held-1"}
      """
    And node "node-1" observability metric "nervix_data_extra_grants_total" with labels eventually reaches at least 1
      """
      extra="quiesce"
      """
    And within "30s" node "node-1" observability metric "nervix_data_extra_used_bytes" with labels eventually equals 0
      """
      extra="quiesce"
      """
    When node "node-1" releases the room it filled

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
