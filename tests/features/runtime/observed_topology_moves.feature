@observed_topology_moves
Feature: A committed move finishes while the leader observes the topic its graph nodes follow
  The leader watches the topics a domain reads. It commits what it observes of their partitions as a
  change of its own, also while a statement still moves graph nodes of that domain. Such a change
  gives no graph node another owner, so the statement finishes, every moved graph node keeps what it
  held, and every record arrives exactly once, whether a node installs the move and the observation
  one after the other or both at once.

  # The commit pause holds the move until the node "late" is told to wait with its next
  # installation. The leader then commits the move and the grown topic behind it: the leader installs
  # one after the other, and "late" installs both at once.
  @observed_topology_moves_positions
  Scenario: Kafka reader instances keep their positions when their topic grows behind their committed move
    Given Kafka is running
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And Kafka topic "observed_{{test_id}}" exists with 4 partitions
    And Kafka topic "copies_{{test_id}}" exists with 1 partitions
    And Kafka topic "delivered_{{test_id}}" exists with 1 partitions
    And Kafka topic "delivered_{{test_id}}" is observed
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY orders SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR reader
        FROM broker TOPIC 'observed_{{test_id}}'
        OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER delivered FROM orders
        TO broker TOPIC 'delivered_{{test_id}}'
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        ENCODE USING event_codec INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    Then within "60s" every instance of ingestor "reader" reports running and ready on its scheduled owner
    And within "30s" the partitions the leader observed for ingestor "reader" are committed as epoch 0
    And the current leader node is saved as placeholder "leader"
    And a node other than placeholder "leader" is saved as placeholder "left"
    And a node other than placeholders "leader" and "left" is saved as placeholder "late"
    When Kafka message is published to topic "observed_{{test_id}}" partition 0
      """
      {"tenant":"acme","seq":1}
      """
    And Kafka message is published to topic "observed_{{test_id}}" partition 1
      """
      {"tenant":"beta","seq":2}
      """
    And Kafka message is published to topic "observed_{{test_id}}" partition 2
      """
      {"tenant":"gamma","seq":3}
      """
    And Kafka message is published to topic "observed_{{test_id}}" partition 3
      """
      {"tenant":"delta","seq":4}
      """
    Then within "60s" the observed broker receives exactly these payloads
      """
      {"tenant":"acme","seq":1}
      {"tenant":"beta","seq":2}
      {"tenant":"gamma","seq":3}
      {"tenant":"delta","seq":4}
      """
    When these Plexus commands are executed on the leader node
      """
      RELOCATE RELAY orders ONTO NODE {{left}} IGNORE PREFERENCES;
      CORDON NODE {{left}};
      """
    Given the leader holds the partition topology it observes for domain "{{domain}}"
    When Kafka topic "observed_{{test_id}}" partition count is changed to 5
    Then the leader holds the partition topology it observed for domain "{{domain}}"
    Given ownership handoff for domain "{{domain}}" pauses before its schedule commit
    When these Plexus commands begin executing in the background
      """
      CREATE KAFKA TOPIC EMITTER copies FROM orders INSTANCES PER PARTITION
        TO broker TOPIC 'copies_{{test_id}}'
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        ENCODE USING event_codec INHERIT ALL FLUSH IMMEDIATE;
      """
    Then the ownership handoff commit pause for domain "{{domain}}" is reached
    When runtime installation on node "{{late}}" is paused
    And the ownership handoff commit pause for domain "{{domain}}" is released
    Then node "{{late}}" reaches its runtime installation pause
    When the leader publishes the partition topology it observed for domain "{{domain}}"
    Then within "30s" the partitions the leader observed for ingestor "reader" are committed as epoch 1
    When runtime installation on node "{{late}}" is released
    Then within "60s" the background Plexus execution reaches a successful outcome
    When Kafka message is published to topic "observed_{{test_id}}" partition 0
      """
      {"tenant":"acme","seq":11}
      """
    And Kafka message is published to topic "observed_{{test_id}}" partition 1
      """
      {"tenant":"beta","seq":12}
      """
    And Kafka message is published to topic "observed_{{test_id}}" partition 2
      """
      {"tenant":"gamma","seq":13}
      """
    And Kafka message is published to topic "observed_{{test_id}}" partition 3
      """
      {"tenant":"delta","seq":14}
      """
    And Kafka message is published to topic "observed_{{test_id}}" partition 4
      """
      {"tenant":"acme","seq":15}
      """
    Then within "60s" the observed broker receives exactly these payloads
      """
      {"tenant":"acme","seq":11}
      {"tenant":"beta","seq":12}
      {"tenant":"gamma","seq":13}
      {"tenant":"delta","seq":14}
      {"tenant":"acme","seq":15}
      """
    And the observed broker does not receive a payload within "3s"

  # A consumer group reads the topic, so its reader does not move and the observation moves nothing.
  # The relay's partition count follows the topic, from four to five, while its partitions move.
  @observed_topology_moves_rows
  Scenario: Relay partitions keep their rows when the topic they inherit grows behind their committed move
    Given Kafka is running
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And Kafka topic "observed_{{test_id}}" exists with 4 partitions
    And Kafka topic "copies_{{test_id}}" exists with 1 partitions
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS INHERITED MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY orders SCHEMA event PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR reader
        FROM broker TOPIC 'observed_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'observed_{{test_id}}' START AT EARLIEST
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      START;
      """
    Then within "60s" every instance of ingestor "reader" reports running and ready on its scheduled owner
    And within "30s" the partitions the leader observed for ingestor "reader" are committed as epoch 0
    And the current leader node is saved as placeholder "leader"
    And a node other than placeholder "leader" is saved as placeholder "left"
    And a node other than placeholders "leader" and "left" is saved as placeholder "late"
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION observed TO orders;
      """
    And Kafka message is published to topic "observed_{{test_id}}" partition 0
      """
      {"tenant":"acme","seq":1}
      """
    And Kafka message is published to topic "observed_{{test_id}}" partition 1
      """
      {"tenant":"beta","seq":2}
      """
    And Kafka message is published to topic "observed_{{test_id}}" partition 2
      """
      {"tenant":"gamma","seq":3}
      """
    And Kafka message is published to topic "observed_{{test_id}}" partition 3
      """
      {"tenant":"delta","seq":4}
      """
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"acme" | "seq":1
      "tenant":"beta" | "seq":2
      "tenant":"gamma" | "seq":3
      "tenant":"delta" | "seq":4
      """
    When these Plexus commands are executed on the leader node
      """
      RELOCATE RELAY orders ONTO NODE {{left}} IGNORE PREFERENCES;
      CORDON NODE {{left}};
      """
    Given the leader holds the partition topology it observes for domain "{{domain}}"
    When Kafka topic "observed_{{test_id}}" partition count is changed to 5
    Then the leader holds the partition topology it observed for domain "{{domain}}"
    Given ownership handoff for domain "{{domain}}" pauses before its schedule commit
    When these Plexus commands begin executing in the background
      """
      CREATE KAFKA TOPIC EMITTER copies FROM orders INSTANCES PER PARTITION
        TO broker TOPIC 'copies_{{test_id}}'
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        ENCODE USING event_codec INHERIT ALL FLUSH IMMEDIATE;
      """
    Then the ownership handoff commit pause for domain "{{domain}}" is reached
    When runtime installation on node "{{late}}" is paused
    And the ownership handoff commit pause for domain "{{domain}}" is released
    Then node "{{late}}" reaches its runtime installation pause
    When the leader publishes the partition topology it observed for domain "{{domain}}"
    Then within "30s" the partitions the leader observed for ingestor "reader" are committed as epoch 1
    When runtime installation on node "{{late}}" is released
    Then within "60s" the background Plexus execution reaches a successful outcome
    Given client "inspector" is connected to the leader node
    When client "inspector" selects domain "{{domain}}"
    And client "inspector" executes these Plexus commands
      """
      SHOW RELAY orders MATERIALIZED STATE FOR ALL BRANCHES FORMAT JSON;
      """
    Then the last typed inspection has 4 returned rows and 4 complete rows
    And the last typed inspection rows match
      """
      {"branch":{"tenant":"acme"},"fields":{"tenant":"acme","seq":1}}
      {"branch":{"tenant":"beta"},"fields":{"tenant":"beta","seq":2}}
      {"branch":{"tenant":"gamma"},"fields":{"tenant":"gamma","seq":3}}
      {"branch":{"tenant":"delta"},"fields":{"tenant":"delta","seq":4}}
      """

  # Another client configuration is a source the leader has not observed, so the leader observes the
  # topic again as soon as the transaction commits, before the units it moved activate.
  @observed_topology_moves_replaced
  Scenario Outline: A transaction that replaces a reader's source and moves its <partitions> finishes
    Given Kafka is running
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And Kafka topic "observed_{{test_id}}" exists with 2 partitions
    And Kafka topic "copies_{{test_id}}" exists with 1 partitions
    And Kafka topic "delivered_{{test_id}}" exists with 1 partitions
    And Kafka topic "delivered_{{test_id}}" is observed
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m <partitions> MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY orders SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT source CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA CLIENT destination CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR reader
        FROM source TOPIC 'observed_{{test_id}}'
        OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER delivered FROM orders
        TO destination TOPIC 'delivered_{{test_id}}'
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        ENCODE USING event_codec INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    Then within "60s" every instance of ingestor "reader" reports running and ready on its scheduled owner
    And within "30s" the partitions the leader observed for ingestor "reader" are committed as epoch 0
    And the current leader node is saved as placeholder "leader"
    And a node other than placeholder "leader" is saved as placeholder "left"
    When Kafka message is published to topic "observed_{{test_id}}" partition 0
      """
      {"tenant":"acme","seq":1}
      """
    And Kafka message is published to topic "observed_{{test_id}}" partition 1
      """
      {"tenant":"beta","seq":2}
      """
    Then within "60s" the observed broker receives exactly these payloads
      """
      {"tenant":"acme","seq":1}
      {"tenant":"beta","seq":2}
      """
    When these Plexus commands are executed on the leader node
      """
      RELOCATE RELAY orders ONTO NODE {{left}} IGNORE PREFERENCES;
      CORDON NODE {{left}};
      """
    Given ownership handoff for domain "{{domain}}" pauses before activation
    When these Plexus commands begin executing in the background
      """
      BEGIN;
      ALTER CLIENT source SET CONFIG { 'client.id' = 'replaced' };
      CREATE KAFKA TOPIC EMITTER copies FROM orders INSTANCES PER PARTITION
        TO destination TOPIC 'copies_{{test_id}}'
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        ENCODE USING event_codec INHERIT ALL FLUSH IMMEDIATE;
      COMMIT;
      """
    Then the ownership handoff activation pause for domain "{{domain}}" is reached
    And within "30s" the partitions the leader observed for ingestor "reader" are committed as epoch 1
    When the ownership handoff activation pause for domain "{{domain}}" is released
    Then within "60s" the background Plexus execution reaches a successful outcome
    When Kafka message is published to topic "observed_{{test_id}}" partition 0
      """
      {"tenant":"acme","seq":11}
      """
    And Kafka message is published to topic "observed_{{test_id}}" partition 1
      """
      {"tenant":"beta","seq":12}
      """
    Then within "60s" the observed broker receives exactly these payloads
      """
      {"tenant":"acme","seq":11}
      {"tenant":"beta","seq":12}
      """
    And the observed broker does not receive a payload within "3s"

    Examples:
      | partitions           |
      | PARTITIONS 2         |
      | PARTITIONS INHERITED |
