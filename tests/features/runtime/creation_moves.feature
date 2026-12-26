@creation_moves
Feature: Creating a graph node that brings running ones together moves them and finishes
  Some graph nodes share a cluster node, unit by unit: an ingestor with INSTANCES PER TRANSPORT
  PARTITION and every relay it writes, or the graph nodes a REQUIRE COLOCATION rule joins. A new
  graph node can therefore bring together scheduled graph nodes that sit on different cluster nodes,
  and its creation moves them. The new graph node runs nothing until the change is in place, so the
  move has nothing of it to wait for, to hold or to hand over: the statement finishes, the rows of
  the running graph arrive exactly once, and the new graph node starts beside the ones it joined.

  # Instance p of the reader shares a cluster node with partition p of both relays. On three nodes
  # the relays run apart, so wherever the instances go, one of the relays has to move.
  @creation_moves_running_domain
  Scenario Outline: A Kafka ingestor that joins two relays of a running domain is created and reads on <nodes> nodes
    Given Kafka is running
    And the production sticky scheduler is configured
    And a <nodes> node nervix cluster is started
    And Kafka topic "creation_moves_{{test_id}}" exists with 2 partitions
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE SCHEMA audit ( tenant STRING, audited I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY orders SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY audits SCHEMA audit PARAMETRIZED BY by_tenant;
      CREATE VHOST edge creation-moves-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/in';
      CREATE HTTP ENDPOINT INGESTOR source FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE
        TO audits SET tenant = input.tenant, audited = input.seq
        PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      START;
      RELOCATE RELAY orders ONTO NODE <orders_node> IGNORE PREFERENCES;
      RELOCATE RELAY audits ONTO NODE <audits_node> IGNORE PREFERENCES;
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION observed_orders TO orders;
      CREATE SUBSCRIPTION observed_audits TO audits;
      """
    And http payload is posted to host "creation-moves-{{test_id}}.example.com" path "/in"
      """
      {"tenant":"eta","seq":1}
      """
    And http payload is posted to host "creation-moves-{{test_id}}.example.com" path "/in"
      """
      {"tenant":"acme","seq":2}
      """
    And these Plexus commands begin executing in the background
      """
      CREATE KAFKA TOPIC INGESTOR reader
        FROM broker TOPIC 'creation_moves_{{test_id}}'
        OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE
        TO audits SET tenant = input.tenant, audited = input.seq
        PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      """
    And http payload is posted to host "creation-moves-{{test_id}}.example.com" path "/in"
      """
      {"tenant":"eta","seq":3}
      """
    And http payload is posted to host "creation-moves-{{test_id}}.example.com" path "/in"
      """
      {"tenant":"acme","seq":4}
      """
    Then within "90s" the background Plexus execution reaches a successful outcome
    And the last command output <without_a_move>
      """
      planned relocations: 0
      """
    And within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"eta" | "seq":1
      "tenant":"eta" | "audited":1
      "tenant":"acme" | "seq":2
      "tenant":"acme" | "audited":2
      "tenant":"eta" | "seq":3
      "tenant":"eta" | "audited":3
      "tenant":"acme" | "seq":4
      "tenant":"acme" | "audited":4
      """
    And within "60s" every instance of ingestor "reader" reports running and ready on its scheduled owner
    When Kafka message is published to topic "creation_moves_{{test_id}}" partition 0
      """
      {"tenant":"eta","seq":5}
      """
    And Kafka message is published to topic "creation_moves_{{test_id}}" partition 1
      """
      {"tenant":"acme","seq":6}
      """
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"eta" | "seq":5
      "tenant":"eta" | "audited":5
      "tenant":"acme" | "seq":6
      "tenant":"acme" | "audited":6
      """
    And the relay subscription does not receive a payload within "2s"
    When these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status colocates every instance of ingestor "reader" with the corresponding partition of relay "orders"
    And the last cluster status colocates every instance of ingestor "reader" with the corresponding partition of relay "audits"

    Examples:
      | nodes | orders_node | audits_node | without_a_move   |
      | 1     | node-1      | node-1      | contains         |
      | 3     | node-2      | node-3      | does not contain |

  # The creation pauses the running domain and rebuilds its execution on every node. The rebuild
  # stops the endpoint's ingestor, which runs again only once the domain does. While the domain is
  # paused the endpoint is quiesced, so a post follows the ingestor's ON QUIESCE mode whichever copy
  # of the ingestor it reaches: BUFFER keeps it and answers 202, and the next copy delivers it.
  @creation_moves_endpoint_pause
  Scenario Outline: An HTTP endpoint keeps the posts of two branches while a creation pauses its domain and rebuilds its ingestor on <nodes> nodes
    Given Kafka is running
    And the production sticky scheduler is configured
    And a <nodes> node nervix cluster is started
    And Kafka topic "creation_moves_{{test_id}}" exists with 2 partitions
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE SCHEMA audit ( tenant STRING, audited I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY orders SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY audits SCHEMA audit PARAMETRIZED BY by_tenant;
      CREATE VHOST edge creation-moves-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/in';
      CREATE HTTP ENDPOINT INGESTOR source FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE
        TO audits SET tenant = input.tenant, audited = input.seq
        PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      START;
      RELOCATE RELAY orders ONTO NODE <orders_node> IGNORE PREFERENCES;
      RELOCATE RELAY audits ONTO NODE <audits_node> IGNORE PREFERENCES;
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION observed_orders TO orders;
      CREATE SUBSCRIPTION observed_audits TO audits;
      """
    And http payload is posted to host "creation-moves-{{test_id}}.example.com" path "/in"
      """
      {"tenant":"eta","seq":1}
      """
    And http payload is posted to host "creation-moves-{{test_id}}.example.com" path "/in"
      """
      {"tenant":"acme","seq":2}
      """
    And the teardown of domain "{{domain}}" on node "node-1" holds
    And these Plexus commands begin executing in the background
      """
      CREATE KAFKA TOPIC INGESTOR reader
        FROM broker TOPIC 'creation_moves_{{test_id}}'
        OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE
        TO audits SET tenant = input.tenant, audited = input.seq
        PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      """
    # Node 1 has stopped the endpoint's ingestor and holds the rebuild before its new execution.
    Then the teardown of domain "{{domain}}" on node "node-1" reaches its hold
    When http payload is posted to host "creation-moves-{{test_id}}.example.com" path "/in"
      """
      {"tenant":"eta","seq":3}
      """
    And http payload is posted to host "creation-moves-{{test_id}}.example.com" path "/in"
      """
      {"tenant":"acme","seq":4}
      """
    And the teardown of domain "{{domain}}" on node "node-1" leaves its hold
    And http payload is posted to host "creation-moves-{{test_id}}.example.com" path "/in"
      """
      {"tenant":"eta","seq":5}
      """
    And http payload is posted to host "creation-moves-{{test_id}}.example.com" path "/in"
      """
      {"tenant":"acme","seq":6}
      """
    Then within "90s" the background Plexus execution reaches a successful outcome
    And within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"eta" | "seq":1
      "tenant":"eta" | "audited":1
      "tenant":"acme" | "seq":2
      "tenant":"acme" | "audited":2
      "tenant":"eta" | "seq":3
      "tenant":"eta" | "audited":3
      "tenant":"acme" | "seq":4
      "tenant":"acme" | "audited":4
      "tenant":"eta" | "seq":5
      "tenant":"eta" | "audited":5
      "tenant":"acme" | "seq":6
      "tenant":"acme" | "audited":6
      """

    Examples:
      | nodes | orders_node | audits_node |
      | 1     | node-1      | node-1      |
      | 3     | node-2      | node-3      |

  # The same statement under a WebSocket client. Its connection stays open through the pause and the
  # rebuild: the ingestor's next copy goes on with it, and delivers each frame once.
  @creation_moves_websocket_endpoint_pause
  Scenario Outline: A WebSocket endpoint keeps the connection and the frames of two branches while a creation pauses its domain and rebuilds its ingestor on <nodes> nodes
    Given Kafka is running
    And the production sticky scheduler is configured
    And a <nodes> node nervix cluster is started
    And Kafka topic "creation_moves_{{test_id}}" exists with 2 partitions
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE SCHEMA audit ( tenant STRING, audited I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY orders SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY audits SCHEMA audit PARAMETRIZED BY by_tenant;
      CREATE VHOST edge creation-moves-{{test_id}}.example.com;
      CREATE WEBSOCKETS ENDPOINT ingress ON edge PATH '/in';
      CREATE WEBSOCKETS ENDPOINT INGESTOR source FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE
        TO audits SET tenant = input.tenant, audited = input.seq
        PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      START;
      RELOCATE RELAY orders ONTO NODE <orders_node> IGNORE PREFERENCES;
      RELOCATE RELAY audits ONTO NODE <audits_node> IGNORE PREFERENCES;
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION observed_orders TO orders;
      CREATE SUBSCRIPTION observed_audits TO audits;
      """
    And endpoint websocket "sensor" is opened on node "node-1" host "creation-moves-{{test_id}}.example.com" path "/in"
    And a payload is sent on endpoint websocket "sensor"
      """
      {"tenant":"eta","seq":1}
      """
    And a payload is sent on endpoint websocket "sensor"
      """
      {"tenant":"acme","seq":2}
      """
    Then endpoint websocket "sensor" answers a ping within "30s"
    When the teardown of domain "{{domain}}" on node "node-1" holds
    And these Plexus commands begin executing in the background
      """
      CREATE KAFKA TOPIC INGESTOR reader
        FROM broker TOPIC 'creation_moves_{{test_id}}'
        OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE
        TO audits SET tenant = input.tenant, audited = input.seq
        PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      """
    # Node 1 has stopped the endpoint's ingestor and holds the rebuild before its new execution.
    Then the teardown of domain "{{domain}}" on node "node-1" reaches its hold
    When a payload is sent on endpoint websocket "sensor"
      """
      {"tenant":"eta","seq":3}
      """
    And a payload is sent on endpoint websocket "sensor"
      """
      {"tenant":"acme","seq":4}
      """
    Then endpoint websocket "sensor" answers a ping within "30s"
    When the teardown of domain "{{domain}}" on node "node-1" leaves its hold
    And a payload is sent on endpoint websocket "sensor"
      """
      {"tenant":"eta","seq":5}
      """
    And a payload is sent on endpoint websocket "sensor"
      """
      {"tenant":"acme","seq":6}
      """
    Then within "90s" the background Plexus execution reaches a successful outcome
    When a payload is sent on endpoint websocket "sensor"
      """
      {"tenant":"eta","seq":7}
      """
    And a payload is sent on endpoint websocket "sensor"
      """
      {"tenant":"acme","seq":8}
      """
    Then endpoint websocket "sensor" answers a ping within "30s"
    And within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "tenant":"eta" | "seq":1
      "tenant":"eta" | "audited":1
      "tenant":"acme" | "seq":2
      "tenant":"acme" | "audited":2
      "tenant":"eta" | "seq":3
      "tenant":"eta" | "audited":3
      "tenant":"acme" | "seq":4
      "tenant":"acme" | "audited":4
      "tenant":"eta" | "seq":5
      "tenant":"eta" | "audited":5
      "tenant":"acme" | "seq":6
      "tenant":"acme" | "audited":6
      "tenant":"eta" | "seq":7
      "tenant":"eta" | "audited":7
      "tenant":"acme" | "seq":8
      "tenant":"acme" | "audited":8
      """

    Examples:
      | nodes | orders_node | audits_node |
      | 1     | node-1      | node-1      |
      | 3     | node-2      | node-3      |

  # A stopped domain keeps its schedule, so a creation moves its graph nodes through the same plan.
  @creation_moves_stopped_domain
  Scenario Outline: A new <kind> that joins two relays of a stopped domain is created on 3 nodes
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY orders SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY audits SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '127.0.0.1:9092' };
      CREATE PLACEMENT together DOMAIN WIDE REQUIRE COLOCATION;
      RELOCATE RELAY orders ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE RELAY audits ONTO NODE node-3 IGNORE PREFERENCES;
      """
    Then within "60s" these Plexus commands complete on the leader node
      """
      CREATE <statement>;
      """
    And the last command output does not contain
      """
      planned relocations: 0
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status colocates every partition of relay "orders" with the corresponding partition of relay "audits"

    Examples:
      | kind     | statement                                                                                                                                                                                                                                                                                                                                                                                                           |
      | ingestor | KAFKA TOPIC INGESTOR joined FROM broker TOPIC 'events' OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s ON QUIESCE SUSPEND DECODE USING event_codec TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE TO audits INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE |
      | emitter  | KAFKA TOPIC EMITTER joined FROM orders, audits INSTANCES PER PARTITION TO broker TOPIC 'events' MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s ENCODE USING event_codec INHERIT ALL FLUSH IMMEDIATE                                                                                                                                                                                          |
      | junction | JUNCTION joined FROM orders PARAMETRIZED BY by_tenant TO audits INHERIT ALL FLUSH IMMEDIATE                                                                                                                                                                                                                                                                                                                         |

  # The default scheduler of a three-node test cluster deals the pairs of partition and instance over
  # every cluster node, wherever the partitions run already. Every partition of orders runs on one
  # cluster node at first, so creating the Kafka reader, which writes orders alone, moves at least two
  # of them. The Pulsar reader then brings both relays together, and they run apart. Its creation
  # can run as the leader observes the first reader's topic. The admitted creation keeps the plan
  # it is already committing.
  @creation_moves_default_scheduler
  Scenario Outline: The default scheduler answers the creation of Kafka and Pulsar ingestors with an instance for each partition in a <domain> domain on <nodes> nodes with <replicas> replicas
    Given Kafka is running
    And Pulsar is running
    And runtime replication is configured with replica count <replicas> and snapshot interval "100ms"
    And a <nodes> node nervix cluster is started
    And Kafka topic "creation_moves_{{test_id}}" exists with 4 partitions
    And Pulsar topic "creation_moves_{{test_id}}" exists with 4 partitions
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY orders SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY audits SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT kafka_broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE PULSAR CLIENT pulsar_broker CONFIG { 'addr' = '{{pulsar_addr}}', 'max_message_size' = 1048576 };
      <start>
      RELOCATE RELAY orders ONTO NODE <orders_node> IGNORE PREFERENCES;
      RELOCATE RELAY audits ONTO NODE <audits_node> IGNORE PREFERENCES;
      """
    Then within "60s" these Plexus commands complete on the leader node
      """
      CREATE KAFKA TOPIC INGESTOR kafka_reader
        FROM kafka_broker TOPIC 'creation_moves_{{test_id}}'
        OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      """
    And within "60s" these Plexus commands complete on the leader node
      """
      CREATE PULSAR TOPIC INGESTOR pulsar_reader
        FROM pulsar_broker TOPIC 'creation_moves_{{test_id}}'
        SUBSCRIPTION 'creation_moves_{{test_id}}' OWNED BY INGESTOR START AT EARLIEST
        TYPE EXCLUSIVE INSTANCES PER TRANSPORT PARTITION
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO orders INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE
        TO audits INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status colocates every instance of ingestor "kafka_reader" with the corresponding partition of relay "orders"
    And the last cluster status colocates every instance of ingestor "pulsar_reader" with the corresponding partition of relay "orders"
    And the last cluster status colocates every instance of ingestor "pulsar_reader" with the corresponding partition of relay "audits"

    Examples:
      | nodes | replicas | domain  | start  | orders_node | audits_node |
      | 1     | 0        | stopped |        | node-1      | node-1      |
      | 3     | 0        | stopped |        | node-2      | node-3      |
      | 3     | 1        | stopped |        | node-2      | node-3      |
      | 3     | 2        | stopped |        | node-2      | node-3      |
      | 3     | 1        | running | START; | node-2      | node-3      |
