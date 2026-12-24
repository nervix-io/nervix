Feature: New branches are placed however many entry points ask for them at once

  # Each reader of the topic sends every record to sixteen relays, which four parametrizers divide.
  # Each of its sixteen routes asks for one new branch at a time and waits for the answer. The records
  # wait in the topic before the domain starts, so at the start the readers of every node ask the
  # partitions on the other nodes for more branches at once than one connection between two nodes
  # carries requests. A partition answers a request only once the other nodes know the branch, and it
  # can always tell them: two nodes whose requests fill every shared stream between them do not wait
  # for each other. Every record arrives, and every record has its branch in each of the four
  # parametrizers.
  @branch_placement
  Scenario Outline: A domain that starts on a full topic places every branch on <cluster_size> nodes
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "placement_input_{{test_id}}" exists with <readers> partitions
    And Kafka topic "placement_output_{{test_id}}" exists with 1 partitions
    And Kafka topic "placement_output_{{test_id}}" is observed
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When <records> Kafka messages with distinct tenants and sequence 1 are published evenly to the <readers> partitions of topic "placement_input_{{test_id}}"
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA event_key ( tenant STRING );
      CREATE PARAMETRIZER by_event_1 SCHEMA event_key TTL 1h PARTITIONS 8 MAX BRANCHES 65536 EVICT LRU;
      CREATE PARAMETRIZER by_event_2 SCHEMA event_key TTL 1h PARTITIONS 8 MAX BRANCHES 65536 EVICT LRU;
      CREATE PARAMETRIZER by_event_3 SCHEMA event_key TTL 1h PARTITIONS 8 MAX BRANCHES 65536 EVICT LRU;
      CREATE PARAMETRIZER by_event_4 SCHEMA event_key TTL 1h PARTITIONS 8 MAX BRANCHES 65536 EVICT LRU;
      CREATE RELAY events_1 SCHEMA event PARAMETRIZED BY by_event_1;
      CREATE RELAY events_2 SCHEMA event PARAMETRIZED BY by_event_2;
      CREATE RELAY events_3 SCHEMA event PARAMETRIZED BY by_event_3;
      CREATE RELAY events_4 SCHEMA event PARAMETRIZED BY by_event_4;
      CREATE RELAY events_5 SCHEMA event PARAMETRIZED BY by_event_1;
      CREATE RELAY events_6 SCHEMA event PARAMETRIZED BY by_event_2;
      CREATE RELAY events_7 SCHEMA event PARAMETRIZED BY by_event_3;
      CREATE RELAY events_8 SCHEMA event PARAMETRIZED BY by_event_4;
      CREATE RELAY events_9 SCHEMA event PARAMETRIZED BY by_event_1;
      CREATE RELAY events_10 SCHEMA event PARAMETRIZED BY by_event_2;
      CREATE RELAY events_11 SCHEMA event PARAMETRIZED BY by_event_3;
      CREATE RELAY events_12 SCHEMA event PARAMETRIZED BY by_event_4;
      CREATE RELAY events_13 SCHEMA event PARAMETRIZED BY by_event_1;
      CREATE RELAY events_14 SCHEMA event PARAMETRIZED BY by_event_2;
      CREATE RELAY events_15 SCHEMA event PARAMETRIZED BY by_event_3;
      CREATE RELAY events_16 SCHEMA event PARAMETRIZED BY by_event_4;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR reader
        FROM broker TOPIC 'placement_input_{{test_id}}'
        OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
        MODE NO ACK
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events_1 INHERIT ALL PARAMETRIZED BY by_event_1 SET tenant = message.tenant FLUSH IMMEDIATE
        TO events_2 INHERIT ALL PARAMETRIZED BY by_event_2 SET tenant = message.tenant FLUSH IMMEDIATE
        TO events_3 INHERIT ALL PARAMETRIZED BY by_event_3 SET tenant = message.tenant FLUSH IMMEDIATE
        TO events_4 INHERIT ALL PARAMETRIZED BY by_event_4 SET tenant = message.tenant FLUSH IMMEDIATE
        TO events_5 INHERIT ALL PARAMETRIZED BY by_event_1 SET tenant = message.tenant FLUSH IMMEDIATE
        TO events_6 INHERIT ALL PARAMETRIZED BY by_event_2 SET tenant = message.tenant FLUSH IMMEDIATE
        TO events_7 INHERIT ALL PARAMETRIZED BY by_event_3 SET tenant = message.tenant FLUSH IMMEDIATE
        TO events_8 INHERIT ALL PARAMETRIZED BY by_event_4 SET tenant = message.tenant FLUSH IMMEDIATE
        TO events_9 INHERIT ALL PARAMETRIZED BY by_event_1 SET tenant = message.tenant FLUSH IMMEDIATE
        TO events_10 INHERIT ALL PARAMETRIZED BY by_event_2 SET tenant = message.tenant FLUSH IMMEDIATE
        TO events_11 INHERIT ALL PARAMETRIZED BY by_event_3 SET tenant = message.tenant FLUSH IMMEDIATE
        TO events_12 INHERIT ALL PARAMETRIZED BY by_event_4 SET tenant = message.tenant FLUSH IMMEDIATE
        TO events_13 INHERIT ALL PARAMETRIZED BY by_event_1 SET tenant = message.tenant FLUSH IMMEDIATE
        TO events_14 INHERIT ALL PARAMETRIZED BY by_event_2 SET tenant = message.tenant FLUSH IMMEDIATE
        TO events_15 INHERIT ALL PARAMETRIZED BY by_event_3 SET tenant = message.tenant FLUSH IMMEDIATE
        TO events_16 INHERIT ALL PARAMETRIZED BY by_event_4 SET tenant = message.tenant FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER writer FROM events_1
        TO broker TOPIC 'placement_output_{{test_id}}'
        MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 5s
        ENCODE USING event_codec INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    Then within "120s" the observed broker receives every generated payload exactly once
    And cluster observability metric "nervix_branches" with labels eventually totals <records>
      """
      domain="{{domain}}"
      parametrizer="by_event_1"
      """
    And cluster observability metric "nervix_branches" with labels eventually totals <records>
      """
      domain="{{domain}}"
      parametrizer="by_event_2"
      """
    And cluster observability metric "nervix_branches" with labels eventually totals <records>
      """
      domain="{{domain}}"
      parametrizer="by_event_3"
      """
    And cluster observability metric "nervix_branches" with labels eventually totals <records>
      """
      domain="{{domain}}"
      parametrizer="by_event_4"
      """

    @slots_2
    Examples:
      | cluster_size | readers | records |
      | 2            | 32      | 320     |

    # On three nodes the placed records also reach one node from two others at once. Each delivery
    # that node lets in already holds all the memory it needs, so none waits for memory another holds.
    @slots_3
    Examples:
      | cluster_size | readers | records |
      | 3            | 48      | 480     |
