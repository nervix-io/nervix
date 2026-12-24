@inherited_partitions
Feature: Readers keep running while the cluster cannot publish their grown partitions

  # Topics that feed an inherited parametrizer grow from 12 to 16 partitions while something keeps
  # the leader from publishing the grown layout. A try pauses every reader of these topics, so the
  # leader may try again only when a try could end differently. Where two topics feed one
  # parametrizer, the leader is held while both grow, because it stops the readers when it sees only
  # one of them grown.
  # Each step that waits for a failed try names the cause its scenario forces: the first publication
  # of a domain can also fail once, harmlessly, while the domain itself is still starting.

  # Every checkpoint read of a handoff takes 2 s, so regrouping the readers from 12 units into 16
  # needs more than the 20 s entity gate deadline. The first try pauses the readers and fails. From
  # then on the nodes read the same state while the readers run, and the leader tries again only
  # once those reads fit the deadline.
  Scenario Outline: Kafka readers keep delivering while their state is too slow to hand over
    Given Kafka is running
    And runtime replication is configured with replica count <replicas> and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And entity gate deadline is configured as "20s"
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "slow_first_{{test_id}}" exists with 12 partitions
    And Kafka topic "slow_second_{{test_id}}" exists with 12 partitions
    And Kafka topic "slow_output_{{test_id}}" exists with 16 partitions
    And Kafka topic "slow_output_{{test_id}}" is observed
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      BEGIN;
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS INHERITED MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR first_reader
        FROM broker TOPIC 'slow_first_{{test_id}}'
        OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC INGESTOR second_reader
        FROM broker TOPIC 'slow_second_{{test_id}}'
        OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER grown_writer FROM events INSTANCES PER PARTITION
        TO broker TOPIC 'slow_output_{{test_id}}'
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ENCODE USING event_codec PARTITION FROM BRANCH INHERIT ALL
        FLUSH IMMEDIATE;
      COMMIT;
      START;
      """
    Then within "60s" every instance of ingestor "first_reader" reports running and ready on its scheduled owner
    And within "60s" every instance of ingestor "second_reader" reports running and ready on its scheduled owner
    And within "60s" every instance of emitter "grown_writer" reports running on its scheduled owner
    When Kafka message is published to topic "slow_first_{{test_id}}" partition 7
      """
      {"tenant":"alpha","seq":1}
      """
    And Kafka message is published to topic "slow_first_{{test_id}}" partition 7
      """
      {"tenant":"beta","seq":1}
      """
    And Kafka message is published to topic "slow_second_{{test_id}}" partition 2
      """
      {"tenant":"gamma","seq":1}
      """
    Then within "30s" the observed broker receives exactly these partitioned messages
      | payload                    | key base64 | partition |
      | {"tenant":"alpha","seq":1} | none       | 7         |
      | {"tenant":"beta","seq":1}  | none       | 7         |
      | {"tenant":"gamma","seq":1} | none       | 2         |
    Given every ownership handoff checkpoint read in domain "{{domain}}" takes "2s"
    When the leader is held before it next observes the topics of domain "{{domain}}"
    And Kafka topic "slow_first_{{test_id}}" partition count is changed to 16
    And Kafka topic "slow_second_{{test_id}}" partition count is changed to 16
    And the leader observes the topics of domain "{{domain}}"
    Then within "60s" the active session observes a server error containing
      """
      timed out capturing ingestor
      """
    And the last server error contains
      """
      partition topology could not be published for domain '{{domain}}'
      """
    And each node's ingestor quiesce cycles in domain "{{domain}}" are saved as "after_first_try"
    When Kafka message is published to topic "slow_first_{{test_id}}" partition 7
      """
      {"tenant":"alpha","seq":2}
      """
    And Kafka message is published to topic "slow_first_{{test_id}}" partition 7
      """
      {"tenant":"beta","seq":2}
      """
    And Kafka message is published to topic "slow_second_{{test_id}}" partition 2
      """
      {"tenant":"gamma","seq":2}
      """
    And Kafka message is published to topic "slow_first_{{test_id}}" partition 13
      """
      {"tenant":"delta","seq":1}
      """
    Then within "30s" the observed broker receives exactly these partitioned messages
      | payload                    | key base64 | partition |
      | {"tenant":"alpha","seq":2} | none       | 7         |
      | {"tenant":"beta","seq":2}  | none       | 7         |
      | {"tenant":"gamma","seq":2} | none       | 2         |
    And for "30s" no node adds an ingestor quiesce cycle in domain "{{domain}}" to those saved as "after_first_try"
    When Kafka message is published to topic "slow_first_{{test_id}}" partition 7
      """
      {"tenant":"alpha","seq":3}
      """
    And Kafka message is published to topic "slow_second_{{test_id}}" partition 2
      """
      {"tenant":"gamma","seq":3}
      """
    Then within "30s" the observed broker receives exactly these partitioned messages
      | payload                    | key base64 | partition |
      | {"tenant":"alpha","seq":3} | none       | 7         |
      | {"tenant":"gamma","seq":3} | none       | 2         |
    When every ownership handoff checkpoint read in domain "{{domain}}" takes "0ms"
    Then the current leader node is saved as placeholder "topology_reader"
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{topology_reader}}" contains
      """
      partitions: 16
      external partitions: 16
      partition epoch: 2
      """
    And within "60s" every instance of ingestor "first_reader" reports running and ready on its scheduled owner
    And within "60s" every instance of ingestor "second_reader" reports running and ready on its scheduled owner
    When Kafka message is published to topic "slow_first_{{test_id}}" partition 7
      """
      {"tenant":"beta","seq":3}
      """
    And Kafka message is published to topic "slow_second_{{test_id}}" partition 14
      """
      {"tenant":"epsilon","seq":1}
      """
    Then within "30s" the observed broker receives exactly these partitioned messages
      | payload                      | key base64 | partition |
      | {"tenant":"beta","seq":3}    | none       | 7         |
      | {"tenant":"delta","seq":1}   | none       | 13        |
      | {"tenant":"epsilon","seq":1} | none       | 14        |
    And the observed broker does not receive a payload within "500ms"
    And within "30s" DESCRIBE INGESTOR "first_reader" metric "messages_total" "sent" relay "events" totals 7
    And within "30s" DESCRIBE INGESTOR "second_reader" metric "messages_total" "sent" relay "events" totals 4

    Examples:
      | cluster_size | replicas |
      | 1            | 0        |

    @inherited_partition_lifecycle @deloxide_stress
    Examples:
      | cluster_size | replicas |
      | 3            | 1        |

  # The leadership moves while the leader has paused the readers and their state is still being
  # copied. That try ends with its leader and the readers go on. The next leader makes a try of its
  # own, which is too slow as well, and from then on it waits like any other leader. It is held
  # before that try, so that the readers are seen running and a session listens to it.
  Scenario: The next leader pauses the readers once for a publication its predecessor could not finish
    Given Kafka is running
    And runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And entity gate deadline is configured as "20s"
    And a 3 node nervix cluster is started
    And Kafka topic "next_first_{{test_id}}" exists with 12 partitions
    And Kafka topic "next_second_{{test_id}}" exists with 12 partitions
    And Kafka topic "next_output_{{test_id}}" exists with 16 partitions
    And Kafka topic "next_output_{{test_id}}" is observed
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      BEGIN;
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS INHERITED MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR first_reader
        FROM broker TOPIC 'next_first_{{test_id}}'
        OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC INGESTOR second_reader
        FROM broker TOPIC 'next_second_{{test_id}}'
        OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER next_writer FROM events INSTANCES PER PARTITION
        TO broker TOPIC 'next_output_{{test_id}}'
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ENCODE USING event_codec PARTITION FROM BRANCH INHERIT ALL
        FLUSH IMMEDIATE;
      COMMIT;
      START;
      """
    Then within "60s" every instance of ingestor "first_reader" reports running and ready on its scheduled owner
    And within "60s" every instance of ingestor "second_reader" reports running and ready on its scheduled owner
    And within "60s" every instance of emitter "next_writer" reports running on its scheduled owner
    And the current leader node is saved as placeholder "first_leader"
    And a node other than placeholder "first_leader" is saved as placeholder "next_leader"
    When Kafka message is published to topic "next_first_{{test_id}}" partition 7
      """
      {"tenant":"alpha","seq":1}
      """
    And Kafka message is published to topic "next_first_{{test_id}}" partition 7
      """
      {"tenant":"beta","seq":1}
      """
    And Kafka message is published to topic "next_second_{{test_id}}" partition 2
      """
      {"tenant":"gamma","seq":1}
      """
    Then within "30s" the observed broker receives exactly these partitioned messages
      | payload                    | key base64 | partition |
      | {"tenant":"alpha","seq":1} | none       | 7         |
      | {"tenant":"beta","seq":1}  | none       | 7         |
      | {"tenant":"gamma","seq":1} | none       | 2         |
    Given every ownership handoff checkpoint read in domain "{{domain}}" takes "2s"
    When the leader is held before it next observes the topics of domain "{{domain}}"
    And Kafka topic "next_first_{{test_id}}" partition count is changed to 16
    And Kafka topic "next_second_{{test_id}}" partition count is changed to 16
    And the leader observes the topics of domain "{{domain}}"
    Then within "30s" node "{{first_leader}}" observability metric "nervix_ingestor_suspends_total" with labels eventually reaches at least 1
      """
      domain="{{domain}}"
      cause="quiesce"
      """
    Given the leader holds the partition topology it observes for domain "{{domain}}"
    When leadership is transferred to node "{{next_leader}}"
    Then the leader holds the partition topology it observed for domain "{{domain}}"
    When Kafka message is published to topic "next_first_{{test_id}}" partition 7
      """
      {"tenant":"alpha","seq":2}
      """
    And Kafka message is published to topic "next_first_{{test_id}}" partition 7
      """
      {"tenant":"beta","seq":2}
      """
    And Kafka message is published to topic "next_second_{{test_id}}" partition 2
      """
      {"tenant":"gamma","seq":2}
      """
    Then within "30s" the observed broker receives exactly these partitioned messages
      | payload                    | key base64 | partition |
      | {"tenant":"alpha","seq":2} | none       | 7         |
      | {"tenant":"beta","seq":2}  | none       | 7         |
      | {"tenant":"gamma","seq":2} | none       | 2         |
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE DOMAIN;
      """
    And the leader publishes the partition topology it observed for domain "{{domain}}"
    Then within "60s" the active session observes a server error containing
      """
      timed out capturing ingestor
      """
    And each node's ingestor quiesce cycles in domain "{{domain}}" are saved as "after_the_next_leader"
    When Kafka message is published to topic "next_first_{{test_id}}" partition 7
      """
      {"tenant":"alpha","seq":3}
      """
    And Kafka message is published to topic "next_second_{{test_id}}" partition 14
      """
      {"tenant":"epsilon","seq":1}
      """
    Then within "30s" the observed broker receives exactly these partitioned messages
      | payload                    | key base64 | partition |
      | {"tenant":"alpha","seq":3} | none       | 7         |
    And for "30s" no node adds an ingestor quiesce cycle in domain "{{domain}}" to those saved as "after_the_next_leader"
    When every ownership handoff checkpoint read in domain "{{domain}}" takes "0ms"
    Then within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{next_leader}}" contains
      """
      partitions: 16
      external partitions: 16
      partition epoch: 2
      """
    And within "60s" every instance of ingestor "first_reader" reports running and ready on its scheduled owner
    And within "60s" every instance of ingestor "second_reader" reports running and ready on its scheduled owner
    When Kafka message is published to topic "next_first_{{test_id}}" partition 7
      """
      {"tenant":"beta","seq":3}
      """
    Then within "30s" the observed broker receives exactly these partitioned messages
      | payload                      | key base64 | partition |
      | {"tenant":"beta","seq":3}    | none       | 7         |
      | {"tenant":"epsilon","seq":1} | none       | 14        |
    And the observed broker does not receive a payload within "500ms"

  # The destination takes nothing, so what the emitter holds never leaves it and no gate can drain
  # within the 20 s entity gate deadline. The leader tries again once the destination has taken what
  # the emitter held.
  Scenario Outline: Kafka readers are not paused again while a failing destination holds up every drain
    Given Kafka is running
    And runtime replication is configured with replica count <replicas> and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And entity gate deadline is configured as "20s"
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "held_first_{{test_id}}" exists with 12 partitions
    And Kafka topic "held_second_{{test_id}}" exists with 12 partitions
    And Kafka topic "held_output_{{test_id}}" exists with 16 partitions
    And Kafka topic "held_output_{{test_id}}" is observed
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      BEGIN;
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS INHERITED MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR first_reader
        FROM broker TOPIC 'held_first_{{test_id}}'
        OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
        MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC INGESTOR second_reader
        FROM broker TOPIC 'held_second_{{test_id}}'
        OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
        MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER held_writer FROM events INSTANCES PER PARTITION
        TO broker TOPIC 'held_output_{{test_id}}'
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        ENCODE USING event_codec PARTITION FROM BRANCH INHERIT ALL
        FLUSH IMMEDIATE;
      COMMIT;
      START;
      """
    Then within "60s" every instance of ingestor "first_reader" reports running and ready on its scheduled owner
    And within "60s" every instance of ingestor "second_reader" reports running and ready on its scheduled owner
    And within "60s" every instance of emitter "held_writer" reports running on its scheduled owner
    When emitter client for emitter "held_writer" enters unavailable fault mode
    And Kafka message is published to topic "held_first_{{test_id}}" partition 7
      """
      {"tenant":"alpha","seq":1}
      """
    And Kafka message is published to topic "held_second_{{test_id}}" partition 2
      """
      {"tenant":"gamma","seq":1}
      """
    Then within "30s" DESCRIBE INGESTOR "first_reader" metric "messages_total" "sent" relay "events" totals 1
    And within "30s" DESCRIBE INGESTOR "second_reader" metric "messages_total" "sent" relay "events" totals 1
    When the leader is held before it next observes the topics of domain "{{domain}}"
    And Kafka topic "held_first_{{test_id}}" partition count is changed to 16
    And Kafka topic "held_second_{{test_id}}" partition count is changed to 16
    And the leader observes the topics of domain "{{domain}}"
    Then within "60s" the active session observes a server error containing
      """
      partition topology could not be published for domain '{{domain}}': timed out draining domain '{{domain}}' for partition count change
      """
    And each node's ingestor quiesce cycles in domain "{{domain}}" are saved as "after_first_try"
    When Kafka message is published to topic "held_first_{{test_id}}" partition 7
      """
      {"tenant":"beta","seq":1}
      """
    And Kafka message is published to topic "held_second_{{test_id}}" partition 14
      """
      {"tenant":"epsilon","seq":1}
      """
    Then for "30s" no node adds an ingestor quiesce cycle in domain "{{domain}}" to those saved as "after_first_try"
    And the observed broker does not receive a payload within "250ms"
    When emitter client for emitter "held_writer" leaves fault mode
    Then the current leader node is saved as placeholder "topology_reader"
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{topology_reader}}" contains
      """
      partitions: 16
      external partitions: 16
      partition epoch: 2
      """
    And within "30s" the observed broker receives exactly these partitioned messages
      | payload                      | key base64 | partition |
      | {"tenant":"alpha","seq":1}   | none       | 7         |
      | {"tenant":"beta","seq":1}    | none       | 7         |
      | {"tenant":"gamma","seq":1}   | none       | 2         |
      | {"tenant":"epsilon","seq":1} | none       | 14        |
    And the observed broker does not receive a payload within "500ms"

    Examples:
      | cluster_size | replicas |
      | 1            | 0        |
      | 3            | 1        |

  # A refused commit leaves nothing that a node could see in its own part of a try, so every node
  # answers at once that its part fits. The leader tries once more on that answer and then waits
  # until something it plans from changes. A new entity gate deadline is such a change.
  Scenario Outline: A publication refused although every node was ready waits for a change
    Given Kafka is running
    And runtime replication is configured with replica count <replicas> and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And entity gate deadline is configured as "20s"
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "refused_first_{{test_id}}" exists with 12 partitions
    And Kafka topic "refused_second_{{test_id}}" exists with 12 partitions
    And Kafka topic "refused_output_{{test_id}}" exists with 16 partitions
    And Kafka topic "refused_output_{{test_id}}" is observed
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      BEGIN;
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS INHERITED MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR first_reader
        FROM broker TOPIC 'refused_first_{{test_id}}'
        OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC INGESTOR second_reader
        FROM broker TOPIC 'refused_second_{{test_id}}'
        OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER refused_writer FROM events INSTANCES PER PARTITION
        TO broker TOPIC 'refused_output_{{test_id}}'
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ENCODE USING event_codec PARTITION FROM BRANCH INHERIT ALL
        FLUSH IMMEDIATE;
      COMMIT;
      START;
      """
    Then within "60s" every instance of ingestor "first_reader" reports running and ready on its scheduled owner
    And within "60s" every instance of ingestor "second_reader" reports running and ready on its scheduled owner
    And within "60s" every instance of emitter "refused_writer" reports running on its scheduled owner
    When Kafka message is published to topic "refused_first_{{test_id}}" partition 7
      """
      {"tenant":"alpha","seq":1}
      """
    And Kafka message is published to topic "refused_first_{{test_id}}" partition 7
      """
      {"tenant":"beta","seq":1}
      """
    And Kafka message is published to topic "refused_second_{{test_id}}" partition 2
      """
      {"tenant":"gamma","seq":1}
      """
    Then within "30s" the observed broker receives exactly these partitioned messages
      | payload                    | key base64 | partition |
      | {"tenant":"alpha","seq":1} | none       | 7         |
      | {"tenant":"beta","seq":1}  | none       | 7         |
      | {"tenant":"gamma","seq":1} | none       | 2         |
    Given the leader refuses every partition topology commit of domain "{{domain}}"
    When the leader is held before it next observes the topics of domain "{{domain}}"
    And Kafka topic "refused_first_{{test_id}}" partition count is changed to 16
    And Kafka topic "refused_second_{{test_id}}" partition count is changed to 16
    And the leader observes the topics of domain "{{domain}}"
    Then within "60s" the active session observes a server error containing
      """
      partition topology could not be published for domain '{{domain}}': raft write failed
      """
    And within "60s" the active session observes a server error containing
      """
      partition topology could not be published for domain '{{domain}}': raft write failed
      """
    And each node's ingestor quiesce cycles in domain "{{domain}}" are saved as "after_second_try"
    When Kafka message is published to topic "refused_first_{{test_id}}" partition 7
      """
      {"tenant":"alpha","seq":2}
      """
    And Kafka message is published to topic "refused_first_{{test_id}}" partition 7
      """
      {"tenant":"beta","seq":2}
      """
    And Kafka message is published to topic "refused_second_{{test_id}}" partition 14
      """
      {"tenant":"epsilon","seq":1}
      """
    Then within "30s" the observed broker receives exactly these partitioned messages
      | payload                    | key base64 | partition |
      | {"tenant":"alpha","seq":2} | none       | 7         |
      | {"tenant":"beta","seq":2}  | none       | 7         |
    And for "30s" no node adds an ingestor quiesce cycle in domain "{{domain}}" to those saved as "after_second_try"
    And the active session observes no server error containing "partition topology could not be published" within "1s"
    When the leader accepts partition topology commits of domain "{{domain}}" again
    And these Plexus commands are executed on the leader node
      """
      ALTER CLUSTER SET ENTITY_GATE_DEADLINE = 21s;
      """
    Then the current leader node is saved as placeholder "topology_reader"
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{topology_reader}}" contains
      """
      partitions: 16
      external partitions: 16
      partition epoch: 2
      """
    And within "60s" every instance of ingestor "first_reader" reports running and ready on its scheduled owner
    And within "60s" every instance of ingestor "second_reader" reports running and ready on its scheduled owner
    When Kafka message is published to topic "refused_first_{{test_id}}" partition 7
      """
      {"tenant":"alpha","seq":3}
      """
    And Kafka message is published to topic "refused_second_{{test_id}}" partition 2
      """
      {"tenant":"gamma","seq":2}
      """
    Then within "30s" the observed broker receives exactly these partitioned messages
      | payload                      | key base64 | partition |
      | {"tenant":"alpha","seq":3}   | none       | 7         |
      | {"tenant":"gamma","seq":2}   | none       | 2         |
      | {"tenant":"epsilon","seq":1} | none       | 14        |
    And the observed broker does not receive a payload within "500ms"

    Examples:
      | cluster_size | replicas |
      | 1            | 0        |
      | 3            | 1        |

  # The leader's health probes to one node fail, so that node counts as unavailable while its
  # readers go on, and its recovery is held before it moves them. Nobody can hand their state over
  # meanwhile, and the leader knows that before it pauses a reader. It tries again as soon as the
  # node answers.
  Scenario: Kafka readers are not paused while a node that runs some of them is unavailable
    Given Kafka is running
    And runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And entity gate deadline is configured as "20s"
    And a 3 node nervix cluster is started
    And Kafka topic "away_first_{{test_id}}" exists with 12 partitions
    And Kafka topic "away_second_{{test_id}}" exists with 12 partitions
    And Kafka topic "away_output_{{test_id}}" exists with 16 partitions
    And Kafka topic "away_output_{{test_id}}" is observed
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      BEGIN;
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS INHERITED MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR first_reader
        FROM broker TOPIC 'away_first_{{test_id}}'
        OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC INGESTOR second_reader
        FROM broker TOPIC 'away_second_{{test_id}}'
        OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER away_writer FROM events INSTANCES PER PARTITION
        TO broker TOPIC 'away_output_{{test_id}}'
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ENCODE USING event_codec PARTITION FROM BRANCH INHERIT ALL
        FLUSH IMMEDIATE;
      COMMIT;
      START;
      """
    Then within "60s" every instance of ingestor "first_reader" reports running and ready on its scheduled owner
    And within "60s" every instance of ingestor "second_reader" reports running and ready on its scheduled owner
    And within "60s" every instance of emitter "away_writer" reports running on its scheduled owner
    And the current leader node is saved as placeholder "leader"
    And a node other than placeholder "leader" is saved as placeholder "away"
    Given the first forced recovery publication is paused
    When the leader is held before it next observes the topics of domain "{{domain}}"
    And application health probes from node "{{leader}}" to node "{{away}}" fail
    Then the first forced recovery publication reaches its pause
    And each node's ingestor quiesce cycles in domain "{{domain}}" are saved as "before_any_try"
    When Kafka topic "away_first_{{test_id}}" partition count is changed to 16
    And Kafka topic "away_second_{{test_id}}" partition count is changed to 16
    And the leader observes the topics of domain "{{domain}}"
    Then within "60s" the active session observes a server error containing
      """
      partition topology could not be published for domain '{{domain}}': node '{{away}}' hands state over or takes it over in the new layout and is unavailable
      """
    And for "30s" no node adds an ingestor quiesce cycle in domain "{{domain}}" to those saved as "before_any_try"
    When Kafka message is published to topic "away_first_{{test_id}}" partition 7
      """
      {"tenant":"alpha","seq":1}
      """
    And Kafka message is published to topic "away_first_{{test_id}}" partition 7
      """
      {"tenant":"beta","seq":1}
      """
    And Kafka message is published to topic "away_second_{{test_id}}" partition 2
      """
      {"tenant":"gamma","seq":1}
      """
    And Kafka message is published to topic "away_second_{{test_id}}" partition 14
      """
      {"tenant":"epsilon","seq":1}
      """
    When application health probes from node "{{leader}}" to node "{{away}}" are restored
    Then node "{{leader}}" eventually reports interconnect to "{{away}}" as "connected"
    When the first forced recovery publication is released
    Then within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{leader}}" contains
      """
      partitions: 16
      external partitions: 16
      partition epoch: 2
      """
    And within "30s" the observed broker receives exactly these partitioned messages
      | payload                      | key base64 | partition |
      | {"tenant":"alpha","seq":1}   | none       | 7         |
      | {"tenant":"beta","seq":1}    | none       | 7         |
      | {"tenant":"gamma","seq":1}   | none       | 2         |
      | {"tenant":"epsilon","seq":1} | none       | 14        |
    And the observed broker does not receive a payload within "500ms"

  # One ingestor feeds two inherited parametrizers of the same key, which keep a tenant for five
  # minutes and for an hour. The leader watches the ingestor's topic for each of them. Every
  # checkpoint read of a handoff takes 100 ms, so the publication of the grown topic runs for
  # several seconds, and the watcher of the other parametrizer finds the topic grown meanwhile. Its
  # publication would hand over the same readers, so it waits until the running one ended and then
  # finds nothing left to publish.
  Scenario Outline: The grown topic of an ingestor that feeds two inherited parametrizers is published in one try
    Given Kafka is running
    And runtime replication is configured with replica count <replicas> and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And entity gate deadline is configured as "30s"
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "shared_input_{{test_id}}" exists with 12 partitions
    And Kafka topic "shared_output_{{test_id}}" exists with 16 partitions
    And Kafka topic "shared_output_{{test_id}}" is observed
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      BEGIN;
      CREATE SCHEMA event ( tenant STRING, region STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, region string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA visit ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA visit_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC visit_codec FROM WIRE SCHEMA visit_wire TO SCHEMA visit;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS INHERITED MAX BRANCHES 1024 EVICT LRU;
      CREATE PARAMETRIZER by_tenant_long SCHEMA tenant_key TTL 1h PARTITIONS INHERITED MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY tenant_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY tenant_visits SCHEMA visit PARAMETRIZED BY by_tenant_long;
      CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR shared_reader
        FROM broker TOPIC 'shared_input_{{test_id}}'
        OFFSET BY DOMAIN INSTANCES PER TRANSPORT PARTITION
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO tenant_events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE
        TO tenant_visits SET tenant = input.tenant, seq = input.seq
        PARAMETRIZED BY by_tenant_long SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER event_writer FROM tenant_events INSTANCES PER PARTITION
        TO broker TOPIC 'shared_output_{{test_id}}'
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ENCODE USING event_codec PARTITION FROM BRANCH INHERIT ALL
        FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER visit_writer FROM tenant_visits INSTANCES PER PARTITION
        TO broker TOPIC 'shared_output_{{test_id}}'
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 5s
        ENCODE USING visit_codec PARTITION FROM BRANCH INHERIT ALL
        FLUSH IMMEDIATE;
      COMMIT;
      START;
      """
    Then within "60s" every instance of ingestor "shared_reader" reports running and ready on its scheduled owner
    And within "60s" every instance of emitter "event_writer" reports running on its scheduled owner
    And within "60s" every instance of emitter "visit_writer" reports running on its scheduled owner
    When Kafka message is published to topic "shared_input_{{test_id}}" partition 7
      """
      {"tenant":"alpha","region":"north","seq":1}
      """
    And Kafka message is published to topic "shared_input_{{test_id}}" partition 2
      """
      {"tenant":"beta","region":"south","seq":1}
      """
    Then within "30s" the observed broker receives exactly these partitioned messages
      | payload                                     | key base64 | partition |
      | {"tenant":"alpha","region":"north","seq":1} | none       | 7         |
      | {"tenant":"alpha","seq":1}                  | none       | 7         |
      | {"tenant":"beta","region":"south","seq":1}  | none       | 2         |
      | {"tenant":"beta","seq":1}                   | none       | 2         |
    Given every ownership handoff checkpoint read in domain "{{domain}}" takes "100ms"
    # The statement runs in a session of its own, which holds no error from before the topic grew.
    When these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    And Kafka topic "shared_input_{{test_id}}" partition count is changed to 16
    Then the current leader node is saved as placeholder "topology_reader"
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{topology_reader}}" contains
      """
      partitions: 16
      external partitions: 16
      partition epoch: 2
      """
    And within "60s" DESCRIBE PARAMETRIZER "by_tenant_long" on node "{{topology_reader}}" contains
      """
      partitions: 16
      external partitions: 16
      partition epoch: 2
      """
    And within "60s" every instance of ingestor "shared_reader" reports running and ready on its scheduled owner
    And within "60s" every instance of emitter "event_writer" reports running on its scheduled owner
    And within "60s" every instance of emitter "visit_writer" reports running on its scheduled owner
    And the active session observes no server error containing "partition topology could not be published" within "3s"
    # The count of a new reader begins at zero, and no second publication paused one.
    And cluster observability metric "nervix_ingestor_suspends_total" with labels totals 0 throughout "3s"
      """
      domain="{{domain}}"
      cause="quiesce"
      """
    When Kafka message is published to topic "shared_input_{{test_id}}" partition 7
      """
      {"tenant":"alpha","region":"north","seq":2}
      """
    And Kafka message is published to topic "shared_input_{{test_id}}" partition 14
      """
      {"tenant":"gamma","region":"west","seq":1}
      """
    Then within "30s" the observed broker receives exactly these partitioned messages
      | payload                                     | key base64 | partition |
      | {"tenant":"alpha","region":"north","seq":2} | none       | 7         |
      | {"tenant":"alpha","seq":2}                  | none       | 7         |
      | {"tenant":"gamma","region":"west","seq":1}  | none       | 14        |
      | {"tenant":"gamma","seq":1}                  | none       | 14        |
    And the observed broker does not receive a payload within "500ms"

    Examples:
      | cluster_size | replicas |
      | 1            | 0        |
      | 3            | 1        |
