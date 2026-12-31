@domain_memory
Feature: Nervix shows what a graph holds beside what was planned for it
  For each graph node an operator reads what it holds now beside the memory planned for it, and for
  the whole graph what each server holds and what the servers hold together. A buffer that several
  graph nodes keep counts for each of them and once for the graph. What nobody can measure is named,
  and the figure it belongs to says "at least". An empty buffer that is measured shows zero.
  DESCRIBE DOMAIN asks every server, and a scrape shows what its own server holds.

  # Both windows keep every row until a hundred have come, and nothing else makes a window let go of
  # its rows. The rows of two tenants arrive in turn. On one node both windows keep the very buffers
  # the relay hands them. On three nodes each runs on a server of its own and keeps a copy there.
  Scenario Outline: Rows that two graph nodes keep count for each of them and once for the graph on <cluster_size> nodes
    Given a repeated text placeholder "filler" of 16384 bytes is prepared
    And the production sticky scheduler is configured
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA orders ( tenant STRING, seq I64, body STRING );
      CREATE WIRE JSON SCHEMA order_wire MODE STRICT ( tenant string, seq integer, body string );
      CREATE WIRE JSON CODEC order_codec FROM WIRE SCHEMA order_wire TO SCHEMA orders;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 16 EVICT LRU;
      CREATE RELAY incoming SCHEMA orders PARAMETRIZED BY by_tenant;
      CREATE RELAY first_out SCHEMA orders PARAMETRIZED BY by_tenant;
      CREATE RELAY second_out SCHEMA orders PARAMETRIZED BY by_tenant;
      CREATE VHOST edge kept-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/orders';
      CREATE HTTP ENDPOINT INGESTOR intake FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING order_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR first_hold FROM incoming WIDTH 100 MESSAGES STEP 100 MESSAGES
        MAX STATE SIZE 1MiB PARAMETRIZED BY by_tenant
        MEMORY REQUEST 1KiB
        TO first_out SET tenant = FIRST(input.tenant), seq = FIRST(input.seq),
          body = FIRST(input.body);
      CREATE WINDOW PROCESSOR second_hold FROM incoming WIDTH 100 MESSAGES STEP 100 MESSAGES
        MAX STATE SIZE 1MiB PARAMETRIZED BY by_tenant
        TO second_out SET tenant = FIRST(input.tenant), seq = FIRST(input.seq),
          body = FIRST(input.body);
      START;
      RELOCATE RELAY incoming ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE WINDOW PROCESSOR first_hold ONTO NODE <first_server> IGNORE PREFERENCES;
      RELOCATE WINDOW PROCESSOR second_hold ONTO NODE <second_server> IGNORE PREFERENCES;
      """
    # Nothing has arrived yet, so everything that can be measured shows zero.
    Then within "30s" DESCRIBE DOMAIN on node "<reader>" contains
      """
      relay incoming: holds 0B; planned
      """
    And node "node-1" eventually samples in one scrape
      """
      nervix_graph_node_measured_memory_bytes{domain="{{domain}}",kind="relay",node="incoming"} = 0
      nervix_domain_memory_measured_bytes{domain="{{domain}}",memory_class="host",coverage="complete"} + retained_channel_watermarks = nervix_held_memory_bytes
      nervix_domain_memory_measured_bytes{domain="{{domain}}",coverage="partial"} absent
      """
    When http payload is posted to node "node-1" with host "kept-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"acme","seq":1,"body":"{{filler}}"}
      """
    And http payload is posted to node "node-1" with host "kept-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"beta","seq":1,"body":"{{filler}}"}
      """
    And http payload is posted to node "node-1" with host "kept-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"acme","seq":2,"body":"{{filler}}"}
      """
    And http payload is posted to node "node-1" with host "kept-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"beta","seq":2,"body":"{{filler}}"}
      """
    # Four rows carry 65,536 bytes of text. A buffer they arrived in may be up to twice as large.
    Then node "<first_server>" eventually samples in one scrape
      """
      nervix_graph_node_shared_memory_bytes{domain="{{domain}}",kind="window_processor",node="first_hold",memory_class="host"} in 65536..196608
      nervix_graph_node_shared_memory_bytes{domain="{{domain}}",kind="window_processor",node="first_hold"} < nervix_graph_node_measured_memory_bytes{domain="{{domain}}",kind="window_processor",node="first_hold"}
      nervix_graph_node_memory_request_bytes{domain="{{domain}}",kind="window_processor",node="first_hold"} < nervix_graph_node_measured_memory_bytes{domain="{{domain}}",kind="window_processor",node="first_hold"}
      """
    And node "<second_server>" eventually samples in one scrape
      """
      nervix_graph_node_shared_memory_bytes{domain="{{domain}}",kind="window_processor",node="second_hold",memory_class="host"} in 65536..196608
      """
    # Each buffer counts once in its server's memory, whoever keeps it. The only other thing a server
    # holds here is its record of each channel another server opened to it, which no graph owns.
    And every node eventually samples in one scrape
      """
      nervix_domain_memory_measured_bytes{domain="{{domain}}",memory_class="host",coverage="complete"} + retained_channel_watermarks = nervix_held_memory_bytes
      nervix_domain_memory_measured_bytes{domain="{{domain}}",coverage="partial"} absent
      """
    And node "<first_server>" eventually samples in one scrape
      """
      <once_for_the_graph>
      """
    And within "30s" DESCRIBE DOMAIN on node "<reader>" contains
      """
      window processor first_hold: holds
      """
    And the last command output contains
      """
      of it shared; planned 16KiB
      """

    Examples:
      | cluster_size | reader | first_server | second_server | once_for_the_graph                                                                                                                                                                                                                                                      |
      | 1            | node-1 | node-1       | node-1        | nervix_domain_memory_measured_bytes{domain="{{domain}}"} < nervix_graph_node_shared_memory_bytes{domain="{{domain}}",kind="window_processor",node="first_hold"} + nervix_graph_node_shared_memory_bytes{domain="{{domain}}",kind="window_processor",node="second_hold"} |
      | 3            | node-3 | node-2       | node-3        | nervix_graph_node_shared_memory_bytes{domain="{{domain}}",kind="window_processor",node="second_hold"} absent                                                                                                                                                            |

  # Each Pulsar topic partition has its own receive queue. The driver exposes its message count
  # limit and keeps the number of bytes held private.
  # Once the ingestor is gone nothing is left unmeasured, and the partial figure goes with it.
  Scenario Outline: A graph that reads from Pulsar shows what it holds and names the queue nobody can measure on <cluster_size> nodes
    Given Pulsar is running
    And Pulsar topic "measured_{{test_id}}" exists with 2 partitions
    And a repeated text placeholder "filler" of 16384 bytes is prepared
    And the production sticky scheduler is configured
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA orders ( tenant STRING, seq I64, body STRING );
      CREATE WIRE JSON SCHEMA order_wire MODE STRICT ( tenant string, seq integer, body string );
      CREATE WIRE JSON CODEC order_codec FROM WIRE SCHEMA order_wire TO SCHEMA orders;
      CREATE RELAY incoming SCHEMA orders UNPARAMETRIZED;
      CREATE RELAY latest SCHEMA orders UNPARAMETRIZED;
      CREATE PULSAR CLIENT broker CONFIG { addr = '{{pulsar_addr}}', max_message_size = 5242880 };
      CREATE PULSAR TOPIC INGESTOR orders_in FROM broker TOPIC 'measured_{{test_id}}'
        SUBSCRIPTION 'measured_{{test_id}}' OWNED BY INGESTOR START AT EARLIEST TYPE EXCLUSIVE
        MODE NO ACK ON QUIESCE SUSPEND DECODE USING order_codec
        TO incoming INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR held FROM incoming WIDTH 100 MESSAGES STEP 100 MESSAGES
        MAX STATE SIZE 1MiB UNPARAMETRIZED
        TO latest SET tenant = FIRST(input.tenant), seq = FIRST(input.seq),
          body = FIRST(input.body);
      START;
      RELOCATE INGESTOR orders_in ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY incoming ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE WINDOW PROCESSOR held ONTO NODE node-1 IGNORE PREFERENCES;
      """
    When Pulsar message is published to topic "measured_{{test_id}}-partition-0"
      """
      {"tenant":"acme","seq":1,"body":"{{filler}}"}
      """
    And Pulsar message is published to topic "measured_{{test_id}}-partition-1"
      """
      {"tenant":"beta","seq":2,"body":"{{filler}}"}
      """
    Then node "node-1" eventually samples in one scrape
      """
      nervix_ingestor_buffer_measurement_state{domain="{{domain}}",physical_node_id="node-1",ingestor="orders_in",connector="PULSAR",entity="TOPIC",buffer="receive_queue",memory_class="host",state="unknown"} = 1
      nervix_ingestor_buffer_measurement_state{domain="{{domain}}",ingestor="orders_in",buffer="receive_queue",state="measured"} absent
      nervix_ingestor_buffer_measured_bytes{domain="{{domain}}",ingestor="orders_in",buffer="receive_queue"} absent
      nervix_ingestor_buffer_limit{domain="{{domain}}",physical_node_id="node-1",ingestor="orders_in",connector="PULSAR",entity="TOPIC",buffer="receive_queue",unit="messages",scope="per_owner"} = 1000
      nervix_ingestor_buffer_owners{domain="{{domain}}",physical_node_id="node-1",ingestor="orders_in",buffer="receive_queue",owner="topic_partition_consumer"} = 2
      nervix_ingestor_buffer_limit{domain="{{domain}}",ingestor="orders_in",buffer="receive_queue",unit="bytes"} absent
      nervix_ingestor_buffer_limit{domain="{{domain}}",ingestor="orders_in",buffer="receive_frame",unit="bytes",scope="per_frame"} = 5253120
      nervix_graph_node_shared_memory_bytes{domain="{{domain}}",kind="window_processor",node="held"} in 32768..98304
      nervix_domain_memory_measured_bytes{domain="{{domain}}",physical_node_id="node-1",memory_class="host",coverage="partial"} + retained_channel_watermarks = nervix_held_memory_bytes
      nervix_domain_memory_measured_bytes{domain="{{domain}}",coverage="complete"} absent
      """
    And within "30s" DESCRIBE DOMAIN on node "<reader>" contains
      """
      ingestor orders_in: holds at least
      """
    And the last command output contains
      """
      PULSAR TOPIC receive_queue: not measured
      """
    And the last command output contains
      """
      1000 messages per topic-partition consumer
      """
    And the last command output contains
      """
      2 topic-partition consumers
      """
    And the last command output contains
      """
      this domain holds at least
      """
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE INGESTOR orders_in;
      """
    Then the last command output contains
      """
      PULSAR TOPIC receive_queue: not measured, 1000 messages per topic-partition consumer, 2 topic-partition consumers
      """
    When these Plexus commands are executed on the leader node
      """
      DROP INGESTOR orders_in;
      """
    Then node "node-1" eventually samples in one scrape
      """
      nervix_domain_memory_measured_bytes{domain="{{domain}}",physical_node_id="node-1",memory_class="host",coverage="complete"} + retained_channel_watermarks = nervix_held_memory_bytes
      nervix_domain_memory_measured_bytes{domain="{{domain}}",coverage="partial"} absent
      nervix_ingestor_buffer_measurement_state{domain="{{domain}}",ingestor="orders_in"} absent
      nervix_graph_node_shared_memory_bytes{domain="{{domain}}",kind="window_processor",node="held"} in 32768..98304
      """

    Examples:
      | cluster_size | reader |
      | 1            | node-1 |
      | 3            | node-3 |

  # Every byte a Syslog listener buffers is counted. A frame that has arrived in part stays in the
  # buffer its connection assembles frames in until the rest of it comes.
  Scenario Outline: A Syslog listener's empty buffers show zero and a frame that arrived in part counts on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA syslog_message (message STRING);
      CREATE SYSLOG CODEC syslog_codec TO SCHEMA syslog_message;
      CREATE RELAY events SCHEMA syslog_message UNPARAMETRIZED;
      CREATE SYSLOG CLIENT syslog_listener CONFIG {
        protocol = 'tcp', addr = '{{syslog_ingest_addr}}'
      } INGESTOR {
        max_message_size = '512', max_connections = '64'
      };
      CREATE SYSLOG LISTENER INGESTOR intake
        FROM syslog_listener MODE NO ACK ON QUIESCE SUSPEND DECODE USING syslog_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION received TO events;
      START;
      """
    Then within "10s" node "node-1" eventually reports describe ingestor "intake" as "status: running"
    And the last command output owner is saved as placeholder "owner"
    And node "{{owner}}" eventually samples in one scrape
      """
      nervix_ingestor_buffer_measurement_state{domain="{{domain}}",ingestor="intake",connector="SYSLOG",entity="LISTENER",buffer="frame_assembly",memory_class="host",state="measured"} = 1
      nervix_ingestor_buffer_measured_bytes{domain="{{domain}}",ingestor="intake",connector="SYSLOG",entity="LISTENER",buffer="frame_assembly",memory_class="host"} = 0
      nervix_ingestor_buffer_limit{domain="{{domain}}",ingestor="intake",buffer="frame_assembly",unit="bytes",scope="per_message"} = 512
      nervix_ingestor_buffer_limit{domain="{{domain}}",ingestor="intake",buffer="connections",unit="connections",scope="per_owner"} = 64
      nervix_ingestor_buffer_measurement_state{domain="{{domain}}",state="unknown"} absent
      nervix_domain_memory_measured_bytes{domain="{{domain}}",memory_class="host",coverage="complete"} + retained_channel_watermarks = nervix_held_memory_bytes
      nervix_domain_memory_measured_bytes{domain="{{domain}}",coverage="partial"} absent
      """
    And within "30s" DESCRIBE DOMAIN on node "<reader>" contains
      """
      SYSLOG LISTENER frame_assembly: 0B
      """
    When a Syslog TCP sender writes to "{{syslog_ingest_addr}}" one octet-counted frame and another split "inside its payload"
      """
      {{syslog_pri}}1 2003-10-11T22:14:15.003Z edge app 101 ID50 - before the split
      {{syslog_pri}}1 2003-10-11T22:14:15.003Z edge app 102 ID51 - across the split
      """
    Then within "10s" the relay subscription receives payloads in order
      """
      "message":"before the split"
      """
    And node "{{owner}}" eventually samples in one scrape
      """
      nervix_ingestor_buffer_measured_bytes{domain="{{domain}}",ingestor="intake",buffer="frame_assembly"} in 1..4096
      nervix_ingestor_buffer_limit{domain="{{domain}}",ingestor="intake",buffer="frame_assembly",unit="bytes",scope="per_message"} = 512
      nervix_domain_memory_measured_bytes{domain="{{domain}}",memory_class="host",coverage="complete"} + retained_channel_watermarks = nervix_held_memory_bytes
      """
    When the Syslog sender writes the rest of the split frame
    Then within "10s" the relay subscription receives payloads in order
      """
      "message":"across the split"
      """
    And node "{{owner}}" eventually samples in one scrape
      """
      nervix_ingestor_buffer_measured_bytes{domain="{{domain}}",ingestor="intake",buffer="frame_assembly"} = 0
      nervix_domain_memory_measured_bytes{domain="{{domain}}",memory_class="host",coverage="complete"} + retained_channel_watermarks = nervix_held_memory_bytes
      """

    Examples:
      | cluster_size | reader |
      | 1            | node-1 |
      | 3            | node-3 |

  # A rule keeps the second window on node-2, so nothing takes its place while that server is away and
  # what it holds stays missing from the graph's figure. It comes back with the rows it had kept.
  Scenario: A server that is away is named, and the graph's figure is complete again once it is back
    Given a repeated text placeholder "filler" of 16384 bytes is prepared
    And the production sticky scheduler is configured
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA orders ( tenant STRING, seq I64, body STRING );
      CREATE WIRE JSON SCHEMA order_wire MODE STRICT ( tenant string, seq integer, body string );
      CREATE WIRE JSON CODEC order_codec FROM WIRE SCHEMA order_wire TO SCHEMA orders;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 16 EVICT LRU;
      CREATE RELAY incoming SCHEMA orders PARAMETRIZED BY by_tenant;
      CREATE RELAY here_out SCHEMA orders PARAMETRIZED BY by_tenant;
      CREATE RELAY there_out SCHEMA orders PARAMETRIZED BY by_tenant;
      CREATE VHOST edge away-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/orders';
      CREATE HTTP ENDPOINT INGESTOR intake FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING order_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR held_here FROM incoming WIDTH 100 MESSAGES STEP 100 MESSAGES
        MAX STATE SIZE 1MiB PARAMETRIZED BY by_tenant
        TO here_out SET tenant = FIRST(input.tenant), seq = FIRST(input.seq),
          body = FIRST(input.body);
      CREATE WINDOW PROCESSOR held_there FROM incoming WIDTH 100 MESSAGES STEP 100 MESSAGES
        MAX STATE SIZE 1MiB PARAMETRIZED BY by_tenant
        TO there_out SET tenant = FIRST(input.tenant), seq = FIRST(input.seq),
          body = FIRST(input.body);
      CREATE PLACEMENT first_server FOR incoming, here_out, there_out, held_here
        REQUIRE NODES WHERE node.name = 'node-1';
      CREATE PLACEMENT second_server FOR held_there REQUIRE NODES WHERE node.name = 'node-2';
      START;
      """
    When http payload is posted to node "node-3" with host "away-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"acme","seq":1,"body":"{{filler}}"}
      """
    And http payload is posted to node "node-3" with host "away-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"beta","seq":1,"body":"{{filler}}"}
      """
    Then node "node-1" eventually samples in one scrape
      """
      nervix_graph_node_shared_memory_bytes{domain="{{domain}}",kind="window_processor",node="held_here"} in 32768..98304
      """
    And node "node-2" eventually samples in one scrape
      """
      nervix_graph_node_shared_memory_bytes{domain="{{domain}}",kind="window_processor",node="held_there"} in 32768..98304
      """
    And within "30s" DESCRIBE DOMAIN on node "node-3" contains
      """
      its servers together hold
      """
    And the last command output does not contain
      """
      its servers together hold at least
      """
    When node "node-2" is stopped
    Then within "60s" DESCRIBE DOMAIN on node "node-3" contains
      """
      server node-2: not known: the node is not live
      """
    And the last command output contains
      """
      its servers together hold at least
      """
    And the last command output contains
      """
      window processor held_there: not known; planned
      """
    When node "node-2" is started
    Then node "node-2" eventually samples in one scrape
      """
      nervix_graph_node_shared_memory_bytes{domain="{{domain}}",kind="window_processor",node="held_there"} in 32768..98304
      """
    And within "60s" DESCRIBE DOMAIN on node "node-3" contains
      """
      server node-2: all domains hold
      """
    And the last command output does not contain
      """
      its servers together hold at least
      """

  # A replica of a relay with materialized state keeps the rows in memory as well. With two replicas each
  # of the three servers has the last row of both branches, and only the relay's own server has a plan.
  Scenario: The rows that a replica keeps count for the relay on the replica's server
    Given a repeated text placeholder "filler" of 16384 bytes is prepared
    And the production sticky scheduler is configured
    And runtime replication is configured with replica count 2 and snapshot interval "100ms"
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA orders ( tenant STRING, seq I64, body STRING );
      CREATE WIRE JSON SCHEMA order_wire MODE STRICT ( tenant string, seq integer, body string );
      CREATE WIRE JSON CODEC order_codec FROM WIRE SCHEMA order_wire TO SCHEMA orders;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 16 EVICT LRU;
      CREATE RELAY incoming SCHEMA orders PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE VHOST edge replica-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/orders';
      CREATE HTTP ENDPOINT INGESTOR intake FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING order_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE PLACEMENT first_server FOR incoming REQUIRE NODES WHERE node.name = 'node-1';
      START;
      """
    When http payload is posted to node "node-1" with host "replica-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"acme","seq":1,"body":"{{filler}}"}
      """
    And http payload is posted to node "node-1" with host "replica-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"beta","seq":1,"body":"{{filler}}"}
      """
    Then every node eventually samples in one scrape
      """
      nervix_graph_node_shared_memory_bytes{domain="{{domain}}",kind="relay",node="incoming"} in 32768..98304
      nervix_domain_memory_measured_bytes{domain="{{domain}}",memory_class="host",coverage="complete"} + retained_channel_watermarks = nervix_held_memory_bytes
      """
    And node "node-2" eventually samples in one scrape
      """
      nervix_graph_node_planned_memory_bytes{domain="{{domain}}",kind="relay",node="incoming"} absent
      """
    # The line of node-2 ends without a plan, and the line of node-3 follows it.
    And within "30s" DESCRIBE DOMAIN on node "node-3" contains
      """
      of it shared
          on node-3:
      """

  # The window is asked for 1 KiB in each branch and holds the rows it still needs, which are larger.
  # What its state may take is a limit of its own, and its state stays below that. The window counts a
  # text four times against this limit: as input and as argument, each with room to rebuild it. The
  # branch of `acme` has two rows with 16,384 bytes of text each.
  Scenario Outline: A window holds more than its request while its state fits its limit on <cluster_size> nodes
    Given a repeated text placeholder "filler" of 16384 bytes is prepared
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA orders ( tenant STRING, seq I64, body STRING );
      CREATE SCHEMA longest ( tenant STRING, body STRING );
      CREATE WIRE JSON SCHEMA order_wire MODE STRICT ( tenant string, seq integer, body string );
      CREATE WIRE JSON CODEC order_codec FROM WIRE SCHEMA order_wire TO SCHEMA orders;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 2 EVICT LRU;
      CREATE RELAY incoming SCHEMA orders PARAMETRIZED BY by_tenant;
      CREATE RELAY recent SCHEMA longest PARAMETRIZED BY by_tenant;
      CREATE VHOST edge window-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/orders';
      CREATE HTTP ENDPOINT INGESTOR intake FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING order_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
          FLUSH IMMEDIATE;
      CREATE WINDOW PROCESSOR latest FROM incoming WIDTH 100 MESSAGES STEP 100 MESSAGES
        MAX STATE SIZE 1MiB PARAMETRIZED BY by_tenant
        MEMORY REQUEST 1KiB
        TO recent SET tenant = FIRST(input.tenant), body = FIRST(input.body);
      START;
      """
    When http payload is posted to node "node-1" with host "window-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"acme","seq":1,"body":"{{filler}}"}
      """
    And http payload is posted to node "node-1" with host "window-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"beta","seq":1,"body":"{{filler}}"}
      """
    And http payload is posted to node "node-1" with host "window-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"acme","seq":2,"body":"{{filler}}"}
      """
    And these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "window_processor" "latest" is saved as placeholder "owner"
    And node "{{owner}}" eventually samples in one scrape
      """
      nervix_graph_node_planned_memory_bytes{domain="{{domain}}",kind="window_processor",node="latest",basis="request"} = 2048
      nervix_graph_node_planned_memory_bytes{domain="{{domain}}",kind="window_processor",node="latest"} < nervix_graph_node_measured_memory_bytes{domain="{{domain}}",kind="window_processor",node="latest"}
      nervix_graph_node_memory_limit_bytes{domain="{{domain}}",kind="window_processor",node="latest",resource="state"} = 1048576
      nervix_graph_node_memory_limit_used_bytes{domain="{{domain}}",kind="window_processor",node="latest",resource="state"} < nervix_graph_node_memory_limit_bytes{domain="{{domain}}",kind="window_processor",node="latest",resource="state"}
      131072 < nervix_graph_node_memory_limit_used_bytes{domain="{{domain}}",kind="window_processor",node="latest",resource="state"}
      """
    And within "30s" DESCRIBE DOMAIN on node "<reader>" contains
      """
      ; planned 2KiB
      """
    And the last command output contains
      """
      of MAX STATE SIZE 1MiB
      """
    When the CLI executes "DESCRIBE DOMAIN;" on node "<reader>"
    Then the CLI output contains "; planned 2KiB"
    And the CLI output contains "window state: the fullest of 2 copies takes"
    And the CLI output contains "of MAX STATE SIZE 1MiB"

    Examples:
      | cluster_size | reader |
      | 1            | node-1 |
      | 3            | node-3 |
