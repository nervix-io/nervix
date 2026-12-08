Feature: Relay deliveries to a node that restarts

  # The relay's owner runs on one node and the emitter that consumes the relay on another. The
  # emitter's node stops and returns before membership removes it. A stopping node ends its
  # application before its interconnect, so the owner still reaches it with a batch that its
  # application no longer takes.
  Scenario: A relay keeps delivering every branch after its consumer's node restarted
    Given Kafka is running
    And the production sticky scheduler is configured
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And Kafka topic "restart_out_{{test_id}}" is observed
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event (seq I64, tenant STRING);
      CREATE SCHEMA tenant_key (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (seq integer, tenant string);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE VHOST edge restart-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR ingestor FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE KAFKA TOPIC EMITTER forward FROM events TO kafka_main TOPIC 'restart_out_{{test_id}}'
        MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING event_codec
        INHERIT ALL FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      RELOCATE RELAY events ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE EMITTER forward ONTO NODE node-3 IGNORE PREFERENCES;
      """
    Then node "node-1" eventually reports status containing "kind=relay name=events owner=node-2"
    And node "node-1" eventually reports status containing "kind=emitter name=forward owner=node-3"
    And node "node-1" eventually forwards http traffic for host "restart-{{test_id}}.example.com" path "/events" to the observed broker
      """
      {"seq":1,"tenant":"alpha"}
      """
    When node "node-3" begins stopping
    Then within "60s" the terminal teardown of node "node-3" reaches the step "ending the service tasks"
    When http payload is posted to node "node-1" with host "restart-{{test_id}}.example.com" path "/events"
      """
      {"seq":2,"tenant":"alpha"}
      """
    And node "node-3" is stopped
    And node "node-3" is started
    And http payload is posted to node "node-1" with host "restart-{{test_id}}.example.com" path "/events"
      """
      {"seq":1,"tenant":"beta"}
      """
    Then within "60s" the observed broker receives exactly these payloads
      """
      {"seq":2,"tenant":"alpha"}
      {"seq":1,"tenant":"beta"}
      """
    When http payload is posted to node "node-1" with host "restart-{{test_id}}.example.com" path "/events"
      """
      {"seq":3,"tenant":"alpha"}
      """
    Then within "60s" the observed broker receives exactly these payloads
      """
      {"seq":3,"tenant":"alpha"}
      """
