Feature: A Core NATS publisher chooses what to do when its connection breaks during a write
  Core NATS confirms no publish. This scenario first delivers records of two interleaved branches,
  then holds a padded write on the emitter's connection and replaces that connection before its
  local flush. The broker never receives the held records. The action determines how many reach
  subscribers after recovery or their original branch's error route. Later records from both
  branches still arrive.

  @slots_8
  Scenario Outline: A NATS SUBJECT write applies ON LOST IN FLIGHT <action> to its handed-over records
    Given NATS is running
    And a NATS endpoint with a 16KiB receive window the scenario controls is configured
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (branch STRING, record STRING, padding STRING);
      CREATE SCHEMA event_branch (branch STRING);
      CREATE SCHEMA failed_event (branch STRING, record STRING, error_code STRING, operation STRING);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (branch string, record string, padding string);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE JAQ JSON CODEC intake_codec TO SCHEMA event WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE PARAMETRIZER by_branch SCHEMA event_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_branch;
      CREATE RELAY failed_events SCHEMA failed_event PARAMETRIZED BY by_branch;
      CREATE VHOST edge nats-loss-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT events_endpoint ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR http_events
        FROM events_endpoint MODE ACK MAX 8 ACK TIMEOUT 120s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING intake_codec
        TO events INHERIT ALL PARAMETRIZED BY by_branch SET branch = message.branch
        FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE NATS CLIENT nats_out CONFIG {
        'addr' = '{{nats_controlled_addr}}', 'max_message_size' = 1048576,
        'timeout_ms' = '60000'
      };
      """
    And NATS subject "nats_loss_out_{{test_id}}" is observed

    When these Plexus commands are executed on the leader node
      """
      CREATE NATS SUBJECT EMITTER nats_output FROM events
        TO nats_out SUBJECT 'nats_loss_out_{{test_id}}'
          MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 1s ON LOST IN FLIGHT <action>
          ENCODE USING event_codec
        INHERIT ALL FLUSH IMMEDIATE
        ON ANY ERROR SEND TO failed_events
          SET branch = input.branch, record = input.record,
              error_code = error.class, operation = error.operation
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION failed_subscription TO failed_events;
      START;
      """
    And endpoint request "first" is posted on node "node-1" host "nats-loss-{{test_id}}.example.com" path "/events"
      """
      [{"branch":"alpha","record":"alpha-first","padding":""},
       {"branch":"beta","record":"beta-first","padding":""}]
      """
    Then endpoint request "first" answers HTTP 200 with "completed" cause "none"
    And within "60s" the observed broker receives exactly these payloads
      """
      {"branch":"alpha","record":"alpha-first","padding":""}
      {"branch":"beta","record":"beta-first","padding":""}
      """
    When the controlled NATS endpoint holds what each client sends after 0 publishes
    And endpoint request "lost" posts 50 padded records of branch "alpha" on node "node-1" host "nats-loss-{{test_id}}.example.com" path "/events"
    Then within "60s" the controlled NATS endpoint has stopped reading a publish
    When the controlled NATS connection is lost during publication
    Then endpoint request "lost" answers HTTP 200 with "completed" cause "none"
    When endpoint request "last" is posted on node "node-1" host "nats-loss-{{test_id}}.example.com" path "/events"
      """
      [{"branch":"beta","record":"beta-last","padding":""},
       {"branch":"alpha","record":"alpha-last","padding":""}]
      """
    Then endpoint request "last" answers HTTP 200 with "completed" cause "none"
    And within "30s" DESCRIBE EMITTER "nats_output" on the leader node contains
      """
      action=<action_label> messages=
      """
    And the NATS lost-in-flight observation confirms a positive count for "<action_label>"
    And within "180s" the observed broker receives the NATS burst and later branches according to "<action_label>"
    And the NATS lost-in-flight error route follows "<action_label>"

    Examples:
      | cluster_size | action           | action_label     |
      | 1            | RESEND           | resend           |
      | 3            | RESEND           | resend           |
      | 1            | ASSUME DELIVERED | assume_delivered |
      | 3            | ASSUME DELIVERED | assume_delivered |
      | 1            | FAIL             | fail             |
      | 3            | FAIL             | fail             |
