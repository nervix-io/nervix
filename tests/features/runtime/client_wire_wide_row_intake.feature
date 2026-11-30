@client_wire_wide_row_intake @slots_2
Feature: Establishing a wide subscription row through a slow input handoff

  Scenario: A native client receives its wide row through the handoff to a slow relay owner
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    When node "node-3" is stopped
    Given inbound interconnect traffic to stopped node "node-3" is paced at 262144 bytes per second
    When node "node-3" is started
    Then node "node-3" eventually reports raft voters "node-1,node-2,node-3"
    Given a repeated text placeholder "wide_note" of 3000000 bytes is prepared
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA wide_record (sequence I64, note STRING);
      CREATE WIRE JSON SCHEMA wide_record_json MODE STRICT (sequence integer, note string);
      CREATE WIRE JSON CODEC wide_record_codec FROM WIRE SCHEMA wide_record_json TO SCHEMA wide_record;
      CREATE RELAY wide_records SCHEMA wide_record UNPARAMETRIZED;
      CREATE VHOST edge wide-rows-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT wide_ingress ON edge PATH '/records';
      CREATE HTTP ENDPOINT INGESTOR wide_ingestor
        FROM wide_ingress MODE ACK MAX 1 ACK TIMEOUT 30s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING wide_record_codec
        TO wide_records SET sequence = message.sequence, note = message.note UNPARAMETRIZED
        FLUSH IMMEDIATE ON MESSAGE ERROR LOG ON GENERAL ERROR LOG;
      START;
      RELOCATE RELAY wide_records ONTO NODE node-3 IGNORE PREFERENCES;
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=relay name=wide_records owner=node-3
      """
    Given client "subscriber" is connected to node "node-1"
    When client "subscriber" executes these Plexus commands
      """
      CREATE SUBSCRIPTION wide_seen TO wide_records;
      """
    # The relay's owner takes the row at its paced 262,144 bytes per second, about twelve
    # seconds. An owner that is slow while it lives costs the handoff latency, so the first
    # handoff delivers the row.
    And http payload is acknowledged within "30s" by node "node-1" with host "wide-rows-{{test_id}}.example.com" path "/records"
      """
      {"sequence":1,"note":"{{wide_note}}"}
      """
    Then within "30s" client "subscriber" receives a subscription payload
      """
      {"note":"{{wide_note}}","sequence":1}
      """
    And client "subscriber" subscription "wide_seen" is active
