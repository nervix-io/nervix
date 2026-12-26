@dead_relay_owner_swap @deloxide_stress
Feature: A swap hands a graph node's last records to a relay's new owner after its old owner died
  When a server stops or replaces a graph node (or pauses a relay upstream of a graph node that
  stays) in the same swap that moves the output relay away from a server that died, the records
  sent toward that dead server must not stall the swap or be refused. Instead they stay with the
  relay's services on the sending server until the swap publishes the relay's new owner, and then
  reach that new owner once.

  Scenario Outline: A server replaces <step_label> in one swap with the failover of its output relay onto <new_owner>
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    When leadership is transferred to node "node-2"
    And these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA rec ( k STRING, branch STRING, v I64 );
      CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( k string, branch string, v integer );
      CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
      CREATE SCHEMA branch_key ( branch STRING );
      CREATE PARAMETRIZER by_branch SCHEMA branch_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA rec <incoming_param>;
      CREATE RELAY between SCHEMA rec PARAMETRIZED BY by_branch;
      CREATE RELAY unused_out SCHEMA rec PARAMETRIZED BY by_branch;
      CREATE RELAY result SCHEMA rec PARAMETRIZED BY by_branch;
      CREATE PLACEMENT prefer_between FOR between PREFER NODES WHERE node.name = '<new_owner>';
      CREATE VHOST edge http-{{test_id}}-dead.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/in';
      CREATE HTTP ENDPOINT ack_ingress ON edge PATH '/in-ack';
      CREATE HTTP ENDPOINT INGESTOR source FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING rec_codec
        TO incoming INHERIT ALL <source_param> FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR ack_source FROM ack_ingress MODE ACK MAX 8 ACK TIMEOUT 5m
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING rec_codec
        TO incoming INHERIT ALL <source_param> FLUSH IMMEDIATE;
      <create_a_first>;
      CREATE JUNCTION z_later FROM between PARAMETRIZED BY by_branch TO result INHERIT ALL FLUSH IMMEDIATE;
      START;
      RELOCATE <a_first_kind> a_first, JUNCTION z_later, RELAY incoming, RELAY unused_out, RELAY result ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY between ONTO NODE node-3 IGNORE PREFERENCES;
      """
    Then node "node-2" eventually reports status containing "kind=relay name=between owner=node-3"
    And node "node-2" eventually reports status containing "name=a_first owner=node-1"
    And node "node-2" eventually reports status containing "name=z_later owner=node-1"
    When these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION observed TO result;
      """
    Given every entity swap in domain "{{domain}}" on node "node-1" fails while replacing junction "z_later"
    When these Plexus commands begin executing in the background
      """
      BEGIN;
      <alter_a_first>;
      ALTER JUNCTION z_later SET DETACHED;
      COMMIT;
      """
    Then the background Plexus execution fails with "injected entity-level schedule apply failure"
    When runtime installation on node "node-1" is paused
    Then node "node-1" reaches its runtime installation pause
    When http payload is accepted within "30s" by node "node-1" with host "http-{{test_id}}-dead.example.com" path "/in"
      """
      {"k":"u-1","branch":"acme","v":0}
      """
    And endpoint request "a-1" is posted on node "node-1" host "http-{{test_id}}-dead.example.com" path "/in-ack"
      """
      {"k":"a-1","branch":"beta","v":0}
      """
    And http payload is accepted within "30s" by node "node-1" with host "http-{{test_id}}-dead.example.com" path "/in"
      """
      {"k":"u-2","branch":"beta","v":0}
      """
    And endpoint request "a-2" is posted on node "node-1" host "http-{{test_id}}-dead.example.com" path "/in-ack"
      """
      {"k":"a-2","branch":"acme","v":0}
      """
    Then node "node-1" observability metric "nervix_messages_total" with labels eventually equals 4
      """
      target_kind="RELAY"
      target="incoming"
      direction="received"
      relay="incoming"
      """
    And node "node-1" observability metric "nervix_messages_total" with labels eventually equals 4
      """
      target_kind="<a_first_kind>"
      target="a_first"
      direction="received"
      relay="incoming"
      """
    When node "node-3" is stopped
    Then within "60s" node "node-2" reports no scheduled work on "node-3"
    And node "node-2" eventually reports status containing "kind=relay name=between owner=<new_owner>"
    When entity swaps in domain "{{domain}}" on node "node-1" stop failing
    And runtime installation on node "node-1" is released
    Then within "25s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"branch":"acme"} | "k":"u-1"
      key={"branch":"beta"} | "k":"a-1"
      key={"branch":"beta"} | "k":"u-2"
      key={"branch":"acme"} | "k":"a-2"
      """
    And the relay subscription does not receive a payload within "2s"
    And endpoint request "a-1" answers HTTP 200 with "completed" cause "none"
    And endpoint request "a-2" answers HTTP 200 with "completed" cause "none"
    And within "60s" these Plexus commands complete on node "node-2"
      """
      <later_change>;
      """
    When these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION observed_later TO result;
      """
    And http payload is accepted within "30s" by node "node-1" with host "http-{{test_id}}-dead.example.com" path "/in"
      """
      {"k":"u-3","branch":"acme","v":0}
      """
    And http payload is accepted within "30s" by node "node-1" with host "http-{{test_id}}-dead.example.com" path "/in"
      """
      {"k":"u-4","branch":"beta","v":0}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"branch":"acme"} | "k":"u-3"
      key={"branch":"beta"} | "k":"u-4"
      """
    And the relay subscription does not receive a payload within "2s"
    And within "60s" these Plexus commands complete on node "node-2"
      """
      STOP;
      """

    Examples:
      | step_label           | new_owner | a_first_kind | incoming_param            | source_param                                          | create_a_first                                                                                                                                                                                                                    | alter_a_first                                                                                                                                                                                      | later_change                          |
      | a junction           | node-2    | JUNCTION     | PARAMETRIZED BY by_branch | PARAMETRIZED BY by_branch SET branch = message.branch | CREATE JUNCTION a_first FROM incoming PARAMETRIZED BY by_branch TO between INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB                                                                                                          | ALTER JUNCTION a_first SET DETACHED, REPLACE ROUTE TO between INHERIT ALL FLUSH IMMEDIATE                                                                                                          | ALTER JUNCTION a_first SET ATTACHED   |
      | a reingestor         | node-2    | REINGESTOR   | UNPARAMETRIZED            | UNPARAMETRIZED                                        | CREATE REINGESTOR a_first FROM incoming ATTACHED TO between INHERIT ALL PARAMETRIZED BY by_branch SET branch = input.branch FLUSH EACH 1h MAX BATCH SIZE 1MiB                                                                     | ALTER REINGESTOR a_first SET DETACHED, REPLACE ROUTE TO between INHERIT ALL PARAMETRIZED BY by_branch SET branch = input.branch FLUSH IMMEDIATE                                                    | ALTER REINGESTOR a_first SET ATTACHED |
      | a junction error arm | node-2    | JUNCTION     | PARAMETRIZED BY by_branch | PARAMETRIZED BY by_branch SET branch = message.branch | CREATE JUNCTION a_first FROM incoming PARAMETRIZED BY by_branch TO unused_out INHERIT ALL SET v = 10 / input.v FLUSH EACH 1h MAX BATCH SIZE 1MiB ON ANY ERROR SEND TO between SET k = input.k, branch = input.branch, v = input.v | ALTER JUNCTION a_first SET DETACHED, REPLACE ROUTE TO unused_out INHERIT ALL SET v = 10 / input.v FLUSH IMMEDIATE ON ANY ERROR SEND TO between SET k = input.k, branch = input.branch, v = input.v | ALTER JUNCTION a_first SET ATTACHED   |

  Scenario: A server replaces a junction in one swap with the failover of its output relay onto itself
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    When leadership is transferred to node "node-2"
    And these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA rec ( k STRING, branch STRING, v I64 );
      CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( k string, branch string, v integer );
      CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
      CREATE SCHEMA branch_key ( branch STRING );
      CREATE PARAMETRIZER by_branch SCHEMA branch_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA rec PARAMETRIZED BY by_branch;
      CREATE RELAY between SCHEMA rec PARAMETRIZED BY by_branch;
      CREATE RELAY result SCHEMA rec PARAMETRIZED BY by_branch;
      CREATE PLACEMENT prefer_between FOR between PREFER NODES WHERE node.name = 'node-1';
      CREATE VHOST edge http-{{test_id}}-dead-local.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/in';
      CREATE HTTP ENDPOINT ack_ingress ON edge PATH '/in-ack';
      CREATE HTTP ENDPOINT INGESTOR source FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING rec_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_branch SET branch = message.branch FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR ack_source FROM ack_ingress MODE ACK MAX 8 ACK TIMEOUT 5m
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING rec_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_branch SET branch = message.branch FLUSH IMMEDIATE;
      CREATE JUNCTION a_first FROM incoming PARAMETRIZED BY by_branch TO between INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      CREATE JUNCTION z_later FROM between PARAMETRIZED BY by_branch TO result INHERIT ALL FLUSH IMMEDIATE;
      START;
      RELOCATE JUNCTION a_first, JUNCTION z_later, RELAY incoming, RELAY result ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY between ONTO NODE node-3 IGNORE PREFERENCES;
      """
    Then node "node-2" eventually reports status containing "kind=relay name=between owner=node-3"
    And node "node-2" eventually reports status containing "name=a_first owner=node-1"
    And node "node-2" eventually reports status containing "name=z_later owner=node-1"
    When these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION observed TO result;
      """
    When runtime installation on node "node-1" is paused
    And node "node-3" is stopped
    Then within "60s" node "node-2" reports no scheduled work on "node-3"
    And node "node-2" eventually reports status containing "kind=relay name=between owner=node-1"
    And node "node-1" reaches its runtime installation pause
    Given every entity swap in domain "{{domain}}" on node "node-1" fails while replacing junction "z_later"
    When these Plexus commands begin executing in the background on node "node-2" as "alter_a_first"
      """
      BEGIN;
      ALTER JUNCTION a_first SET DETACHED, REPLACE ROUTE TO between INHERIT ALL FLUSH IMMEDIATE;
      ALTER JUNCTION z_later SET DETACHED;
      ALTER RELAY result SET CAPACITY 2;
      COMMIT;
      """
    Then within "30s" node "node-2" eventually reports describe relay as "capacity: 2"
      """
      DESCRIBE RELAY result;
      """
    When runtime installation on node "node-1" is released
    Then within "60s" background Plexus execution "alter_a_first" fails with "injected entity-level schedule apply failure"
    When runtime installation on node "node-1" is paused
    Then node "node-1" reaches its runtime installation pause
    When http payload is accepted within "30s" by node "node-1" with host "http-{{test_id}}-dead-local.example.com" path "/in"
      """
      {"k":"u-1","branch":"acme","v":0}
      """
    And endpoint request "a-1" is posted on node "node-1" host "http-{{test_id}}-dead-local.example.com" path "/in-ack"
      """
      {"k":"a-1","branch":"beta","v":0}
      """
    And http payload is accepted within "30s" by node "node-1" with host "http-{{test_id}}-dead-local.example.com" path "/in"
      """
      {"k":"u-2","branch":"beta","v":0}
      """
    And endpoint request "a-2" is posted on node "node-1" host "http-{{test_id}}-dead-local.example.com" path "/in-ack"
      """
      {"k":"a-2","branch":"acme","v":0}
      """
    Then node "node-1" observability metric "nervix_messages_total" with labels eventually equals 4
      """
      target_kind="RELAY"
      target="incoming"
      direction="received"
      relay="incoming"
      """
    And node "node-1" observability metric "nervix_messages_total" with labels eventually equals 4
      """
      target_kind="JUNCTION"
      target="a_first"
      direction="received"
      relay="incoming"
      """
    When entity swaps in domain "{{domain}}" on node "node-1" stop failing
    And runtime installation on node "node-1" is released
    Then within "25s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"branch":"acme"} | "k":"u-1"
      key={"branch":"beta"} | "k":"a-1"
      key={"branch":"beta"} | "k":"u-2"
      key={"branch":"acme"} | "k":"a-2"
      """
    And the relay subscription does not receive a payload within "2s"
    And endpoint request "a-1" answers HTTP 200 with "completed" cause "none"
    And endpoint request "a-2" answers HTTP 200 with "completed" cause "none"
    And within "60s" these Plexus commands complete on node "node-2"
      """
      ALTER JUNCTION a_first SET ATTACHED;
      """
    When these Plexus commands are executed on node "node-1"
      """
      CREATE SUBSCRIPTION observed_later TO result;
      """
    And http payload is accepted within "30s" by node "node-1" with host "http-{{test_id}}-dead-local.example.com" path "/in"
      """
      {"k":"u-3","branch":"acme","v":0}
      """
    And http payload is accepted within "30s" by node "node-1" with host "http-{{test_id}}-dead-local.example.com" path "/in"
      """
      {"k":"u-4","branch":"beta","v":0}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"branch":"acme"} | "k":"u-3"
      key={"branch":"beta"} | "k":"u-4"
      """
    And the relay subscription does not receive a payload within "2s"
    And within "60s" these Plexus commands complete on node "node-2"
      """
      STOP;
      """

  Scenario Outline: A staying junction waiting for a dead relay owner unblocks when a swap replaces the relay's owner onto <new_owner>
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    When leadership is transferred to node "node-2"
    And these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA rec ( k STRING, branch STRING, v I64 );
      CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( k string, branch string, v integer );
      CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
      CREATE SCHEMA branch_key ( branch STRING );
      CREATE PARAMETRIZER by_branch SCHEMA branch_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA rec PARAMETRIZED BY by_branch CAPACITY 64;
      CREATE RELAY between SCHEMA rec PARAMETRIZED BY by_branch CAPACITY 1;
      CREATE RELAY outgoing SCHEMA rec PARAMETRIZED BY by_branch CAPACITY 64;
      CREATE RELAY side SCHEMA rec PARAMETRIZED BY by_branch CAPACITY 64;
      CREATE RELAY result SCHEMA rec PARAMETRIZED BY by_branch CAPACITY 64;
      CREATE PLACEMENT prefer_outgoing FOR outgoing PREFER NODES WHERE node.name = '<new_owner>';
      CREATE VHOST edge http-{{test_id}}-staying.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/in';
      CREATE HTTP ENDPOINT ack_ingress ON edge PATH '/in-ack';
      CREATE HTTP ENDPOINT INGESTOR source FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING rec_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_branch SET branch = message.branch FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR ack_source FROM ack_ingress MODE ACK MAX 8 ACK TIMEOUT 5m
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING rec_codec
        TO incoming INHERIT ALL PARAMETRIZED BY by_branch SET branch = message.branch FLUSH IMMEDIATE;
      CREATE JUNCTION first FROM incoming PARAMETRIZED BY by_branch TO between INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION second FROM between ATTACHED PARAMETRIZED BY by_branch TO outgoing INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION bystander FROM between DETACHED PARAMETRIZED BY by_branch TO side INHERIT ALL FLUSH IMMEDIATE;
      CREATE JUNCTION z_later FROM outgoing PARAMETRIZED BY by_branch TO result INHERIT ALL FLUSH IMMEDIATE;
      START;
      RELOCATE JUNCTION first, JUNCTION second, RELAY incoming, RELAY between ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE JUNCTION z_later, RELAY result ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE JUNCTION bystander, RELAY outgoing, RELAY side ONTO NODE node-3 IGNORE PREFERENCES;
      """
    Then node "node-2" eventually reports status containing "kind=relay name=outgoing owner=node-3"
    And node "node-2" eventually reports status containing "name=bystander owner=node-3"
    And node "node-2" eventually reports status containing "name=second owner=node-1"
    And node "node-2" eventually reports status containing "kind=relay name=between owner=node-1"
    When these Plexus commands are executed on node "node-2"
      """
      CREATE SUBSCRIPTION observed TO result;
      """
    When runtime installation on node "node-1" is paused
    And node "node-3" is stopped
    Then within "60s" node "node-2" reports no scheduled work on "node-3"
    And node "node-2" eventually reports status containing "kind=relay name=outgoing owner=<new_owner>"
    And node "node-1" reaches its runtime installation pause
    # Send 6 individual batches per branch to saturate second's waiting deliveries and fill between.
    When http payload is accepted within "30s" by node "node-1" with host "http-{{test_id}}-staying.example.com" path "/in"
      """
      {"k":"u-1","branch":"acme","v":1}
      """
    And endpoint request "a-1" is posted on node "node-1" host "http-{{test_id}}-staying.example.com" path "/in-ack"
      """
      {"k":"a-1","branch":"beta","v":2}
      """
    And http payload is accepted within "30s" by node "node-1" with host "http-{{test_id}}-staying.example.com" path "/in"
      """
      {"k":"u-2","branch":"acme","v":3}
      """
    And endpoint request "a-2" is posted on node "node-1" host "http-{{test_id}}-staying.example.com" path "/in-ack"
      """
      {"k":"a-2","branch":"beta","v":4}
      """
    And http payload is accepted within "30s" by node "node-1" with host "http-{{test_id}}-staying.example.com" path "/in"
      """
      {"k":"u-3","branch":"acme","v":5}
      """
    And http payload is accepted within "30s" by node "node-1" with host "http-{{test_id}}-staying.example.com" path "/in"
      """
      {"k":"u-4","branch":"beta","v":6}
      """
    And http payload is accepted within "30s" by node "node-1" with host "http-{{test_id}}-staying.example.com" path "/in"
      """
      {"k":"u-5","branch":"acme","v":7}
      """
    And http payload is accepted within "30s" by node "node-1" with host "http-{{test_id}}-staying.example.com" path "/in"
      """
      {"k":"u-6","branch":"beta","v":8}
      """
    And http payload is accepted within "30s" by node "node-1" with host "http-{{test_id}}-staying.example.com" path "/in"
      """
      {"k":"u-7","branch":"acme","v":9}
      """
    And http payload is accepted within "30s" by node "node-1" with host "http-{{test_id}}-staying.example.com" path "/in"
      """
      {"k":"u-8","branch":"beta","v":10}
      """
    And http payload is accepted within "30s" by node "node-1" with host "http-{{test_id}}-staying.example.com" path "/in"
      """
      {"k":"u-9","branch":"acme","v":11}
      """
    And http payload is accepted within "30s" by node "node-1" with host "http-{{test_id}}-staying.example.com" path "/in"
      """
      {"k":"u-10","branch":"beta","v":12}
      """
    Then node "node-1" observability metric "nervix_messages_total" with labels eventually equals 12
      """
      target_kind="RELAY"
      target="incoming"
      direction="received"
      relay="incoming"
      """
    And node "node-1" observability metric "nervix_batches_total" with labels eventually reaches at least 2
      """
      target_kind="JUNCTION"
      target="second"
      direction="received"
      relay="between"
      """
    When runtime installation on node "node-1" is released
    Then within "25s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"branch":"acme"} | "k":"u-1"
      key={"branch":"beta"} | "k":"a-1"
      key={"branch":"acme"} | "k":"u-2"
      key={"branch":"beta"} | "k":"a-2"
      key={"branch":"acme"} | "k":"u-3"
      key={"branch":"beta"} | "k":"u-4"
      key={"branch":"acme"} | "k":"u-5"
      key={"branch":"beta"} | "k":"u-6"
      key={"branch":"acme"} | "k":"u-7"
      key={"branch":"beta"} | "k":"u-8"
      key={"branch":"acme"} | "k":"u-9"
      key={"branch":"beta"} | "k":"u-10"
      """
    And the relay subscription does not receive a payload within "2s"
    And endpoint request "a-1" answers HTTP 200 with "completed" cause "none"
    And endpoint request "a-2" answers HTTP 200 with "completed" cause "none"
    And within "60s" these Plexus commands complete on node "node-2"
      """
      ALTER JUNCTION first SET DETACHED;
      STOP;
      """

    Examples:
      | new_owner |
      | node-1    |
      | node-2    |
