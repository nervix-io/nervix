@teardown_with_unfinished_records
Feature: A processor that still has records to take ends with its server
  Before a processor takes a record from its input relay, it has to know the record's branch. A
  server that takes a domain down removes the domain's plan first and ends the processors after
  that, so a processor whose input relay still holds records for it can then ask nobody about a
  branch. It ends all the same: it runs the records whose branches its server knows and refuses the
  others. The source sends again whatever did not reach its destination.

  # Each reader instance holds one message until it is acknowledged, so every record reaches the
  # junction as a batch of its own. The branch of acme holds its first record, one more waits in
  # front of the branch, and the junction holds the third in its hands until that one has moved on.
  # The fourth and the first record of globex are still in the relay the junction reads.
  #
  # The scenario's nodes stop without a drain, as a server does when its save did not finish. The
  # hold keeps the teardown between removing the domain's plan and ending its processors while acme
  # goes on, so the junction takes the rest of its input with the plan already gone.
  #
  # The relay behind the junction ends in the same teardown and can refuse a record the junction
  # still runs. Such a record is sent again, and one that got through can arrive twice. A junction
  # remembers no record, so the scenario asks that each record arrives at least once.
  @teardown_with_unfinished_records_server_stop
  Scenario Outline: A server that stops without a drain ends the junction that still has records to take, and every record arrives after its restart on <cluster_size> nodes
    Given RabbitMQ is running
    And shutdown timeout is configured as "60s"
    And the production sticky scheduler is configured
    And runtime replication is configured with replica count 0 and snapshot interval "1h"
    And a <cluster_size> node nervix cluster is started
    And RabbitMQ queue "readings_{{test_id}}" exists
    And RabbitMQ queue "passed_{{test_id}}" exists
    And RabbitMQ queue "passed_{{test_id}}" is observed
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      <cordon>
      CREATE SCHEMA reading ( tenant STRING, id STRING );
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT ( tenant string, id string );
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE RELAY passed_readings SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE RABBITMQ CLIENT broker CONFIG { 'addr' = '{{rabbitmq_addr}}' }
        INGESTOR { 'max_message_size' = 1048576 };
      CREATE RABBITMQ QUEUE INGESTOR reader
        FROM broker QUEUE 'readings_{{test_id}}' INSTANCES 5
        MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING reading_codec
        TO readings INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE JUNCTION pass_on
        FROM readings
        PARAMETRIZED BY by_tenant
        TO passed_readings INHERIT ALL FLUSH IMMEDIATE;
      CREATE RABBITMQ QUEUE EMITTER writer FROM passed_readings ATTACHED
        TO broker QUEUE 'passed_{{test_id}}'
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
        ENCODE USING reading_codec PERSISTENT INHERIT ALL FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION arriving TO readings;
      START;
      """
    Then RabbitMQ queue "readings_{{test_id}}" eventually has 5 consumers
    Given processor "junction" "pass_on" pauses around its accepted input's first poll
    When RabbitMQ message is published to queue "readings_{{test_id}}"
      """
      {"tenant":"acme","id":"a1"}
      """
    Then processor "junction" "pass_on" has accepted its paused input
    And within "30s" the relay subscription receives a payload
      """
      "id":"a1"
      """
    When RabbitMQ message is published to queue "readings_{{test_id}}"
      """
      {"tenant":"acme","id":"a2"}
      """
    Then within "30s" the relay subscription receives a payload
      """
      "id":"a2"
      """
    When RabbitMQ message is published to queue "readings_{{test_id}}"
      """
      {"tenant":"acme","id":"a3"}
      """
    Then within "30s" the relay subscription receives a payload
      """
      "id":"a3"
      """
    When RabbitMQ message is published to queue "readings_{{test_id}}"
      """
      {"tenant":"acme","id":"a4"}
      """
    Then within "30s" the relay subscription receives a payload
      """
      "id":"a4"
      """
    When RabbitMQ message is published to queue "readings_{{test_id}}"
      """
      {"tenant":"globex","id":"g1"}
      """
    Then within "30s" the relay subscription receives a payload
      """
      "id":"g1"
      """
    When the teardown of domain "{{domain}}" on node "node-1" holds
    And node "node-1" begins stopping
    Then the teardown of domain "{{domain}}" on node "node-1" reaches its hold
    When processor "junction" "pass_on" first polls its paused input
    And processor "junction" "pass_on" resumes its paused input
    And the teardown of domain "{{domain}}" on node "node-1" leaves its hold
    And node "node-1" is stopped while timing shutdown
    Then the last cluster operation completes within "20s"
    When node "node-1" is started
    Then within "90s" the observed broker receives payloads
      """
      "id":"a1"
      "id":"a2"
      "id":"a3"
      "id":"a4"
      "id":"g1"
      """
    And RabbitMQ queue "readings_{{test_id}}" eventually has 0 outstanding deliveries in total

    Examples:
      | cluster_size | cordon                                  |
      | 1            |                                         |
      | 3            | CORDON NODE node-2; CORDON NODE node-3; |
