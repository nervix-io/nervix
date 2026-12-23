@stop_acknowledgements
Feature: A STOP and the acknowledgements on their way back to a source
  A record that crossed nodes is acknowledged on the node that delivered it, and that acknowledgement
  then travels back, node by node, to the node whose source waits for it. By then the domain holds
  nothing of the record any more, but it still owes its source the acknowledgement. A STOP waits until
  the source has it: Kafka then has the position of every delivered record, so START delivers none of
  them again, and the sender of a request hears that its record was delivered.

  # The sources run on one node, the relay on another and the emitter on a third, so an acknowledgement
  # makes two trips. The scenario holds it at the four places where a stop could overlook it: before
  # each of the two nodes sends it, and before each of the two nodes that received it applies it.
  Scenario: A STOP waits for acknowledgements wherever they are on their way back, so nothing delivered is delivered twice
    Given Kafka is running
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And Kafka topic "stop_acks_in_{{test_id}}" exists with 1 partitions
    And Kafka topic "stop_acks_out_{{test_id}}" is observed
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( id STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( id string );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY outgoing SCHEMA event UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR stored
        FROM kafka_main TOPIC 'stop_acks_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'stop_acks_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO outgoing INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE VHOST edge stop-acks-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT posted ON edge PATH '/posted';
      CREATE HTTP ENDPOINT INGESTOR posted_intake FROM posted
        MODE ACK MAX 8 ACK TIMEOUT 5m
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING event_codec
        TO outgoing INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER published FROM outgoing
        ATTACHED
        TO kafka_main TOPIC 'stop_acks_out_{{test_id}}'
          MODE ACK PARALLEL MAX 2 ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
          ENCODE USING event_codec
        INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And these Plexus commands are executed on the leader node
      """
      RELOCATE INGESTOR stored ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY outgoing ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE EMITTER published ONTO NODE node-3 IGNORE PREFERENCES;
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=ingestor name=stored unit=instance:0 owner=node-1
      """
    And the last command output contains
      """
      - domain={{domain}} kind=relay name=outgoing owner=node-2
      """
    And the last command output contains
      """
      - domain={{domain}} kind=emitter name=published owner=node-3
      """
    Given every record acknowledgement node "node-3" returns to node "node-2" is held before it is sent
    And every record acknowledgement node "node-3" returns to node "node-2" is held before it is applied
    And every record acknowledgement node "node-2" returns to node "node-1" is held before it is sent
    And every record acknowledgement node "node-2" returns to node "node-1" is held before it is applied
    When Kafka message is published to topic "stop_acks_in_{{test_id}}"
      """
      {"id":"stored"}
      """
    And endpoint request "posted" is posted on node "node-1" host "stop-acks-{{test_id}}.example.com" path "/posted"
      """
      {"id":"posted"}
      """
    Then within "30s" the observed broker receives exactly these payloads
      """
      {"id":"stored"}
      {"id":"posted"}
      """
    And a record acknowledgement node "node-3" returns to node "node-2" waits before it is sent
    # Both records are delivered and no node holds anything of them any more.
    When these Plexus commands begin executing in the background
      """
      STOP;
      """
    Then the background Plexus execution is still running after "2s"
    And within "30s" DESCRIBE DOMAIN on the leader node contains
      """
      node-3: acknowledgements still on their way to their source (2)
      """
    When every record acknowledgement node "node-3" returns to node "node-2" is released to be sent
    Then a record acknowledgement node "node-3" returns to node "node-2" waits before it is applied
    And the background Plexus execution is still running after "2s"
    # They are in the node's queue now, where no node counts them. The stop has found nothing in
    # motion anywhere and asked its last question, which this node answers only once it applied them.
    And within "30s" DESCRIBE DOMAIN on the leader node contains
      """
      stop waits for: the round that confirms nothing is still moving
      """
    When every record acknowledgement node "node-3" returns to node "node-2" is released to be applied
    Then a record acknowledgement node "node-2" returns to node "node-1" waits before it is sent
    And the background Plexus execution is still running after "2s"
    And within "30s" DESCRIBE DOMAIN on the leader node contains
      """
      node-2: acknowledgements still on their way to their source (2)
      """
    When every record acknowledgement node "node-2" returns to node "node-1" is released to be sent
    Then a record acknowledgement node "node-2" returns to node "node-1" waits before it is applied
    And the background Plexus execution is still running after "2s"
    And within "30s" DESCRIBE DOMAIN on the leader node contains
      """
      stop waits for: the round that confirms nothing is still moving
      """
    And endpoint request "posted" has not answered within "100ms"
    When every record acknowledgement node "node-2" returns to node "node-1" is released to be applied
    Then the background Plexus execution succeeds
    And the last command output contains
      """
      every message in motion finished
      """
    And endpoint request "posted" answers HTTP 200 with "completed" cause "none"
    And within "10s" Kafka consumer group "stop_acks_group_{{test_id}}" next offset for topic "stop_acks_in_{{test_id}}" partition 0 is "at least 1"
    When these Plexus commands are executed on the leader node
      """
      START;
      """
    Then Kafka consumer group "stop_acks_group_{{test_id}}" eventually has 1 consumers
    And the observed broker does not receive a payload within "3s"
