Feature: A RabbitMQ emitter can choose what to do when a write loses its broker answer

  @rabbitmq_lost_in_flight @slots_8
  Scenario Outline: RabbitMQ <entity> NO ACK applies <action> to messages written before the connection broke
    Given RabbitMQ is running
    And a stallable RabbitMQ endpoint is configured
    And RabbitMQ exchange "written_{{test_id}}" of type direct exists
    And RabbitMQ queue "written_{{test_id}}" is bound to exchange "written_{{test_id}}" with routing key "written"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And a repeated text placeholder "bulk_message" of 900000 bytes is prepared
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event (branch STRING, record STRING, message STRING);
      CREATE SCHEMA event_branch (branch STRING);
      CREATE SCHEMA received_event (branch STRING, record STRING);
      CREATE SCHEMA failed_event (record STRING, error_code STRING, operation STRING);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (branch string, record string, message string);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE JAQ JSON CODEC intake_codec TO SCHEMA event WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE PARAMETRIZER by_branch SCHEMA event_branch TTL 5m MAX BRANCHES 2 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_branch;
      CREATE RELAY failed_events SCHEMA failed_event PARAMETRIZED BY by_branch;
      CREATE RELAY received_events SCHEMA received_event UNPARAMETRIZED;
      CREATE VHOST edge rabbitmq-lost-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT events_endpoint ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR http_events
        FROM events_endpoint MODE ACK MAX 8 ACK TIMEOUT 120s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING intake_codec
        TO events INHERIT ALL PARAMETRIZED BY by_branch SET branch = message.branch
        FLUSH IMMEDIATE;
      CREATE RABBITMQ CLIENT cut_broker CONFIG { 'addr' = '{{rabbitmq_stallable_addr}}' };
      CREATE RABBITMQ CLIENT direct_broker CONFIG { 'addr' = '{{rabbitmq_addr}}' }
        INGESTOR { 'max_message_size' = 1048576 };
      CREATE RABBITMQ <entity> EMITTER rabbit_out FROM events WHERE input.branch = 'alpha' ATTACHED
        TO cut_broker <destination>
        MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 1s ON LOST IN FLIGHT <action>
        ENCODE USING event_codec INHERIT ALL FLUSH EACH 100ms MAX BATCH SIZE 2MiB
        ON ANY ERROR SEND TO failed_events
          SET record = input.record, error_code = error.class, operation = error.operation;
      CREATE RABBITMQ <entity> EMITTER rabbit_control FROM events WHERE input.branch = 'beta' ATTACHED
        TO direct_broker <destination>
        MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 1s ON LOST IN FLIGHT RESEND
        ENCODE USING event_codec INHERIT ALL FLUSH IMMEDIATE;
      CREATE RABBITMQ QUEUE INGESTOR rabbit_in
        FROM direct_broker QUEUE 'written_{{test_id}}' MODE NO ACK
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO received_events SET branch = message.branch, record = message.record UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION received_subscription TO received_events;
      CREATE SUBSCRIPTION failed_subscription TO failed_events;
      START;
      """
    Then RabbitMQ queue "written_{{test_id}}" eventually has one automatic consumer with prefetch 0
    And within "30s" DESCRIBE EMITTER "rabbit_out" on the leader node contains
      """
      destination:
      """
    And the last command output owner is saved as placeholder "forward_owner"
    And node "{{forward_owner}}" observability metric "nervix_emitter_opens_total" with labels eventually reaches at least 1
      """
      emitter="rabbit_out"
      outcome="succeeded"
      """
    # The cut connection is already open and writes only alpha's records. Forward far more than
    # the first small publish and the channel's control frames, but less than the 900000-byte bulk
    # body. The broker receives the first publish before the cut and cannot receive the full bulk
    # publish. Its side of the connection stays open, because RabbitMQ drops a publish it has read
    # but not handled yet when the connection ends. Beta's records check that the same interleaved
    # intake completes on the direct path.
    Given the stallable endpoint "rabbitmq" cuts its client off after forwarding 262144 bytes and leaves its dependency connected
    When endpoint request "records" is posted on node "node-1" host "rabbitmq-lost-{{test_id}}.example.com" path "/events"
      """
      [{"branch":"alpha","record":"alpha-first","message":"first"},
       {"branch":"beta","record":"beta-first","message":"first"},
       {"branch":"alpha","record":"alpha-bulk","message":"{{bulk_message}}"},
       {"branch":"beta","record":"beta-bulk","message":"{{bulk_message}}"}]
      """
    Then the stallable endpoint "rabbitmq" eventually cuts a connection
    And endpoint request "records" answers HTTP 200 with "completed" cause "none"
    When endpoint request "later_records" is posted on node "node-1" host "rabbitmq-lost-{{test_id}}.example.com" path "/events"
      """
      [{"branch":"alpha","record":"alpha-last","message":"last"},
       {"branch":"beta","record":"beta-last","message":"last"}]
      """
    Then endpoint request "later_records" answers HTTP 200 with "completed" cause "none"
    And within "120s" the branches "alpha" and "beta" settle in the subscriptions, one cut and the other not, as
      | subscription          | branch | first       | bulk       | last | carries |
      | received_subscription | cut    | <cut_first> | <cut_bulk> | 1    | -       |
      | received_subscription | other  | 1           | 1          | 1    | -       |
      | failed_subscription   | cut    | <failed>    | <failed>   | 0    | <error> |
      | failed_subscription   | other  | 0           | 0          | 0    | -       |
    And within "30s" DESCRIBE EMITTER "rabbit_out" on the leader node contains
      """
      action=<label> messages=2 at=
      """
    And the last command output owner is saved as placeholder "forward_owner"
    And node "{{forward_owner}}" observability metric "nervix_emitter_records_lost_in_flight_total" with labels eventually equals 2
      """
      emitter="rabbit_out"
      action="<label>"
      """

    Examples:
      | cluster_size | entity   | destination                                          | action           | label            | cut_first | cut_bulk | failed | error                                            |
      | 1            | QUEUE    | QUEUE 'written_{{test_id}}'                          | RESEND           | resend           | 2         | 1        | 0      | -                                                |
      | 1            | EXCHANGE | EXCHANGE 'written_{{test_id}}' ROUTING KEY 'written' | RESEND           | resend           | 2         | 1        | 0      | -                                                |
      | 3            | QUEUE    | QUEUE 'written_{{test_id}}'                          | RESEND           | resend           | 2         | 1        | 0      | -                                                |
      | 3            | EXCHANGE | EXCHANGE 'written_{{test_id}}' ROUTING KEY 'written' | RESEND           | resend           | 2         | 1        | 0      | -                                                |
      | 1            | QUEUE    | QUEUE 'written_{{test_id}}'                          | ASSUME DELIVERED | assume_delivered | 1         | 0        | 0      | -                                                |
      | 1            | EXCHANGE | EXCHANGE 'written_{{test_id}}' ROUTING KEY 'written' | ASSUME DELIVERED | assume_delivered | 1         | 0        | 0      | -                                                |
      | 3            | QUEUE    | QUEUE 'written_{{test_id}}'                          | ASSUME DELIVERED | assume_delivered | 1         | 0        | 0      | -                                                |
      | 3            | EXCHANGE | EXCHANGE 'written_{{test_id}}' ROUTING KEY 'written' | ASSUME DELIVERED | assume_delivered | 1         | 0        | 0      | -                                                |
      | 1            | QUEUE    | QUEUE 'written_{{test_id}}'                          | FAIL             | fail             | 1         | 0        | 1      | "error_code":"unavailable" "operation":"publish" |
      | 1            | EXCHANGE | EXCHANGE 'written_{{test_id}}' ROUTING KEY 'written' | FAIL             | fail             | 1         | 0        | 1      | "error_code":"unavailable" "operation":"publish" |
      | 3            | QUEUE    | QUEUE 'written_{{test_id}}'                          | FAIL             | fail             | 1         | 0        | 1      | "error_code":"unavailable" "operation":"publish" |
      | 3            | EXCHANGE | EXCHANGE 'written_{{test_id}}' ROUTING KEY 'written' | FAIL             | fail             | 1         | 0        | 1      | "error_code":"unavailable" "operation":"publish" |

  @rabbitmq_lost_in_flight
  Scenario Outline: RabbitMQ <entity> requires a lost transfer action only in NO ACK mode
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event (id STRING);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (id string);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE RABBITMQ CLIENT broker CONFIG { 'addr' = 'amqp://guest:guest@127.0.0.1:5672/%2f' };
      """
    When these Plexus commands fail
      """
      CREATE RABBITMQ <entity> EMITTER outgoing FROM events TO broker <destination>
        MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 1s
        ENCODE USING event_codec INHERIT ALL FLUSH IMMEDIATE;
      """
    Then the last command error contains
      """
      they must write ON LOST IN FLIGHT RESEND, ASSUME DELIVERED or FAIL
      """
    When these Plexus commands fail
      """
      CREATE RABBITMQ <entity> EMITTER outgoing FROM events TO broker <destination>
        MODE ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 100ms MAX 1s
        ON LOST IN FLIGHT RESEND
        ENCODE USING event_codec INHERIT ALL FLUSH IMMEDIATE;
      """
    Then the last command error contains
      """
      RABBITMQ <entity> emitters in MODE ACK take no ON LOST IN FLIGHT
      """
    When these Plexus commands are executed
      """
      CREATE RABBITMQ <entity> EMITTER outgoing FROM events TO broker <destination>
        MODE ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 100ms MAX 1s
        ENCODE USING event_codec INHERIT ALL FLUSH IMMEDIATE;
      """
    And these Plexus commands fail
      """
      ALTER RABBITMQ <entity> EMITTER outgoing SET MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 1s;
      """
    Then the last command error contains
      """
      they must write ON LOST IN FLIGHT RESEND, ASSUME DELIVERED or FAIL
      """
    When these Plexus commands are executed
      """
      ALTER RABBITMQ <entity> EMITTER outgoing
        SET MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 1s, SET ON LOST IN FLIGHT ASSUME DELIVERED;
      SHOW CREATE EMITTER outgoing;
      """
    Then the last command output contains
      """
      MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 1s ON LOST IN FLIGHT ASSUME DELIVERED
      """
    When these Plexus commands fail
      """
      ALTER RABBITMQ <entity> EMITTER outgoing
        SET MODE ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 100ms MAX 1s,
        SET ON LOST IN FLIGHT FAIL;
      """
    Then the last command error contains
      """
      RABBITMQ <entity> emitters in MODE ACK take no ON LOST IN FLIGHT
      """
    When these Plexus commands are executed
      """
      ALTER RABBITMQ <entity> EMITTER outgoing
        SET MODE ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 100ms MAX 1s;
      SHOW CREATE EMITTER outgoing;
      """
    Then the last command output contains
      """
      MODE ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 100ms MAX 1s
      """

    Examples:
      | cluster_size | entity   | destination                          |
      | 1            | QUEUE    | QUEUE 'orders'                       |
      | 3            | QUEUE    | QUEUE 'orders'                       |
      | 1            | EXCHANGE | EXCHANGE 'orders' ROUTING KEY 'sale' |
      | 3            | EXCHANGE | EXCHANGE 'orders' ROUTING KEY 'sale' |
