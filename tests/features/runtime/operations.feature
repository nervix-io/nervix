@operations
Feature: An operator ends a waiting operation by its id, from any session
  A domain STOP waits without a time limit. Each waiting request has an id: the execution reference
  its statement was sent under. SHOW OPERATIONS, the domain's description and the cluster status list
  it with what it waits for and since when. CANCEL '<id>' calls one request off, and ENFORCE '<id>'
  forces its operation through, from any session.

  @operations_cancel
  Scenario Outline: CANCEL by id from another session calls a waiting STOP off and the domain runs on with nothing cut on <cluster_size> nodes
    Given Kafka is running
    And HTTP receiver "held" is running
    And HTTP receiver "held" answers unscripted requests with "hold response until released"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "operation_cancel_{{test_id}}" exists with 1 partitions
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, id STRING );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE JAQ JSON CODEC sent_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON EMITTING '.';
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY outgoing SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR ingestor
        FROM kafka_main TOPIC 'operation_cancel_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'operation_cancel_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING ingest_codec
        TO outgoing INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP CLIENT held_api CONFIG {
        'endpoint' = '{{http_receiver.held}}', 'timeout_ms' = 600000
      };
      CREATE HTTP REQUEST EMITTER published FROM outgoing
        ATTACHED
        TO held_api METHOD 'POST' PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING sent_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    Then Kafka consumer group "operation_cancel_group_{{test_id}}" eventually has 1 consumers
    When Kafka message is published to topic "operation_cancel_{{test_id}}"
      """
      [{"tenant":"acme","id":"1"},{"tenant":"globex","id":"2"}]
      """
    Then HTTP receiver "held" eventually receives at least 1 request
    When these Plexus commands begin executing in the background as "stop"
      """
      STOP;
      """
    Then the only waiting operation id is eventually saved as placeholder "operation"
    And background Plexus execution "stop" is still running after "2s"
    When these Plexus commands are executed on the leader node
      """
      SHOW OPERATIONS;
      """
    Then the last command output contains
      """
      operation id={{operation}} kind=stop domain={{domain}} since=
      """
    And the last command output contains
      """
      waits_for=a publish on the wire
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      '{{operation}}' since
      """
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE DOMAIN;
      """
    Then the last command output contains
      """
      stop requests: '{{operation}}' since
      """
    And the current leader node is saved as placeholder "leader"
    And node "{{leader}}" observability metric "nervix_waiting_operations" with labels eventually equals 1
      """
      domain="{{domain}}"
      kind="stop"
      """
    # Another change is refused, and the refusal names what to call off or force through.
    When these Plexus commands fail with "is stopping"
      """
      CREATE RELAY late SCHEMA event UNPARAMETRIZED;
      """
    Then the last command error contains
      """
      CANCEL '{{operation}}'
      """
    And the last command error contains
      """
      ENFORCE '{{operation}}'
      """
    When these Plexus commands are executed on the leader node
      """
      CANCEL '{{operation}}';
      """
    Then the last command output contains
      """
      the stop of domain '{{domain}}' is called off and the domain runs on
      """
    And within "30s" background Plexus execution "stop" fails with "was cancelled by the CANCEL requested as"
    And the last command error contains
      """
      published
      """
    And the last command error does not contain
      """
      cut
      """
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE DOMAIN;
      """
    Then the last command output contains
      """
      status: running
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW OPERATIONS;
      """
    Then the last command output contains
      """
      no operation waits
      """
    And node "{{leader}}" observability metric "nervix_waiting_operations" with labels is eventually absent
      """
      domain="{{domain}}"
      kind="stop"
      """
    # Nothing was cut and no source heard a negative answer: the held records are delivered once,
    # and intake resumed with the domain.
    When HTTP receiver "held" releases its held responses with "respond 204"
    Then within "30s" Kafka consumer group "operation_cancel_group_{{test_id}}" next offset for topic "operation_cancel_{{test_id}}" partition 0 is "at least 1"
    When Kafka message is published to topic "operation_cancel_{{test_id}}"
      """
      [{"tenant":"acme","id":"3"}]
      """
    Then HTTP receiver "held" eventually captures one request that is
      """
      POST /events

      {"tenant": "acme", "id": "3"}
      """
    And HTTP receiver "held" captured one request that is
      """
      POST /events

      {"tenant": "acme", "id": "1"}
      """
    And HTTP receiver "held" captured one request that is
      """
      POST /events

      {"tenant": "globex", "id": "2"}
      """
    And HTTP receiver "held" has captured exactly 3 requests

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @operations_enforce
  Scenario Outline: ENFORCE by id from another session ends a waiting STOP at once, lists what it cut, and the source delivers it again on <cluster_size> nodes
    Given Kafka is running
    And HTTP receiver "held" is running
    And HTTP receiver "held" answers unscripted requests with "hold response until released"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "operation_enforce_{{test_id}}" exists with 1 partitions
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, id STRING );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY outgoing SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR ingestor
        FROM kafka_main TOPIC 'operation_enforce_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'operation_enforce_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING ingest_codec
        TO outgoing INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP CLIENT held_api CONFIG {
        'endpoint' = '{{http_receiver.held}}', 'timeout_ms' = 600000
      };
      CREATE HTTP REQUEST EMITTER published FROM outgoing
        ATTACHED
        TO held_api METHOD 'POST' PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s WITHOUT BODY
        FLUSH IMMEDIATE;
      START;
      """
    Then Kafka consumer group "operation_enforce_group_{{test_id}}" eventually has 1 consumers
    When Kafka message is published to topic "operation_enforce_{{test_id}}"
      """
      [{"tenant":"acme","id":"1"},{"tenant":"globex","id":"2"}]
      """
    Then HTTP receiver "held" eventually receives at least 1 request
    When these Plexus commands begin executing in the background as "stop"
      """
      STOP;
      """
    Then the only waiting operation id is eventually saved as placeholder "operation"
    When these Plexus commands begin executing in the background as "joined"
      """
      STOP;
      """
    Then background Plexus execution "joined" is still running after "2s"
    When these Plexus commands are executed on the leader node
      """
      ENFORCE '{{operation}}';
      """
    Then the last command output contains
      """
      enforced STOP '{{operation}}': stopped domain '{{domain}}': request '{{operation}}' enforced the stop
      """
    And the last command output contains
      """
      cut by enforcement:
      """
    And the last command output contains
      """
      published
      """
    # One ending resolves every request of the stop, and each answer lists the same cut.
    And within "60s" background Plexus execution "stop" reaches a successful outcome
    And the last command output contains
      """
      this request '{{operation}}' enforced the stop
      """
    And within "60s" background Plexus execution "joined" reaches a successful outcome
    And the last command output contains
      """
      request '{{operation}}' enforced the stop
      """
    And HTTP receiver "held" eventually sees the client abandon at least 1 unfinished response
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE DOMAIN;
      """
    Then the last command output contains
      """
      status: stopped
      """
    # The operation ended, so its id no longer names one that waits.
    When these Plexus commands fail with "is not waiting"
      """
      CANCEL '{{operation}}';
      """
    Then the last command error contains
      """
      command '{{operation}}' has finished
      """
    And within "2s" Kafka consumer group "operation_enforce_group_{{test_id}}" next offset for topic "operation_enforce_{{test_id}}" partition 0 is "below 1"
    When HTTP receiver "held" releases its held responses with "respond 204"
    And these Plexus commands are executed on the leader node
      """
      START;
      """
    Then HTTP receiver "held" eventually receives at least 3 requests
    And within "30s" Kafka consumer group "operation_enforce_group_{{test_id}}" next offset for topic "operation_enforce_{{test_id}}" partition 0 is "at least 1"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @operations_cancel_one_request
  Scenario Outline: CANCEL by id withdraws only its own request while another STOP still waits on <cluster_size> nodes
    Given Kafka is running
    And HTTP receiver "held" is running
    And HTTP receiver "held" answers unscripted requests with "hold response until released"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "operation_withdraw_{{test_id}}" exists with 1 partitions
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, id STRING );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY outgoing SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR ingestor
        FROM kafka_main TOPIC 'operation_withdraw_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'operation_withdraw_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING ingest_codec
        TO outgoing INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP CLIENT held_api CONFIG {
        'endpoint' = '{{http_receiver.held}}', 'timeout_ms' = 600000
      };
      CREATE HTTP REQUEST EMITTER published FROM outgoing
        ATTACHED
        TO held_api METHOD 'POST' PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s WITHOUT BODY
        FLUSH IMMEDIATE;
      START;
      """
    Then Kafka consumer group "operation_withdraw_group_{{test_id}}" eventually has 1 consumers
    When Kafka message is published to topic "operation_withdraw_{{test_id}}"
      """
      [{"tenant":"acme","id":"1"},{"tenant":"globex","id":"2"}]
      """
    Then HTTP receiver "held" eventually receives at least 1 request
    When these Plexus commands begin executing in the background as "first"
      """
      STOP;
      """
    Then the only waiting operation id is eventually saved as placeholder "first_operation"
    When these Plexus commands begin executing in the background as "second"
      """
      STOP;
      """
    Then background Plexus execution "second" is still running after "2s"
    When these Plexus commands are executed on the leader node
      """
      CANCEL '{{first_operation}}';
      """
    Then the last command output contains
      """
      domain '{{domain}}' keeps stopping for request '
      """
    And within "30s" background Plexus execution "first" fails with "was cancelled by the CANCEL requested as"
    And background Plexus execution "second" is still running after "2s"
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE DOMAIN;
      """
    Then the last command output contains
      """
      status: stopping
      """
    When HTTP receiver "held" releases its held responses with "respond 204"
    Then within "60s" background Plexus execution "second" reaches a successful outcome
    And the last command output contains
      """
      stopped domain '{{domain}}': every message in motion finished
      """
    And HTTP receiver "held" has captured exactly 2 requests

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @operations_refused
  Scenario Outline: A command for an id that does not wait is refused on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW OPERATIONS;
      """
    Then the last command output contains
      """
      no operation waits
      """
    When these Plexus commands fail with "is not waiting"
      """
      CANCEL 'no-such-operation';
      """
    Then the last command error contains
      """
      no command with the id 'no-such-operation' is known
      """
    And the last command error contains
      """
      SHOW OPERATIONS
      """
    When these Plexus commands fail with "is not waiting"
      """
      ENFORCE 'no-such-operation';
      """
    Then the last command error contains
      """
      no command with the id 'no-such-operation' is known
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @operations_leader_change
  Scenario: A waiting STOP keeps its id through a leader change, and CANCEL on the next leader calls it off for good
    Given Kafka is running
    And HTTP receiver "held" is running
    And HTTP receiver "held" answers unscripted requests with "hold response until released"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a 3 node nervix cluster is started
    And Kafka topic "operation_leader_{{test_id}}" exists with 1 partitions
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, id STRING );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY outgoing SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR ingestor
        FROM kafka_main TOPIC 'operation_leader_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'operation_leader_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING ingest_codec
        TO outgoing INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP CLIENT held_api CONFIG {
        'endpoint' = '{{http_receiver.held}}', 'timeout_ms' = 600000
      };
      CREATE HTTP REQUEST EMITTER published FROM outgoing
        ATTACHED
        TO held_api METHOD 'POST' PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s WITHOUT BODY
        FLUSH IMMEDIATE;
      START;
      """
    Then Kafka consumer group "operation_leader_group_{{test_id}}" eventually has 1 consumers
    When Kafka message is published to topic "operation_leader_{{test_id}}"
      """
      [{"tenant":"acme","id":"1"},{"tenant":"globex","id":"2"}]
      """
    Then HTTP receiver "held" eventually receives at least 1 request
    And the current leader node is saved as placeholder "leader"
    When this Plexus command request with execution reference "waiting-stop" begins executing in the background on the leader node
      """
      STOP;
      """
    Then the only waiting operation id is eventually saved as placeholder "operation"
    When node "{{leader}}" is stopped
    Then the background command request ends without an answer
    And the leader of the running nodes is saved as placeholder "next_leader"
    And the only waiting operation id is eventually saved as placeholder "kept_operation"
    And placeholder "kept_operation" equals placeholder "operation"
    When these Plexus commands are executed on node "{{next_leader}}"
      """
      CANCEL '{{operation}}';
      """
    Then the last command output contains
      """
      is called off and the domain runs on
      """
    # The STOP the next leader resumed answers that it was cancelled and requests no stop again.
    When node "{{leader}}" is started
    And this Plexus command request with execution reference "waiting-stop" is executed on the leader node
      """
      STOP;
      """
    Then the last command error contains
      """
      was cancelled by the CANCEL requested as
      """
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE DOMAIN;
      """
    Then the last command output contains
      """
      status: running
      """

  @operations_repl_interrupt
  Scenario Outline: The CLI REPL prints a waiting STOP's id, and Ctrl-C calls it off on <cluster_size> nodes
    Given Kafka is running
    And HTTP receiver "held" is running
    And HTTP receiver "held" answers unscripted requests with "hold response until released"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "operation_repl_{{test_id}}" exists with 1 partitions
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( tenant STRING, id STRING );
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA event
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY outgoing SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR ingestor
        FROM kafka_main TOPIC 'operation_repl_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'operation_repl_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 5m RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING ingest_codec
        TO outgoing INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP CLIENT held_api CONFIG {
        'endpoint' = '{{http_receiver.held}}', 'timeout_ms' = 600000
      };
      CREATE HTTP REQUEST EMITTER published FROM outgoing
        ATTACHED
        TO held_api METHOD 'POST' PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s WITHOUT BODY
        FLUSH IMMEDIATE;
      START;
      """
    Then Kafka consumer group "operation_repl_group_{{test_id}}" eventually has 1 consumers
    When Kafka message is published to topic "operation_repl_{{test_id}}"
      """
      [{"tenant":"acme","id":"1"},{"tenant":"globex","id":"2"}]
      """
    Then HTTP receiver "held" eventually receives at least 1 request
    And the current leader node is saved as placeholder "leader"
    When the CLI REPL is started on node "{{leader}}"
    And the CLI REPL runs "USE {{domain}};"
    And the CLI REPL runs "STOP;"
    Then the CLI REPL eventually displays "STOP waits since"
    And the only waiting operation id is eventually saved as placeholder "operation"
    And the CLI REPL eventually displays "under id '{{operation}}'"
    When the CLI REPL receives Ctrl-C
    Then the CLI REPL eventually displays "interrupted: CANCEL '{{operation}}'"
    And the CLI REPL eventually displays "the stop of domain '{{domain}}' was cancelled by the CANCEL requested as"
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE DOMAIN;
      """
    Then the last command output contains
      """
      status: running
      """
    When the CLI REPL runs "exit"
    Then the CLI REPL ends successfully

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
