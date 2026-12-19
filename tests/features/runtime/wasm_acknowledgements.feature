Feature: WASM processor acknowledgements for a guest's own rows and the input it still holds
  A WASM guest decides what happens to each input it receives: it carries the input into output,
  confirms or refuses it itself, or keeps it undecided for as long as it likes. A row the guest
  builds without carrying any input, such as a summary it emits after confirming its inputs, starts
  an acknowledgement of its own, so a drain and a STOP wait for it while it is in motion and nothing
  upstream waits for it. Only the branch's live guest instance can decide an input it holds, so
  when the branch ends, every input its guest still holds is answered as not processed at once, with
  the reason, and a source with acknowledgements sends it again.

  Scenario Outline: A WASM guest's summary rows carry no input, and a domain drain and a STOP wait for them to be published on <cluster_size> nodes
    Given Kafka is running
    And HTTP receiver "slow" is running
    And HTTP receiver "slow" answers unscripted requests with "hold response until released"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "wasm_summary_{{test_id}}" exists with 1 partitions
    And node "node-1" has WASM processor fixture resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE wasm_summary;
      UPLOAD RESOURCE wasm_summary VERSION '{{wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA purchase ( tenant STRING, amount I64 );
      CREATE SCHEMA summary ( total I64 );
      CREATE WIRE JSON SCHEMA purchase_wire MODE STRICT ( tenant string, amount integer );
      CREATE WIRE JSON CODEC purchase_codec FROM WIRE SCHEMA purchase_wire TO SCHEMA purchase;
      CREATE JAQ JSON CODEC summary_codec TO SCHEMA summary
        WITH JAQ TRANSFORMATIONS ON EMITTING '.';
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY purchases SCHEMA purchase PARAMETRIZED BY by_tenant;
      CREATE RELAY summaries SCHEMA summary PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR purchases_in
        FROM kafka_main TOPIC 'wasm_summary_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'wasm_summary_{{test_id}}' START AT EARLIEST
          MODE ACK PARALLEL MAX 8 BATCH TIMEOUT 100ms ACK TIMEOUT 1h
            RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING purchase_codec
        TO purchases INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WASM PROCESSOR summarizing FROM purchases
        USING RESOURCE wasm_summary VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        PARAMETRIZED BY by_tenant
        TO summaries
        SET total = total;
      CREATE HTTP CLIENT slow_api CONFIG {
        'endpoint' = '{{http_receiver.slow}}', 'timeout_ms' = 120000
      };
      CREATE HTTP REQUEST EMITTER published FROM summaries
        ATTACHED
        TO slow_api METHOD 'POST' PATH '/summaries'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING summary_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      CREATE SCHEMA remark ( body STRING );
      CREATE RELAY remarks SCHEMA remark UNPARAMETRIZED;
      START;
      """
    Then Kafka consumer group "wasm_summary_{{test_id}}" eventually has 1 consumers
    When these Kafka messages are rapidly published to topic "wasm_summary_{{test_id}}"
      """
      {"tenant":"acme","amount":10}
      {"tenant":"globex","amount":100}
      {"tenant":"acme","amount":20}
      {"tenant":"globex","amount":200}
      """
    # The guest confirms each purchase as it accepts it, so the source moves on while the summaries
    # the guest emits later are still in motion.
    Then within "30s" Kafka consumer group "wasm_summary_{{test_id}}" next offset for topic "wasm_summary_{{test_id}}" partition 0 is "at least 4"
    And HTTP receiver "slow" eventually receives at least 1 request
    # Adding a field to a schema pauses the whole domain, and the domain drain before the change
    # waits for the summary the destination holds on the wire.
    When these Plexus commands begin executing in the background
      """
      ALTER SCHEMA remark ADD FIELD detail STRING OPTIONAL;
      """
    Then the background Plexus execution is still running after "3s"
    When HTTP receiver "slow" releases its held responses with "respond 204"
    Then within "60s" the background Plexus execution reaches a successful outcome
    And HTTP receiver "slow" eventually captures one request that is
      """
      POST /summaries

      {"total": 30}
      """
    And HTTP receiver "slow" eventually captures one request that is
      """
      POST /summaries

      {"total": 300}
      """
    Given HTTP receiver "slow" holds scripted responses again
    When these Kafka messages are rapidly published to topic "wasm_summary_{{test_id}}"
      """
      {"tenant":"acme","amount":5}
      {"tenant":"globex","amount":50}
      """
    Then within "30s" Kafka consumer group "wasm_summary_{{test_id}}" next offset for topic "wasm_summary_{{test_id}}" partition 0 is "at least 6"
    # The emitter has one request awaiting its response at a time, so the first summary of this round
    # is held on the wire and the other waits behind it.
    And HTTP receiver "slow" eventually receives at least 3 requests
    When these Plexus commands begin executing in the background
      """
      STOP;
      """
    # The destination holds a summary on the wire, so the stop keeps waiting for it.
    Then the background Plexus execution is still running after "3s"
    When HTTP receiver "slow" releases its held responses with "respond 204"
    Then within "60s" the background Plexus execution reaches a successful outcome
    And the last command output contains
      """
      stopped domain '{{domain}}': every message in motion finished
      """
    And the last command output does not contain
      """
      cut
      """
    And HTTP receiver "slow" eventually captures one request that is
      """
      POST /summaries

      {"total": 35}
      """
    And HTTP receiver "slow" eventually captures one request that is
      """
      POST /summaries

      {"total": 350}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # Draining a node is a move of the units it runs, so this scenario needs another node to move to.
  # The Kafka source reads both held inputs as one batch and waits for that batch, so the release
  # sentinels come through an HTTP endpoint of their own.
  Scenario: A node drain answers the input a WASM guest still holds as not processed, so its Kafka MODE ACK source sends it again at once
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And Kafka topic "wasm_hold_{{test_id}}" exists with 1 partitions
    And node "node-1" has WASM processor fixture resource directory "wasm_processor"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE wasm_hold;
      UPLOAD RESOURCE wasm_hold VERSION '{{wasm_processor}}';
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( value I32, tenant STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( value integer, tenant string );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY released_events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE KAFKA CLIENT kafka_main CONFIG { 'bootstrap.servers' = '{{kafka_addr}}' };
      CREATE KAFKA TOPIC INGESTOR events_in
        FROM kafka_main TOPIC 'wasm_hold_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'wasm_hold_{{test_id}}' START AT EARLIEST
          MODE ACK PARALLEL MAX 2 BATCH TIMEOUT 10s ACK TIMEOUT 1h
            RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT releases ON edge PATH '/releases';
      CREATE HTTP ENDPOINT INGESTOR releases_in
        FROM releases MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WASM PROCESSOR holding FROM events
        USING RESOURCE wasm_hold VERSION 1
        FILE 'processors/filter_even.wasm'
        MAX FUEL 1000000000
        MAX MEMORY 64MiB
        MAX TABLE ELEMENTS 4096
        PARAMETRIZED BY by_tenant
        TO released_events
        SET value = value, tenant = tenant;
      CREATE SUBSCRIPTION events_subscription TO events;
      START;
      """
    # The guest runs apart from its source, so draining the guest's node moves the guest alone.
    When these Plexus commands are executed on the leader node
      """
      RELOCATE WASM PROCESSOR holding ONTO NODE node-2 IGNORE PREFERENCES;
      """
    And these Plexus commands are executed on the leader node
      """
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "wasm_processor" "holding" is saved as placeholder "guest_owner"
    And Kafka consumer group "wasm_hold_{{test_id}}" eventually has 1 consumers
    When these Kafka messages are rapidly published to topic "wasm_hold_{{test_id}}"
      """
      {"value":-600,"tenant":"acme"}
      {"value":-600,"tenant":"globex"}
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"acme"} | "value":-600
      key={"tenant":"globex"} | "value":-600
      """
    # Each branch's guest keeps its input undecided past every flush, so the source keeps its
    # position.
    And within "10s" Kafka consumer group "wasm_hold_{{test_id}}" next offset for topic "wasm_hold_{{test_id}}" partition 0 is "below 1"
    When these Plexus commands are executed on the leader node
      """
      DRAIN NODE {{guest_owner}};
      """
    # The branches end on the drained node together with the guest instance that alone could
    # decide their inputs, so the source hears at once that the inputs were not processed.
    Then within "60s" the active session observes a server error containing
      """
      ingestor ACK chain failed for ingestor 'events_in' in domain '{{domain}}': wasm processor 'holding' branch
      """
    And the last server error also contains
      """
      ended while its guest still held the input
      """
    And within "60s" the relay subscription receives payloads containing all fragments
      """
      key={"tenant":"acme"} | "value":-600
      key={"tenant":"globex"} | "value":-600
      """
    When these Plexus commands are executed on the leader node
      """
      DELETE SUBSCRIPTION events_subscription;
      CREATE SUBSCRIPTION released_subscription TO released_events;
      """
    And http payload is posted to host "http-{{test_id}}.example.com" path "/releases"
      """
      {"value":-601,"tenant":"acme"}
      """
    And http payload is posted to host "http-{{test_id}}.example.com" path "/releases"
      """
      {"value":-601,"tenant":"globex"}
      """
    # The guest on the new owner holds the input its source sent again, and releases it once.
    Then within "60s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"acme"} | "value":-600
      key={"tenant":"globex"} | "value":-600
      """
    And the relay subscription does not receive a payload within "2s"
    And within "60s" Kafka consumer group "wasm_hold_{{test_id}}" next offset for topic "wasm_hold_{{test_id}}" partition 0 is "at least 2"
