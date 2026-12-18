Feature: Each branch's batch at an ingestor or reingestor route
  A route that splits its records by a key keeps one batch for each branch it feeds. A branch's
  batch is sent when its own FLUSH EACH interval or MAX BATCH SIZE is reached, or when the domain
  is force-flushed, and a branch never waits for another branch's batch. Every key keeps its order.

  Scenario Outline: A branch that fills its batch is sent alone, and the other branch keeps its batch until the domain is force-flushed, on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event (
        tenant STRING,
        value I64,
        message STRING
      );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (
        tenant string,
        value integer,
        message string
      );
      CREATE WIRE JSON CODEC event_codec
        FROM WIRE SCHEMA event_wire
        TO SCHEMA event;
      CREATE SCHEMA tenant_branch (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY gate_events SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge branch-batches-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT gate ON edge PATH '/gate';
      CREATE HTTP ENDPOINT INGESTOR ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events
          INHERIT ALL
          PARAMETRIZED BY by_tenant
          SET tenant = message.tenant
          FLUSH EACH 1h MAX BATCH SIZE 64KiB;
      CREATE HTTP ENDPOINT INGESTOR gate_ingestor
        FROM gate MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO gate_events
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION events_subscription TO events;
      START;
      """
    # globex's short records stay far below the batch size, so its batch waits for its hour. Each
    # of acme's records is larger than the batch size on its own, so it fills acme's batch, which
    # is sent at once. The records reach the same node in this order.
    When http payload for tenant "globex" with value 1 and a 16 byte message is posted to host "branch-batches-{{test_id}}.example.com" path "/events"
    And http payload for tenant "acme" with value 1 and a 70000 byte message is posted to host "branch-batches-{{test_id}}.example.com" path "/events"
    And http payload for tenant "globex" with value 2 and a 16 byte message is posted to host "branch-batches-{{test_id}}.example.com" path "/events"
    And http payload for tenant "acme" with value 2 and a 70000 byte message is posted to host "branch-batches-{{test_id}}.example.com" path "/events"
    Then within "30s" the relay subscription receives payloads keeping the order of each key
      """
      "tenant":"acme" | "value":1
      "tenant":"acme" | "value":2
      """
    And the relay subscription does not receive a payload within "2s"
    # Altering any model of the domain force-flushes it, which sends globex's held batch.
    When these Plexus commands are executed on the leader node
      """
      ALTER HTTP ENDPOINT INGESTOR gate_ingestor SET QUIESCE BUFFER MAX SIZE 2MiB RESPOND IMMEDIATE;
      """
    Then within "30s" the relay subscription receives payloads keeping the order of each key
      """
      "tenant":"globex" | "value":1
      "tenant":"globex" | "value":2
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A reingestor route keeps the order of each key it computes while it holds each branch's batch on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event (
        tenant STRING,
        seq I64
      );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (
        tenant string,
        seq integer
      );
      CREATE WIRE JSON CODEC event_codec
        FROM WIRE SCHEMA event_wire
        TO SCHEMA event;
      CREATE SCHEMA tenant_branch (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA event UNPARAMETRIZED;
      CREATE RELAY repartitioned SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge reingested-batches-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO incoming
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE;
      CREATE REINGESTOR repartition FROM incoming
        TO repartitioned
          INHERIT ALL
          PARAMETRIZED BY by_tenant
          SET tenant = message.tenant
          FLUSH EACH 300ms MAX BATCH SIZE 1MiB;
      CREATE SUBSCRIPTION repartitioned_subscription TO repartitioned;
      START;
      """
    When http payload is posted to host "reingested-batches-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","seq":1}
      """
    And http payload is posted to host "reingested-batches-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"globex","seq":1}
      """
    And http payload is posted to host "reingested-batches-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","seq":2}
      """
    And http payload is posted to host "reingested-batches-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"globex","seq":2}
      """
    And http payload is posted to host "reingested-batches-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","seq":3}
      """
    And http payload is posted to host "reingested-batches-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"initech","seq":1}
      """
    Then within "30s" the relay subscription receives payloads keeping the order of each key
      """
      "tenant":"acme" | "seq":1
      "tenant":"globex" | "seq":1
      "tenant":"acme" | "seq":2
      "tenant":"globex" | "seq":2
      "tenant":"acme" | "seq":3
      "tenant":"initech" | "seq":1
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
