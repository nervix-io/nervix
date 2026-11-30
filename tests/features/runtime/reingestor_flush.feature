Feature: Reingestor output flushing

  Scenario Outline: Reingestor output waits for its route flush cadence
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
      CREATE SCHEMA tenant_seq_branch (
        tenant STRING,
        seq I64
      );
      CREATE SCHEMA tenant_branch (
        tenant STRING
      );
      CREATE PARAMETRIZER by_ingress SCHEMA tenant_seq_branch TTL 5m;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m;
      CREATE RELAY incoming SCHEMA event PARAMETRIZED BY by_ingress;
      CREATE RELAY repartitioned SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge reingestor-flush-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO incoming
          INHERIT ALL
          PARAMETRIZED BY by_ingress
          SET tenant = message.tenant, seq = message.seq
          FLUSH IMMEDIATE
          ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;
      CREATE REINGESTOR repartition FROM incoming
        TO repartitioned
          INHERIT ALL
          PARAMETRIZED BY by_tenant
          SET tenant = message.tenant
          FLUSH EACH 500ms MAX BATCH SIZE 1MiB
          ON MESSAGE ERROR LOG;
      CREATE SUBSCRIPTION repartitioned_subscription TO repartitioned;
      START;
      """
    # The route's flush bounds its hold from above only: a node that applies a newer runtime
    # revision during the hold, as every node does after a failover, flushes the route early.
    When the runtime revision each node applied is recorded
    And http payload is posted to host "reingestor-flush-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"acme","seq":1}
      """
    Then within "5s" the relay subscription receives payloads no sooner than "100ms" after they were published, unless a node applied a newer runtime revision
      """
      "seq":1,"tenant":"acme"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
