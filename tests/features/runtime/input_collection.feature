Feature: Runtime node input collection

  Scenario Outline: Junction collects relay batches until its input timer expires
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification (
        tenant STRING,
        sequence I64
      );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        tenant string,
        sequence integer
      );
      CREATE WIRE JSON CODEC notification_codec
      FROM WIRE SCHEMA notification_wire
      TO SCHEMA notification;
      CREATE SCHEMA tenant_branch (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA notification PARAMETRIZED BY by_tenant;
      CREATE RELAY collected SCHEMA notification PARAMETRIZED BY by_tenant;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT input_collection_ingress
      ON edge
      PATH '/input-collection';
      CREATE HTTP ENDPOINT INGESTOR input_collection_ingestor
      FROM input_collection_ingress MODE NO ACK
      ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
      TO incoming
        INHERIT ALL
        PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE JUNCTION input_collector
      FROM incoming
      COLLECT FOR 3s MAX BATCH SIZE 10MiB
      PARAMETRIZED BY by_tenant
      TO collected
        INHERIT ALL
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION collected_subscription TO collected;
      START;
      SHOW CLUSTER STATUS;
      """
    Then the last cluster status owner for scheduled "junction" "input_collector" is saved as placeholder "junction_owner"
    # A collection bounds its hold from above only: a node that applies a newer runtime revision
    # during the hold, as every node does after a failover, flushes the collection early, in more
    # batches than one per branch.
    When the runtime revision each node applied is recorded
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/input-collection"
      """
      {"tenant":"alpha","sequence":1}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/input-collection"
      """
      {"tenant":"beta","sequence":1}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/input-collection"
      """
      {"tenant":"alpha","sequence":2}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/input-collection"
      """
      {"tenant":"beta","sequence":2}
      """
    Then within "30s" the relay subscription receives payloads no sooner than "3s" after the first http payload was posted, unless a node applied a newer runtime revision
      """
      {"sequence":1,"tenant":"alpha"}
      {"sequence":2,"tenant":"alpha"}
      {"sequence":1,"tenant":"beta"}
      {"sequence":2,"tenant":"beta"}
      """
    And within "5s" node "node-1" eventually reports describe ingestor "input_collection_ingestor" as "batches_total sent relay=incoming physical_node=node-1 total=4"
    And node "{{junction_owner}}" observability metric "nervix_batches_total" with labels eventually equals 2, unless a node applied a newer runtime revision
      """
      target_kind="JUNCTION"
      target="input_collector"
      direction="sent"
      relay="collected"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Junction releases a collected batch at its input size boundary
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification (
        sequence I64
      );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        sequence integer
      );
      CREATE WIRE JSON CODEC notification_codec
      FROM WIRE SCHEMA notification_wire
      TO SCHEMA notification;
      CREATE RELAY incoming SCHEMA notification UNPARAMETRIZED;
      CREATE RELAY collected SCHEMA notification UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT input_collection_ingress
      ON edge
      PATH '/input-collection';
      CREATE HTTP ENDPOINT INGESTOR input_collection_ingestor
      FROM input_collection_ingress MODE NO ACK
      ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
      TO incoming
        INHERIT ALL
        UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE JUNCTION input_collector
      FROM incoming
      COLLECT FOR 1h MAX BATCH SIZE 1B
      UNPARAMETRIZED
      TO collected
        INHERIT ALL
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION collected_subscription TO collected;
      START;
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/input-collection"
      """
      {"sequence":1}
      """
    Then within "5s" the relay subscription receives payloads
      """
      {"sequence":1}
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A reingestor releases every branch of its input relay together at the relay's size boundary
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a repeated text placeholder "note" of 8192 bytes is prepared
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification (
        tenant STRING,
        sequence I64,
        note STRING
      );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        tenant string,
        sequence integer,
        note string
      );
      CREATE WIRE JSON CODEC notification_codec
      FROM WIRE SCHEMA notification_wire
      TO SCHEMA notification;
      CREATE SCHEMA tenant_branch (tenant STRING);
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY incoming SCHEMA notification PARAMETRIZED BY by_tenant;
      CREATE RELAY collected SCHEMA notification UNPARAMETRIZED;
      CREATE VHOST edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT input_collection_ingress
      ON edge
      PATH '/input-collection';
      CREATE HTTP ENDPOINT INGESTOR input_collection_ingestor
      FROM input_collection_ingress MODE NO ACK
      ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
      TO incoming
        INHERIT ALL
        PARAMETRIZED BY by_tenant
        SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE REINGESTOR input_collector
        FROM incoming COLLECT FOR 1h MAX BATCH SIZE 12KiB
        TO collected INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION collected_subscription TO collected;
      START;
      """
    # One branch's record stays below the boundary. The boundary counts every branch of the relay,
    # so the second branch's record releases both branches, long before the hour the timer allows.
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/input-collection"
      """
      {"tenant":"alpha","sequence":1,"note":"{{note}}"}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/input-collection"
      """
      {"tenant":"beta","sequence":2,"note":"{{note}}"}
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "tenant":"alpha" | "sequence":1
      "tenant":"beta" | "sequence":2
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
