Feature: Interconnect requests wait for their peer's streams

  # Every node declares a single place in its incoming queue, far fewer than the requests its
  # consensus, membership, replication and reads send to its peers at once. A request never needs a
  # place of a node-wide count: it waits for a stream of its kind on the connection to its own peer,
  # so the cluster forms, replicates every branch, and serves each node's reads of the state another
  # node holds, every row arriving once. A relay body that finds the single place taken waits for it
  # rather than being refused, so no row of the MODE NO ACK ingestor is lost on its way to the
  # relay's owner. A one-node cluster sends no request to another node, so its example checks that
  # the single place changes nothing there.
  @interconnect_request_waiting
  Scenario Outline: A cluster whose nodes declare one incoming queue place keeps every request it sends
    Given node-1 starts with interconnect-incoming-queue-capacity = 1
    And node-2 starts with interconnect-incoming-queue-capacity = 1
    And node-3 starts with interconnect-incoming-queue-capacity = 1
    And runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification (
        user_id I64,
        note STRING
      );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        user_id integer,
        note string
      );
      CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification;
      CREATE SCHEMA user_id_branch ( user_id I64 );
      CREATE PARAMETRIZER by_user SCHEMA user_id_branch TTL 10m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY notifications
        SCHEMA notification PARAMETRIZED BY by_user
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE VHOST edge waiting-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress
        ON edge
        PATH '/ingest';
      CREATE HTTP ENDPOINT INGESTOR ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO notifications
        INHERIT ALL
        PARAMETRIZED BY by_user
        SET user_id = message.user_id
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      START;
      """
    When http payloads are posted concurrently to host "waiting-{{test_id}}.example.com" path "/ingest"
      """
      {"note":"first","user_id":1}
      {"note":"second","user_id":2}
      {"note":"third","user_id":3}
      {"note":"fourth","user_id":4}
      {"note":"fifth","user_id":5}
      {"note":"sixth","user_id":6}
      {"note":"seventh","user_id":7}
      {"note":"eighth","user_id":8}
      """
    Then within "30s" node "<report_node>" eventually reports materialized state for relay "notifications" containing
      """
      {"branch":{"user_id":1},"fields":{"note":"first","user_id":1}}
      {"branch":{"user_id":2},"fields":{"note":"second","user_id":2}}
      {"branch":{"user_id":3},"fields":{"note":"third","user_id":3}}
      {"branch":{"user_id":4},"fields":{"note":"fourth","user_id":4}}
      {"branch":{"user_id":5},"fields":{"note":"fifth","user_id":5}}
      {"branch":{"user_id":6},"fields":{"note":"sixth","user_id":6}}
      {"branch":{"user_id":7},"fields":{"note":"seventh","user_id":7}}
      {"branch":{"user_id":8},"fields":{"note":"eighth","user_id":8}}
      """

    Examples:
      | cluster_size | replica_count | report_node |
      | 1            | 0             | node-1      |
      | 3            | 1             | node-2      |
      | 3            | 1             | node-3      |
