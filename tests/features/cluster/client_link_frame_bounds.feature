Feature: Client link frames within both nodes' relay bounds
  A client may open a producer or a consumer through any node. When the ingestor or emitter it
  attaches to executes on another node, the two nodes carry the attachment over the interconnect,
  and every producer one node forwards to another shares one link. Every frame on such a link stays
  within the sending node's relay encoded limit and the receiving node's committed relay batch
  bound, so one batch or delivery never ends a link and the attachments that share it. A node
  whose bounds cannot carry one such frame refuses to start. See
  docs/src/interconnect.md#client-producer-links,
  docs/src/interconnect.md#client-consumer-streams and
  docs/src/node-settings.md#the-startup-preflight.

  @client_link_frame_bound
  Scenario: A forwarded producer is granted batches its owning node's relay bound carries, and a larger batch is refused without ending the link
    Given HTTP receiver "emitter" is running
    And HTTP receiver "emitter" answers unscripted requests with "respond 200"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And node-2 starts with execution-relay-encoded-bytes = 1MiB
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA records (id STRING, amount I64);
      CREATE RELAY outbox SCHEMA records UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR input
        FROM SCHEMA records
          MODE ACK PARALLEL MAX 4 ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO outbox INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT sink_api CONFIG {
        'endpoint' = '{{http_receiver.emitter}}', 'timeout_ms' = 60000
      };
      CREATE HTTP REQUEST EMITTER published FROM outbox
        TO sink_api
          METHOD 'POST' PATH '/records'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
          WITHOUT BODY
        FLUSH IMMEDIATE;
      START;
      """
    # Only the leader serves a console session, so node-1 leads and serves both sessions, while
    # node-2, whose relay bound is smaller than the default 4 MiB session frame, executes the graph.
    When leadership is transferred to node "node-1"
    And these Plexus commands are executed on the leader node
      """
      RELOCATE INGESTOR input ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE RELAY outbox ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE EMITTER published ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then within "30s" node "node-1" eventually reports scheduled "ingestor" "input" owner "node-2"
    Given WebSocket session "app" is connected to node "node-1"
    And client "steady" is connected to node "node-1"
    When within "30s" WebSocket session "app" opens producer "large" on ingestor "input" expecting fields "id STRING, amount I64"
    And within "30s" client "steady" opens producer "steady" on ingestor "input" expecting fields "id STRING, amount I64"
    # The session frame admits this batch, so only the link's bounds stand in its way.
    And producer "large" submits batch "a full session frame" with one 4000000-byte id
    Then batch "a full session frame" is not admitted because "invalid batch: too large"
    When producer "steady" submits batch "after the refusal" with one 1000-byte id
    Then batch "after the refusal" completes
    When producer "large" submits batch "within the bound" with one 500000-byte id
    Then batch "within the bound" completes
    And producer "large" is granted batches of just under "1MiB"
    And producer "steady" is granted batches of just under "1MiB"
    And within "30s" the leader node describes ingestor "input" with
      """
      owner: node-2
      producers: 2
      forwarded producers: 2
      """

  # A producer on the node that executes its ingestor crosses no link, so its node's relay bound
  # does not limit its batches; decoding still holds them to the relay decoded limit.
  @client_link_frame_bound
  Scenario: A producer on the node that executes its ingestor is granted batches as large as its session frame carries, whatever that node's relay bound
    Given HTTP receiver "emitter" is running
    And HTTP receiver "emitter" answers unscripted requests with "respond 200"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And node-1 starts with execution-relay-encoded-bytes = 1MiB
    And a 1 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA records (id STRING, amount I64);
      CREATE RELAY outbox SCHEMA records UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR input
        FROM SCHEMA records
          MODE ACK PARALLEL MAX 4 ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND
        TIMESTAMP NOW
        TO outbox INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT sink_api CONFIG {
        'endpoint' = '{{http_receiver.emitter}}', 'timeout_ms' = 60000
      };
      CREATE HTTP REQUEST EMITTER published FROM outbox
        TO sink_api
          METHOD 'POST' PATH '/records'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
          WITHOUT BODY
        FLUSH IMMEDIATE;
      START;
      """
    Given WebSocket session "app" is connected to node "node-1"
    When within "30s" WebSocket session "app" opens producer "local" on ingestor "input" expecting fields "id STRING, amount I64"
    And producer "local" submits batch "a full session frame" with one 4000000-byte id
    Then batch "a full session frame" completes
    And producer "local" is granted batches of just under "4MiB"

  @client_link_frame_bound
  Scenario: A forwarded consumer receives a delivery larger than its serving node's relay bound in chunks that bound carries
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And node-1 starts with execution-relay-encoded-bytes = 512KiB
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA records (id STRING, amount I64);
      CREATE RELAY outbox SCHEMA records UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR input
        FROM SCHEMA records MODE ACK SEQUENTIAL ACK TIMEOUT 1m
          RETRY POLICY BACKOFF 100ms MAX 1s ON QUIESCE SUSPEND TIMESTAMP NOW
        TO outbox INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE CLIENT CONSUMER EMITTER output FROM outbox
        TO SCHEMA records MODE ACK SEQUENTIAL ACK TIMEOUT 1m
          RETRY POLICY BACKOFF 100ms MAX 1s
        INHERIT ALL BATCH MAX MESSAGES 16 MAX SIZE 2MiB FLUSH IMMEDIATE;
      START;
      RELOCATE INGESTOR input ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE RELAY outbox ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE EMITTER output ONTO NODE node-2 IGNORE PREFERENCES;
      """
    Then within "30s" node "node-1" eventually reports scheduled "emitter" "output" owner "node-2"
    And within "30s" node "node-2" eventually reports scheduled "relay" "outbox" owner "node-2"
    And within "30s" node "node-2" eventually reports scheduled "ingestor" "input" owner "node-2"
    # node-1 serves the consumer, so the executing node-2 sends it the delivery over the
    # interconnect, where node-1 receives frames of at most 512 KiB.
    Given client "reader" is connected to node "node-1"
    And client "writer" is connected to node "node-2"
    When client "reader" opens consumer "output" on emitter "output" expecting fields "id STRING, amount I64"
    And client "writer" opens producer "input" on ingestor "input" expecting fields "id STRING, amount I64"
    And producer "input" submits batch "a large row" with one 1500000-byte id
    And consumer "output" reads output batch "the large row"
    Then output batch "the large row" carries one 1500000-byte id
    When output batch "the large row" is acknowledged
    Then batch "a large row" completes

  # The smallest relay bound that carries one client link frame is the larger of a Submit and a
  # DeliveryChunk frame's envelope with one byte of batch or chunk beside it: 144 bytes. A node
  # checks its relay encoded limit and then its committed relay batch bound against it before it
  # binds a listener or opens a store.
  @client_link_frame_bound
  Scenario Outline: A node whose relay batch bound cannot carry one client link frame refuses to start, and starts with the smallest bound that can, on a cluster of <cluster_size>
    Given a <cluster_size> node nervix cluster is started
    And node "node-<cluster_size>" is stopped
    And node-<cluster_size> starts with interconnect-relay-batch-bytes = <below>B
    When node "node-<cluster_size>" attempts to start
    Then node "node-<cluster_size>" refused to start because "interconnect-relay-batch-bytes (<below>B) cannot carry one client link frame; the smallest value that does is <smallest>B"
    Given node-<cluster_size> starts with interconnect-relay-batch-bytes = <smallest>B
    When node "node-<cluster_size>" is started
    Then node "node-<cluster_size>" eventually observes a stable leader

    Examples:
      | cluster_size | below | smallest |
      | 1            | 143   | 144      |
      | 3            | 143   | 144      |

  # The relay batch bound defaults to the relay encoded limit and never exceeds it, so the node names
  # the limit, the setting to raise.
  @client_link_frame_bound
  Scenario Outline: A node whose relay encoded limit cannot carry one client link frame refuses to start naming that limit, and starts with the smallest limit that can, on a cluster of <cluster_size>
    Given a <cluster_size> node nervix cluster is started
    And node "node-<cluster_size>" is stopped
    And node-<cluster_size> starts with execution-relay-encoded-bytes = <below>B
    When node "node-<cluster_size>" attempts to start
    Then node "node-<cluster_size>" refused to start because "execution-relay-encoded-bytes (<below>B) cannot carry one client link frame; the smallest value that does is <smallest>B"
    Given node-<cluster_size> starts with execution-relay-encoded-bytes = <smallest>B
    When node "node-<cluster_size>" is started
    Then node "node-<cluster_size>" eventually observes a stable leader

    Examples:
      | cluster_size | below | smallest |
      | 1            | 143   | 144      |
      | 3            | 143   | 144      |

  # node-2 runs with the smallest relay batch bound and serves both attachments: it forwards the
  # producer's batches to node-1 within its default relay encoded limit, and takes each delivery for
  # the consumer in chunks of the few bytes a DeliveryChunk frame within its bound carries. Graph
  # work stays on node-1, so no relay batch is delivered to node-2.
  @client_link_frame_bound
  Scenario: A node with the smallest relay batch bound that carries one client link frame serves a forwarded producer and a forwarded consumer, and delivers through them
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And node-2 starts with interconnect-relay-batch-bytes = 144B
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA records (id STRING, amount I64);
      CREATE RELAY outbox SCHEMA records UNPARAMETRIZED;
      CREATE CLIENT PRODUCER INGESTOR input
        FROM SCHEMA records MODE ACK SEQUENTIAL ACK TIMEOUT 1m
          RETRY POLICY BACKOFF 100ms MAX 1s ON QUIESCE SUSPEND TIMESTAMP NOW
        TO outbox INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE CLIENT CONSUMER EMITTER output FROM outbox
        TO SCHEMA records MODE ACK SEQUENTIAL ACK TIMEOUT 1m
          RETRY POLICY BACKOFF 100ms MAX 1s
        INHERIT ALL BATCH MAX MESSAGES 16 MAX SIZE 1MiB FLUSH IMMEDIATE;
      START;
      RELOCATE INGESTOR input ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY outbox ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE EMITTER output ONTO NODE node-1 IGNORE PREFERENCES;
      """
    Then within "30s" node "node-2" eventually reports scheduled "ingestor" "input" owner "node-1"
    And within "30s" node "node-2" eventually reports scheduled "relay" "outbox" owner "node-1"
    And within "30s" node "node-2" eventually reports scheduled "emitter" "output" owner "node-1"
    Given client "app" is connected to node "node-2"
    When client "app" opens consumer "output" on emitter "output" expecting fields "id STRING, amount I64"
    And client "app" opens producer "input" on ingestor "input" expecting fields "id STRING, amount I64"
    And producer "input" submits batch "a row" with one 100-byte id
    And consumer "output" reads output batch "the row"
    Then output batch "the row" carries one 100-byte id
    When output batch "the row" is acknowledged
    Then batch "a row" completes
