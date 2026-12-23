@websocket_endpoint_rebuild
Feature: A WebSocket endpoint keeps its connections while a statement replaces its ingestor's copy
  Some statements pause a running domain and rebuild it, and altering an ingestor pauses just that
  ingestor. Either way the endpoint's ingestor stops and a new copy of it starts. A client of the
  endpoint does not notice: its connection stays open, a client that connects meanwhile is let in,
  and every frame is delivered exactly once, in the order its client sent it. Only a statement that
  changes what the client connected to closes its connection.

  # ALTER PARAMETRIZER ... SET MAX BRANCHES pauses the running domain and rebuilds its execution on
  # every node. The scenario holds the intake node twice: once it stopped the endpoint's ingestor,
  # while the pause is on, and again once the pause has ended there, before the ingestor's next copy
  # starts. A connection answers a ping only when it is done with the frames before it, so the ping
  # proves that the endpoint took them.
  @websocket_endpoint_rebuild_no_ack
  Scenario Outline: Unacknowledged WebSocket clients stream frames of several branches through a domain pause on <nodes> nodes
    Given a <nodes> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge ws-rebuild-{{test_id}}.example.com;
      CREATE WEBSOCKETS ENDPOINT ingress ON edge PATH '/events';
      CREATE WEBSOCKETS ENDPOINT INGESTOR source FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION observed TO events;
      """
    And endpoint websocket "early" is opened on node "<intake>" host "ws-rebuild-{{test_id}}.example.com" path "/events"
    And a payload is sent on endpoint websocket "early"
      """
      {"tenant":"eta","seq":1}
      """
    And a payload is sent on endpoint websocket "early"
      """
      {"tenant":"acme","seq":1}
      """
    Then endpoint websocket "early" answers a ping within "30s"
    When the teardown of domain "{{domain}}" on node "<intake>" holds
    And the ingestor start of domain "{{domain}}" on node "<intake>" holds
    And these Plexus commands begin executing in the background
      """
      ALTER PARAMETRIZER by_tenant SET MAX BRANCHES 2048;
      """
    # The pause is on, and the intake node runs no copy of the endpoint's ingestor.
    Then the teardown of domain "{{domain}}" on node "<intake>" reaches its hold
    When a payload is sent on endpoint websocket "early"
      """
      {"tenant":"eta","seq":2}
      """
    And a payload is sent on endpoint websocket "early"
      """
      {"tenant":"acme","seq":2}
      """
    Then endpoint websocket "early" answers a ping within "30s"
    When endpoint websocket "paused" is opened on node "<intake>" host "ws-rebuild-{{test_id}}.example.com" path "/events"
    And a payload is sent on endpoint websocket "paused"
      """
      {"tenant":"beta","seq":1}
      """
    Then endpoint websocket "paused" answers a ping within "30s"
    When the teardown of domain "{{domain}}" on node "<intake>" leaves its hold
    # The pause has ended on the intake node, and the ingestor's next copy has not started there.
    Then the ingestor start of domain "{{domain}}" on node "<intake>" reaches its hold
    When a payload is sent on endpoint websocket "early"
      """
      {"tenant":"eta","seq":3}
      """
    And a payload is sent on endpoint websocket "early"
      """
      {"tenant":"acme","seq":3}
      """
    Then endpoint websocket "early" stays open and silent for "2s"
    When endpoint websocket "late" is opened on node "<intake>" host "ws-rebuild-{{test_id}}.example.com" path "/events"
    And a payload is sent on endpoint websocket "late"
      """
      {"tenant":"gamma","seq":1}
      """
    Then endpoint websocket "late" stays open and silent for "2s"
    When the ingestor start of domain "{{domain}}" on node "<intake>" leaves its hold
    Then within "90s" the background Plexus execution reaches a successful outcome
    When a payload is sent on endpoint websocket "early"
      """
      {"tenant":"eta","seq":4}
      """
    And a payload is sent on endpoint websocket "early"
      """
      {"tenant":"acme","seq":4}
      """
    And a payload is sent on endpoint websocket "paused"
      """
      {"tenant":"beta","seq":2}
      """
    And a payload is sent on endpoint websocket "late"
      """
      {"tenant":"gamma","seq":2}
      """
    Then endpoint websocket "early" answers a ping within "30s"
    And endpoint websocket "paused" answers a ping within "30s"
    And endpoint websocket "late" answers a ping within "30s"
    And within "60s" the relay subscription receives the "seq" values of each "tenant" exactly once in order
      """
      eta: 1 2 3 4
      acme: 1 2 3 4
      beta: 1 2
      gamma: 1 2
      """
    And the relay subscription does not receive a payload within "2s"

    Examples:
      | nodes | intake |
      | 1     | node-1 |
      | 3     | node-3 |

  # In MODE ACK a connection learns the outcome of each frame. One it sends while its ingestor has no
  # running copy is answered once the next copy delivered it.
  @websocket_endpoint_rebuild_ack
  Scenario Outline: Acknowledged WebSocket clients get the outcome of every frame through a domain pause on <nodes> nodes
    Given a <nodes> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge ws-rebuild-{{test_id}}.example.com;
      CREATE SIGNALING PROTOCOL greeting FORMAT JSON
        ON CONNECT ACCEPT DATA SEND JAQ '{"ready":true}' WAIT JAQ '.ready == true' TIMEOUT 2m;
      CREATE WEBSOCKETS ENDPOINT ingress ON edge PATH '/events' WITH SIGNALING PROTOCOL greeting;
      CREATE WEBSOCKETS ENDPOINT INGESTOR source FROM ingress MODE ACK MAX 8 ACK TIMEOUT 2m
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND AFTER RESUME DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION observed TO events;
      """
    And endpoint websocket "early" is opened on node "<intake>" host "ws-rebuild-{{test_id}}.example.com" path "/events"
    Then endpoint websocket "early" receives a JSON frame
      """
      {"ready":true}
      """
    When a payload is sent on endpoint websocket "early"
      """
      {"ready":true}
      """
    And a payload is sent on endpoint websocket "early"
      """
      {"tenant":"eta","seq":1}
      """
    Then endpoint websocket "early" acknowledges with "completed" cause "none"
    When a payload is sent on endpoint websocket "early"
      """
      {"tenant":"acme","seq":1}
      """
    Then endpoint websocket "early" acknowledges with "completed" cause "none"
    When the teardown of domain "{{domain}}" on node "<intake>" holds
    And the ingestor start of domain "{{domain}}" on node "<intake>" holds
    And these Plexus commands begin executing in the background
      """
      ALTER PARAMETRIZER by_tenant SET MAX BRANCHES 2048;
      """
    # The pause is on, and the intake node runs no copy of the endpoint's ingestor.
    Then the teardown of domain "{{domain}}" on node "<intake>" reaches its hold
    When a payload is sent on endpoint websocket "early"
      """
      {"tenant":"eta","seq":2}
      """
    Then endpoint websocket "early" stays open and silent for "2s"
    When endpoint websocket "paused" is opened on node "<intake>" host "ws-rebuild-{{test_id}}.example.com" path "/events"
    Then endpoint websocket "paused" receives a JSON frame
      """
      {"ready":true}
      """
    When the teardown of domain "{{domain}}" on node "<intake>" leaves its hold
    # The pause has ended on the intake node, and the ingestor's next copy has not started there.
    Then the ingestor start of domain "{{domain}}" on node "<intake>" reaches its hold
    When a payload is sent on endpoint websocket "paused"
      """
      {"ready":true}
      """
    And a payload is sent on endpoint websocket "paused"
      """
      {"tenant":"beta","seq":1}
      """
    Then endpoint websocket "paused" stays open and silent for "2s"
    When endpoint websocket "late" is opened on node "<intake>" host "ws-rebuild-{{test_id}}.example.com" path "/events"
    Then endpoint websocket "late" receives a JSON frame
      """
      {"ready":true}
      """
    # The endpoint accepts data while the connection still signals.
    When a payload is sent on endpoint websocket "late"
      """
      {"tenant":"gamma","seq":1}
      """
    Then endpoint websocket "late" stays open and silent for "2s"
    When the ingestor start of domain "{{domain}}" on node "<intake>" leaves its hold
    Then within "90s" the background Plexus execution reaches a successful outcome
    And endpoint websocket "early" acknowledges with "completed" cause "none"
    And endpoint websocket "paused" acknowledges with "completed" cause "none"
    And endpoint websocket "late" acknowledges with "completed" cause "none"
    When a payload is sent on endpoint websocket "early"
      """
      {"tenant":"acme","seq":2}
      """
    Then endpoint websocket "early" acknowledges with "completed" cause "none"
    When a payload is sent on endpoint websocket "paused"
      """
      {"tenant":"beta","seq":2}
      """
    Then endpoint websocket "paused" acknowledges with "completed" cause "none"
    When a payload is sent on endpoint websocket "late"
      """
      {"ready":true}
      """
    And a payload is sent on endpoint websocket "late"
      """
      {"tenant":"gamma","seq":2}
      """
    Then endpoint websocket "late" acknowledges with "completed" cause "none"
    And within "60s" the relay subscription receives the "seq" values of each "tenant" exactly once in order
      """
      eta: 1 2
      acme: 1 2
      beta: 1 2
      gamma: 1 2
      """
    And the relay subscription does not receive a payload within "2s"

    Examples:
      | nodes | intake |
      | 1     | node-1 |
      | 3     | node-3 |

  # REJECT RETRY AFTER turns clients away with its declared delay for as long as the ingestor has no
  # running copy. A connection that sends nothing meanwhile is not turned away. One that sends data is,
  # also while it still signals: the endpoint accepts data from the first frame, so closing is the only
  # way to tell the client that a frame was not taken. Where the endpoint answers each frame, the answer
  # says so instead, and the connection stays open.
  @websocket_endpoint_rebuild_reject
  Scenario Outline: A rejecting WebSocket endpoint names its delay until its ingestor's next copy runs on <nodes> nodes
    Given a <nodes> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge ws-rebuild-{{test_id}}.example.com;
      CREATE WEBSOCKETS ENDPOINT ingress ON edge PATH '/events';
      CREATE WEBSOCKETS ENDPOINT INGESTOR source FROM ingress MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 3s DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE SIGNALING PROTOCOL greeting FORMAT JSON
        ON CONNECT ACCEPT DATA SEND JAQ '{"ready":true}' WAIT JAQ '.ready == true' TIMEOUT 2m;
      CREATE WEBSOCKETS ENDPOINT greeted ON edge PATH '/greeted' WITH SIGNALING PROTOCOL greeting;
      CREATE WEBSOCKETS ENDPOINT INGESTOR greeted_source FROM greeted MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 3s DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WEBSOCKETS ENDPOINT answered ON edge PATH '/answered' WITH SIGNALING PROTOCOL greeting;
      CREATE WEBSOCKETS ENDPOINT INGESTOR answered_source FROM answered MODE ACK MAX 8 ACK TIMEOUT 2m
        ON QUIESCE REJECT RETRY AFTER 3s DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION observed TO events;
      """
    And endpoint websocket "quiet" is opened on node "<intake>" host "ws-rebuild-{{test_id}}.example.com" path "/events"
    And a payload is sent on endpoint websocket "quiet"
      """
      {"tenant":"eta","seq":1}
      """
    Then endpoint websocket "quiet" answers a ping within "30s"
    When endpoint websocket "talking" is opened on node "<intake>" host "ws-rebuild-{{test_id}}.example.com" path "/events"
    And endpoint websocket "signaling" is opened on node "<intake>" host "ws-rebuild-{{test_id}}.example.com" path "/greeted"
    Then endpoint websocket "signaling" receives a JSON frame
      """
      {"ready":true}
      """
    When a payload is sent on endpoint websocket "signaling"
      """
      {"tenant":"beta","seq":1}
      """
    And endpoint websocket "answered" is opened on node "<intake>" host "ws-rebuild-{{test_id}}.example.com" path "/answered"
    Then endpoint websocket "answered" receives a JSON frame
      """
      {"ready":true}
      """
    When a payload is sent on endpoint websocket "answered"
      """
      {"ready":true}
      """
    And a payload is sent on endpoint websocket "answered"
      """
      {"tenant":"gamma","seq":1}
      """
    Then endpoint websocket "answered" acknowledges with "completed" cause "none"
    When the teardown of domain "{{domain}}" on node "<intake>" holds
    And the ingestor start of domain "{{domain}}" on node "<intake>" holds
    And these Plexus commands begin executing in the background
      """
      ALTER PARAMETRIZER by_tenant SET MAX BRANCHES 2048;
      """
    Then the teardown of domain "{{domain}}" on node "<intake>" reaches its hold
    And a WebSocket upgrade on node "<intake>" host "ws-rebuild-{{test_id}}.example.com" path "/events" answers HTTP 503 asking to retry after "3"
    When a payload is sent on endpoint websocket "talking"
      """
      {"tenant":"acme","seq":1}
      """
    Then endpoint websocket "talking" closes with retry code 1013
    When a payload is sent on endpoint websocket "signaling"
      """
      {"tenant":"beta","seq":2}
      """
    Then endpoint websocket "signaling" closes with retry code 1013
    When a payload is sent on endpoint websocket "answered"
      """
      {"tenant":"gamma","seq":2}
      """
    Then endpoint websocket "answered" acknowledges with "not_admitted" cause "suspended"
    When the teardown of domain "{{domain}}" on node "<intake>" leaves its hold
    Then the ingestor start of domain "{{domain}}" on node "<intake>" reaches its hold
    And a WebSocket upgrade on node "<intake>" host "ws-rebuild-{{test_id}}.example.com" path "/events" answers HTTP 503 asking to retry after "3"
    When a payload is sent on endpoint websocket "answered"
      """
      {"tenant":"gamma","seq":2}
      """
    Then endpoint websocket "answered" acknowledges with "not_admitted" cause "suspended"
    When the ingestor start of domain "{{domain}}" on node "<intake>" leaves its hold
    Then within "90s" the background Plexus execution reaches a successful outcome
    When a payload is sent on endpoint websocket "quiet"
      """
      {"tenant":"eta","seq":2}
      """
    Then endpoint websocket "quiet" answers a ping within "30s"
    When a payload is sent on endpoint websocket "answered"
      """
      {"tenant":"gamma","seq":2}
      """
    Then endpoint websocket "answered" acknowledges with "completed" cause "none"
    And within "60s" the relay subscription receives the "seq" values of each "tenant" exactly once in order
      """
      eta: 1 2
      beta: 1
      gamma: 1 2
      """
    And the relay subscription does not receive a payload within "2s"

    Examples:
      | nodes | intake |
      | 1     | node-1 |
      | 3     | node-3 |

  # Altering an ingestor pauses only that ingestor, and its next copy starts before the pause ends.
  @websocket_endpoint_alteration
  Scenario Outline: A WebSocket client streams frames of two branches through a change of its ingestor on <nodes> nodes
    Given entity gate deadline is configured as "30s"
    And a <nodes> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE WIRE JSON CODEC next_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge ws-rebuild-{{test_id}}.example.com;
      CREATE WEBSOCKETS ENDPOINT ingress ON edge PATH '/events';
      CREATE WEBSOCKETS ENDPOINT INGESTOR source FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION observed TO events;
      """
    And endpoint websocket "early" is opened on node "<intake>" host "ws-rebuild-{{test_id}}.example.com" path "/events"
    And a payload is sent on endpoint websocket "early"
      """
      {"tenant":"eta","seq":1}
      """
    And a payload is sent on endpoint websocket "early"
      """
      {"tenant":"acme","seq":1}
      """
    Then endpoint websocket "early" answers a ping within "30s"
    Given the entity gate for domain "{{domain}}" pauses after engagement
    When these Plexus commands begin executing in the background
      """
      ALTER WEBSOCKETS ENDPOINT INGESTOR source SET DECODE USING next_codec;
      """
    Then the entity gate pause for domain "{{domain}}" is reached
    When a payload is sent on endpoint websocket "early"
      """
      {"tenant":"eta","seq":2}
      """
    And a payload is sent on endpoint websocket "early"
      """
      {"tenant":"acme","seq":2}
      """
    Then endpoint websocket "early" answers a ping within "30s"
    When the entity gate pause for domain "{{domain}}" is released
    Then the background Plexus execution succeeds
    When a payload is sent on endpoint websocket "early"
      """
      {"tenant":"eta","seq":3}
      """
    And a payload is sent on endpoint websocket "early"
      """
      {"tenant":"acme","seq":3}
      """
    Then endpoint websocket "early" answers a ping within "30s"
    And within "60s" the relay subscription receives the "seq" values of each "tenant" exactly once in order
      """
      eta: 1 2 3
      acme: 1 2 3
      """
    And the relay subscription does not receive a payload within "2s"

    Examples:
      | nodes | intake |
      | 1     | node-1 |
      | 3     | node-3 |

  # A client learns its terms when it connects: the address, how the endpoint signals, and whether its
  # frames are answered. A statement that changes one of them closes the connection at its next frame,
  # which no ingestor takes. The client connects again, finds the new terms and sends the frame again.
  @websocket_endpoint_changed_terms
  Scenario Outline: A WebSocket connection closes at its next frame once a statement changed <changed> on <nodes> nodes
    Given entity gate deadline is configured as "30s"
    And a <nodes> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge ws-rebuild-{{test_id}}.example.com;
      CREATE SIGNALING PROTOCOL greeting FORMAT JSON
        ON CONNECT ACCEPT DATA SEND JAQ '{"ready":true}' WAIT JAQ '.ready == true' TIMEOUT 2m;
      CREATE WEBSOCKETS ENDPOINT ingress ON edge PATH '/events' WITH SIGNALING PROTOCOL greeting;
      CREATE WEBSOCKETS ENDPOINT moved ON edge PATH '/moved' WITH SIGNALING PROTOCOL greeting;
      CREATE WEBSOCKETS ENDPOINT INGESTOR source FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION observed TO events;
      """
    And endpoint websocket "early" is opened on node "<intake>" host "ws-rebuild-{{test_id}}.example.com" path "/events"
    Then endpoint websocket "early" receives a JSON frame
      """
      {"ready":true}
      """
    When a payload is sent on endpoint websocket "early"
      """
      {"ready":true}
      """
    And a payload is sent on endpoint websocket "early"
      """
      {"tenant":"eta","seq":1}
      """
    And a payload is sent on endpoint websocket "early"
      """
      {"tenant":"acme","seq":1}
      """
    Then endpoint websocket "early" answers a ping within "30s"
    When endpoint websocket "signaling" is opened on node "<intake>" host "ws-rebuild-{{test_id}}.example.com" path "/events"
    Then endpoint websocket "signaling" receives a JSON frame
      """
      {"ready":true}
      """
    When these Plexus commands are executed on the leader node
      """
      <statement>
      """
    And a payload is sent on endpoint websocket "early"
      """
      {"tenant":"eta","seq":2}
      """
    Then endpoint websocket "early" closes with retry code 1013
    When a payload is sent on endpoint websocket "signaling"
      """
      {"tenant":"acme","seq":2}
      """
    Then endpoint websocket "signaling" closes with retry code 1013
    When endpoint websocket "again" is opened on node "<intake>" host "ws-rebuild-{{test_id}}.example.com" path "<path>"
    Then endpoint websocket "again" receives a JSON frame
      """
      <greeting>
      """
    When a payload is sent on endpoint websocket "again"
      """
      {"ready":true}
      """
    And a payload is sent on endpoint websocket "again"
      """
      {"tenant":"eta","seq":2}
      """
    And a payload is sent on endpoint websocket "again"
      """
      {"tenant":"acme","seq":2}
      """
    Then within "60s" the relay subscription receives the "seq" values of each "tenant" exactly once in order
      """
      eta: 1 2
      acme: 1 2
      """
    And the relay subscription does not receive a payload within "2s"

    @websocket_endpoint_changed_replies
    Examples: The ingestor answers its frames
      | nodes | intake | changed                     | path    | greeting       | statement                                                                                                                            |
      | 1     | node-1 | whether frames are answered | /events | {"ready":true} | ALTER WEBSOCKETS ENDPOINT INGESTOR source SET MODE ACK MAX 8 ACK TIMEOUT 30s, SET QUIESCE BUFFER MAX SIZE 1MiB RESPOND AFTER RESUME; |
      | 3     | node-3 | whether frames are answered | /events | {"ready":true} | ALTER WEBSOCKETS ENDPOINT INGESTOR source SET MODE ACK MAX 8 ACK TIMEOUT 30s, SET QUIESCE BUFFER MAX SIZE 1MiB RESPOND AFTER RESUME; |

    @websocket_endpoint_changed_address
    Examples: The ingestor reads another endpoint
      | nodes | intake | changed                         | path   | greeting       | statement                                                                                                               |
      | 1     | node-1 | the endpoint its ingestor reads | /moved | {"ready":true} | ALTER WEBSOCKETS ENDPOINT INGESTOR source SET FROM moved MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE; |
      | 3     | node-3 | the endpoint its ingestor reads | /moved | {"ready":true} | ALTER WEBSOCKETS ENDPOINT INGESTOR source SET FROM moved MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE; |

    @websocket_endpoint_changed_signaling
    Examples: The endpoint signals otherwise
      | nodes | intake | changed                | path    | greeting    | statement                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
      | 1     | node-1 | the signaling protocol | /events | {"ready":2} | BEGIN; DROP INGESTOR source; DROP ENDPOINT ingress; DROP ENDPOINT moved; DROP SIGNALING PROTOCOL greeting; CREATE SIGNALING PROTOCOL greeting FORMAT JSON ON CONNECT ACCEPT DATA SEND JAQ '{"ready":2}' WAIT JAQ '.ready == true' TIMEOUT 2m; CREATE WEBSOCKETS ENDPOINT ingress ON edge PATH '/events' WITH SIGNALING PROTOCOL greeting; CREATE WEBSOCKETS ENDPOINT INGESTOR source FROM ingress MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE; COMMIT; |
      | 3     | node-3 | the signaling protocol | /events | {"ready":2} | BEGIN; DROP INGESTOR source; DROP ENDPOINT ingress; DROP ENDPOINT moved; DROP SIGNALING PROTOCOL greeting; CREATE SIGNALING PROTOCOL greeting FORMAT JSON ON CONNECT ACCEPT DATA SEND JAQ '{"ready":2}' WAIT JAQ '.ready == true' TIMEOUT 2m; CREATE WEBSOCKETS ENDPOINT ingress ON edge PATH '/events' WITH SIGNALING PROTOCOL greeting; CREATE WEBSOCKETS ENDPOINT INGESTOR source FROM ingress MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant FLUSH IMMEDIATE; COMMIT; |

  # Several ingestors can read one endpoint, and each takes every frame a connection sends. Once a
  # statement dropped one of them, the others decide what the client is told: no frame fails because an
  # ingestor is gone. When the last ingestor that answers is dropped, the connection closes at its next
  # frame, which no ingestor takes. Its client would otherwise wait for an answer that never comes.
  @websocket_endpoint_ingestors_dropped
  Scenario Outline: A WebSocket client goes on with the ingestors a drop leaves while one still answers on <nodes> nodes, first <first>
    Given entity gate deadline is configured as "30s"
    And a <nodes> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY copies SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge ws-rebuild-{{test_id}}.example.com;
      CREATE SIGNALING PROTOCOL greeting FORMAT JSON
        ON CONNECT ACCEPT DATA SEND JAQ '{"ready":true}' WAIT JAQ '.ready == true' TIMEOUT 2m;
      CREATE WEBSOCKETS ENDPOINT ingress ON edge PATH '/events' WITH SIGNALING PROTOCOL greeting;
      CREATE WEBSOCKETS ENDPOINT INGESTOR quiet_source FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WEBSOCKETS ENDPOINT INGESTOR answering_source FROM ingress MODE ACK MAX 8 ACK TIMEOUT 2m
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND AFTER RESUME DECODE USING event_codec
        TO copies INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WEBSOCKETS ENDPOINT INGESTOR other_source FROM ingress MODE ACK MAX 8 ACK TIMEOUT 2m
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND AFTER RESUME DECODE USING event_codec
        TO copies INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION observed TO events;
      """
    And endpoint websocket "early" is opened on node "<intake>" host "ws-rebuild-{{test_id}}.example.com" path "/events"
    Then endpoint websocket "early" receives a JSON frame
      """
      {"ready":true}
      """
    When a payload is sent on endpoint websocket "early"
      """
      {"ready":true}
      """
    And a payload is sent on endpoint websocket "early"
      """
      {"tenant":"eta","seq":1}
      """
    Then endpoint websocket "early" acknowledges with "completed" cause "none"
    When these Plexus commands are executed on the leader node
      """
      <first_statement>
      """
    And a payload is sent on endpoint websocket "early"
      """
      {"tenant":"acme","seq":1}
      """
    Then endpoint websocket "early" acknowledges with "completed" cause "none"
    When these Plexus commands are executed on the leader node
      """
      <second_statement>
      """
    And a payload is sent on endpoint websocket "early"
      """
      {"tenant":"eta","seq":2}
      """
    Then endpoint websocket "early" closes with retry code 1013
    When endpoint websocket "again" is opened on node "<intake>" host "ws-rebuild-{{test_id}}.example.com" path "/events"
    Then endpoint websocket "again" receives a JSON frame
      """
      {"ready":true}
      """
    When a payload is sent on endpoint websocket "again"
      """
      {"ready":true}
      """
    And a payload is sent on endpoint websocket "again"
      """
      {"tenant":"eta","seq":2}
      """
    And a payload is sent on endpoint websocket "again"
      """
      {"tenant":"acme","seq":2}
      """
    Then within "60s" the relay subscription receives the "seq" values of each "tenant" exactly once in order
      """
      eta: 1 2
      acme: 1 2
      """
    And the relay subscription does not receive a payload within "2s"

    Examples:
      | nodes | intake | first                  | first_statement                                                                                | second_statement                                                                                   |
      | 1     | node-1 | while the domain runs  | DROP INGESTOR other_source;                                                                    | BEGIN; DROP INGESTOR answering_source; ALTER PARAMETRIZER by_tenant SET MAX BRANCHES 2048; COMMIT; |
      | 3     | node-3 | while the domain runs  | DROP INGESTOR other_source;                                                                    | BEGIN; DROP INGESTOR answering_source; ALTER PARAMETRIZER by_tenant SET MAX BRANCHES 2048; COMMIT; |
      | 1     | node-1 | while the domain waits | BEGIN; DROP INGESTOR other_source; ALTER PARAMETRIZER by_tenant SET MAX BRANCHES 2048; COMMIT; | DROP INGESTOR answering_source;                                                                    |
      | 3     | node-3 | while the domain waits | BEGIN; DROP INGESTOR other_source; ALTER PARAMETRIZER by_tenant SET MAX BRANCHES 2048; COMMIT; | DROP INGESTOR answering_source;                                                                    |

  # What a client sends during a pause waits at every ingestor of its endpoint. When the statement that
  # paused the domain drops one of them, the others still deliver what waits, and the client has to
  # hear that: one told that its data failed sends it again, and they would deliver it twice. A held
  # publish keeps the pause open until the data waits.
  @websocket_endpoint_ingestor_dropped_under_a_frame
  Scenario Outline: What waits at an ingestor a statement drops is answered by the ingestors that stay on <nodes> nodes
    Given HTTP receiver "held" is running
    And HTTP receiver "held" answers unscripted requests with "hold response until released"
    And a <nodes> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY copies SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY reports SCHEMA event UNPARAMETRIZED;
      CREATE RELAY late_reports SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge ws-rebuild-{{test_id}}.example.com;
      CREATE SIGNALING PROTOCOL greeting FORMAT JSON
        ON CONNECT ACCEPT DATA SEND JAQ '{"ready":true}' WAIT JAQ '.ready == true' TIMEOUT 2m;
      CREATE WEBSOCKETS ENDPOINT stream ON edge PATH '/stream' WITH SIGNALING PROTOCOL greeting;
      CREATE WEBSOCKETS ENDPOINT INGESTOR leaving_stream FROM stream MODE ACK MAX 8 ACK TIMEOUT 2m
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND AFTER RESUME DECODE USING event_codec
        TO copies INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WEBSOCKETS ENDPOINT INGESTOR staying_stream FROM stream MODE ACK MAX 8 ACK TIMEOUT 2m
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND AFTER RESUME DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT posts ON edge PATH '/posts';
      CREATE HTTP ENDPOINT INGESTOR leaving_posts FROM posts MODE ACK MAX 8 ACK TIMEOUT 2m
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND AFTER RESUME DECODE USING event_codec
        TO copies INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR staying_posts FROM posts MODE ACK MAX 8 ACK TIMEOUT 2m
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND AFTER RESUME DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT reports_in ON edge PATH '/reports';
      CREATE HTTP ENDPOINT INGESTOR reports_source FROM reports_in MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO reports INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT held_api CONFIG {
        'endpoint' = '{{http_receiver.held}}', 'timeout_ms' = 120000
      };
      CREATE HTTP REQUEST EMITTER published FROM reports
        ATTACHED
        TO held_api METHOD 'POST' PATH '/reports'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 1s MAX 1m WITHOUT BODY
        FLUSH IMMEDIATE;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION observed TO events;
      """
    And endpoint websocket "sensor" is opened on node "<intake>" host "ws-rebuild-{{test_id}}.example.com" path "/stream"
    Then endpoint websocket "sensor" receives a JSON frame
      """
      {"ready":true}
      """
    When a payload is sent on endpoint websocket "sensor"
      """
      {"ready":true}
      """
    And a payload is sent on endpoint websocket "sensor"
      """
      {"tenant":"eta","seq":1}
      """
    Then endpoint websocket "sensor" acknowledges with "completed" cause "none"
    When endpoint request "report" is posted on node "<intake>" host "ws-rebuild-{{test_id}}.example.com" path "/reports"
      """
      {"tenant":"eta","seq":1}
      """
    Then endpoint request "report" answers HTTP 202
    And HTTP receiver "held" eventually receives at least 1 request
    When these Plexus commands begin executing in the background as "drop"
      """
      BEGIN;
      ALTER HTTP REQUEST EMITTER published ADD FROM late_reports;
      DROP INGESTOR leaving_stream;
      DROP INGESTOR leaving_posts;
      COMMIT;
      """
    Then background Plexus execution "drop" is still running after "2s"
    And within "30s" node "<intake>" eventually reports describe ingestor "leaving_stream" as "status: quiesced"
    And within "30s" node "<intake>" eventually reports describe ingestor "staying_stream" as "status: quiesced"
    When a payload is sent on endpoint websocket "sensor"
      """
      {"tenant":"acme","seq":1}
      """
    And endpoint request "waiting" is posted on node "<intake>" host "ws-rebuild-{{test_id}}.example.com" path "/posts"
      """
      {"tenant":"zeta","seq":1}
      """
    Then within "15s" node "<intake>" eventually reports describe ingestor "leaving_stream" as "nervix_ingestor_quiesce_buffered_records: 1"
    And within "15s" node "<intake>" eventually reports describe ingestor "staying_stream" as "nervix_ingestor_quiesce_buffered_records: 1"
    And within "15s" node "<intake>" eventually reports describe ingestor "leaving_posts" as "nervix_ingestor_quiesce_buffered_records: 1"
    And within "15s" node "<intake>" eventually reports describe ingestor "staying_posts" as "nervix_ingestor_quiesce_buffered_records: 1"
    When HTTP receiver "held" releases its held responses with "respond 204"
    Then within "60s" background Plexus execution "drop" reaches a successful outcome
    And the last command output contains
      """
      ingestor 'leaving_stream' discarded retained payloads (1), state removed
      """
    And endpoint websocket "sensor" acknowledges with "completed" cause "none"
    And endpoint request "waiting" answers HTTP 200 with "completed" cause "none"
    When a payload is sent on endpoint websocket "sensor"
      """
      {"tenant":"eta","seq":2}
      """
    Then endpoint websocket "sensor" acknowledges with "completed" cause "none"
    And within "60s" the relay subscription receives the "seq" values of each "tenant" exactly once in order
      """
      eta: 1 2
      acme: 1
      zeta: 1
      """
    And the relay subscription does not receive a payload within "2s"

    Examples:
      | nodes | intake |
      | 1     | node-1 |
      | 3     | node-3 |

  # A transaction can drop an endpoint's ingestor and pause the domain for another change. No copy of
  # the ingestor starts after such a pause, so the endpoint must take nothing in its name: a client
  # told that its data was taken would lose it.
  @endpoint_ingestor_dropped_in_a_pause
  Scenario Outline: An endpoint turns its clients away once a statement that pauses its domain dropped its ingestor on <nodes> nodes
    Given a <nodes> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge ws-rebuild-{{test_id}}.example.com;
      CREATE WEBSOCKETS ENDPOINT stream ON edge PATH '/stream';
      CREATE WEBSOCKETS ENDPOINT INGESTOR stream_source FROM stream MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT posts ON edge PATH '/posts';
      CREATE HTTP ENDPOINT INGESTOR posts_source FROM posts MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION observed TO events;
      """
    And endpoint websocket "sensor" is opened on node "<intake>" host "ws-rebuild-{{test_id}}.example.com" path "/stream"
    And a payload is sent on endpoint websocket "sensor"
      """
      {"tenant":"eta","seq":1}
      """
    And a payload is sent on endpoint websocket "sensor"
      """
      {"tenant":"acme","seq":1}
      """
    Then endpoint websocket "sensor" answers a ping within "30s"
    When these Plexus commands are executed on the leader node
      """
      BEGIN;
      DROP INGESTOR stream_source;
      DROP INGESTOR posts_source;
      ALTER PARAMETRIZER by_tenant SET MAX BRANCHES 2048;
      COMMIT;
      """
    And endpoint request "late" is posted on node "<intake>" host "ws-rebuild-{{test_id}}.example.com" path "/posts"
      """
      {"tenant":"eta","seq":2}
      """
    Then endpoint request "late" answers HTTP 503
    When a payload is sent on endpoint websocket "sensor"
      """
      {"tenant":"acme","seq":2}
      """
    Then endpoint websocket "sensor" closes with retry code 1013
    And within "60s" the relay subscription receives the "seq" values of each "tenant" exactly once in order
      """
      eta: 1
      acme: 1
      """
    And the relay subscription does not receive a payload within "2s"

    Examples:
      | nodes | intake |
      | 1     | node-1 |
      | 3     | node-3 |

  # Several ingestors can read one endpoint, and some of them may answer while others do not. During a
  # pause an ingestor that does not answer keeps a frame as it arrives, while the client waits for the
  # ones that do. A client that sends its next frame meanwhile is not turned away: an ingestor has its
  # first frame already, so sending that frame again on a new connection would deliver it twice. The
  # next frame waits for its turn.
  @websocket_endpoint_mixed_replies
  Scenario Outline: A client that sends on during a pause keeps its connection once an ingestor kept its frame on <nodes> nodes
    Given a <nodes> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge ws-rebuild-{{test_id}}.example.com;
      CREATE SIGNALING PROTOCOL greeting FORMAT JSON
        ON CONNECT ACCEPT DATA SEND JAQ '{"ready":true}' WAIT JAQ '.ready == true' TIMEOUT 2m;
      CREATE WEBSOCKETS ENDPOINT ingress ON edge PATH '/events' WITH SIGNALING PROTOCOL greeting;
      CREATE WEBSOCKETS ENDPOINT INGESTOR answering_source FROM ingress MODE ACK MAX 8 ACK TIMEOUT 2m
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND AFTER RESUME DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WEBSOCKETS ENDPOINT INGESTOR quiet_source FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL SET tenant = concat('quiet-', input.tenant)
        PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SUBSCRIPTION observed TO events;
      """
    And endpoint websocket "sensor" is opened on node "<intake>" host "ws-rebuild-{{test_id}}.example.com" path "/events"
    Then endpoint websocket "sensor" receives a JSON frame
      """
      {"ready":true}
      """
    When a payload is sent on endpoint websocket "sensor"
      """
      {"ready":true}
      """
    And a payload is sent on endpoint websocket "sensor"
      """
      {"tenant":"eta","seq":1}
      """
    Then endpoint websocket "sensor" acknowledges with "completed" cause "none"
    When the teardown of domain "{{domain}}" on node "<intake>" holds
    And these Plexus commands begin executing in the background
      """
      ALTER PARAMETRIZER by_tenant SET MAX BRANCHES 2048;
      """
    Then the teardown of domain "{{domain}}" on node "<intake>" reaches its hold
    When a payload is sent on endpoint websocket "sensor"
      """
      {"tenant":"eta","seq":2}
      """
    And a payload is sent on endpoint websocket "sensor"
      """
      {"tenant":"acme","seq":1}
      """
    Then endpoint websocket "sensor" stays open and silent for "2s"
    When the teardown of domain "{{domain}}" on node "<intake>" leaves its hold
    Then within "90s" the background Plexus execution reaches a successful outcome
    And endpoint websocket "sensor" acknowledges with "completed" cause "none"
    And endpoint websocket "sensor" acknowledges with "completed" cause "none"
    When a payload is sent on endpoint websocket "sensor"
      """
      {"tenant":"eta","seq":3}
      """
    Then endpoint websocket "sensor" acknowledges with "completed" cause "none"
    And within "60s" the relay subscription receives the "seq" values of each "tenant" exactly once in order
      """
      eta: 1 2 3
      acme: 1
      quiet-eta: 1 2 3
      quiet-acme: 1
      """
    And the relay subscription does not receive a payload within "2s"

    Examples:
      | nodes | intake |
      | 1     | node-1 |
      | 3     | node-3 |

  # Altering an ingestor holds it for as long as ENTITY_GATE_DEADLINE allows. A slow node may start the
  # ingestor's next copy only after that. What the endpoint took during the hold still belongs to the
  # ingestor, so its next copy delivers it. A connection, a new client or a request that arrives after
  # the hold waits for that copy.
  @endpoint_alteration_outlasts_its_hold
  Scenario Outline: An endpoint delivers what it kept during an alteration that outlasts its hold on <nodes> nodes
    Given a <nodes> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE WIRE JSON CODEC next_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge ws-rebuild-{{test_id}}.example.com;
      CREATE WEBSOCKETS ENDPOINT stream ON edge PATH '/stream';
      CREATE WEBSOCKETS ENDPOINT INGESTOR stream_source FROM stream MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT posts ON edge PATH '/posts';
      CREATE HTTP ENDPOINT INGESTOR posts_source FROM posts MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER CLUSTER SET ENTITY_GATE_DEADLINE = 20s;
      CREATE SUBSCRIPTION observed TO events;
      """
    And endpoint websocket "early" is opened on node "<intake>" host "ws-rebuild-{{test_id}}.example.com" path "/stream"
    And a payload is sent on endpoint websocket "early"
      """
      {"tenant":"eta","seq":1}
      """
    Then endpoint websocket "early" answers a ping within "30s"
    When the ingestor start of domain "{{domain}}" on node "<intake>" holds
    And these Plexus commands begin executing in the background
      """
      BEGIN;
      ALTER WEBSOCKETS ENDPOINT INGESTOR stream_source SET DECODE USING next_codec;
      ALTER HTTP ENDPOINT INGESTOR posts_source SET DECODE USING next_codec;
      COMMIT;
      """
    # The hold is on, and the intake node runs no copy of either ingestor.
    Then the ingestor start of domain "{{domain}}" on node "<intake>" reaches its hold
    When a payload is sent on endpoint websocket "early"
      """
      {"tenant":"eta","seq":2}
      """
    Then endpoint websocket "early" answers a ping within "10s"
    When endpoint request "kept" is posted on node "<intake>" host "ws-rebuild-{{test_id}}.example.com" path "/posts"
      """
      {"tenant":"acme","seq":1}
      """
    Then endpoint request "kept" answers HTTP 202
    # The hold ends at its deadline, before either ingestor's next copy starts.
    And within "60s" node "<intake>" eventually reports describe ingestor "stream_source" as "status: stopped"
    And within "60s" node "<intake>" eventually reports describe ingestor "posts_source" as "status: stopped"
    When a payload is sent on endpoint websocket "early"
      """
      {"tenant":"eta","seq":3}
      """
    Then endpoint websocket "early" stays open and silent for "2s"
    When endpoint websocket "late" is opened on node "<intake>" host "ws-rebuild-{{test_id}}.example.com" path "/stream"
    And a payload is sent on endpoint websocket "late"
      """
      {"tenant":"beta","seq":1}
      """
    Then endpoint websocket "late" stays open and silent for "2s"
    When endpoint request "late" is posted on node "<intake>" host "ws-rebuild-{{test_id}}.example.com" path "/posts"
      """
      {"tenant":"acme","seq":2}
      """
    Then endpoint request "late" has not answered within "2s"
    When the ingestor start of domain "{{domain}}" on node "<intake>" leaves its hold
    Then within "90s" the background Plexus execution reaches a terminal outcome
    And endpoint request "late" answers HTTP 202
    When a payload is sent on endpoint websocket "early"
      """
      {"tenant":"eta","seq":4}
      """
    And a payload is sent on endpoint websocket "late"
      """
      {"tenant":"beta","seq":2}
      """
    Then endpoint websocket "early" answers a ping within "30s"
    And endpoint websocket "late" answers a ping within "30s"
    And within "60s" the relay subscription receives the "seq" values of each "tenant" exactly once in order
      """
      eta: 1 2 3 4
      acme: 1 2
      beta: 1 2
      """
    And the relay subscription does not receive a payload within "2s"

    Examples:
      | nodes | intake |
      | 1     | node-1 |
      | 3     | node-3 |

  # A slow node may also reach the change only after the hold has ended. The ingestor's previous copy
  # then runs on until the node stops it, outside any hold. Its connections stay with the ingestor all
  # the same: each frame reaches every ingestor of the endpoint, and its client is told so only once
  # all of them delivered it.
  @websocket_endpoint_restart_after_its_hold
  Scenario Outline: A WebSocket client keeps every ingestor of its endpoint when one restarts after its hold on <nodes> nodes
    Given a <nodes> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE WIRE JSON CODEC next_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge ws-rebuild-{{test_id}}.example.com;
      CREATE SIGNALING PROTOCOL greeting FORMAT JSON
        ON CONNECT ACCEPT DATA SEND JAQ '{"ready":true}' WAIT JAQ '.ready == true' TIMEOUT 2m;
      CREATE WEBSOCKETS ENDPOINT ingress ON edge PATH '/events' WITH SIGNALING PROTOCOL greeting;
      CREATE WEBSOCKETS ENDPOINT INGESTOR steady_source FROM ingress MODE ACK MAX 8 ACK TIMEOUT 2m
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND AFTER RESUME DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE WEBSOCKETS ENDPOINT INGESTOR changing_source FROM ingress MODE ACK MAX 8 ACK TIMEOUT 2m
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND AFTER RESUME DECODE USING event_codec
        TO events INHERIT ALL SET tenant = concat('changing-', input.tenant)
        PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER CLUSTER SET ENTITY_GATE_DEADLINE = 10s;
      CREATE SUBSCRIPTION observed TO events;
      """
    And endpoint websocket "sensor" is opened on node "<intake>" host "ws-rebuild-{{test_id}}.example.com" path "/events"
    Then endpoint websocket "sensor" receives a JSON frame
      """
      {"ready":true}
      """
    When a payload is sent on endpoint websocket "sensor"
      """
      {"ready":true}
      """
    And a payload is sent on endpoint websocket "sensor"
      """
      {"tenant":"eta","seq":1}
      """
    Then endpoint websocket "sensor" acknowledges with "completed" cause "none"
    When runtime installation on node "<intake>" is paused
    And these Plexus commands begin executing in the background
      """
      ALTER WEBSOCKETS ENDPOINT INGESTOR changing_source SET DECODE USING next_codec;
      """
    Then node "<intake>" reaches its runtime installation pause
    # The hold ends at its deadline, while the intake node still runs the previous copy.
    And within "60s" node "<intake>" eventually reports describe ingestor "changing_source" as "status: running"
    When the ingestor start of domain "{{domain}}" on node "<intake>" holds
    And runtime installation on node "<intake>" is released
    # The previous copy has stopped, and the next one has not started.
    Then the ingestor start of domain "{{domain}}" on node "<intake>" reaches its hold
    When a payload is sent on endpoint websocket "sensor"
      """
      {"tenant":"acme","seq":1}
      """
    Then endpoint websocket "sensor" stays open and silent for "2s"
    When the ingestor start of domain "{{domain}}" on node "<intake>" leaves its hold
    Then within "90s" the background Plexus execution reaches a terminal outcome
    And endpoint websocket "sensor" acknowledges with "completed" cause "none"
    When a payload is sent on endpoint websocket "sensor"
      """
      {"tenant":"eta","seq":2}
      """
    Then endpoint websocket "sensor" acknowledges with "completed" cause "none"
    And within "60s" the relay subscription receives the "seq" values of each "tenant" exactly once in order
      """
      eta: 1 2
      acme: 1
      changing-eta: 1 2
      changing-acme: 1
      """
    And the relay subscription does not receive a payload within "2s"

    Examples:
      | nodes | intake |
      | 1     | node-1 |
      | 3     | node-3 |

  # The previous copy can also be delivering what the hold kept when the node stops it. A message of
  # several values leaves the ingestor value by value, so the stop finds it partly delivered. The copy
  # delivers the rest before it ends, and the client is told what became of its message, not that the
  # ingestor stopped.
  @endpoint_kept_payload_outlives_its_copy
  Scenario Outline: An endpoint delivers a kept message whole when its ingestor restarts in the middle of it on <nodes> nodes
    Given a <nodes> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE JAQ JSON CODEC stream_codec TO SCHEMA event WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      CREATE JAQ JSON CODEC posts_codec TO SCHEMA event WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      CREATE JAQ JSON CODEC next_codec TO SCHEMA event WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 2 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge ws-rebuild-{{test_id}}.example.com;
      CREATE SIGNALING PROTOCOL greeting FORMAT JSON
        ON CONNECT ACCEPT DATA SEND JAQ '{"ready":true}' WAIT JAQ '.ready == true' TIMEOUT 2m;
      CREATE WEBSOCKETS ENDPOINT stream ON edge PATH '/stream' WITH SIGNALING PROTOCOL greeting;
      CREATE WEBSOCKETS ENDPOINT INGESTOR stream_source FROM stream MODE ACK MAX 8 ACK TIMEOUT 2m
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND AFTER RESUME DECODE USING stream_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT posts ON edge PATH '/posts';
      CREATE HTTP ENDPOINT INGESTOR posts_source FROM posts MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING posts_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      START;
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER CLUSTER SET ENTITY_GATE_DEADLINE = 10s;
      CREATE SUBSCRIPTION observed TO events;
      """
    And endpoint websocket "sensor" is opened on node "<intake>" host "ws-rebuild-{{test_id}}.example.com" path "/stream"
    Then endpoint websocket "sensor" receives a JSON frame
      """
      {"ready":true}
      """
    When a payload is sent on endpoint websocket "sensor"
      """
      {"ready":true}
      """
    And a payload is sent on endpoint websocket "sensor"
      """
      {"tenant":"eta","seq":1}
      """
    Then endpoint websocket "sensor" acknowledges with "completed" cause "none"
    When runtime installation on node "<intake>" is paused
    And the decoding through codec "stream_codec" holds before value 1
    And the decoding through codec "posts_codec" holds before value 1
    And these Plexus commands begin executing in the background
      """
      BEGIN;
      ALTER WEBSOCKETS ENDPOINT INGESTOR stream_source SET DECODE USING next_codec;
      ALTER HTTP ENDPOINT INGESTOR posts_source SET DECODE USING next_codec;
      COMMIT;
      """
    Then node "<intake>" reaches its runtime installation pause
    When a payload is sent on endpoint websocket "sensor"
      """
      {"tenant":"eta","seq":2}
      {"tenant":"acme","seq":1}
      {"tenant":"eta","seq":3}
      """
    And endpoint request "kept" is posted on node "<intake>" host "ws-rebuild-{{test_id}}.example.com" path "/posts"
      """
      {"tenant":"posted-eta","seq":1}
      {"tenant":"posted-acme","seq":1}
      {"tenant":"posted-eta","seq":2}
      """
    Then endpoint request "kept" answers HTTP 202
    # The hold ends at its deadline. The previous copies still run, so they deliver what it kept.
    And the decoding through codec "stream_codec" reaches its hold
    And the decoding through codec "posts_codec" reaches its hold
    # The node now stops both copies, each with two values of its message still to decode.
    When runtime installation on node "<intake>" is released
    Then endpoint websocket "sensor" stays open and silent for "2s"
    When the decoding through codec "stream_codec" leaves its hold
    And the decoding through codec "posts_codec" leaves its hold
    Then endpoint websocket "sensor" acknowledges with "completed" cause "none"
    And within "90s" the background Plexus execution reaches a terminal outcome
    When a payload is sent on endpoint websocket "sensor"
      """
      {"tenant":"acme","seq":2}
      """
    Then endpoint websocket "sensor" acknowledges with "completed" cause "none"
    When endpoint request "next" is posted on node "<intake>" host "ws-rebuild-{{test_id}}.example.com" path "/posts"
      """
      {"tenant":"posted-acme","seq":2}
      """
    Then endpoint request "next" answers HTTP 202
    And within "60s" the relay subscription receives the "seq" values of each "tenant" exactly once in order
      """
      eta: 1 2 3
      acme: 1 2
      posted-eta: 1 2
      posted-acme: 1 2
      """
    And the relay subscription does not receive a payload within "2s"

    Examples:
      | nodes | intake |
      | 1     | node-1 |
      | 3     | node-3 |
