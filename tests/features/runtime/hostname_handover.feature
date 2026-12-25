@hostname_handover
Feature: A hostname passes from one domain to the next as a whole

  # orders gives up a hostname and billing takes it. A hostname belongs to one domain, so billing
  # declares it only once the release has finished, which it does without a node the cluster counts
  # as lost. Such a node that was behind both changes installs them at once when it returns. Up to one
  # moment it serves every path of the hostname as orders did, and from that moment on every path as
  # billing does. The moment comes once billing's intakes run, so no path is refused in between. The
  # names of the two domains sort in either order, and the paths they declare differ: one is shared,
  # one is the giver's alone, one the taker's alone, one has no ingestor, and one changes from a
  # WebSocket endpoint to an HTTP endpoint. Only a node that falls behind the rest of the cluster
  # learns of both changes at once, so this takes three nodes.
  Scenario Outline: A catch-up hands a whole hostname to the next domain, from <giver> to <taker>
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And node "node-1" eventually reports leader "node-1"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN <giver>_{{test_id}};
      CREATE UNPACED DOMAIN <taker>_{{test_id}};
      """
    And the active domain is "<giver>_{{test_id}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE SCHEMA request ( tag I64 );
      CREATE WIRE JSON SCHEMA request_wire MODE STRICT ( tag integer );
      CREATE WIRE JSON CODEC request_codec FROM WIRE SCHEMA request_wire TO SCHEMA request;
      CREATE RELAY requests SCHEMA request UNPARAMETRIZED;
      CREATE PLACEMENT on_leader DOMAIN WIDE REQUIRE NODES WHERE node.name = 'node-1';
      CREATE VHOST edge shop-{{test_id}}.example.com, shop-alias-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT shared ON edge PATH '/shared';
      CREATE HTTP ENDPOINT given ON edge PATH '/given';
      CREATE HTTP ENDPOINT idle ON edge PATH '/idle';
      CREATE WEBSOCKETS ENDPOINT stream ON edge PATH '/stream';
      CREATE HTTP ENDPOINT INGESTOR shared_intake FROM shared MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING request_codec
        TO requests INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR given_intake FROM given MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING request_codec
        TO requests INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE WEBSOCKETS ENDPOINT INGESTOR stream_intake FROM stream MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING request_codec
        TO requests INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      START;
      """
    And client "giver" is connected to the leader node
    When client "giver" executes these Plexus commands
      """
      CREATE SUBSCRIPTION giver_requests TO requests;
      """
    Given the active domain is "<taker>_{{test_id}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE SCHEMA request ( tag I64 );
      CREATE WIRE JSON SCHEMA request_wire MODE STRICT ( tag integer );
      CREATE WIRE JSON CODEC request_codec FROM WIRE SCHEMA request_wire TO SCHEMA request;
      CREATE RELAY requests SCHEMA request UNPARAMETRIZED;
      CREATE PLACEMENT on_leader DOMAIN WIDE REQUIRE NODES WHERE node.name = 'node-1';
      """
    And client "taker" is connected to the leader node
    When client "taker" executes these Plexus commands
      """
      CREATE SUBSCRIPTION taker_requests TO requests;
      """
    Then node "node-3" answers for host "shop-{{test_id}}.example.com" with this route set
      | path     | answer      |
      | /shared  | giver       |
      | /given   | giver       |
      | /claimed | missing     |
      | /idle    | unavailable |
      | /stream  | websocket   |
    When an endpoint websocket is opened on node "node-3" host "shop-{{test_id}}.example.com" path "/stream"
    And a payload is sent on the endpoint websocket
      """
      {"tag":-1}
      """
    Then within "30s" client "giver" receives a subscription payload
      """
      {"tag":-1}
      """
    # The node falls behind: the leader counts it as lost, and it installs nothing while the giver
    # releases the hostname and the taker claims it. Once it is back, it learns of both at once.
    When runtime installation on node "node-3" is paused
    And runtime installation on node "node-3" is paused after its first changed domain
    And runtime preparation on node "node-3" is paused
    And runtime readiness for domain "<taker>_{{test_id}}" on node "node-3" is paused
    And application health probes from node "node-1" to node "node-3" fail
    Then within "60s" node "node-1" reports node "node-3" lost
    And within "60s" node "node-1" holds no ingestor of domain "<giver>_{{test_id}}" committed on node "node-3"
    Given the active domain is "<giver>_{{test_id}}"
    When these Plexus commands are executed on the leader node
      """
      BEGIN;
      DROP INGESTOR shared_intake;
      DROP INGESTOR given_intake;
      DROP INGESTOR stream_intake;
      DROP ENDPOINT shared;
      DROP ENDPOINT given;
      DROP ENDPOINT idle;
      DROP ENDPOINT stream;
      DROP VHOST edge;
      COMMIT;
      """
    Then within "30s" node "node-3" holds domain "<giver>_{{test_id}}" committed without any route
    Given the active domain is "<taker>_{{test_id}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE VHOST edge shop-{{test_id}}.example.com, shop-alias-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT shared ON edge PATH '/shared';
      CREATE HTTP ENDPOINT claimed ON edge PATH '/claimed';
      CREATE HTTP ENDPOINT stream ON edge PATH '/stream';
      CREATE HTTP ENDPOINT INGESTOR shared_intake FROM shared MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING request_codec
        TO requests INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR claimed_intake FROM claimed MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING request_codec
        TO requests INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR stream_intake FROM stream MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING request_codec
        TO requests INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      START;
      """
    Then within "30s" node "node-3" holds domain "<taker>_{{test_id}}" committed as running
    When application health probes from node "node-1" to node "node-3" are restored
    Then within "60s" node "node-1" reports node "node-3" not lost
    And within "60s" node "node-3" holds every ingestor of domain "<taker>_{{test_id}}" committed on node "node-3"
    When runtime installation on node "node-3" is released
    # The node applied one of the two domains, and nothing of either shows.
    Then within "30s" node "node-3" reaches its runtime installation pause after its first changed domain
    And node "node-3" answers for host "shop-{{test_id}}.example.com" with this route set
      | path     | answer      |
      | /shared  | giver       |
      | /given   | giver       |
      | /claimed | missing     |
      | /idle    | unavailable |
      | /stream  | websocket   |
    When runtime installation on node "node-3" is released after its first changed domain
    # The node prepared both changes. The taker's ingestors do not run yet, so the giver still serves.
    Then node "node-3" reaches its runtime preparation pause
    And node "node-3" answers for host "shop-{{test_id}}.example.com" with this route set
      | path     | answer      |
      | /shared  | giver       |
      | /given   | giver       |
      | /claimed | missing     |
      | /idle    | unavailable |
      | /stream  | websocket   |
    And node "node-3" answers for host "shop-alias-{{test_id}}.example.com" with this route set
      | path     | answer      |
      | /shared  | giver       |
      | /given   | giver       |
      | /claimed | missing     |
      | /idle    | unavailable |
      | /stream  | websocket   |
    When a payload is sent on the endpoint websocket
      """
      {"tag":-2}
      """
    Then within "30s" client "giver" receives a subscription payload
      """
      {"tag":-2}
      """
    When runtime preparation on node "node-3" is released
    # The taker's ingestors run, and the whole hostname passed to it with them.
    Then within "60s" node "node-3" reaches its runtime readiness pause for domain "<taker>_{{test_id}}"
    And node "node-3" answers for host "shop-{{test_id}}.example.com" with this route set
      | path     | answer  |
      | /shared  | taker   |
      | /given   | missing |
      | /claimed | taker   |
      | /idle    | missing |
      | /stream  | taker   |
    And node "node-3" answers for host "shop-alias-{{test_id}}.example.com" with this route set
      | path     | answer  |
      | /shared  | taker   |
      | /given   | missing |
      | /claimed | taker   |
      | /idle    | missing |
      | /stream  | taker   |
    # The connection the giver accepted never reaches the taker.
    When a payload is sent on the endpoint websocket
      """
      {"tag":-3}
      """
    Then the endpoint websocket closes with retry code 1013
    When runtime readiness for domain "<taker>_{{test_id}}" on node "node-3" is released
    Then node "node-3" answers for host "shop-{{test_id}}.example.com" with this route set
      | path     | answer  |
      | /shared  | taker   |
      | /given   | missing |
      | /claimed | taker   |
      | /idle    | missing |
      | /stream  | taker   |

    Examples:
      | giver   | taker   |
      | orders  | billing |
      | catalog | parcels |

  # The certificate of a hostname passes with its routes. orders and billing each declare one of their
  # own for it, and the node that was behind prepares both changes at once. While orders still
  # answers, a handshake gets the certificate orders declared, and from the moment billing answers it
  # gets billing's. Only a node that falls behind the rest of the cluster learns of both changes at
  # once, so this takes three nodes.
  Scenario: A hostname's certificate passes with its routes
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And node "node-1" eventually reports leader "node-1"
    And node "node-1" has TLS resource directory "tls_giver" for hosts "secure-{{test_id}}.example.com"
    And node "node-1" has TLS resource directory "tls_taker" for hosts "secure-{{test_id}}.example.com"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN orders_{{test_id}};
      CREATE UNPACED DOMAIN billing_{{test_id}};
      """
    And the active domain is "orders_{{test_id}}"
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE tls_bundle;
      UPLOAD RESOURCE tls_bundle VERSION '{{tls_giver}}';
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA request ( tag I64 );
      CREATE WIRE JSON SCHEMA request_wire MODE STRICT ( tag integer );
      CREATE WIRE JSON CODEC request_codec FROM WIRE SCHEMA request_wire TO SCHEMA request;
      CREATE RELAY requests SCHEMA request UNPARAMETRIZED;
      CREATE PLACEMENT on_leader DOMAIN WIDE REQUIRE NODES WHERE node.name = 'node-1';
      CREATE VHOST edge secure-{{test_id}}.example.com WITH TLS tls_bundle VERSION 1;
      CREATE HTTP ENDPOINT shared ON edge PATH '/shared';
      CREATE HTTP ENDPOINT given ON edge PATH '/given';
      CREATE HTTP ENDPOINT INGESTOR shared_intake FROM shared MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING request_codec
        TO requests INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR given_intake FROM given MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING request_codec
        TO requests INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      START;
      """
    Given client "giver" is connected to the leader node
    When client "giver" executes these Plexus commands
      """
      CREATE SUBSCRIPTION giver_requests TO requests;
      """
    Given the active domain is "billing_{{test_id}}"
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE RESOURCE tls_bundle;
      UPLOAD RESOURCE tls_bundle VERSION '{{tls_taker}}';
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA request ( tag I64 );
      CREATE WIRE JSON SCHEMA request_wire MODE STRICT ( tag integer );
      CREATE WIRE JSON CODEC request_codec FROM WIRE SCHEMA request_wire TO SCHEMA request;
      CREATE RELAY requests SCHEMA request UNPARAMETRIZED;
      CREATE PLACEMENT on_leader DOMAIN WIDE REQUIRE NODES WHERE node.name = 'node-1';
      """
    Given client "taker" is connected to the leader node
    When client "taker" executes these Plexus commands
      """
      CREATE SUBSCRIPTION taker_requests TO requests;
      """
    Then node "node-3" answers for host "secure-{{test_id}}.example.com" with the certificate from resource directory "tls_giver" and this route set
      | path     | answer  |
      | /shared  | giver   |
      | /given   | giver   |
      | /claimed | missing |
    When runtime installation on node "node-3" is paused
    And runtime preparation on node "node-3" is paused
    And runtime readiness for domain "billing_{{test_id}}" on node "node-3" is paused
    And application health probes from node "node-1" to node "node-3" fail
    Then within "60s" node "node-1" reports node "node-3" lost
    And within "60s" node "node-1" holds no ingestor of domain "orders_{{test_id}}" committed on node "node-3"
    Given the active domain is "orders_{{test_id}}"
    When these Plexus commands are executed on the leader node
      """
      BEGIN;
      DROP INGESTOR shared_intake;
      DROP INGESTOR given_intake;
      DROP ENDPOINT shared;
      DROP ENDPOINT given;
      DROP VHOST edge;
      COMMIT;
      """
    Then within "30s" node "node-3" holds domain "orders_{{test_id}}" committed without any route
    Given the active domain is "billing_{{test_id}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE VHOST edge secure-{{test_id}}.example.com WITH TLS tls_bundle VERSION 1;
      CREATE HTTP ENDPOINT shared ON edge PATH '/shared';
      CREATE HTTP ENDPOINT claimed ON edge PATH '/claimed';
      CREATE HTTP ENDPOINT INGESTOR shared_intake FROM shared MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING request_codec
        TO requests INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR claimed_intake FROM claimed MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING request_codec
        TO requests INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      START;
      """
    Then within "30s" node "node-3" holds domain "billing_{{test_id}}" committed as running
    When application health probes from node "node-1" to node "node-3" are restored
    Then within "60s" node "node-1" reports node "node-3" not lost
    And within "60s" node "node-3" holds every ingestor of domain "billing_{{test_id}}" committed on node "node-3"
    When runtime installation on node "node-3" is released
    Then node "node-3" reaches its runtime preparation pause
    And node "node-3" answers for host "secure-{{test_id}}.example.com" with the certificate from resource directory "tls_giver" and this route set
      | path     | answer  |
      | /shared  | giver   |
      | /given   | giver   |
      | /claimed | missing |
    When runtime preparation on node "node-3" is released
    Then within "60s" node "node-3" reaches its runtime readiness pause for domain "billing_{{test_id}}"
    And node "node-3" answers for host "secure-{{test_id}}.example.com" with the certificate from resource directory "tls_taker" and this route set
      | path     | answer  |
      | /shared  | taker   |
      | /given   | missing |
      | /claimed | taker   |
    When runtime readiness for domain "billing_{{test_id}}" on node "node-3" is released
    Then the HTTPS listener of every node for host "secure-{{test_id}}.example.com" presents the certificate from resource directory "tls_taker"

  # orders gives the hostname up and every node installs that before anyone claims it. Nobody has the
  # hostname then, and no node goes on answering for orders until billing comes, which declares the
  # hostname only once it is free. Dropping an endpoint that no ingestor reads rebuilds nothing in the
  # domain, and the route is gone all the same.
  Scenario Outline: A released hostname answers nothing until another domain takes it on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN orders_{{test_id}};
      CREATE UNPACED DOMAIN billing_{{test_id}};
      """
    And the active domain is "orders_{{test_id}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE SCHEMA request ( tag I64 );
      CREATE WIRE JSON SCHEMA request_wire MODE STRICT ( tag integer );
      CREATE WIRE JSON CODEC request_codec FROM WIRE SCHEMA request_wire TO SCHEMA request;
      CREATE RELAY requests SCHEMA request UNPARAMETRIZED;
      CREATE VHOST edge shop-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT shared ON edge PATH '/shared';
      CREATE HTTP ENDPOINT given ON edge PATH '/given';
      CREATE HTTP ENDPOINT idle ON edge PATH '/idle';
      CREATE HTTP ENDPOINT INGESTOR shared_intake FROM shared MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING request_codec
        TO requests INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR given_intake FROM given MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING request_codec
        TO requests INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      START;
      """
    And client "giver" is connected to the leader node
    When client "giver" executes these Plexus commands
      """
      CREATE SUBSCRIPTION giver_requests TO requests;
      """
    Given the active domain is "billing_{{test_id}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE SCHEMA request ( tag I64 );
      CREATE WIRE JSON SCHEMA request_wire MODE STRICT ( tag integer );
      CREATE WIRE JSON CODEC request_codec FROM WIRE SCHEMA request_wire TO SCHEMA request;
      CREATE RELAY requests SCHEMA request UNPARAMETRIZED;
      """
    And client "taker" is connected to the leader node
    When client "taker" executes these Plexus commands
      """
      CREATE SUBSCRIPTION taker_requests TO requests;
      """
    Then node "<asked_node>" answers for host "shop-{{test_id}}.example.com" with this route set
      | path     | answer      |
      | /shared  | giver       |
      | /given   | giver       |
      | /claimed | missing     |
      | /idle    | unavailable |
    Given the active domain is "orders_{{test_id}}"
    When these Plexus commands are executed on the leader node
      """
      DROP ENDPOINT idle;
      """
    Then node "<asked_node>" answers for host "shop-{{test_id}}.example.com" with this route set
      | path     | answer  |
      | /shared  | giver   |
      | /given   | giver   |
      | /claimed | missing |
      | /idle    | missing |
    When these Plexus commands are executed on the leader node
      """
      BEGIN;
      DROP INGESTOR shared_intake;
      DROP INGESTOR given_intake;
      DROP ENDPOINT shared;
      DROP ENDPOINT given;
      DROP VHOST edge;
      COMMIT;
      """
    Then node "<asked_node>" answers for host "shop-{{test_id}}.example.com" with this route set
      | path     | answer  |
      | /shared  | missing |
      | /given   | missing |
      | /claimed | missing |
      | /idle    | missing |
    Given the active domain is "billing_{{test_id}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE VHOST edge shop-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT shared ON edge PATH '/shared';
      CREATE HTTP ENDPOINT claimed ON edge PATH '/claimed';
      CREATE HTTP ENDPOINT INGESTOR shared_intake FROM shared MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING request_codec
        TO requests INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR claimed_intake FROM claimed MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING request_codec
        TO requests INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      START;
      """
    Then node "<asked_node>" answers for host "shop-{{test_id}}.example.com" with this route set
      | path     | answer  |
      | /shared  | taker   |
      | /given   | missing |
      | /claimed | taker   |
      | /idle    | missing |

    Examples:
      | cluster_size | asked_node |
      | 1            | node-1     |
      | 3            | node-3     |

  # A stop takes the endpoints of orders away, and calling it off brings them back. This node learns
  # at once that the stop was called off, that orders then dropped its endpoints and that billing took
  # the hostname. It brings back nothing of what orders had before the stop. Only a node that falls
  # behind the rest of the cluster learns of these changes at once, so this takes three nodes.
  Scenario: A stop that is called off brings back no endpoint dropped since
    Given HTTP receiver "slow" is running
    And HTTP receiver "slow" answers unscripted requests with "hold response until released"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And node "node-1" eventually reports leader "node-1"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN orders_{{test_id}};
      CREATE UNPACED DOMAIN billing_{{test_id}};
      """
    And the active domain is "orders_{{test_id}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE SCHEMA request ( tag I64 );
      CREATE WIRE JSON SCHEMA request_wire MODE STRICT ( tag integer );
      CREATE WIRE JSON CODEC request_codec FROM WIRE SCHEMA request_wire TO SCHEMA request;
      CREATE RELAY requests SCHEMA request UNPARAMETRIZED;
      CREATE RELAY outgoing SCHEMA request UNPARAMETRIZED;
      CREATE PLACEMENT on_leader DOMAIN WIDE REQUIRE NODES WHERE node.name = 'node-1';
      CREATE VHOST edge shop-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT shared ON edge PATH '/shared';
      CREATE HTTP ENDPOINT given ON edge PATH '/given';
      CREATE HTTP ENDPOINT idle ON edge PATH '/idle';
      CREATE HTTP ENDPOINT confirmed ON edge PATH '/confirmed';
      CREATE HTTP ENDPOINT INGESTOR shared_intake FROM shared MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING request_codec
        TO requests INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR given_intake FROM given MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING request_codec
        TO requests INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR confirmed_intake FROM confirmed
        MODE ACK MAX 8 ACK TIMEOUT 5m
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING request_codec
        TO outgoing INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP CLIENT slow_api CONFIG {
        'endpoint' = '{{http_receiver.slow}}', 'timeout_ms' = 600000
      };
      CREATE HTTP REQUEST EMITTER published FROM outgoing
        ATTACHED
        TO slow_api METHOD 'POST' PATH '/requests'
          ON RESPONSE 2xx OK
          ON RESPONSE 403 MISCONFIGURED
          ON RESPONSE 401, 407, 408, 425, 429, 5xx RETRY
          ON RESPONSE 413 REFUSED AS DESTINATION LIMIT
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING request_codec
        INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      """
    And client "giver" is connected to the leader node
    When client "giver" executes these Plexus commands
      """
      CREATE SUBSCRIPTION giver_requests TO requests;
      """
    Given the active domain is "billing_{{test_id}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE SCHEMA request ( tag I64 );
      CREATE WIRE JSON SCHEMA request_wire MODE STRICT ( tag integer );
      CREATE WIRE JSON CODEC request_codec FROM WIRE SCHEMA request_wire TO SCHEMA request;
      CREATE RELAY requests SCHEMA request UNPARAMETRIZED;
      CREATE PLACEMENT on_leader DOMAIN WIDE REQUIRE NODES WHERE node.name = 'node-1';
      """
    And client "taker" is connected to the leader node
    When client "taker" executes these Plexus commands
      """
      CREATE SUBSCRIPTION taker_requests TO requests;
      """
    Then node "node-3" answers for host "shop-{{test_id}}.example.com" with this route set
      | path     | answer      |
      | /shared  | giver       |
      | /given   | giver       |
      | /claimed | missing     |
      | /idle    | unavailable |
    # The stop waits for this request, whose publish the receiver holds.
    When endpoint request "admitted" is posted on node "node-3" host "shop-{{test_id}}.example.com" path "/confirmed"
      """
      {"tag":-1}
      """
    Then HTTP receiver "slow" eventually receives at least 1 request
    Given the active domain is "orders_{{test_id}}"
    When these Plexus commands begin executing in the background as "stop"
      """
      STOP;
      """
    Then the only waiting operation id is eventually saved as placeholder "operation"
    And within "30s" node "node-3" answers http payload for host "shop-{{test_id}}.example.com" path "/given" as not routed
      """
      {"tag":-2}
      """
    And node "node-3" answers for host "shop-{{test_id}}.example.com" with this route set
      | path     | answer  |
      | /shared  | missing |
      | /given   | missing |
      | /claimed | missing |
      | /idle    | missing |
    # From here on the node installs nothing, and misses every change up to the claim.
    When runtime installation on node "node-3" is paused
    And these Plexus commands begin executing in the background as "call-off"
      """
      CANCEL '{{operation}}';
      """
    Then within "30s" background Plexus execution "stop" fails with "was cancelled by the CANCEL requested as"
    And node "node-3" reaches its runtime installation pause
    When runtime preparation on node "node-3" is paused
    And HTTP receiver "slow" releases its held responses with "respond 204"
    Then endpoint request "admitted" answers HTTP 200 with "completed" cause "none"
    # The leader counts the node as lost, so the release finishes without it.
    When application health probes from node "node-1" to node "node-3" fail
    Then within "60s" node "node-1" reports node "node-3" lost
    And within "60s" node "node-1" holds no ingestor of domain "orders_{{test_id}}" committed on node "node-3"
    When these Plexus commands are executed on the leader node
      """
      BEGIN;
      DROP INGESTOR shared_intake;
      DROP INGESTOR given_intake;
      DROP INGESTOR confirmed_intake;
      DROP ENDPOINT shared;
      DROP ENDPOINT given;
      DROP ENDPOINT idle;
      DROP ENDPOINT confirmed;
      DROP VHOST edge;
      COMMIT;
      """
    Then within "30s" node "node-3" holds domain "orders_{{test_id}}" committed without any route
    Given the active domain is "billing_{{test_id}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE VHOST edge shop-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT shared ON edge PATH '/shared';
      CREATE HTTP ENDPOINT claimed ON edge PATH '/claimed';
      CREATE HTTP ENDPOINT INGESTOR shared_intake FROM shared MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING request_codec
        TO requests INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR claimed_intake FROM claimed MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING request_codec
        TO requests INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      START;
      """
    Then within "30s" node "node-3" holds domain "billing_{{test_id}}" committed as running
    When application health probes from node "node-1" to node "node-3" are restored
    Then within "60s" node "node-1" reports node "node-3" not lost
    And within "60s" node "node-3" holds every ingestor of domain "billing_{{test_id}}" committed on node "node-3"
    When runtime installation on node "node-3" is released
    # Nobody answered the hostname any more, so it is billing's at once, and waits for its ingestors.
    Then node "node-3" reaches its runtime preparation pause
    And node "node-3" answers for host "shop-{{test_id}}.example.com" with this route set
      | path     | answer      |
      | /shared  | unavailable |
      | /given   | missing     |
      | /claimed | unavailable |
      | /idle    | missing     |
    When runtime preparation on node "node-3" is released
    Then within "120s" background Plexus execution "call-off" reaches a successful outcome
    And within "120s" node "node-3" answers node "node-1" the revisions node "node-1" made ready
    And node "node-3" answers for host "shop-{{test_id}}.example.com" with this route set
      | path     | answer  |
      | /shared  | taker   |
      | /given   | missing |
      | /claimed | taker   |
      | /idle    | missing |

  # orders gives up two hostnames. billing takes the first one with it, and nobody claims the second
  # one until later. The node has prepared that much, and activated nothing of it, when parcels claims
  # the second one. The newer change takes the place of the prepared one: orders goes on answering for
  # the first hostname until billing does, and the second one is gone until parcels has it. Only a
  # node that falls behind the rest of the cluster learns of a release and a claim at once, so this
  # takes three nodes.
  Scenario: A newer change overtakes the one that hands a hostname over
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And node "node-1" eventually reports leader "node-1"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN orders_{{test_id}};
      CREATE UNPACED DOMAIN billing_{{test_id}};
      CREATE UNPACED DOMAIN parcels_{{test_id}};
      """
    And the active domain is "orders_{{test_id}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE SCHEMA request ( tag I64 );
      CREATE WIRE JSON SCHEMA request_wire MODE STRICT ( tag integer );
      CREATE WIRE JSON CODEC request_codec FROM WIRE SCHEMA request_wire TO SCHEMA request;
      CREATE RELAY requests SCHEMA request UNPARAMETRIZED;
      CREATE PLACEMENT on_leader DOMAIN WIDE REQUIRE NODES WHERE node.name = 'node-1';
      CREATE VHOST shop shop-{{test_id}}.example.com;
      CREATE VHOST depot depot-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT shop_shared ON shop PATH '/shared';
      CREATE HTTP ENDPOINT shop_given ON shop PATH '/given';
      CREATE HTTP ENDPOINT depot_shared ON depot PATH '/shared';
      CREATE HTTP ENDPOINT depot_given ON depot PATH '/given';
      CREATE HTTP ENDPOINT INGESTOR shop_shared_intake FROM shop_shared MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING request_codec
        TO requests INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR shop_given_intake FROM shop_given MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING request_codec
        TO requests INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR depot_shared_intake FROM depot_shared MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING request_codec
        TO requests INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR depot_given_intake FROM depot_given MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING request_codec
        TO requests INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      START;
      """
    And client "giver" is connected to the leader node
    When client "giver" executes these Plexus commands
      """
      CREATE SUBSCRIPTION giver_requests TO requests;
      """
    Given the active domain is "billing_{{test_id}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE SCHEMA request ( tag I64 );
      CREATE WIRE JSON SCHEMA request_wire MODE STRICT ( tag integer );
      CREATE WIRE JSON CODEC request_codec FROM WIRE SCHEMA request_wire TO SCHEMA request;
      CREATE RELAY requests SCHEMA request UNPARAMETRIZED;
      CREATE PLACEMENT on_leader DOMAIN WIDE REQUIRE NODES WHERE node.name = 'node-1';
      """
    And client "shop-taker" is connected to the leader node
    When client "shop-taker" executes these Plexus commands
      """
      CREATE SUBSCRIPTION taker_requests TO requests;
      """
    Given the active domain is "parcels_{{test_id}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE SCHEMA request ( tag I64 );
      CREATE WIRE JSON SCHEMA request_wire MODE STRICT ( tag integer );
      CREATE WIRE JSON CODEC request_codec FROM WIRE SCHEMA request_wire TO SCHEMA request;
      CREATE RELAY requests SCHEMA request UNPARAMETRIZED;
      CREATE PLACEMENT on_leader DOMAIN WIDE REQUIRE NODES WHERE node.name = 'node-1';
      """
    And client "depot-taker" is connected to the leader node
    When client "depot-taker" executes these Plexus commands
      """
      CREATE SUBSCRIPTION taker_requests TO requests;
      """
    And runtime installation on node "node-3" is paused
    And runtime preparation on node "node-3" is paused
    # The leader counts the node as lost, so neither the release nor a claim waits for it.
    And application health probes from node "node-1" to node "node-3" fail
    Then within "60s" node "node-1" reports node "node-3" lost
    And within "60s" node "node-1" holds no ingestor of domain "orders_{{test_id}}" committed on node "node-3"
    Given the active domain is "orders_{{test_id}}"
    When these Plexus commands are executed on the leader node
      """
      BEGIN;
      DROP INGESTOR shop_shared_intake;
      DROP INGESTOR shop_given_intake;
      DROP INGESTOR depot_shared_intake;
      DROP INGESTOR depot_given_intake;
      DROP ENDPOINT shop_shared;
      DROP ENDPOINT shop_given;
      DROP ENDPOINT depot_shared;
      DROP ENDPOINT depot_given;
      DROP VHOST shop;
      DROP VHOST depot;
      COMMIT;
      """
    Then within "30s" node "node-3" holds domain "orders_{{test_id}}" committed without any route
    Given the active domain is "billing_{{test_id}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE VHOST edge shop-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT shared ON edge PATH '/shared';
      CREATE HTTP ENDPOINT claimed ON edge PATH '/claimed';
      CREATE HTTP ENDPOINT INGESTOR shared_intake FROM shared MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING request_codec
        TO requests INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR claimed_intake FROM claimed MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING request_codec
        TO requests INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      START;
      """
    Then within "30s" node "node-3" holds domain "billing_{{test_id}}" committed as running
    When runtime installation on node "node-3" is released
    Then node "node-3" reaches its runtime preparation pause
    And node "node-3" answers for host "shop-{{test_id}}.example.com" with this route set
      | path     | answer  |
      | /shared  | giver   |
      | /given   | giver   |
      | /claimed | missing |
    And node "node-3" answers for host "depot-{{test_id}}.example.com" with this route set
      | path     | answer  |
      | /shared  | missing |
      | /given   | missing |
      | /claimed | missing |
    # The next installation this node begins is the one of the newer change.
    When runtime installation on node "node-3" is paused
    Given the active domain is "parcels_{{test_id}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE VHOST edge depot-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT shared ON edge PATH '/shared';
      CREATE HTTP ENDPOINT claimed ON edge PATH '/claimed';
      CREATE HTTP ENDPOINT INGESTOR shared_intake FROM shared MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING request_codec
        TO requests INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR claimed_intake FROM claimed MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING request_codec
        TO requests INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      START;
      """
    Then within "30s" node "node-3" holds domain "parcels_{{test_id}}" committed as running
    When application health probes from node "node-1" to node "node-3" are restored
    Then within "60s" node "node-1" reports node "node-3" not lost
    And within "60s" node "node-3" holds every ingestor of domain "billing_{{test_id}}" committed on node "node-3"
    And within "60s" node "node-3" holds every ingestor of domain "parcels_{{test_id}}" committed on node "node-3"
    When runtime preparation on node "node-3" is released
    Then node "node-3" reaches its runtime installation pause
    And node "node-3" answers for host "shop-{{test_id}}.example.com" with this route set
      | path     | answer  |
      | /shared  | giver   |
      | /given   | giver   |
      | /claimed | missing |
    And node "node-3" answers for host "depot-{{test_id}}.example.com" with this route set
      | path     | answer  |
      | /shared  | missing |
      | /given   | missing |
      | /claimed | missing |
    When runtime installation on node "node-3" is released
    Then within "120s" node "node-3" answers node "node-1" the revisions node "node-1" made ready
    And node "node-3" answers for host "shop-{{test_id}}.example.com" with this route set
      | path     | answer     |
      | /shared  | shop-taker |
      | /given   | missing    |
      | /claimed | shop-taker |
    And node "node-3" answers for host "depot-{{test_id}}.example.com" with this route set
      | path     | answer      |
      | /shared  | depot-taker |
      | /given   | missing     |
      | /claimed | depot-taker |

  # The node is away while orders gives the hostname up and billing takes it, and starts again cut off
  # from consensus. It loads nothing that the cluster did not confirm, so it answers no path of the
  # hostname for either domain until it caught up, and then every path for billing alone.
  Scenario: A node that starts again behind a handover answers only for the next owner once it caught up
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And node "node-1" eventually reports leader "node-1"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN orders_{{test_id}};
      CREATE UNPACED DOMAIN billing_{{test_id}};
      """
    And the active domain is "orders_{{test_id}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE SCHEMA request ( tag I64 );
      CREATE WIRE JSON SCHEMA request_wire MODE STRICT ( tag integer );
      CREATE WIRE JSON CODEC request_codec FROM WIRE SCHEMA request_wire TO SCHEMA request;
      CREATE RELAY requests SCHEMA request UNPARAMETRIZED;
      CREATE PLACEMENT on_leader DOMAIN WIDE REQUIRE NODES WHERE node.name = 'node-1';
      CREATE VHOST edge shop-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT shared ON edge PATH '/shared';
      CREATE HTTP ENDPOINT given ON edge PATH '/given';
      CREATE HTTP ENDPOINT INGESTOR shared_intake FROM shared MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING request_codec
        TO requests INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR given_intake FROM given MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING request_codec
        TO requests INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      START;
      """
    And client "giver" is connected to the leader node
    When client "giver" executes these Plexus commands
      """
      CREATE SUBSCRIPTION giver_requests TO requests;
      """
    Given the active domain is "billing_{{test_id}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE SCHEMA request ( tag I64 );
      CREATE WIRE JSON SCHEMA request_wire MODE STRICT ( tag integer );
      CREATE WIRE JSON CODEC request_codec FROM WIRE SCHEMA request_wire TO SCHEMA request;
      CREATE RELAY requests SCHEMA request UNPARAMETRIZED;
      CREATE PLACEMENT on_leader DOMAIN WIDE REQUIRE NODES WHERE node.name = 'node-1';
      """
    And client "taker" is connected to the leader node
    When client "taker" executes these Plexus commands
      """
      CREATE SUBSCRIPTION taker_requests TO requests;
      """
    Then node "node-3" answers for host "shop-{{test_id}}.example.com" with this route set
      | path     | answer  |
      | /shared  | giver   |
      | /given   | giver   |
      | /claimed | missing |
    When node "node-3" is stopped
    Then within "60s" node "node-1" reports node "node-3" lost
    And within "60s" node "node-1" holds no ingestor of domain "orders_{{test_id}}" committed on node "node-3"
    Given the active domain is "orders_{{test_id}}"
    When these Plexus commands are executed through the client on node "node-1"
      """
      BEGIN;
      DROP INGESTOR shared_intake;
      DROP INGESTOR given_intake;
      DROP ENDPOINT shared;
      DROP ENDPOINT given;
      DROP VHOST edge;
      COMMIT;
      """
    Given the active domain is "billing_{{test_id}}"
    When these Plexus commands are executed through the client on node "node-1"
      """
      CREATE VHOST edge shop-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT shared ON edge PATH '/shared';
      CREATE HTTP ENDPOINT claimed ON edge PATH '/claimed';
      CREATE HTTP ENDPOINT INGESTOR shared_intake FROM shared MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING request_codec
        TO requests INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR claimed_intake FROM claimed MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING request_codec
        TO requests INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      START;
      """
    When node "node-3" is started while consensus connectivity is blocked
    Then node "node-3" answers for host "shop-{{test_id}}.example.com" with this route set
      | path     | answer      |
      | /shared  | unavailable |
      | /given   | unavailable |
      | /claimed | unavailable |
    When consensus connectivity for node "node-3" is restored
    Then within "60s" node "node-1" reports node "node-3" not lost
    And within "60s" node "node-3" holds every ingestor of domain "billing_{{test_id}}" committed on node "node-3"
    And within "120s" node "node-3" answers node "node-1" the revisions node "node-1" made ready
    And node "node-3" answers for host "shop-{{test_id}}.example.com" with this route set
      | path     | answer  |
      | /shared  | taker   |
      | /given   | missing |
      | /claimed | taker   |
