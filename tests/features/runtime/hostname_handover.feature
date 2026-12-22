@hostname_handover
Feature: A hostname passes from one domain to the next as a whole

  # orders gives up a hostname and billing takes it. A node that was behind both changes installs them
  # at once. Up to one moment it serves every path of the hostname as orders did, and from that moment
  # on every path as billing does. The moment comes once billing's intakes run, so no path is refused
  # in between. The names of the two domains sort in either order, and the paths they declare differ:
  # one is shared, one is the giver's alone, one the taker's alone, one has no ingestor, and one
  # changes from a WebSocket endpoint to an HTTP endpoint.
  Scenario Outline: A catch-up hands a whole hostname to the next domain, from <giver> to <taker> on <cluster_size> nodes
    Given the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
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
      """
    And client "taker" is connected to the leader node
    When client "taker" executes these Plexus commands
      """
      CREATE SUBSCRIPTION taker_requests TO requests;
      """
    Then node "<held_node>" answers for host "shop-{{test_id}}.example.com" with this route set
      | path     | answer      |
      | /shared  | giver       |
      | /given   | giver       |
      | /claimed | missing     |
      | /idle    | unavailable |
      | /stream  | websocket   |
    When an endpoint websocket is opened on node "<held_node>" host "shop-{{test_id}}.example.com" path "/stream"
    And a payload is sent on the endpoint websocket
      """
      {"tag":-1}
      """
    Then within "30s" client "giver" receives a subscription payload
      """
      {"tag":-1}
      """
    # The node falls behind: it installs nothing while the giver releases the hostname and the taker
    # claims it, and then learns of both at once.
    When runtime installation on node "<held_node>" is paused
    And runtime installation on node "<held_node>" is paused after its first changed domain
    And runtime preparation on node "<held_node>" is paused
    And runtime readiness for domain "<taker>_{{test_id}}" on node "<held_node>" is paused
    Given the active domain is "<giver>_{{test_id}}"
    When these Plexus commands begin executing in the background as "release"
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
    Then within "30s" node "<held_node>" holds domain "<giver>_{{test_id}}" committed without any route
    Given the active domain is "<taker>_{{test_id}}"
    When these Plexus commands begin executing in the background as "claim"
      """
      START;
      """
    Then within "30s" node "<held_node>" holds domain "<taker>_{{test_id}}" committed as running
    When runtime installation on node "<held_node>" is released
    # The node applied one of the two domains, and nothing of either shows.
    Then within "30s" node "<held_node>" reaches its runtime installation pause after its first changed domain
    And node "<held_node>" answers for host "shop-{{test_id}}.example.com" with this route set
      | path     | answer      |
      | /shared  | giver       |
      | /given   | giver       |
      | /claimed | missing     |
      | /idle    | unavailable |
      | /stream  | websocket   |
    When runtime installation on node "<held_node>" is released after its first changed domain
    # The node prepared both changes. The taker's ingestors do not run yet, so the giver still serves.
    Then node "<held_node>" reaches its runtime preparation pause
    And node "<held_node>" answers for host "shop-{{test_id}}.example.com" with this route set
      | path     | answer      |
      | /shared  | giver       |
      | /given   | giver       |
      | /claimed | missing     |
      | /idle    | unavailable |
      | /stream  | websocket   |
    And node "<held_node>" answers for host "shop-alias-{{test_id}}.example.com" with this route set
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
    When runtime preparation on node "<held_node>" is released
    # The taker's ingestors run, and the whole hostname passed to it with them.
    Then within "60s" node "<held_node>" reaches its runtime readiness pause for domain "<taker>_{{test_id}}"
    And node "<held_node>" answers for host "shop-{{test_id}}.example.com" with this route set
      | path     | answer  |
      | /shared  | taker   |
      | /given   | missing |
      | /claimed | taker   |
      | /idle    | missing |
      | /stream  | taker   |
    And node "<held_node>" answers for host "shop-alias-{{test_id}}.example.com" with this route set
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
    When runtime readiness for domain "<taker>_{{test_id}}" on node "<held_node>" is released
    Then within "120s" background Plexus execution "release" reaches a successful outcome
    And within "120s" background Plexus execution "claim" reaches a successful outcome
    And node "<held_node>" answers for host "shop-{{test_id}}.example.com" with this route set
      | path     | answer  |
      | /shared  | taker   |
      | /given   | missing |
      | /claimed | taker   |
      | /idle    | missing |
      | /stream  | taker   |

    Examples:
      | cluster_size | held_node | giver   | taker   |
      | 1            | node-1    | orders  | billing |
      | 1            | node-1    | catalog | parcels |
      | 3            | node-3    | orders  | billing |
      | 3            | node-3    | catalog | parcels |

  # The certificate of a hostname passes with its routes. Both domains declare one of their own, and
  # the node that was behind prepares both changes at once. While orders still answers, a handshake
  # gets the certificate orders declared, and from the moment billing answers it gets billing's.
  Scenario Outline: A hostname's certificate passes with its routes, from <giver> to <taker> on <cluster_size> nodes
    Given the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
    And node "node-1" eventually reports leader "node-1"
    And node "node-1" has TLS resource directory "tls_giver" for hosts "secure-{{test_id}}.example.com"
    And node "node-1" has TLS resource directory "tls_taker" for hosts "secure-{{test_id}}.example.com"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN <giver>_{{test_id}};
      CREATE UNPACED DOMAIN <taker>_{{test_id}};
      """
    And the active domain is "<giver>_{{test_id}}"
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
    Given the active domain is "<taker>_{{test_id}}"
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
      START;
      """
    Given client "taker" is connected to the leader node
    When client "taker" executes these Plexus commands
      """
      CREATE SUBSCRIPTION taker_requests TO requests;
      """
    Then node "<held_node>" answers for host "secure-{{test_id}}.example.com" with the certificate from resource directory "tls_giver" and this route set
      | path     | answer  |
      | /shared  | giver   |
      | /given   | giver   |
      | /claimed | missing |
    When runtime installation on node "<held_node>" is paused
    And runtime preparation on node "<held_node>" is paused
    And runtime readiness for domain "<taker>_{{test_id}}" on node "<held_node>" is paused
    Given the active domain is "<giver>_{{test_id}}"
    When these Plexus commands begin executing in the background as "release"
      """
      BEGIN;
      DROP INGESTOR shared_intake;
      DROP INGESTOR given_intake;
      DROP ENDPOINT shared;
      DROP ENDPOINT given;
      DROP VHOST edge;
      COMMIT;
      """
    Then within "30s" node "<held_node>" holds domain "<giver>_{{test_id}}" committed without any route
    # billing runs already, so the hostname is all it gains.
    Given the active domain is "<taker>_{{test_id}}"
    When these Plexus commands begin executing in the background as "claim"
      """
      BEGIN;
      CREATE VHOST edge secure-{{test_id}}.example.com WITH TLS tls_bundle VERSION 1;
      CREATE HTTP ENDPOINT shared ON edge PATH '/shared';
      CREATE HTTP ENDPOINT claimed ON edge PATH '/claimed';
      CREATE HTTP ENDPOINT INGESTOR shared_intake FROM shared MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING request_codec
        TO requests INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR claimed_intake FROM claimed MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING request_codec
        TO requests INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      COMMIT;
      """
    Then within "30s" node "<held_node>" holds domain "<taker>_{{test_id}}" committed with its routes
    When runtime installation on node "<held_node>" is released
    Then node "<held_node>" reaches its runtime preparation pause
    And node "<held_node>" answers for host "secure-{{test_id}}.example.com" with the certificate from resource directory "tls_giver" and this route set
      | path     | answer  |
      | /shared  | giver   |
      | /given   | giver   |
      | /claimed | missing |
    When runtime preparation on node "<held_node>" is released
    Then within "60s" node "<held_node>" reaches its runtime readiness pause for domain "<taker>_{{test_id}}"
    And node "<held_node>" answers for host "secure-{{test_id}}.example.com" with the certificate from resource directory "tls_taker" and this route set
      | path     | answer  |
      | /shared  | taker   |
      | /given   | missing |
      | /claimed | taker   |
    When runtime readiness for domain "<taker>_{{test_id}}" on node "<held_node>" is released
    Then within "120s" background Plexus execution "release" reaches a successful outcome
    And within "120s" background Plexus execution "claim" reaches a successful outcome
    And the HTTPS listener of every node for host "secure-{{test_id}}.example.com" presents the certificate from resource directory "tls_taker"

    Examples:
      | cluster_size | held_node | giver   | taker   |
      | 1            | node-1    | orders  | billing |
      | 3            | node-3    | catalog | parcels |

  # orders gives the hostname up and every node installs that before anyone claims it. Nobody has the
  # hostname then, and no node goes on answering for orders until billing comes. Dropping an endpoint
  # that no ingestor reads rebuilds nothing in the domain, and the route is gone all the same.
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
      CREATE VHOST edge shop-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT shared ON edge PATH '/shared';
      CREATE HTTP ENDPOINT claimed ON edge PATH '/claimed';
      CREATE HTTP ENDPOINT INGESTOR shared_intake FROM shared MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING request_codec
        TO requests INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR claimed_intake FROM claimed MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING request_codec
        TO requests INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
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
  # the hostname. It brings back nothing of what orders had before the stop.
  Scenario Outline: A stop that is called off brings back no endpoint dropped since on <cluster_size> nodes
    Given HTTP receiver "slow" is running
    And HTTP receiver "slow" answers unscripted requests with "hold response until released"
    And the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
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
      CREATE VHOST edge shop-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT shared ON edge PATH '/shared';
      CREATE HTTP ENDPOINT claimed ON edge PATH '/claimed';
      CREATE HTTP ENDPOINT INGESTOR shared_intake FROM shared MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING request_codec
        TO requests INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR claimed_intake FROM claimed MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING request_codec
        TO requests INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      """
    And client "taker" is connected to the leader node
    When client "taker" executes these Plexus commands
      """
      CREATE SUBSCRIPTION taker_requests TO requests;
      """
    Then node "<held_node>" answers for host "shop-{{test_id}}.example.com" with this route set
      | path     | answer      |
      | /shared  | giver       |
      | /given   | giver       |
      | /claimed | missing     |
      | /idle    | unavailable |
    # The stop waits for this request, whose publish the receiver holds.
    When endpoint request "admitted" is posted on node "<held_node>" host "shop-{{test_id}}.example.com" path "/confirmed"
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
    And within "30s" node "<held_node>" answers http payload for host "shop-{{test_id}}.example.com" path "/given" as not routed
      """
      {"tag":-2}
      """
    And node "<held_node>" answers for host "shop-{{test_id}}.example.com" with this route set
      | path     | answer  |
      | /shared  | missing |
      | /given   | missing |
      | /claimed | missing |
      | /idle    | missing |
    # From here on the node installs nothing, and misses every change up to the claim.
    When runtime installation on node "<held_node>" is paused
    And these Plexus commands begin executing in the background as "call-off"
      """
      CANCEL '{{operation}}';
      """
    Then within "30s" background Plexus execution "stop" fails with "was cancelled by the CANCEL requested as"
    And node "<held_node>" reaches its runtime installation pause
    When runtime preparation on node "<held_node>" is paused
    And HTTP receiver "slow" releases its held responses with "respond 204"
    Then endpoint request "admitted" answers HTTP 200 with "completed" cause "none"
    When these Plexus commands begin executing in the background as "release"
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
    Then within "30s" node "<held_node>" holds domain "orders_{{test_id}}" committed without any route
    Given the active domain is "billing_{{test_id}}"
    When these Plexus commands begin executing in the background as "claim"
      """
      START;
      """
    Then within "30s" node "<held_node>" holds domain "billing_{{test_id}}" committed as running
    When runtime installation on node "<held_node>" is released
    # Nobody answered the hostname any more, so it is billing's at once, and waits for its ingestors.
    Then node "<held_node>" reaches its runtime preparation pause
    And node "<held_node>" answers for host "shop-{{test_id}}.example.com" with this route set
      | path     | answer      |
      | /shared  | unavailable |
      | /given   | missing     |
      | /claimed | unavailable |
      | /idle    | missing     |
    When runtime preparation on node "<held_node>" is released
    Then within "120s" background Plexus execution "call-off" reaches a successful outcome
    And within "120s" background Plexus execution "release" reaches a successful outcome
    And within "120s" background Plexus execution "claim" reaches a successful outcome
    And node "<held_node>" answers for host "shop-{{test_id}}.example.com" with this route set
      | path     | answer  |
      | /shared  | taker   |
      | /given   | missing |
      | /claimed | taker   |
      | /idle    | missing |

    Examples:
      | cluster_size | held_node |
      | 1            | node-1    |
      | 3            | node-3    |

  # orders gives up two hostnames. billing takes the first one with it, and nobody claims the second
  # one until later. The node has prepared that much, and activated nothing of it, when parcels claims
  # the second one. The newer change takes the place of the prepared one: orders goes on answering for
  # the first hostname until billing does, and the second one is gone until parcels has it.
  Scenario Outline: A newer change overtakes the one that hands a hostname over on <cluster_size> nodes
    Given the production sticky scheduler is configured
    And a <cluster_size> node nervix cluster is started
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
      CREATE VHOST edge shop-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT shared ON edge PATH '/shared';
      CREATE HTTP ENDPOINT claimed ON edge PATH '/claimed';
      CREATE HTTP ENDPOINT INGESTOR shared_intake FROM shared MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING request_codec
        TO requests INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR claimed_intake FROM claimed MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING request_codec
        TO requests INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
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
      CREATE VHOST edge depot-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT shared ON edge PATH '/shared';
      CREATE HTTP ENDPOINT claimed ON edge PATH '/claimed';
      CREATE HTTP ENDPOINT INGESTOR shared_intake FROM shared MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING request_codec
        TO requests INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT INGESTOR claimed_intake FROM claimed MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING request_codec
        TO requests INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      """
    And client "depot-taker" is connected to the leader node
    When client "depot-taker" executes these Plexus commands
      """
      CREATE SUBSCRIPTION taker_requests TO requests;
      """
    And runtime installation on node "<held_node>" is paused
    And runtime preparation on node "<held_node>" is paused
    Given the active domain is "orders_{{test_id}}"
    When these Plexus commands begin executing in the background as "release"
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
    Then within "30s" node "<held_node>" holds domain "orders_{{test_id}}" committed without any route
    Given the active domain is "billing_{{test_id}}"
    When these Plexus commands begin executing in the background as "claim"
      """
      START;
      """
    Then within "30s" node "<held_node>" holds domain "billing_{{test_id}}" committed as running
    When runtime installation on node "<held_node>" is released
    Then node "<held_node>" reaches its runtime preparation pause
    And node "<held_node>" answers for host "shop-{{test_id}}.example.com" with this route set
      | path     | answer  |
      | /shared  | giver   |
      | /given   | giver   |
      | /claimed | missing |
    And node "<held_node>" answers for host "depot-{{test_id}}.example.com" with this route set
      | path     | answer  |
      | /shared  | missing |
      | /given   | missing |
      | /claimed | missing |
    # The next installation this node begins is the one of the newer change.
    When runtime installation on node "<held_node>" is paused
    Given the active domain is "parcels_{{test_id}}"
    When these Plexus commands begin executing in the background as "later-claim"
      """
      START;
      """
    Then within "30s" node "<held_node>" holds domain "parcels_{{test_id}}" committed as running
    When runtime preparation on node "<held_node>" is released
    Then node "<held_node>" reaches its runtime installation pause
    And node "<held_node>" answers for host "shop-{{test_id}}.example.com" with this route set
      | path     | answer  |
      | /shared  | giver   |
      | /given   | giver   |
      | /claimed | missing |
    And node "<held_node>" answers for host "depot-{{test_id}}.example.com" with this route set
      | path     | answer  |
      | /shared  | missing |
      | /given   | missing |
      | /claimed | missing |
    When runtime installation on node "<held_node>" is released
    Then within "120s" background Plexus execution "release" reaches a successful outcome
    And within "120s" background Plexus execution "claim" reaches a successful outcome
    And within "120s" background Plexus execution "later-claim" reaches a successful outcome
    And node "<held_node>" answers for host "shop-{{test_id}}.example.com" with this route set
      | path     | answer     |
      | /shared  | shop-taker |
      | /given   | missing    |
      | /claimed | shop-taker |
    And node "<held_node>" answers for host "depot-{{test_id}}.example.com" with this route set
      | path     | answer      |
      | /shared  | depot-taker |
      | /given   | missing     |
      | /claimed | depot-taker |

    Examples:
      | cluster_size | held_node |
      | 1            | node-1    |
      | 3            | node-3    |
