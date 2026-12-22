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
