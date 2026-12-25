Feature: Published endpoint route lifetimes
  Scenario Outline: A hostname another domain serves is refused until that domain releases it
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN intake_{{test_id}};
      CREATE UNPACED DOMAIN intake_peer_{{test_id}};
      """
    And the active domain is "intake_{{test_id}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE SCHEMA event ( user_id I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE VHOST web shared-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON web PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      START;
      """
    And the active domain is "intake_peer_{{test_id}}"
    When these Plexus commands fail with "vhost 'edge' in domain 'intake_peer_{{test_id}}' claims hostname 'shared-{{test_id}}.example.com', which vhost 'web' in domain 'intake_{{test_id}}' already serves"
      """
      CREATE VHOST edge shared-{{test_id}}.example.com;
      """
    And endpoint request "owner" is posted on node "<request_node>" host "shared-{{test_id}}.example.com" path "/events"
      """
      {"user_id":41}
      """
    Then endpoint request "owner" answers HTTP 202
    When a new session executes these Plexus commands
      """
      CREATE SCHEMA event ( user_id I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      """
    And the active session targets domain "intake_{{test_id}}"
    And these Plexus commands are executed on the active session
      """
      DROP INGESTOR event_ingestor;
      DROP ENDPOINT ingress;
      DROP VHOST web;
      """
    And the active session targets domain "intake_peer_{{test_id}}"
    And these Plexus commands are executed on the active session
      """
      CREATE VHOST edge shared-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION event_subscription TO events;
      START;
      """
    And http payload is posted to node "<request_node>" with host "shared-{{test_id}}.example.com" path "/events"
      """
      {"user_id":42}
      """
    Then the relay subscription receives a payload
      """
      {"user_id":42}
      """

    Examples:
      | cluster_size | request_node |
      | 1            | node-1       |
      | 3            | node-3       |

  # A statement sent outside BEGIN/COMMIT applies through a transaction of its own, so a hostname it
  # gives up stays its domain's until that transaction's step has finished: until every live node
  # installed the change, undoing the step could still give the vhost back. The confirmation pause
  # holds the step after its change committed, so the other domain's claim meets it while it applies.
  Scenario Outline: A hostname a running statement gives up stays its domain's until the statement ends on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And node "node-1" eventually reports leader "node-1"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN intake_{{test_id}};
      CREATE UNPACED DOMAIN intake_peer_{{test_id}};
      """
    And the active domain is "intake_{{test_id}}"
    And the leader node is configured with these Plexus commands
      """
      CREATE VHOST web released-{{test_id}}.example.com;
      START;
      """
    And the next HTTPS listener confirmation on node "node-1" pauses
    When these Plexus commands begin executing in the background
      """
      DROP VHOST web;
      """
    Then within "60s" the HTTPS listener confirmation pause on node "node-1" is reached
    Given the active domain is "intake_peer_{{test_id}}"
    When these Plexus commands fail with "vhost 'edge' in domain 'intake_peer_{{test_id}}' claims hostname 'released-{{test_id}}.example.com', which vhost 'web' in domain 'intake_{{test_id}}' already serves"
      """
      CREATE VHOST edge released-{{test_id}}.example.com;
      """
    When the HTTPS listener confirmation pause on node "node-1" is released
    Then the background Plexus execution succeeds
    When these Plexus commands are executed on the leader node
      """
      CREATE VHOST edge released-{{test_id}}.example.com;
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A WebSocket connection keeps its intake lifetime across source replacement
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA event ( user_id I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge lifetime-{{test_id}}.example.com;
      CREATE WEBSOCKETS ENDPOINT ingress ON edge PATH '/events';
      CREATE WEBSOCKETS ENDPOINT INGESTOR event_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION event_subscription TO events;
      START;
      """
    And an endpoint websocket is opened on node "<request_node>" host "lifetime-{{test_id}}.example.com" path "/events"
    And a payload is sent on the endpoint websocket
      """
      {"user_id":42}
      """
    Then the relay subscription receives a payload
      """
      {"user_id":42}
      """
    When these Plexus commands are executed on the leader node
      """
      STOP;
      START;
      """
    And a payload is sent on the endpoint websocket
      """
      {"user_id":43}
      """
    Then the endpoint websocket closes with retry code 1013
    When an endpoint websocket is opened on node "<request_node>" host "lifetime-{{test_id}}.example.com" path "/events"
    And a payload is sent on the endpoint websocket
      """
      {"user_id":44}
      """
    Then the relay subscription receives a payload
      """
      {"user_id":44}
      """

    Examples:
      | cluster_size | request_node |
      | 1            | node-1       |
      | 3            | node-3       |

  # A node that restarted without a quorum to catch up through has installed no routes yet, so it
  # cannot tell a route the cluster binds from one no domain declares. It refuses every endpoint
  # request as temporarily unavailable until it installs its revision, never as a missing route.
  # Only three nodes can hold a restarted node before installation, so the scenario is topology
  # specific.
  Scenario: A restarted node refuses endpoint requests as temporarily unavailable until it installs its routes
    Given a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA event ( user_id I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge restart-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor
        FROM ingress MODE NO ACK
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      START;
      """
    Then node "node-3" eventually accepts http traffic for host "restart-{{test_id}}.example.com" path "/events"
      """
      {"user_id":41}
      """
    When node "node-1" is stopped
    And node "node-2" is stopped
    And node "node-3" is stopped
    And node "node-3" is started until public observation is available
    And endpoint request "uninstalled" is posted on node "node-3" host "restart-{{test_id}}.example.com" path "/events"
      """
      {"user_id":42}
      """
    Then endpoint request "uninstalled" answers HTTP 503
    When node "node-1" is started
    Then node "node-3" eventually reports status containing "node.initialization=ready"
    And node "node-3" eventually accepts http traffic for host "restart-{{test_id}}.example.com" path "/events"
      """
      {"user_id":43}
      """
    When endpoint request "unrouted" is posted on node "node-3" host "restart-{{test_id}}.example.com" path "/missing"
      """
      {"user_id":44}
      """
    Then endpoint request "unrouted" answers HTTP 404
