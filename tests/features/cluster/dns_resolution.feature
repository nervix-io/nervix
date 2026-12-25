Feature: Cluster peer name resolution

  Nodes reach one another at the interconnect endpoints they advertise. A node resolves a peer's
  advertised host through its own resolver for every connection attempt, using the resolver
  configuration and hosts file it loaded at startup. These scenarios point every node at a DNS
  fixture the scenario controls, so the names, answers and TTLs are the scenario's own.

  Scenario Outline: Nodes form a cluster through <addressing>
    Given cluster peers are addressed by "<addressing>"
    And a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    Then node "node-1" eventually reports leader "node-1"
    And node "node-1" eventually reports raft voters "<voters>"

    Examples:
      | addressing             | cluster_size | voters               |
      | DNS names              | 1            | node-1               |
      | DNS names              | 3            | node-1,node-2,node-3 |
      | literal IPv6 endpoints | 1            | node-1               |
      | literal IPv6 endpoints | 3            | node-1,node-2,node-3 |

  Scenario: Peers reach a node through the answer that connects
    Given cluster peers are addressed by "DNS names behind an unreachable address"
    And a 3 node nervix cluster is started
    Then node "node-1" eventually reports interconnect to "node-2" as "connected"
    And node "node-2" eventually reports interconnect to "node-3" as "connected"
    And node "node-3" eventually reports interconnect to "node-1" as "connected"
    And node "node-1" eventually reports raft voters "node-1,node-2,node-3"

  Scenario: Single-label names are completed by the search domain
    Given cluster peers are addressed by "single-label DNS names"
    And a 3 node nervix cluster is started
    Then node "node-1" eventually reports interconnect to "node-3" as "connected"
    And node "node-3" eventually reports interconnect to "node-2" as "connected"
    And node "node-1" eventually reports raft voters "node-1,node-2,node-3"

  Scenario: Names the hosts file lists resolve without asking DNS
    Given cluster peers are addressed by "hosts file names"
    And a 3 node nervix cluster is started
    Then node "node-2" eventually reports interconnect to "node-1" as "connected"
    And node "node-3" eventually reports interconnect to "node-2" as "connected"
    And node "node-1" eventually reports raft voters "node-1,node-2,node-3"
    And the DNS fixture received no questions for node names

  Scenario Outline: Peers follow a node that returns at a new address after its name stopped resolving
    Given cluster peers are addressed by "DNS names"
    And a 3 node nervix cluster is started
    When the DNS fixture answers the name of node "node-2" with "<answer>"
    And node "node-2" is stopped
    Then node "node-1" observability metric "nervix_interconnect_connection_failures_total" with labels eventually reaches at least 1
      """
      reason="resolution"
      """
    When node "node-2" moves to another address behind its name
    And node "node-2" is started
    Then node "node-1" eventually reports interconnect to "node-2" as "connected"
    And node "node-3" eventually reports interconnect to "node-2" as "connected"
    And node "node-2" eventually reports interconnect to "node-1" as "connected"
    And node "node-1" eventually reports raft voters "node-1,node-2,node-3"

    Examples:
      | answer         |
      | name not found |
      | no addresses   |
      | silence        |

  # Node-1 and node-2 start first and ask for node-3's name before node-3 is up. They keep the answer
  # for an hour, so node-3 cannot be reached by its name for as long as the scenario runs.
  Scenario: A restarted cluster reaches a node whose name its peers were told does not exist
    Given cluster peers are addressed by "DNS names kept for an hour"
    And node-1 starts with dns-negative-max-ttl = 1h
    And node-2 starts with dns-negative-max-ttl = 1h
    And a 3 node nervix cluster is started
    When node "node-1" is stopped
    And node "node-2" is stopped
    And node "node-3" is stopped
    And the DNS fixture answers the name of node "node-3" with "name not found"
    And node "node-1" is started until public observation is available
    And node "node-2" is started
    Then node "node-1" observability metric "nervix_interconnect_connection_failures_total" with labels eventually reaches at least 1
      """
      reason="resolution"
      """
    And node "node-2" observability metric "nervix_interconnect_connection_failures_total" with labels eventually reaches at least 1
      """
      reason="resolution"
      """
    When the DNS fixture answers "node-3.nervix.test" with addresses "127.0.2.3"
    And node "node-3" is started until public observation is available
    Then node "node-1" eventually reports interconnect to "node-3" as "connected"
    And node "node-2" eventually reports interconnect to "node-3" as "connected"
    And node "node-3" eventually reports status containing "node.initialization=ready"
    And node "node-1" eventually reports raft voters "node-1,node-2,node-3"
    And within "60s" node "node-1" reports node "node-3" not lost

  # Node-1 and node-3 keep the address node-2 had when the cluster started, and nothing listens there
  # once node-2 has moved.
  Scenario: Peers reach a node that returns at a new address while they keep its old one
    Given cluster peers are addressed by "DNS names kept for an hour"
    And a 3 node nervix cluster is started
    When node "node-2" is stopped
    Then node "node-1" eventually stops probing "node-2"
    And node "node-3" eventually stops probing "node-2"
    When node "node-2" moves to another address behind its name
    And node "node-2" is started until public observation is available
    Then node "node-1" eventually reports interconnect to "node-2" as "connected"
    And node "node-3" eventually reports interconnect to "node-2" as "connected"
    And node "node-2" eventually reports status containing "node.initialization=ready"
    And node "node-1" eventually reports raft voters "node-1,node-2,node-3"
    And within "60s" node "node-1" reports node "node-2" not lost

  # Node-1 keeps the address node-2 had when the cluster started, and hears nothing from node-2
  # itself after node-2 has moved. Only node-3 can tell node-1 where node-2 is now.
  Scenario: A node reaches a peer at the new address another member passes on
    Given cluster peers are addressed by "DNS names kept for an hour"
    And a 3 node nervix cluster is started
    When node "node-2" is stopped
    Then node "node-1" eventually stops probing "node-2"
    When gossip exchanges from node "node-2" to node "node-1" are blocked
    And node "node-2" moves to another address behind its name
    And node "node-2" is started until public observation is available
    Then node "node-1" eventually reports interconnect to "node-2" as "connected"
    And node "node-2" eventually reports status containing "node.initialization=ready"
    And node "node-1" eventually reports raft voters "node-1,node-2,node-3"
    And within "60s" node "node-1" reports node "node-2" not lost

  Scenario: A stopped leader rejoins through its advertised name
    Given cluster peers are addressed by "DNS names"
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    Then node "node-2" eventually reports leader "node-1"
    When node "node-1" is stopped
    Then node "node-2" eventually reports a leader other than "node-1"
    And node "node-3" eventually reports a leader other than "node-1"
    When the DNS fixture answers the name of node "node-2" with "name not found"
    When node "node-1" is started
    Then node "node-1" eventually observes a stable leader
    And node "node-2" eventually reports interconnect to "node-1" as "connected"
    And node "node-3" eventually reports interconnect to "node-1" as "connected"
    And node "node-2" eventually reports raft voters "node-1,node-2,node-3"

  Scenario: A recovered voter restores quorum while its bootstrap name does not resolve
    Given cluster peers are addressed by "DNS names"
    And a 3 node nervix cluster is started
    When node "node-1" is stopped
    And node "node-2" is stopped
    And the DNS fixture answers the name of node "node-1" with "name not found"
    And node "node-2" is started without waiting for it to catch up
    Then node "node-2" eventually observes a stable leader
    And node "node-3" eventually observes a stable leader
    When these Plexus commands are executed on node "node-3"
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    Then node "node-2" eventually reports raft voters "node-1,node-2,node-3"
    When the DNS fixture answers "node-1.nervix.test" with addresses "127.0.2.1"
    And node "node-1" is started
    Then node "node-1" eventually reports interconnect to "node-2" as "connected"
    And node "node-1" eventually reports raft voters "node-1,node-2,node-3"
