Feature: Internal TLS
  Scenario Outline: Resources replicate over the authenticated interconnect
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the active domain is "secure"
    And node "node-1" has resource directory "resource_dir" containing
      """
      {
        "bundle/model.bin": "hello"
      }
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE DOMAIN secure;
      CREATE RESOURCE proto;
      """
    And these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE proto VERSION '{{resource_dir}}';
      """
    When these Plexus commands are executed on node "node-1"
      """
      DESCRIBE RESOURCE proto VERSION 1;
      """
    Then the last command output contains
      """
      resource: proto@1
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario: Interconnect peers connect with certificate identities
    Given a 3 node nervix cluster is started
    Then node "node-1" eventually reports interconnect to "node-2" as "connected"
    And node "node-1" eventually reports interconnect to "node-3" as "connected"
    And node "node-2" eventually reports interconnect to "node-3" as "connected"

  Scenario Outline: Classical interconnect credentials obey the build's admission policy
    When a <cluster_size> node Nervix cluster attempts to start with classical interconnect credentials
    Then the classical interconnect credentials are allowed only by the ordinary build

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Invalid interconnect peer credentials are rejected
    Given a 1 node nervix cluster is started
    When an interconnect peer with "<fault>" credentials attempts to connect to node "node-1"
    Then the interconnect peer is rejected
    And node "node-1" eventually observes a stable leader

    Examples:
      | fault                  |
      | untrusted client       |
      | wrong cluster identity |
      | wrong node identity    |
      | mismatched endpoint    |
      | expired certificate    |

  Scenario: Interconnect certificate authority rotates without restarting the cluster
    Given a 3 node nervix cluster is started
    When interconnect certificates are rotated to a new certificate authority
    And every node is asked to reload its files
    Then every node's file reload was applied
    When node "node-4" is added to the cluster
    Then node "node-1" eventually reports interconnect to "node-4" as "connected"
    And node "node-4" eventually reports interconnect to "node-2" as "connected"
    When the cluster is restarted
    Then node "node-1" eventually reports interconnect to "node-4" as "connected"
    And node "node-4" eventually reports interconnect to "node-2" as "connected"

  Scenario Outline: Interconnect certificates issued through <credentials> are accepted on <cluster_size> nodes
    Given interconnect credentials are issued through "<credentials>"
    And a <cluster_size> node nervix cluster is started
    Then node "node-1" eventually observes a stable leader

    Examples:
      | credentials                  | cluster_size |
      | an intermediate authority    | 1            |
      | an intermediate authority    | 3            |
      | one of several trust anchors | 1            |
      | one of several trust anchors | 3            |

  Scenario Outline: A node refuses to start with a certificate its certificate authority file did not issue on <cluster_size> nodes
    When a <cluster_size> node Nervix cluster attempts to start with interconnect credentials its certificate authority file did not issue
    Then the start is refused because the node certificate does not chain to the certificate authority file

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario: A cluster keeps its interconnect trust when its certificate authority file is replaced by one that issued none of its certificates
    Given a 3 node nervix cluster is started
    When the interconnect certificate authority file is replaced by an unrelated certificate authority
    And every node is asked to reload its files
    Then every node's file reload was refused
    And an interconnect peer with credentials from the original certificate authority connects to node "node-1"
    And node "node-1" eventually reports interconnect to "node-2" as "connected"
    And node "node-2" eventually reports interconnect to "node-3" as "connected"
    And node "node-3" eventually reports interconnect to "node-1" as "connected"

  Scenario Outline: Clients execute Plexus over HTTPS gRPC
    Given client grpc transport is configured with mode "https"
    And a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE UNPACED DOMAIN secure;
      """
    Then the last command output contains
      """
      created domain 'secure'
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
