Feature: Cluster licensing key rotation
  Rotation changes the signing key without replacing the cluster or restarting a signed deadline.

  Scenario Outline: An unactivated cluster rotates under the production licensing environment on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      ROTATE LICENSE CLUSTER KEY;
      """
    Then node "node-1" eventually describes this license without a selected domain
      """
      mode: free
      policy: free
      """
    And node "node-1" eventually has cluster key generation 2

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A free cluster rotates its key without contacting the service on <cluster_size> nodes
    Given an HTTPS licensing test service is available
    And a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      ROTATE LICENSE CLUSTER KEY;
      """
    Then node "node-1" eventually describes this license without a selected domain
      """
      mode: free
      policy: free
      """
    And the licensing service has received no requests

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: An activated cluster rotates and refreshes with its new key on <cluster_size> nodes
    Given an HTTPS licensing test service is available
    And a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      ACTIVATE LICENSE EPHEMERAL WITH KEY 'NVXK-TESTABCD-fixture-secret';
      """
    Then the committed license decision is saved as placeholder "before_rotation"
    When these Plexus commands are executed on the leader node
      """
      ROTATE LICENSE CLUSTER KEY;
      """
    Then the committed license decision is newer than placeholder "before_rotation"
    And the rotation preserves identity and every signed deadline from placeholder "before_rotation"
    And the committed license decision is saved as placeholder "after_rotation"
    And every node has the license decision saved as placeholder "after_rotation"
    When these Plexus commands are executed on the leader node
      """
      REFRESH LICENSE;
      """
    Then node "node-1" eventually describes this license without a selected domain
      """
      mode: activated
      verification: verified
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A lost rotation response converges through its retired binding on <cluster_size> nodes
    Given an HTTPS licensing test service is available
    And a <cluster_size> node nervix cluster is started
    When a persistent license is activated through the running quorum
    Then the committed license decision is saved as placeholder "before_rotation"
    Given the next licensing operation response is lost after processing
    When these Plexus commands are executed on the leader node
      """
      ROTATE LICENSE CLUSTER KEY;
      """
    Then the rotation preserves identity and every signed deadline from placeholder "before_rotation"
    And the licensing service replayed one rotation request identity

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A rejected rotation response keeps its command recoverable on <cluster_size> nodes
    Given an HTTPS licensing test service is available
    And a <cluster_size> node nervix cluster is started
    When a persistent license is activated through the running quorum
    Then the committed license decision is saved as placeholder "before_rotation"
    Given the next licensing response has its signature corrupted in transit
    When these Plexus commands are executed on the leader node
      """
      ROTATE LICENSE CLUSTER KEY;
      """
    Then the rotation preserves identity and every signed deadline from placeholder "before_rotation"
    And the licensing service replayed one rotation request identity

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A definitive refusal abandons the pending key on <cluster_size> nodes
    Given an HTTPS licensing test service is available
    And a <cluster_size> node nervix cluster is started
    When a persistent license is activated through the running quorum
    Then the committed license decision is saved as placeholder "before_rotation"
    Given the next licensing rotation is refused
    When these Plexus commands fail with "proof_invalid"
      """
      ROTATE LICENSE CLUSTER KEY;
      """
    Then the committed license decision matches placeholder "before_rotation"
    When these Plexus commands are executed on the leader node
      """
      ROTATE LICENSE CLUSTER KEY;
      """
    Then the rotation preserves identity and every signed deadline from placeholder "before_rotation"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A rotation whose <refused> its leader cannot write stays pending and completes once under its reference on <cluster_size> nodes
    Given an HTTPS licensing test service is available
    And a <cluster_size> node nervix cluster is started
    When a persistent license is activated through the running quorum
    Then the committed license decision is saved as placeholder "before_rotation"
    And the current leader node is saved as placeholder "rotation_leader"
    # A replaced working key makes the rotation install trust documents before it completes.
    When the licensing service installs a replacement working key
    # A leader also resumes a pending command on its own. Held on every node, that resumption leaves
    # the command's outcome to this scenario's requests.
    Given command reconciliation of execution reference "lapsed-rotation-{{test_id}}" pauses on node "node-1"
    And command reconciliation of execution reference "lapsed-rotation-{{test_id}}" pauses on node "node-2"
    And command reconciliation of execution reference "lapsed-rotation-{{test_id}}" pauses on node "node-3"
    And node "{{rotation_leader}}" refuses its next "<refused>" proposal because it cannot confirm its lease
    When this Plexus command request with execution reference "lapsed-rotation-{{test_id}}" begins executing in the background on the leader node
      """
      ROTATE LICENSE CLUSTER KEY;
      """
    Then the background command request reports an unknown outcome because the leader could not confirm its lease
    And node "{{rotation_leader}}" refused its "<refused>" proposal because it could not confirm its lease
    When this Plexus command request with execution reference "lapsed-rotation-{{test_id}}" is executed on the leader node
      """
      ROTATE LICENSE CLUSTER KEY;
      """
    Then the last command request succeeded
    And the rotation preserves identity and every signed deadline from placeholder "before_rotation"
    And the licensing service received one rotation request identity

    Examples:
      | cluster_size | refused                 |
      | 1            | key rotation start      |
      | 3            | key rotation start      |
      | 1            | trust installation      |
      | 3            | trust installation      |
      | 1            | key rotation completion |
      | 3            | key rotation completion |

  Scenario Outline: A rotation the service refused reports that refusal once although its leader could not write the abandonment on <cluster_size> nodes
    Given an HTTPS licensing test service is available
    And a <cluster_size> node nervix cluster is started
    When a persistent license is activated through the running quorum
    Then the committed license decision is saved as placeholder "before_rotation"
    And the current leader node is saved as placeholder "rotation_leader"
    When the licensing service refuses with "license_key_revoked"
    Given command reconciliation of execution reference "lapsed-abandonment-{{test_id}}" pauses on node "node-1"
    And command reconciliation of execution reference "lapsed-abandonment-{{test_id}}" pauses on node "node-2"
    And command reconciliation of execution reference "lapsed-abandonment-{{test_id}}" pauses on node "node-3"
    And node "{{rotation_leader}}" refuses its next "key rotation abandonment" proposal because it cannot confirm its lease
    When this Plexus command request with execution reference "lapsed-abandonment-{{test_id}}" begins executing in the background on the leader node
      """
      ROTATE LICENSE CLUSTER KEY;
      """
    Then the background command request reports an unknown outcome because the leader could not confirm its lease
    And node "{{rotation_leader}}" refused its "key rotation abandonment" proposal because it could not confirm its lease
    When this Plexus command request with execution reference "lapsed-abandonment-{{test_id}}" is executed on the leader node
      """
      ROTATE LICENSE CLUSTER KEY;
      """
    Then the last command request failed with "license_key_revoked"
    And the committed license decision matches placeholder "before_rotation"
    And node "node-1" eventually has cluster key generation 1
    And the licensing service received one rotation request identity

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A free cluster rotates its key once although its leader could not write the rotation on <cluster_size> nodes
    Given an HTTPS licensing test service is available
    And a <cluster_size> node nervix cluster is started
    Then the current leader node is saved as placeholder "rotation_leader"
    Given node "{{rotation_leader}}" refuses its next "key rotation start" proposal because it cannot confirm its lease
    When these Plexus commands are executed on the leader node
      """
      ROTATE LICENSE CLUSTER KEY;
      """
    Then node "{{rotation_leader}}" refused its "key rotation start" proposal because it could not confirm its lease
    And node "node-1" eventually has cluster key generation 2
    And the licensing service has received no requests

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario: A rotation completes once after leadership moves under it and the new leader cannot confirm its lease
    Given an HTTPS licensing test service is available
    And a 3 node nervix cluster is started
    When a persistent license is activated through the running quorum
    Then the committed license decision is saved as placeholder "before_rotation"
    And the current leader node is saved as placeholder "rotation_leader"
    And a node other than placeholder "rotation_leader" is saved as placeholder "rotation_successor"
    Given node "{{rotation_successor}}" refuses its next "key rotation start" proposal because it cannot confirm its lease
    And leadership moves from node "{{rotation_leader}}" to node "{{rotation_successor}}" under its next durably admitted command
    When these Plexus commands are executed on the leader node
      """
      ROTATE LICENSE CLUSTER KEY;
      """
    Then the leadership move under the durably admitted command completed
    And node "{{rotation_successor}}" refused its "key rotation start" proposal because it could not confirm its lease
    And the rotation preserves identity and every signed deadline from placeholder "before_rotation"
    And the licensing service received one rotation request identity

  Scenario Outline: Root succession permits a later working key on <cluster_size> nodes
    Given an HTTPS licensing test service is available
    And a <cluster_size> node nervix cluster is started
    When a persistent license is activated through the running quorum
    Then the committed license decision is saved as placeholder "before_succession"
    When the licensing service advances its root epoch with succession "provided"
    And these Plexus commands are executed on the leader node
      """
      REFRESH LICENSE;
      """
    Then the committed license decision is newer than placeholder "before_succession"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: An unknown root epoch cannot replace a committed decision on <cluster_size> nodes
    Given an HTTPS licensing test service is available
    And a <cluster_size> node nervix cluster is started
    When a persistent license is activated through the running quorum
    Then the committed license decision is saved as placeholder "before_unknown_epoch"
    When the licensing service advances its root epoch with succession "missing"
    And an explicit license refresh is refused by decision verification
    Then the committed license decision matches placeholder "before_unknown_epoch"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Revocation retains a committed decision and rejects a new signature on <cluster_size> nodes
    Given an HTTPS licensing test service is available
    And a <cluster_size> node nervix cluster is started
    When a persistent license is activated through the running quorum
    Then the committed license decision is saved as placeholder "before_revocation"
    When the licensing service revokes its working key
    And an explicit license refresh is refused by decision verification
    Then node "node-1" eventually describes this license without a selected domain
      """
      verification: verified
      signing key revoked: true
      """
    And the last license inspection reports these typed facts
      """
      summary verification string verified
      summary signing_key_revoked bool true
      """
    And the revocation triggers a background refresh before its ordinary deadline
    When the licensing service installs a replacement working key
    And these Plexus commands are executed on the leader node
      """
      REFRESH LICENSE;
      """
    Then the committed license decision is newer than placeholder "before_revocation"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
