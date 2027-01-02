Feature: Audit collection and streaming license capabilities
  Audit logging uses two optional cluster capabilities: audit.log permits collecting audit events
  and directly reading retained history, and audit.log.streaming permits sending copies to external
  destinations when audit.log is also permitted. Both capabilities are disabled when omitted or
  under the free policy, affect existing use on removal, and appear on every node in
  DESCRIBE LICENSE. Each keeps its own removal grace when removed separately, shares one transition
  when removed together in one decision, ends its grace when enabled again, and ends immediately on
  zero grace or ephemeral expiry. Disconnection, leadership changes, restarts and Raft snapshot
  installation preserve the committed policy and deadlines across all nodes.

  Scenario Outline: A cluster distinguishes permission to collect audit events from permission to send copies
    Given an HTTPS licensing test service is available
    And the licensing service enables the capability "audit.log"
    And a <cluster_size> node nervix cluster is started
    Then every node eventually describes this license without a selected domain
      """
      mode: free
      capability audit.log: disabled
      capability audit.log.streaming: disabled
      transitions active: 0
      """
    And the licensing service has received no requests
    When these Plexus commands are executed on the leader node
      """
      ACTIVATE LICENSE PERSISTENT WITH KEY 'NVXK-TESTABCD-fixture-secret';
      """
    Then every node eventually describes this license without a selected domain
      """
      mode: activated
      verification: verified
      capability audit.log: enabled
      capability audit.log.streaming: disabled
      transitions active: 0
      """
    When the licensing service enables the capability "audit.log.streaming"
    Then every node eventually describes this license without a selected domain
      """
      capability audit.log: enabled
      capability audit.log.streaming: enabled
      transitions active: 0
      """
    And the cluster licensing time is saved as placeholder "before_streaming_removal"
    When a licensing notice session is opened on the leader node
    And the licensing service disables the capability "audit.log.streaming"
    Then every node permits the capability "audit.log.streaming" for a full grace that began after placeholder "before_streaming_removal", saved as placeholder "streaming_grace"
    And a licensing Warning notice saying "removed the capability audit.log.streaming" is observed
    And every node eventually describes this license without a selected domain
      """
      capability audit.log: enabled
      transitions active: 1
      """
    When the cluster licensing clock passes the deadline of placeholder "streaming_grace"
    Then every node eventually describes this license without a selected domain
      """
      capability audit.log: enabled
      capability audit.log.streaming: disabled
      transitions active: 0
      """
    When the licensing service enables the capability "audit.log.streaming"
    Then every node eventually describes this license without a selected domain
      """
      capability audit.log: enabled
      capability audit.log.streaming: enabled
      transitions active: 0
      """
    And the cluster licensing time is saved as placeholder "before_collection_removal"
    When the licensing service disables the capability "audit.log"
    Then every node permits the capability "audit.log" for a full grace that began after placeholder "before_collection_removal", saved as placeholder "collection_grace"
    And every node eventually describes this license without a selected domain
      """
      capability audit.log.streaming: enabled
      transitions active: 1
      """
    When the cluster licensing clock passes the deadline of placeholder "collection_grace"
    Then every node eventually describes this license without a selected domain
      """
      capability audit.log: disabled
      capability audit.log.streaming: enabled
      transitions active: 0
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Audit collection and streaming keep independent deadlines and support simultaneous removal, regrant and zero grace on <cluster_size> nodes
    Given an HTTPS licensing test service is available
    And the licensing service enables the capability "audit.log"
    And the licensing service enables the capability "audit.log.streaming"
    And a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      ACTIVATE LICENSE PERSISTENT WITH KEY 'NVXK-TESTABCD-fixture-secret';
      """
    Then every node eventually describes this license without a selected domain
      """
      capability audit.log: enabled
      capability audit.log.streaming: enabled
      transitions active: 0
      """
    And the cluster licensing time is saved as placeholder "before_streaming"
    When the licensing service disables the capability "audit.log.streaming"
    Then every node permits the capability "audit.log.streaming" for a full grace that began after placeholder "before_streaming", saved as placeholder "streaming_grace"
    When the cluster licensing clock moves 60 seconds ahead
    And the licensing service clock catches up with the cluster
    And the cluster licensing time is saved as placeholder "before_collection"
    And the licensing service disables the capability "audit.log"
    Then every node permits the capability "audit.log" for a full grace that began after placeholder "before_collection", saved as placeholder "collection_grace"
    And every node permits the capability "audit.log.streaming" until the committed deadline of placeholder "streaming_grace"
    And every node eventually describes this license without a selected domain
      """
      transitions active: 2
      """
    When the cluster licensing clock passes the deadline of placeholder "streaming_grace"
    Then every node eventually describes this license without a selected domain
      """
      capability audit.log.streaming: disabled
      transitions active: 1
      """
    And every node permits the capability "audit.log" until the committed deadline of placeholder "collection_grace"
    When the licensing service enables the capability "audit.log"
    Then every node eventually describes this license without a selected domain
      """
      capability audit.log: enabled
      capability audit.log.streaming: disabled
      transitions active: 0
      """
    And every node holds no transition of the capability "audit.log"
    When the licensing service enables the capability "audit.log.streaming"
    Then every node eventually describes this license without a selected domain
      """
      capability audit.log: enabled
      capability audit.log.streaming: enabled
      transitions active: 0
      """
    And the cluster licensing time is saved as placeholder "before_both"
    When the licensing service disables these capabilities in one change
      | capability          |
      | audit.log           |
      | audit.log.streaming |
    Then every node permits these capabilities under one transition for a full grace that began after placeholder "before_both", saved as placeholder "both_grace"
      | capability          |
      | audit.log           |
      | audit.log.streaming |
    And every node eventually describes this license without a selected domain
      """
      transitions active: 1
      """
    When the cluster licensing clock passes the deadline of placeholder "both_grace"
    Then every node eventually describes this license without a selected domain
      """
      capability audit.log: disabled
      capability audit.log.streaming: disabled
      transitions active: 0
      """
    When the licensing service enables the capability "audit.log"
    And the licensing service enables the capability "audit.log.streaming"
    Then every node eventually describes this license without a selected domain
      """
      capability audit.log: enabled
      capability audit.log.streaming: enabled
      transitions active: 0
      """
    When the licensing service grants 0 seconds of grace when a capability is removed
    And the licensing service disables the capability "audit.log.streaming"
    Then every node records the removal of the capability "audit.log.streaming" without grace
    And every node eventually describes this license without a selected domain
      """
      capability audit.log: enabled
      capability audit.log.streaming: disabled
      transitions active: 0
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Disconnection, persistent freeze, restart and release preserve audit capability grants and deadlines on <cluster_size> nodes
    Given an HTTPS licensing test service has bounded offline allowance
    And the licensing service enables the capability "audit.log"
    And the licensing service enables the capability "audit.log.streaming"
    And a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      ACTIVATE LICENSE PERSISTENT WITH KEY 'NVXK-TESTABCD-fixture-secret';
      """
    Then every node eventually describes this license without a selected domain
      """
      mode: activated
      verification: verified
      capability audit.log: enabled
      capability audit.log.streaming: enabled
      transitions active: 0
      """
    And the current leader node is saved as placeholder "licensing_leader"
    When the licensing service becomes unreachable
    And the licensing service disables the capability "audit.log.streaming"
    And the cluster licensing clock passes the "overdue" deadline
    Then every node eventually describes this license without a selected domain
      """
      policy: licensed_overdue
      capability audit.log: enabled
      capability audit.log.streaming: enabled
      transitions active: 0
      """
    When the cluster licensing clock passes the "valid_until" deadline
    Then every node eventually describes this license without a selected domain
      """
      policy: lapsed
      processing: running
      capability audit.log: enabled
      capability audit.log.streaming: enabled
      transitions active: 0
      """
    And the cluster licensing time is saved as placeholder "during_outage"
    When the licensing service becomes reachable
    And the licensing service clock catches up with the cluster
    And these Plexus commands are executed through the client on node "{{licensing_leader}}"
      """
      REFRESH LICENSE;
      """
    Then every node permits the capability "audit.log.streaming" for a full grace that began after placeholder "during_outage", saved as placeholder "streaming_grace"
    And every node eventually describes this license without a selected domain
      """
      capability audit.log: enabled
      transitions active: 1
      """
    When the cluster is restarted
    Then every node permits the capability "audit.log.streaming" until the committed deadline of placeholder "streaming_grace"
    And every node eventually describes this license without a selected domain
      """
      capability audit.log: enabled
      transitions active: 1
      """
    When the cluster licensing clock moves 60 seconds ahead
    And the licensing service clock catches up with the cluster
    And these Plexus commands are executed on the leader node
      """
      RELEASE LICENSE;
      """
    Then every node permits the capability "audit.log" until the grace of the release ends
    And every node permits the capability "audit.log.streaming" until the committed deadline of placeholder "streaming_grace"
    When both licensing clocks pass the "grants_until" deadline
    Then every node eventually describes this license without a selected domain
      """
      mode: free
      capability audit.log: disabled
      capability audit.log.streaming: disabled
      transitions active: 0
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Ephemeral expiry ends both audit capabilities and any running grace at once on <cluster_size> nodes
    Given an HTTPS licensing test service is available
    And the licensing service grants 172800 seconds of grace when a capability is removed
    And the licensing service enables the capability "audit.log"
    And the licensing service enables the capability "audit.log.streaming"
    And a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      ACTIVATE LICENSE EPHEMERAL WITH KEY 'NVXK-TESTABCD-fixture-secret';
      """
    Then every node eventually describes this license without a selected domain
      """
      capability audit.log: enabled
      capability audit.log.streaming: enabled
      """
    And the committed license decision is saved as placeholder "ephemeral"
    And the ephemeral expiry of license placeholder "ephemeral" is saved as placeholder "expired_at"
    And the cluster licensing time is saved as placeholder "before_removal"
    When the licensing service disables the capability "audit.log.streaming"
    Then every node permits the capability "audit.log.streaming" for a full grace that began after placeholder "before_removal", saved as placeholder "grace"
    And every node eventually describes this license without a selected domain
      """
      capability audit.log: enabled
      capability audit.log.streaming: permitted until {{expired_at}}
      """
    When the cluster licensing clock passes the "ephemeral" deadline
    Then every node eventually describes this license without a selected domain
      """
      policy: stopped
      capability audit.log: disabled
      capability audit.log.streaming: disabled
      transitions active: 0
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario: Leadership transfer and snapshot installation keep audit grants and graces on every node
    Given an HTTPS licensing test service is available
    And the licensing service enables the capability "audit.log"
    And the licensing service enables the capability "audit.log.streaming"
    And raft snapshots after 8 entries retaining 2 covered entries
    And a 3 node nervix cluster is started
    And node "node-3" is stopped
    When a persistent license is activated through the running quorum
    Then node "node-1" eventually describes this license without a selected domain
      """
      mode: activated
      verification: verified
      capability audit.log: enabled
      capability audit.log.streaming: enabled
      transitions active: 0
      """
    And node "node-2" eventually describes this license without a selected domain
      """
      mode: activated
      verification: verified
      capability audit.log: enabled
      capability audit.log.streaming: enabled
      transitions active: 0
      """
    And the cluster licensing time is saved as placeholder "before_snapshot_removal"
    When the licensing service disables the capability "audit.log.streaming"
    Then node "node-1" eventually describes this license without a selected domain
      """
      capability audit.log: enabled
      transitions active: 1
      """
    And node "node-2" eventually describes this license without a selected domain
      """
      capability audit.log: enabled
      transitions active: 1
      """
    And the committed license decision is saved as placeholder "audit_snapshot_license"
    When 40 domains named "audit_license_snapshot" are created on the leader node
    Then within "60s" the leader node has purged its covered raft log and reports fewer retained bytes
    When node "node-3" is started
    Then within "60s" node "node-3" recovers by installing a raft snapshot
    And node "node-3" has the license decision saved as placeholder "audit_snapshot_license"
    And every node permits the capability "audit.log.streaming" for a full grace that began after placeholder "before_snapshot_removal", saved as placeholder "snapshot_grace"
    And every node eventually describes this license without a selected domain
      """
      capability audit.log: enabled
      transitions active: 1
      """
    And the current leader node is saved as placeholder "grace_leader"
    And a node other than placeholder "grace_leader" is saved as placeholder "grace_successor"
    When leadership is transferred from node "{{grace_leader}}" to node "{{grace_successor}}"
    Then every node permits the capability "audit.log.streaming" until the committed deadline of placeholder "snapshot_grace"
    And every node eventually describes this license without a selected domain
      """
      capability audit.log: enabled
      transitions active: 1
      """
