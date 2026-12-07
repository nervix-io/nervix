Feature: The storage.encryption capability and its removal grace
  storage.encryption is the capability a license switches on to let Nervix protect the state it
  stores. A verified decision that enables it permits it on every node, and the free policy never
  does. When a later decision takes it away, every node keeps it permitted until its removal grace
  ends. The grace starts when the cluster receives the decision that removes it, and its committed
  deadline is moved by no acknowledgement, repeated refresh, restart or leader change. A grace of
  zero takes the permission away at once, and a decision that enables the capability again ends the
  grace. A lost or late notification, or a licensing service the cluster cannot reach, never takes
  the permission away by itself.

  Scenario Outline: A removed storage.encryption stays permitted on every node until its grace ends on <cluster_size> nodes
    Given an HTTPS licensing test service is available
    And the licensing service enables the capability "storage.encryption"
    And a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      ACTIVATE LICENSE PERSISTENT WITH KEY 'NVXK-TESTABCD-fixture-secret';
      """
    Then every node eventually describes this license without a selected domain
      """
      mode: activated
      verification: verified
      capability storage.encryption: enabled
      """
    And the cluster licensing time is saved as placeholder "before_removal"
    When a licensing notice session is opened on the leader node
    And the licensing service disables the capability "storage.encryption"
    Then every node permits the capability "storage.encryption" for a full grace that began after placeholder "before_removal", saved as placeholder "grace"
    And a licensing Warning notice saying "removed the capability storage.encryption" is observed
    When these Plexus commands are executed on the leader node
      """
      REFRESH LICENSE;
      REFRESH LICENSE;
      """
    Then every node permits the capability "storage.encryption" until the acknowledged deadline of placeholder "grace"
    And a licensing Warning notice saying "transition_acknowledged" is observed
    When the cluster is restarted
    Then every node permits the capability "storage.encryption" until the acknowledged deadline of placeholder "grace"
    When the cluster licensing clock passes the "transition" deadline
    Then every node eventually describes this license without a selected domain
      """
      capability storage.encryption: disabled
      transitions active: 0
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario: A leader change keeps the deadline of a removed storage.encryption on every node
    Given an HTTPS licensing test service is available
    And the licensing service enables the capability "storage.encryption"
    And a 3 node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      ACTIVATE LICENSE PERSISTENT WITH KEY 'NVXK-TESTABCD-fixture-secret';
      """
    Then every node eventually describes this license without a selected domain
      """
      capability storage.encryption: enabled
      """
    And the cluster licensing time is saved as placeholder "before_removal"
    When the licensing service disables the capability "storage.encryption"
    Then every node permits the capability "storage.encryption" for a full grace that began after placeholder "before_removal", saved as placeholder "grace"
    And the current leader node is saved as placeholder "grace_leader"
    And a node other than placeholder "grace_leader" is saved as placeholder "grace_successor"
    When leadership is transferred from node "{{grace_leader}}" to node "{{grace_successor}}"
    Then every node permits the capability "storage.encryption" until the committed deadline of placeholder "grace"
    When these Plexus commands are executed on the leader node
      """
      REFRESH LICENSE;
      """
    Then every node permits the capability "storage.encryption" until the acknowledged deadline of placeholder "grace"
    When the cluster licensing clock passes the "transition" deadline
    Then every node eventually describes this license without a selected domain
      """
      capability storage.encryption: disabled
      transitions active: 0
      """

  Scenario Outline: A removal without grace takes storage.encryption away at once on <cluster_size> nodes
    Given an HTTPS licensing test service is available
    And the licensing service grants 0 seconds of grace when a capability is removed
    And the licensing service enables the capability "storage.encryption"
    And a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      ACTIVATE LICENSE PERSISTENT WITH KEY 'NVXK-TESTABCD-fixture-secret';
      """
    Then every node eventually describes this license without a selected domain
      """
      capability storage.encryption: enabled
      """
    When the licensing service disables the capability "storage.encryption"
    Then every node records the removal of the capability "storage.encryption" without grace
    And every node eventually describes this license without a selected domain
      """
      capability storage.encryption: disabled
      transitions active: 0
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Enabling storage.encryption again ends its removal grace on <cluster_size> nodes
    Given an HTTPS licensing test service is available
    And the licensing service enables the capability "storage.encryption"
    And a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      ACTIVATE LICENSE PERSISTENT WITH KEY 'NVXK-TESTABCD-fixture-secret';
      """
    Then every node eventually describes this license without a selected domain
      """
      capability storage.encryption: enabled
      """
    And the cluster licensing time is saved as placeholder "before_removal"
    When the licensing service disables the capability "storage.encryption"
    Then every node permits the capability "storage.encryption" for a full grace that began after placeholder "before_removal", saved as placeholder "grace"
    When the licensing service enables the capability "storage.encryption"
    Then every node eventually describes this license without a selected domain
      """
      capability storage.encryption: enabled
      transitions active: 0
      """
    And every node holds no transition of the capability "storage.encryption"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A released license keeps storage.encryption permitted until its release grace ends on <cluster_size> nodes
    Given an HTTPS licensing test service is available
    And the licensing service enables the capability "storage.encryption"
    And a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      ACTIVATE LICENSE PERSISTENT WITH KEY 'NVXK-TESTABCD-fixture-secret';
      """
    Then every node eventually describes this license without a selected domain
      """
      capability storage.encryption: enabled
      """
    When these Plexus commands are executed on the leader node
      """
      RELEASE LICENSE;
      """
    Then every node permits the capability "storage.encryption" until the grace of the release ends
    When the cluster licensing clock passes the "grants_until" deadline
    Then every node eventually describes this license without a selected domain
      """
      mode: free
      capability storage.encryption: disabled
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: An unreachable licensing service never takes storage.encryption away on <cluster_size> nodes
    Given an HTTPS licensing test service is available
    And the licensing service enables the capability "storage.encryption"
    And a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      ACTIVATE LICENSE PERSISTENT WITH KEY 'NVXK-TESTABCD-fixture-secret';
      """
    Then every node eventually describes this license without a selected domain
      """
      capability storage.encryption: enabled
      """
    And the current leader node is saved as placeholder "licensing_leader"
    When the licensing service becomes unreachable
    And the licensing service disables the capability "storage.encryption"
    And the cluster licensing clock passes the "overdue" deadline
    Then every node eventually describes this license without a selected domain
      """
      policy: licensed_overdue
      capability storage.encryption: enabled
      transitions active: 0
      """
    And node "{{licensing_leader}}" eventually describes this license without a selected domain
      """
      connectivity: unreachable
      capability storage.encryption: enabled
      """
    And the cluster licensing time is saved as placeholder "during_outage"
    When the licensing service becomes reachable
    And the licensing service clock catches up with the cluster
    And these Plexus commands are executed through the client on node "{{licensing_leader}}"
      """
      REFRESH LICENSE;
      """
    Then every node permits the capability "storage.encryption" for a full grace that began after placeholder "during_outage", saved as placeholder "grace"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A removal whose notification is lost starts its grace at the next scheduled refresh on <cluster_size> nodes
    Given an HTTPS licensing test service is available
    And the licensing service enables the capability "storage.encryption"
    And a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      ACTIVATE LICENSE PERSISTENT WITH KEY 'NVXK-TESTABCD-fixture-secret';
      """
    Then every node eventually describes this license without a selected domain
      """
      capability storage.encryption: enabled
      """
    And the licensing service holds exactly one authenticated notification stream
    And the "refresh_after" deadline of the committed decision is saved as placeholder "scheduled_refresh"
    When the licensing notification stream is "withholding events"
    And the licensing service disables the capability "storage.encryption"
    And both licensing clocks pass the refresh deadline
    Then every node permits the capability "storage.encryption" for a full grace that began after placeholder "scheduled_refresh", saved as placeholder "grace"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A removal whose notification is late starts its grace when the notification arrives on <cluster_size> nodes
    Given an HTTPS licensing test service is available
    And the licensing service enables the capability "storage.encryption"
    And a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      ACTIVATE LICENSE PERSISTENT WITH KEY 'NVXK-TESTABCD-fixture-secret';
      """
    Then every node eventually describes this license without a selected domain
      """
      capability storage.encryption: enabled
      """
    And the licensing service holds exactly one authenticated notification stream
    When the licensing notification stream is "withholding events"
    And the licensing service disables the capability "storage.encryption"
    Then every node eventually describes this license without a selected domain
      """
      capability storage.encryption: enabled
      transitions active: 0
      """
    And the cluster licensing time is saved as placeholder "before_notification"
    When the licensing notification stream is "normal"
    Then every node permits the capability "storage.encryption" for a full grace that began after placeholder "before_notification", saved as placeholder "grace"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
