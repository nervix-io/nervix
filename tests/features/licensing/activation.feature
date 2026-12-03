Feature: Signed license activation
  A cluster commits a verified decision before granting licensed usage.

  Scenario Outline: A persistent activation commits a verified decision on <cluster_size> nodes
    Given an HTTPS licensing test service is available
    And a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      ACTIVATE LICENSE PERSISTENT WITH KEY 'NVXK-TESTABCD-fixture-secret';
      """
    Then node "node-1" eventually describes this license without a selected domain
      """
      mode: activated
      policy: licensed_fresh
      processing: running
      conditions not understood: 0
      connectivity: reachable
      capability licensing.dummy: disabled
      """
    And the last license inspection reports these typed facts
      """
      summary mode string activated
      summary policy string licensed_fresh
      summary processing string running
      summary activation_id string
      summary activation_kind string persistent
      summary activation_created_at datetime
      summary license_key string TESTABCD
      summary verification string verified
      summary signing_key_revoked bool false
      summary status string active
      summary license_id string
      summary organization_id string
      summary plan_code string
      summary plan_version u64
      summary term_starts_at datetime
      summary term_ends_at datetime
      summary refresh_after datetime
      summary overdue_at datetime
      summary valid_until datetime?
      summary decision_revision u64
      summary conditions_revision u64
      summary issued_at datetime
      summary received_at datetime
      summary connectivity string reachable
      summary last_success_at datetime?
      summary last_failure_at datetime?
      transitions previous_kind string
      transitions previous_value u64?
      transitions target_kind string
      transitions target_value u64?
      transitions usage_at_start u64?
      transitions acknowledged bool
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: An ephemeral activation commits its fixed binding on <cluster_size> nodes
    Given an HTTPS licensing test service is available
    And a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      ACTIVATE LICENSE EPHEMERAL WITH KEY 'NVXK-TESTABCD-fixture-secret';
      """
    Then node "node-1" eventually describes this license without a selected domain
      """
      mode: activated
      policy: licensed_fresh
      verification: verified
      processing: running
      """
    And the last license inspection reports these typed facts
      """
      summary activation_kind string ephemeral
      summary ephemeral_expires_at datetime
      """
    And the licensing service holds one activation and one creation request identity

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Activation refuses <code> without changing free mode on <cluster_size> nodes
    Given an HTTPS licensing test service is available
    And the licensing service refuses with "<code>"
    And a <cluster_size> node nervix cluster is started
    When these Plexus commands fail with "<code>"
      """
      ACTIVATE LICENSE PERSISTENT WITH KEY 'NVXK-TESTABCD-fixture-secret';
      """
    Then node "node-1" eventually describes this license without a selected domain
      """
      mode: free
      policy: free
      """
    And the licensing request outcome "refused_by_service" was reported

    Examples:
      | cluster_size | code                |
      | 1            | license_key_invalid |
      | 3            | license_key_invalid |
      | 1            | license_key_revoked |
      | 3            | license_key_revoked |
      | 1            | kind_not_allowed    |
      | 3            | kind_not_allowed    |
      | 1            | license_not_active  |
      | 3            | license_not_active  |
      | 1            | quota_exhausted     |
      | 3            | quota_exhausted     |

  Scenario Outline: A lost response reuses the creation identity on <cluster_size> nodes
    Given an HTTPS licensing test service is available
    And the first activation response is lost after processing
    And a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      ACTIVATE LICENSE PERSISTENT WITH KEY 'NVXK-TESTABCD-fixture-secret';
      """
    Then node "node-1" eventually describes this license without a selected domain
      """
      mode: activated
      verification: verified
      """
    And the licensing service holds one activation and one creation request identity

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: An already processed activation is adopted on <cluster_size> nodes
    Given an HTTPS licensing test service is available
    And the licensing service has already processed the activation when it answers
    And a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      ACTIVATE LICENSE PERSISTENT WITH KEY 'NVXK-TESTABCD-fixture-secret';
      """
    Then node "node-1" eventually describes this license without a selected domain
      """
      mode: activated
      verification: verified
      """
    And the licensing service received an adoption refresh without committed revisions
    And the licensing service holds one activation and one creation request identity

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario: Activation completes once after leadership changes after durable admission
    Given an HTTPS licensing test service is available
    And a 3 node nervix cluster is started
    Then the current leader node is saved as placeholder "activation_leader"
    And a node other than placeholder "activation_leader" is saved as placeholder "activation_successor"
    Given command reconciliation of execution reference "admitted-activation-{{test_id}}" pauses on node "node-1"
    And command reconciliation of execution reference "admitted-activation-{{test_id}}" pauses on node "node-2"
    And command reconciliation of execution reference "admitted-activation-{{test_id}}" pauses on node "node-3"
    And command execution on node "{{activation_leader}}" pauses after durable admission
    When this Plexus command request with execution reference "admitted-activation-{{test_id}}" begins executing in the background on the leader node
      """
      ACTIVATE LICENSE PERSISTENT WITH KEY 'NVXK-TESTABCD-fixture-secret';
      """
    Then the durable command admission pause on node "{{activation_leader}}" is reached
    When leadership is transferred from node "{{activation_leader}}" to node "{{activation_successor}}"
    And the durable command admission pause on node "{{activation_leader}}" is released
    Then the background command request reports an unknown outcome because leadership moved
    Given node "{{activation_successor}}" refuses its next "license activation" proposal because it cannot confirm its lease
    And on three nodes, node "{{activation_successor}}" has a lease lapse before its armed "license activation" refusal
    And the next background command observes node "{{activation_successor}}" refuse its "license activation" proposal
    When this Plexus command request with execution reference "admitted-activation-{{test_id}}" begins executing in the background on the leader node
      """
      ACTIVATE LICENSE PERSISTENT WITH KEY 'NVXK-TESTABCD-fixture-secret';
      """
    Then the background command request reports an unknown outcome because the leader could not confirm its lease
    And node "{{activation_successor}}" refused its "license activation" proposal because it could not confirm its lease
    When this Plexus command request with execution reference "admitted-activation-{{test_id}}" is executed on the leader node
      """
      ACTIVATE LICENSE PERSISTENT WITH KEY 'NVXK-TESTABCD-fixture-secret';
      """
    Then the last command request succeeded
    And node "{{activation_successor}}" eventually describes this license without a selected domain
      """
      mode: activated
      verification: verified
      """
    And the licensing service holds one activation and one creation request identity

  Scenario: An activation whose leadership moves while the service answers completes once on the new leader
    Given an HTTPS licensing test service is available
    And a 3 node nervix cluster is started
    Then the current leader node is saved as placeholder "activation_leader"
    And a node other than placeholder "activation_leader" is saved as placeholder "activation_successor"
    Given the next licensing response is held at the service
    When this Plexus command request with execution reference "moved-activation-{{test_id}}" begins executing in the background on the leader node
      """
      ACTIVATE LICENSE PERSISTENT WITH KEY 'NVXK-TESTABCD-fixture-secret';
      """
    Then the licensing activation response is held after its decision is issued
    When leadership is transferred from node "{{activation_leader}}" to node "{{activation_successor}}"
    Then the background command request is refused because leadership moved
    When the held licensing response is released
    And this Plexus command request with execution reference "moved-activation-{{test_id}}" is executed on the leader node
      """
      ACTIVATE LICENSE PERSISTENT WITH KEY 'NVXK-TESTABCD-fixture-secret';
      """
    Then the last command request succeeded
    And node "{{activation_successor}}" eventually describes this license without a selected domain
      """
      mode: activated
      verification: verified
      """
    And the licensing service holds one activation and one creation request identity

  Scenario Outline: Repeating an activation whose reply was lost leaves a <release_state> release in effect
    Given an HTTPS licensing test service is available
    And the licensing notification stream is "blocked"
    And a 3 node nervix cluster is started
    # Keep release confirmation retries inside the inspection step's observation window.
    When these Plexus commands are executed on the leader node
      """
      ALTER CLUSTER SET LICENSING_REQUEST_TIMEOUT = 5s, LICENSING_RETRY_BACKOFF_MAX = 2s;
      """
    Then the current leader node is saved as placeholder "activation_leader"
    And a node other than placeholder "activation_leader" is saved as placeholder "activation_successor"
    Given command reconciliation of execution reference "released-activation-{{test_id}}" pauses on node "node-1"
    And command reconciliation of execution reference "released-activation-{{test_id}}" pauses on node "node-2"
    And command reconciliation of execution reference "released-activation-{{test_id}}" pauses on node "node-3"
    And leadership moves from node "{{activation_leader}}" to node "{{activation_successor}}" before its next command outcome is recorded
    When this Plexus command request with execution reference "released-activation-{{test_id}}" begins executing in the background on the leader node
      """
      ACTIVATE LICENSE PERSISTENT WITH KEY 'NVXK-TESTABCD-fixture-secret';
      """
    Then the leadership move before the command outcome record completed
    And the background command request reports an unknown outcome because leadership moved
    And node "{{activation_successor}}" eventually describes this license without a selected domain
      """
      mode: activated
      """
    When the licensing service becomes <service>
    And these Plexus commands are executed on the leader node
      """
      RELEASE LICENSE;
      """
    Then node "{{activation_successor}}" eventually describes this license without a selected domain
      """
      mode: <mode>
      policy: <policy>
      """
    When this Plexus command request with execution reference "released-activation-{{test_id}}" is executed on the leader node
      """
      ACTIVATE LICENSE PERSISTENT WITH KEY 'NVXK-TESTABCD-fixture-secret';
      """
    Then the last command request succeeded
    And the last command output contains
      """
      License activated
      """
    And node "{{activation_successor}}" eventually describes this license without a selected domain
      """
      mode: <mode>
      policy: <policy>
      """
    When the licensing service becomes reachable
    Then node "{{activation_successor}}" eventually describes this license without a selected domain
      """
      mode: free
      policy: free
      """
    And the licensing service received one release request identity
    When these Plexus commands are executed on the leader node
      """
      ACTIVATE LICENSE PERSISTENT WITH KEY 'NVXK-TESTABCD-fixture-secret';
      """
    Then node "{{activation_successor}}" eventually describes this license without a selected domain
      """
      mode: activated
      verification: verified
      """

    Examples:
      | release_state | service     | mode     | policy    |
      | confirmed     | reachable   | free     | free      |
      | pending       | unreachable | released | releasing |

  Scenario: A released activation stays released when the new leader can resume the original command
    Given an HTTPS licensing test service is available
    And the licensing notification stream is "blocked"
    And a 3 node nervix cluster is started
    # Keep release confirmation retries inside the inspection step's observation window.
    When these Plexus commands are executed on the leader node
      """
      ALTER CLUSTER SET LICENSING_REQUEST_TIMEOUT = 5s, LICENSING_RETRY_BACKOFF_MAX = 2s;
      """
    Then the current leader node is saved as placeholder "activation_leader"
    And a node other than placeholder "activation_leader" is saved as placeholder "activation_successor"
    Given leadership moves from node "{{activation_leader}}" to node "{{activation_successor}}" before its next command outcome is recorded
    When this Plexus command request with execution reference "resumed-activation-{{test_id}}" begins executing in the background on the leader node
      """
      ACTIVATE LICENSE PERSISTENT WITH KEY 'NVXK-TESTABCD-fixture-secret';
      """
    Then the leadership move before the command outcome record completed
    And the background command request reports an unknown outcome because leadership moved
    When the licensing service becomes unreachable
    And these Plexus commands are executed on the leader node
      """
      RELEASE LICENSE;
      """
    Then node "{{activation_successor}}" eventually describes this license without a selected domain
      """
      mode: released
      policy: releasing
      release: awaiting_confirmation
      """
    When this Plexus command request with execution reference "resumed-activation-{{test_id}}" is executed on the leader node
      """
      ACTIVATE LICENSE PERSISTENT WITH KEY 'NVXK-TESTABCD-fixture-secret';
      """
    Then the last command request succeeded
    And the last command output contains
      """
      License activated
      """
    And node "{{activation_successor}}" eventually describes this license without a selected domain
      """
      mode: released
      policy: releasing
      release: awaiting_confirmation
      """
    # Observe an actual retry before bringing the service back.
    And node "{{activation_successor}}" observability metric "nervix_licensing_requests_total" with labels eventually reaches at least 2
      """
      operation="activation.release"
      outcome="unreachable"
      """
    When the licensing service becomes reachable
    Then node "{{activation_successor}}" eventually describes this license without a selected domain
      """
      mode: free
      policy: free
      """
    And the licensing service received one release request identity

  Scenario: An activation resumed on a new leader that has not applied it completes once
    Given an HTTPS licensing test service is available
    And the licensing notification stream is "blocked"
    And a 3 node nervix cluster is started
    And a background command request is repeated while its leader cannot confirm its lease
    Then the current leader node is saved as placeholder "activation_leader"
    And a node other than placeholder "activation_leader" is saved as placeholder "activation_successor"
    # A leader also resumes a pending command on its own. Held on every node, that resumption leaves
    # the activation to this scenario's requests.
    Given command reconciliation of execution reference "resumed-activation-{{test_id}}" pauses on node "node-1"
    And command reconciliation of execution reference "resumed-activation-{{test_id}}" pauses on node "node-2"
    And command reconciliation of execution reference "resumed-activation-{{test_id}}" pauses on node "node-3"
    And node "{{activation_successor}}" holds back its application of the next committed "license activation"
    # The leader installs the activation and stops leading before it records the command's outcome.
    And leadership moves from node "{{activation_leader}}" to node "{{activation_successor}}" before its next command outcome is recorded
    When this Plexus command request with execution reference "resumed-activation-{{test_id}}" begins executing in the background on the leader node
      """
      ACTIVATE LICENSE PERSISTENT WITH KEY 'NVXK-TESTABCD-fixture-secret';
      """
    Then node "{{activation_successor}}" holds back its application of the committed "license activation"
    And the leadership move before the command outcome record completed
    And the background command request reports an unknown outcome because leadership moved
    When this Plexus command request with execution reference "resumed-activation-{{test_id}}" begins executing in the background on the leader node
      """
      ACTIVATE LICENSE PERSISTENT WITH KEY 'NVXK-TESTABCD-fixture-secret';
      """
    Then the background command request has not completed within "2s"
    When node "{{activation_successor}}" applies the entries it held back
    Then the background command request succeeds
    And node "{{activation_successor}}" eventually describes this license without a selected domain
      """
      mode: activated
      verification: verified
      """
    And the licensing service holds one activation and one creation request identity

  Scenario: An activation repeated on a new leader that has not applied its admission reports what it did
    Given an HTTPS licensing test service is available
    And the licensing notification stream is "blocked"
    And a 3 node nervix cluster is started
    And a background command request is repeated while its leader cannot confirm its lease
    Then the current leader node is saved as placeholder "activation_leader"
    And a node other than placeholder "activation_leader" is saved as placeholder "activation_successor"
    Given node "{{activation_successor}}" holds back its application of the "admission" of execution reference "repeated-activation-{{test_id}}"
    # The leader completes the activation, and its successor has applied none of it.
    When this Plexus command request with execution reference "repeated-activation-{{test_id}}" begins in parallel on the leader node
      """
      ACTIVATE LICENSE PERSISTENT WITH KEY 'NVXK-TESTABCD-fixture-secret';
      """
    Then node "{{activation_leader}}" eventually describes this license without a selected domain
      """
      mode: activated
      """
    And node "{{activation_successor}}" holds back its application of the committed "admission" of execution reference "repeated-activation-{{test_id}}"
    When leadership is transferred from node "{{activation_leader}}" to node "{{activation_successor}}"
    And this Plexus command request with execution reference "repeated-activation-{{test_id}}" begins executing in the background on the leader node
      """
      ACTIVATE LICENSE PERSISTENT WITH KEY 'NVXK-TESTABCD-fixture-secret';
      """
    Then the background command request has not completed within "2s"
    When node "{{activation_successor}}" applies the entries it held back
    Then the background command request succeeds
    And node "{{activation_successor}}" eventually describes this license without a selected domain
      """
      mode: activated
      verification: verified
      """
    And the licensing service holds one activation and one creation request identity

  Scenario: An activation repeated on a new leader that has not applied its admission completes from its saved decision
    Given an HTTPS licensing test service is available
    And the licensing notification stream is "blocked"
    And a 3 node nervix cluster is started
    And a background command request is repeated while its leader cannot confirm its lease
    Then the current leader node is saved as placeholder "activation_leader"
    And a node other than placeholder "activation_leader" is saved as placeholder "activation_successor"
    # A leader also resumes a pending command on its own. Held on every node, that resumption leaves
    # the activation to this scenario's requests.
    Given command reconciliation of execution reference "saved-activation-{{test_id}}" pauses on node "node-1"
    And command reconciliation of execution reference "saved-activation-{{test_id}}" pauses on node "node-2"
    And command reconciliation of execution reference "saved-activation-{{test_id}}" pauses on node "node-3"
    And node "{{activation_successor}}" holds back its application of the "admission" of execution reference "saved-activation-{{test_id}}"
    # The leader admits the activation with the service's verified decision, and stops leading before
    # it installs it.
    And leadership moves from node "{{activation_leader}}" to node "{{activation_successor}}" under its next durably admitted command
    When this Plexus command request with execution reference "saved-activation-{{test_id}}" begins executing in the background on the leader node
      """
      ACTIVATE LICENSE PERSISTENT WITH KEY 'NVXK-TESTABCD-fixture-secret';
      """
    Then node "{{activation_successor}}" holds back its application of the committed "admission" of execution reference "saved-activation-{{test_id}}"
    And the leadership move under the durably admitted command completed
    And the background command request reports an unknown outcome because leadership moved
    When the licensing service becomes unreachable
    And this Plexus command request with execution reference "saved-activation-{{test_id}}" begins executing in the background on the leader node
      """
      ACTIVATE LICENSE PERSISTENT WITH KEY 'NVXK-TESTABCD-fixture-secret';
      """
    Then the background command request has not completed within "2s"
    When node "{{activation_successor}}" applies the entries it held back
    Then the background command request succeeds
    And node "{{activation_successor}}" eventually describes this license without a selected domain
      """
      mode: activated
      verification: verified
      """

  Scenario: An activation repeated on a new leader that has not applied its outcome installs no released license again
    Given an HTTPS licensing test service is available
    And the licensing notification stream is "blocked"
    And a 3 node nervix cluster is started
    And a background command request is repeated while its leader cannot confirm its lease
    Then the current leader node is saved as placeholder "activation_leader"
    And a node other than placeholder "activation_leader" is saved as placeholder "activation_successor"
    Given node "{{activation_successor}}" holds back its application of the "outcome" of execution reference "repeated-activation-{{test_id}}"
    When this Plexus command request with execution reference "repeated-activation-{{test_id}}" begins in parallel on the leader node
      """
      ACTIVATE LICENSE PERSISTENT WITH KEY 'NVXK-TESTABCD-fixture-secret';
      """
    Then node "{{activation_successor}}" holds back its application of the committed "outcome" of execution reference "repeated-activation-{{test_id}}"
    # The license is given back before the successor learned that the activation ended.
    When these Plexus commands begin executing in the background as "release"
      """
      RELEASE LICENSE;
      """
    Then node "{{activation_leader}}" eventually describes this license without a selected domain
      """
      mode: free
      """
    When leadership is transferred from node "{{activation_leader}}" to node "{{activation_successor}}"
    And this Plexus command request with execution reference "repeated-activation-{{test_id}}" begins executing in the background on the leader node
      """
      ACTIVATE LICENSE PERSISTENT WITH KEY 'NVXK-TESTABCD-fixture-secret';
      """
    Then the background command request has not completed within "2s"
    When node "{{activation_successor}}" applies the entries it held back
    Then the background command request succeeds
    And within "30s" background Plexus execution "release" reaches a successful outcome
    And node "{{activation_successor}}" eventually describes this license without a selected domain
      """
      mode: free
      policy: free
      """

  Scenario: An activation resumed on a new leader that refreshed its decision completes once
    Given an HTTPS licensing test service is available
    And the licensing notification stream is "blocked"
    And a 3 node nervix cluster is started
    And a background command request is repeated while its leader cannot confirm its lease
    Then the current leader node is saved as placeholder "activation_leader"
    And a node other than placeholder "activation_leader" is saved as placeholder "activation_successor"
    # A leader also resumes a pending command on its own. Held on every node, that resumption leaves
    # the activation to this scenario's requests.
    Given command reconciliation of execution reference "resumed-activation-{{test_id}}" pauses on node "node-1"
    And command reconciliation of execution reference "resumed-activation-{{test_id}}" pauses on node "node-2"
    And command reconciliation of execution reference "resumed-activation-{{test_id}}" pauses on node "node-3"
    # The leader installs the activation and stops leading before it records the command's outcome.
    And leadership moves from node "{{activation_leader}}" to node "{{activation_successor}}" before its next command outcome is recorded
    When this Plexus command request with execution reference "resumed-activation-{{test_id}}" begins executing in the background on the leader node
      """
      ACTIVATE LICENSE PERSISTENT WITH KEY 'NVXK-TESTABCD-fixture-secret';
      """
    Then the leadership move before the command outcome record completed
    And the background command request reports an unknown outcome because leadership moved
    When these Plexus commands are executed on the leader node
      """
      REFRESH LICENSE;
      """
    And this Plexus command request with execution reference "resumed-activation-{{test_id}}" is executed on the leader node
      """
      ACTIVATE LICENSE PERSISTENT WITH KEY 'NVXK-TESTABCD-fixture-secret';
      """
    Then the last command request succeeded
    And node "{{activation_successor}}" eventually describes this license without a selected domain
      """
      mode: activated
      verification: verified
      """
    And the licensing service holds one activation and one creation request identity

  @slots_2
  Scenario: Two independent three-node quorums compete for one activation capacity slot
    Given an HTTPS licensing test service is available
    And a 3 node nervix cluster is started
    When two three-node clusters race for the last persistent activation slot

  Scenario Outline: An adoption response must match the requested activation on <cluster_size> nodes
    Given an HTTPS licensing test service is available
    And the licensing service has already processed the activation when it answers
    And the next licensing response has "activation" tampering
    And a <cluster_size> node nervix cluster is started
    When these Plexus commands fail with "does not match its independent stored binding"
      """
      ACTIVATE LICENSE PERSISTENT WITH KEY 'NVXK-TESTABCD-fixture-secret';
      """
    Then node "node-1" eventually describes this license without a selected domain
      """
      mode: free
      policy: free
      """
    And the licensing request outcome "rejected_by_cluster" was reported

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
