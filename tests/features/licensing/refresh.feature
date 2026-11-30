Feature: Licensing refresh and committed deadline crossings
  Failed service requests do not renew a committed decision or reset its deadlines.

  Scenario Outline: The leader automatically refreshes a due decision on <cluster_size> nodes
    Given an HTTPS licensing test service is available
    And a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      ACTIVATE LICENSE PERSISTENT WITH KEY 'NVXK-TESTABCD-fixture-secret';
      """
    Then the committed license decision is saved as placeholder "automatic_license"
    When both licensing clocks pass the refresh deadline
    Then the committed license decision is newer than placeholder "automatic_license"
    And node "node-1" eventually describes this license without a selected domain
      """
      policy: licensed_fresh
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: An explicit refresh commits a newer decision on <cluster_size> nodes
    Given an HTTPS licensing test service is available
    And a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      ACTIVATE LICENSE PERSISTENT WITH KEY 'NVXK-TESTABCD-fixture-secret';
      """
    Then the committed license decision is saved as placeholder "first_license"
    When these Plexus commands are executed on the leader node
      """
      REFRESH LICENSE;
      """
    Then the committed license decision is newer than placeholder "first_license"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A refresh is answered as leadership loss while its leader cannot write the <refused> on <cluster_size> nodes
    Given an HTTPS licensing test service is available
    And a <cluster_size> node nervix cluster is started
    When a persistent license is activated through the running quorum
    Then the committed license decision is saved as placeholder "before_refusal"
    And the licensing requests so far are counted as placeholder "before_attempts"
    And the licensing service holds exactly one authenticated notification stream
    And the current leader node is saved as placeholder "refresh_leader"
    # A replaced working key makes the refresh install trust documents before it applies its decision.
    When the licensing service installs a replacement working key
    Given node "{{refresh_leader}}" refuses its next "<refused>" proposal because it cannot confirm its lease
    And on three nodes, node "{{refresh_leader}}" has a lease lapse before its armed "<refused>" refusal
    And the next background command observes node "{{refresh_leader}}" refuse its "<refused>" proposal
    When this Plexus command request begins executing in the background on the leader node
      """
      REFRESH LICENSE;
      """
    Then the background command request is refused because the leader could not confirm its lease
    And node "{{refresh_leader}}" refused its "<refused>" proposal because it could not confirm its lease
    And the committed license decision matches placeholder "before_refusal"
    When these Plexus commands are executed on the leader node
      """
      REFRESH LICENSE;
      """
    Then the committed license decision is newer than placeholder "before_refusal"
    And the committed license decision is the licensing service's current decision
    And at least two different license refresh requests since placeholder "before_attempts" asked from placeholder "before_refusal"
    And node "{{refresh_leader}}" observability metric "nervix_licensing_requests_total" with labels eventually equals 0
      """
      operation="activation.refresh"
      outcome="rejected_by_cluster"
      """

    Examples:
      | cluster_size | refused                    |
      | 1            | trust installation         |
      | 3            | trust installation         |
      | 1            | refreshed license decision |
      | 3            | refreshed license decision |

  Scenario Outline: The operator's client completes a refresh whose leader could not confirm its lease on <cluster_size> nodes
    Given an HTTPS licensing test service is available
    And a <cluster_size> node nervix cluster is started
    When a persistent license is activated through the running quorum
    Then the committed license decision is saved as placeholder "before_refusal"
    And the licensing requests so far are counted as placeholder "before_attempts"
    And the licensing service holds exactly one authenticated notification stream
    And the current leader node is saved as placeholder "refresh_leader"
    Given node "{{refresh_leader}}" refuses its next "refreshed license decision" proposal because it cannot confirm its lease
    And on three nodes, node "{{refresh_leader}}" has a lease lapse before its armed "refreshed license decision" refusal
    When these Plexus commands are executed on the leader node
      """
      REFRESH LICENSE;
      """
    Then node "{{refresh_leader}}" refused its "refreshed license decision" proposal because it could not confirm its lease
    And the committed license decision is newer than placeholder "before_refusal"
    And the committed license decision is the licensing service's current decision
    And at least two different license refresh requests since placeholder "before_attempts" asked from placeholder "before_refusal"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario: A refresh whose leadership moves while the service answers completes on the new leader
    Given an HTTPS licensing test service is available
    # No notification reports the decision issued for the interrupted refresh, so only the operator
    # refreshes.
    And the licensing notification stream is "blocked"
    And a 3 node nervix cluster is started
    When a persistent license is activated through the running quorum
    Then the committed license decision is saved as placeholder "before_move"
    And the licensing requests so far are counted as placeholder "before_attempts"
    And the current leader node is saved as placeholder "refresh_leader"
    And a node other than placeholder "refresh_leader" is saved as placeholder "refresh_successor"
    Given the next licensing response is held at the service
    When this Plexus command request begins executing in the background on the leader node
      """
      REFRESH LICENSE;
      """
    Then the licensing refresh response is held after its decision is issued
    When leadership is transferred from node "{{refresh_leader}}" to node "{{refresh_successor}}"
    Then the background command request is refused because leadership moved
    When the held licensing response is released
    And these Plexus commands are executed on the leader node
      """
      REFRESH LICENSE;
      """
    Then the committed license decision is newer than placeholder "before_move"
    And the committed license decision is the licensing service's current decision
    And at least two different license refresh requests since placeholder "before_attempts" asked from placeholder "before_move"

  Scenario: A refresh repeated on a new leader that has not applied its predecessor's decision completes once
    Given an HTTPS licensing test service is available
    # No notification reports the predecessor's decision, so only the operator refreshes.
    And the licensing notification stream is "blocked"
    And a 3 node nervix cluster is started
    When a persistent license is activated through the running quorum
    Then the committed license decision is saved as placeholder "before_refresh"
    And the current leader node is saved as placeholder "refresh_leader"
    And a node other than placeholder "refresh_leader" is saved as placeholder "refresh_successor"
    Given node "{{refresh_successor}}" holds back its application of the next committed "refreshed license decision"
    When these Plexus commands are executed on the leader node
      """
      REFRESH LICENSE;
      """
    Then the committed license decision is newer than placeholder "before_refresh"
    And the committed license decision is saved as placeholder "predecessor_decision"
    And node "{{refresh_successor}}" holds back its application of the committed "refreshed license decision"
    And the licensing requests so far are counted as placeholder "asked_before_move"
    When leadership is transferred from node "{{refresh_leader}}" to node "{{refresh_successor}}"
    And these Plexus commands begin executing in the background as "repeated"
      """
      REFRESH LICENSE;
      """
    Then background Plexus execution "repeated" is still running after "2s"
    When node "{{refresh_successor}}" applies the entries it held back
    Then within "30s" background Plexus execution "repeated" reaches a successful outcome
    And the committed license decision is newer than placeholder "predecessor_decision"
    And the committed license decision is the licensing service's current decision
    And every license refresh since placeholder "asked_before_move" was asked from placeholder "predecessor_decision" or a newer decision
    And node "{{refresh_successor}}" observability metric "nervix_licensing_requests_total" with labels eventually equals 0
      """
      operation="activation.refresh"
      outcome="rejected_by_cluster"
      """

  Scenario: A refresh is answered as leadership loss when its leader loses its leadership before it caught up
    Given an HTTPS licensing test service is available
    And the licensing notification stream is "blocked"
    And a 3 node nervix cluster is started
    When a persistent license is activated through the running quorum
    Then the committed license decision is saved as placeholder "before_refresh"
    And the current leader node is saved as placeholder "refresh_leader"
    And a node other than placeholder "refresh_leader" is saved as placeholder "refresh_successor"
    Given node "{{refresh_successor}}" holds back its application of the next committed "refreshed license decision"
    When these Plexus commands are executed on the leader node
      """
      REFRESH LICENSE;
      """
    Then the committed license decision is newer than placeholder "before_refresh"
    And the committed license decision is saved as placeholder "predecessor_decision"
    And node "{{refresh_successor}}" holds back its application of the committed "refreshed license decision"
    And the licensing requests so far are counted as placeholder "asked_before_move"
    When leadership is transferred from node "{{refresh_leader}}" to node "{{refresh_successor}}"
    And this Plexus command request begins executing in the background on the leader node
      """
      REFRESH LICENSE;
      """
    Then the background command request has not completed within "2s"
    When leadership is transferred from node "{{refresh_successor}}" to node "{{refresh_leader}}"
    Then the background command request is refused because leadership moved
    When node "{{refresh_successor}}" applies the entries it held back
    Then the licensing service received no refresh since placeholder "asked_before_move"
    When these Plexus commands are executed on the leader node
      """
      REFRESH LICENSE;
      """
    Then the committed license decision is newer than placeholder "predecessor_decision"
    And every license refresh since placeholder "asked_before_move" was asked from placeholder "predecessor_decision" or a newer decision

  Scenario: An automatic refresh of a new leader that has not applied its predecessor's decision asks from no older one
    Given an HTTPS licensing test service is available
    And the licensing notification stream is "blocked"
    And a 3 node nervix cluster is started
    When a persistent license is activated through the running quorum
    Then the committed license decision is saved as placeholder "before_automatic"
    And the current leader node is saved as placeholder "refresh_leader"
    And a node other than placeholder "refresh_leader" is saved as placeholder "refresh_successor"
    Given node "{{refresh_successor}}" holds back its application of the next committed "refreshed license decision"
    # The leader refreshes the due decision. Its successor still sees the due one.
    When both licensing clocks pass the refresh deadline
    Then the committed license decision is newer than placeholder "before_automatic"
    And the committed license decision is saved as placeholder "predecessor_decision"
    And node "{{refresh_successor}}" holds back its application of the committed "refreshed license decision"
    And the licensing requests so far are counted as placeholder "asked_before_move"
    When leadership is transferred from node "{{refresh_leader}}" to node "{{refresh_successor}}"
    # A leader that did not wait for what its predecessor decided would ask at once.
    And physical time passes for "2s"
    And node "{{refresh_successor}}" applies the entries it held back
    # An operator's refresh takes its turn after the new leader's own attempt ended.
    And these Plexus commands are executed on the leader node
      """
      REFRESH LICENSE;
      """
    Then the committed license decision is newer than placeholder "predecessor_decision"
    And every license refresh since placeholder "asked_before_move" was asked from placeholder "predecessor_decision" or a newer decision
    And node "{{refresh_successor}}" observability metric "nervix_licensing_requests_total" with labels eventually equals 0
      """
      operation="activation.refresh"
      outcome="rejected_by_cluster"
      """

  Scenario Outline: An automatic refresh its leader cannot write counts no rejection and completes later on <cluster_size> nodes
    Given an HTTPS licensing test service is available
    And a <cluster_size> node nervix cluster is started
    # The leader asks again after this pause, well inside the observation window.
    When these Plexus commands are executed on the leader node
      """
      ALTER CLUSTER SET LICENSING_RETRY_BACKOFF_MAX = 2s, LICENSING_REQUEST_TIMEOUT = 5s;
      """
    And a persistent license is activated through the running quorum
    Then the committed license decision is saved as placeholder "before_automatic"
    And the current leader node is saved as placeholder "refresh_leader"
    Given node "{{refresh_leader}}" refuses its next "refreshed license decision" proposal because it cannot confirm its lease
    When both licensing clocks pass the refresh deadline
    Then node "{{refresh_leader}}" refused its "refreshed license decision" proposal because it could not confirm its lease
    And the committed license decision is newer than placeholder "before_automatic"
    And node "{{refresh_leader}}" observability metric "nervix_licensing_requests_total" with labels eventually equals 0
      """
      operation="activation.refresh"
      outcome="rejected_by_cluster"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A lapsed license freezes while existing domains and base features stay available on <cluster_size> nodes
    Given an HTTPS licensing test service has bounded offline allowance
    And a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      CREATE UNPACED DOMAIN {{domain}};
      ACTIVATE LICENSE PERSISTENT WITH KEY 'NVXK-TESTABCD-fixture-secret';
      START;
      """
    Then the committed license decision is saved as placeholder "before_outage"
    When the licensing service becomes unreachable
    And the cluster licensing clock passes the "overdue" deadline
    Then node "node-1" eventually describes this license without a selected domain
      """
      policy: licensed_overdue
      processing: running
      """
    And a licensing Warning notice saying "Licensing refresh is overdue" is observed
    When the cluster licensing clock passes the "valid_until" deadline
    Then node "node-1" eventually describes this license without a selected domain
      """
      policy: lapsed
      processing: running
      """
    And node "node-1" eventually reports status containing "{{domain}} status=Running"
    And a licensing Warning notice saying "the license is frozen" is observed
    And the signed license deadlines match placeholder "before_outage"
    When the cluster is restarted
    Then node "node-1" eventually describes this license without a selected domain
      """
      policy: lapsed
      """
    And node "node-1" eventually reports status containing "{{domain}} status=Running"
    And the current leader node is saved as placeholder "licensing_leader"
    When these Plexus commands are executed through the client on node "{{licensing_leader}}"
      """
      STOP;
      START;
      """
    When the CLI backs up "domain {{domain}}" from node "{{licensing_leader}}" into "licensed.nvxb" reporting JSON
    Then the CLI backup succeeded with a JSON report naming domain "{{domain}}"
    When these Plexus commands are executed through the client on node "{{licensing_leader}}"
      """
      CREATE UNPACED DOMAIN {{domain}}_during_lapse;
      """
    Then node "node-1" eventually reports status containing "{{domain}}_during_lapse status=Stopped"
    When node "<joining_node>" attempts to join
    Then node "<joining_node>" joined the cluster
    And node "node-1" eventually reports raft voters "<voters_after>"
    When the licensing service becomes reachable
    And the licensing service clock catches up with the cluster
    And these Plexus commands are executed through the client on node "{{licensing_leader}}"
      """
      REFRESH LICENSE;
      """
    Then node "node-1" eventually describes this license without a selected domain
      """
      policy: licensed_fresh
      """
    And node "node-1" eventually reports raft voters "<voters_after>"

    Examples:
      | cluster_size | joining_node | voters_after                |
      | 1            | node-2       | node-1,node-2               |
      | 3            | node-4       | node-1,node-2,node-3,node-4 |

  Scenario Outline: A service refusal is reported without renewing the decision on <cluster_size> nodes
    Given an HTTPS licensing test service is available
    And a <cluster_size> node nervix cluster is started
    When these Plexus commands are executed on the leader node
      """
      ACTIVATE LICENSE PERSISTENT WITH KEY 'NVXK-TESTABCD-fixture-secret';
      """
    Then the committed license decision is saved as placeholder "before_refusal"
    When the licensing service refuses with "license_key_revoked"
    And these Plexus commands fail with "license_key_revoked"
      """
      REFRESH LICENSE;
      """
    Then node "<observer>" reports the licensing service refusal "license_key_revoked"
    And the committed license decision matches placeholder "before_refusal"
    And the licensing request outcome "refused_by_service" was reported

    Examples:
      | cluster_size | observer |
      | 1            | node-1   |
      | 3            | node-3   |
