Feature: What a session is told about leadership
  A session is told which node leads when it opens, and again as soon as its node observes a
  change: a new leader, or the endpoints of the leader. A console session is served only by the
  leader: its node keeps it open through an election, telling it at most that no leader is known,
  and ends it with a redirect naming the new leader as soon as it observes which node won.

  Scenario: Sessions are told of a new leader as soon as their node observes it on a cluster of 3
    Given a 3 node nervix cluster is started
    Then the current leader node is saved as placeholder "old_leader"
    And a node other than placeholder "old_leader" is saved as placeholder "new_leader"
    And a node other than placeholders "old_leader" and "new_leader" is saved as placeholder "bystander"
    When session "watcher" is opened on node "{{bystander}}" to watch leadership
    Then within "30s" session "watcher" is told that node "{{old_leader}}" leads, with its endpoints
    When console session "console" is opened on node "{{old_leader}}" to watch leadership
    Then within "30s" console session "console" is told that its own node leads
    When leadership is transferred from node "{{old_leader}}" to node "{{new_leader}}" while the watchers listen
    Then within "10s" session "watcher" is told that node "{{new_leader}}" leads, with its endpoints
    And within "10s" console session "console" is redirected straight to node "{{new_leader}}"

  Scenario: A session is told once that its own node leads on a cluster of 1
    Given a 1 node nervix cluster is started
    When session "watcher" is opened on node "node-1" to watch leadership
    Then within "30s" session "watcher" is told that its own node leads
    And session "watcher" is told nothing more about leadership for "3s"

  Scenario Outline: A native command resumes when the same leader can write again on a cluster of <cluster_size>
    Given a <cluster_size> node nervix cluster is started
    Then the current leader node is saved as placeholder "leader"
    Given the leader refuses the admission of execution reference "retry" as a leader whose lease lapsed
    When the native client with retry backoff "60s" sends "CREATE UNPACED DOMAIN {{domain}};" to node "{{leader}}" under reference "retry"
    Then the leader refused the admission of execution reference "retry" as a leader whose lease lapsed
    And the native client completes the command within "20s" of sending it

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario: A native command resumes when leadership changes during execution
    Given a 3 node nervix cluster is started
    Then the current leader node is saved as placeholder "admitted_leader"
    And a node other than placeholder "admitted_leader" is saved as placeholder "successor"
    Given leadership moves from node "{{admitted_leader}}" to node "{{successor}}" under its next durably admitted command
    When the native client with retry backoff "60s" sends "CREATE UNPACED DOMAIN {{domain}};" to node "{{admitted_leader}}" under reference "retry"
    Then the leadership move under the durably admitted command completed
    And the native client completes the command within "20s" of sending it
