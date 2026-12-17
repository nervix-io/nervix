Feature: Rounds of a wait for a committed change

  START and a committed transaction answer once every live node runs the change they committed. They
  wait in rounds. Each round's barriers wait for the live nodes until the round's budget runs out:
  the node-unavailability timeout followed by the readiness propagation bound. A round that ran out
  with a node still short of the change is followed at once by the next round, which waits again,
  so a node that catches up while the leader is between two rounds is seen by the next one.

  # node-3 is held back: its progress reports and its answers to revision queries are paused, so the
  # leader's barriers cannot learn that it applied the change and run out of budget. A one-second
  # readiness propagation bound keeps each round short. The leader pauses between its first two
  # rounds; the scenario releases node-3 there and then lets the next round begin. On one node no
  # round can end short of the change: the leader's own application, which the command runs itself,
  # makes the revision ready before the round's barriers wait, so these scenarios need a second node
  # to hold back.
  @command_completion @slots_2
  Scenario: START completes as soon as a node held past a round's budget is released
    Given the production sticky scheduler is configured
    And node-1 starts with runtime-readiness-propagation-bound = 1s
    And a 3 node nervix cluster is started
    And node "node-1" eventually reports leader "node-1"
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA round_event ( id I64 );
      CREATE RELAY round_events SCHEMA round_event UNPARAMETRIZED;
      """
    And client "owner" is connected to node "node-1"
    And the next wait for a committed change on node "node-1" pauses between two rounds
    And application progress reports from node "node-3" pause before sending
    And application revision responses from node "node-3" pause before responding
    When client "owner" begins executing these Plexus commands in the background
      """
      START;
      """
    Then within "120s" node "node-1" reaches the pause between two rounds
    When application progress reports from node "node-3" are released
    And application revision responses from node "node-3" are released
    And the pause between two rounds on node "node-1" is released
    Then within "10s" the background Plexus execution succeeds after the release
    And node "node-1" eventually observes a stable leader

  # Every command's answer waits until its outcome is visible on every live node, so node-3 is held
  # back only once the transaction is open with its statement queued: the commit alone waits for
  # it. The domain is stopped, so the model step pauses nothing: it waits for the change's runtime
  # revision to become ready and applies it again in rounds. A catalog step is visible once
  # committed, and its commit waits in rounds for the outcome the transaction finished with.
  @command_completion @slots_2
  Scenario Outline: A commit with <step> completes as soon as a node held past a round's budget is released
    Given the production sticky scheduler is configured
    And node-1 starts with runtime-readiness-propagation-bound = 1s
    And a 3 node nervix cluster is started
    And node "node-1" eventually reports leader "node-1"
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA round_event ( id I64 );
      """
    And client "owner" is connected to node "node-1"
    When client "owner" executes these Plexus commands
      """
      BEGIN;
      <statement>
      """
    Given the next wait for a committed change on node "node-1" pauses between two rounds
    And application progress reports from node "node-3" pause before sending
    And application revision responses from node "node-3" pause before responding
    When client "owner" begins executing these Plexus commands in the background
      """
      COMMIT;
      """
    Then within "120s" node "node-1" reaches the pause between two rounds
    When application progress reports from node "node-3" are released
    And application revision responses from node "node-3" are released
    And the pause between two rounds on node "node-1" is released
    Then within "10s" the background Plexus execution succeeds after the release
    And node "node-1" eventually observes a stable leader

    Examples:
      | step           | statement                                                         |
      | a model step   | CREATE RELAY held_round_events SCHEMA round_event UNPARAMETRIZED; |
      | a catalog step | CREATE RESOURCE held_round_resource;                              |
