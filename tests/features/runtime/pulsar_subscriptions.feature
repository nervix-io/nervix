Feature: Pulsar subscriptions belong to their declared owner
  @pulsar_subscription_replacement
  @pulsar_source_retirement @deloxide_stress
  Scenario Outline: Replacing a Pulsar input removes the owned subscription the replacement leaves behind
    Given Pulsar is running
    And a <cluster_size> node nervix cluster is started
    And Pulsar subscription "preceding_{{test_id}}" of topic "preceding_{{test_id}}" is provisioned
    And Pulsar subscription "<replacement_subscription>" of topic "<replacement_topic>" is provisioned
    And a Pulsar domain graph reads through "{{pulsar_addr}}"
    And Pulsar ingestor "events" reads subscription "preceding_{{test_id}}" of topic "preceding_{{test_id}}" declared "OWNED BY INGESTOR START AT EARLIEST TYPE SHARED"
    Then within "30s" Pulsar subscription "preceding_{{test_id}}" of topic "preceding_{{test_id}}" has 1 consumer
    When these Plexus statements are executed
      """
      ALTER PULSAR TOPIC INGESTOR events
        SET FROM broker TOPIC '<replacement_topic>' SUBSCRIPTION '<replacement_subscription>' OWNED BY INGESTOR START AT EARLIEST TYPE SHARED
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 2s ON QUIESCE SUSPEND;
      """
    Then within "30s" Pulsar subscription "<replacement_subscription>" of topic "<replacement_topic>" has 1 consumer
    And within "60s" Pulsar topic "preceding_{{test_id}}" has no durable subscription "preceding_{{test_id}}"

    Examples:
      | cluster_size | replacement_subscription | replacement_topic       |
      | 1            | replacement_{{test_id}}  | preceding_{{test_id}}   |
      | 3            | replacement_{{test_id}}  | preceding_{{test_id}}   |
      | 1            | preceding_{{test_id}}    | replacement_{{test_id}} |
      | 3            | preceding_{{test_id}}    | replacement_{{test_id}} |

  @pulsar_subscription_replacement
  @pulsar_source_retirement @deloxide_stress
  Scenario Outline: A Pulsar replacement reading the same subscription keeps its backlog and declared ownership
    Given Pulsar is running
    And a <cluster_size> node nervix cluster is started
    And Pulsar subscription "retained_{{test_id}}" of topic "retained_{{test_id}}" is provisioned
    And a Pulsar domain graph reads through "{{pulsar_addr}}"
    And Pulsar ingestor "events" reads subscription "retained_{{test_id}}" of topic "retained_{{test_id}}" declared "OWNED BY INGESTOR START AT EARLIEST TYPE SHARED"
    Then within "30s" Pulsar subscription "retained_{{test_id}}" of topic "retained_{{test_id}}" has 1 consumer
    When these Plexus statements are executed
      """
      STOP;
      """
    Then within "60s" Pulsar subscription "retained_{{test_id}}" of topic "retained_{{test_id}}" has no consumers
    When Pulsar message is published to topic "retained_{{test_id}}"
      """
      {"user_id":44}
      """
    Then within "30s" Pulsar subscription "retained_{{test_id}}" of topic "retained_{{test_id}}" holds 1 unacknowledged message
    When these Plexus statements are executed
      """
      CREATE WIRE JSON CODEC equivalent_codec FROM WIRE SCHEMA item_wire TO SCHEMA item;
      ALTER PULSAR TOPIC INGESTOR events SET DECODE USING equivalent_codec;
      """
    Then within "30s" Pulsar subscription "retained_{{test_id}}" of topic "retained_{{test_id}}" holds 1 unacknowledged message
    When these Plexus statements are executed
      """
      ALTER PULSAR TOPIC INGESTOR events REPLACE ROUTE TO output
        INHERIT ALL UNPARAMETRIZED FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
      """
    Then within "30s" Pulsar subscription "retained_{{test_id}}" of topic "retained_{{test_id}}" holds 1 unacknowledged message
    When these Plexus statements are executed
      """
      CREATE PULSAR CLIENT equivalent CONFIG { 'addr' = '{{pulsar_addr}}', 'namespace' = 'public/default', 'max_message_size' = 1048576 };
      ALTER PULSAR TOPIC INGESTOR events
        SET FROM equivalent TOPIC 'persistent://public/default/retained_{{test_id}}' SUBSCRIPTION 'retained_{{test_id}}' <ownership> TYPE SHARED INSTANCES <instances>
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 2s ON QUIESCE SUSPEND;
      """
    Then within "30s" Pulsar subscription "retained_{{test_id}}" of topic "retained_{{test_id}}" holds 1 unacknowledged message
    When these Plexus statements are executed
      """
      CREATE SUBSCRIPTION observed TO output;
      START;
      """
    Then within "30s" Pulsar subscription "retained_{{test_id}}" of topic "retained_{{test_id}}" has <instances> consumers
    And the relay subscription receives a payload
      """
      "user_id":44
      """
    When Pulsar message is published to topic "retained_{{test_id}}"
      """
      {"user_id":45}
      """
    Then the relay subscription receives a payload
      """
      "user_id":45
      """

    Examples:
      | cluster_size | ownership                           | instances |
      | 1            | OWNED BY INGESTOR START AT EARLIEST | 2         |
      | 3            | OWNED BY INGESTOR START AT EARLIEST | 2         |
      | 1            | PROVISIONED                         | 1         |
      | 3            | PROVISIONED                         | 1         |

  @pulsar_subscription_ownership
  Scenario Outline: Pulsar ingestors with the same name in different domains read their own subscriptions under domain-qualified consumer names
    Given Pulsar is running
    And a <cluster_size> node nervix cluster is started
    And the active domain is saved as placeholder "first_domain"
    And a Pulsar domain graph reads through "{{pulsar_addr}}"
    And Pulsar ingestor "events" reads subscription "first_{{test_id}}" of topic "shared_{{test_id}}" declared "OWNED BY INGESTOR START AT EARLIEST TYPE SHARED"
    And the active domain is "second_{{test_id}}"
    And a Pulsar domain graph reads through "{{pulsar_addr}}"
    And Pulsar ingestor "events" reads subscription "second_{{test_id}}" of topic "shared_{{test_id}}" declared "OWNED BY INGESTOR START AT EARLIEST TYPE SHARED"
    Then within "30s" Pulsar subscription "first_{{test_id}}" of topic "shared_{{test_id}}" is consumed by "{{first_domain}}~events-0"
    And within "30s" Pulsar subscription "second_{{test_id}}" of topic "shared_{{test_id}}" is consumed by "second_{{test_id}}~events-0"
    And Pulsar ingestors in domains "{{first_domain}}" and "second_{{test_id}}" both deliver what topic "shared_{{test_id}}" carries

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @pulsar_subscription_ownership
  @pulsar_source_retirement @deloxide_stress
  Scenario Outline: Dropping a Pulsar ingestor removes the subscription it owns
    Given Pulsar is running
    And a <cluster_size> node nervix cluster is started
    And a Pulsar domain graph reads through "{{pulsar_addr}}"
    And Pulsar ingestor "events" reads subscription "owned_{{test_id}}" of topic "owned_{{test_id}}" declared "OWNED BY INGESTOR START AT EARLIEST TYPE SHARED"
    Then within "30s" Pulsar subscription "owned_{{test_id}}" of topic "owned_{{test_id}}" has 1 consumer
    And within "30s" DESCRIBE INGESTOR "events" on the leader node contains
      """
      options: SUBSCRIPTION 'owned_{{test_id}}' OWNED BY INGESTOR START AT EARLIEST TYPE SHARED INSTANCES 1
      """
    When these Plexus statements are executed
      """
      <before_drop>
      """
    Then Pulsar topic "owned_{{test_id}}" holds durable subscription "owned_{{test_id}}"
    When these Plexus statements are executed
      """
      DROP INGESTOR events;
      """
    Then within "60s" Pulsar topic "owned_{{test_id}}" has no durable subscription "owned_{{test_id}}"
    When Pulsar message is published to topic "owned_{{test_id}}"
      """
      {"user_id":42}
      """
    Then Pulsar topic "owned_{{test_id}}" has no durable subscription "owned_{{test_id}}"

    Examples:
      | cluster_size | before_drop      |
      | 1            | DESCRIBE DOMAIN; |
      | 3            | DESCRIBE DOMAIN; |
      | 1            | STOP;            |
      | 3            | STOP;            |

  # Every ingestor reads through a scenario-owned stallable endpoint in front of the shared broker and
  # owns its subscription. Pausing the endpoint makes that broker silent to the node that runs the
  # ingestors: it can neither close their consumers nor remove their subscriptions, so each removal
  # waits out its whole budget. The transaction moves every ingestor to the broker's own address, and
  # it also creates a junction that no relay of the domain feeds, so every node rebuilds the whole
  # domain. The cluster waits only so long for the other nodes to apply a change, and then it resumes
  # the domain, even on a node that still runs its previous execution. Removing the subscriptions one
  # after another would outlast that wait. They are removed at once, so the change applies within one
  # removal's time, everywhere, and the domain's other source delivers right after it.
  @pulsar_subscription_replacement
  Scenario Outline: A rebuild that moves ingestors away from a silent broker waits for one removal, not for all of them
    Given Pulsar is running
    And a stallable Pulsar endpoint is configured
    And a <cluster_size> node nervix cluster is started
    And the node that runs the Pulsar ingestors is saved as placeholder "runner"
    When these Plexus statements are executed
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA item (user_id I64);
      CREATE WIRE JSON SCHEMA item_wire MODE STRICT (user_id integer);
      CREATE WIRE JSON CODEC item_codec FROM WIRE SCHEMA item_wire TO SCHEMA item;
      CREATE RELAY output SCHEMA item UNPARAMETRIZED;
      CREATE PULSAR CLIENT broker CONFIG { 'addr' = '{{pulsar_stallable_addr}}', 'max_message_size' = 1048576 };
      CREATE PULSAR CLIENT direct CONFIG { 'addr' = '{{pulsar_addr}}', 'max_message_size' = 1048576 };
      CREATE PLACEMENT runner_only DOMAIN WIDE REQUIRE NODES WHERE node.name = '{{runner}}';
      START;
      """
    And Pulsar ingestor "moved_1" reads subscription "moved_1_{{test_id}}" of topic "moved_1_{{test_id}}" declared "OWNED BY INGESTOR START AT EARLIEST TYPE SHARED"
    And Pulsar ingestor "moved_2" reads subscription "moved_2_{{test_id}}" of topic "moved_2_{{test_id}}" declared "OWNED BY INGESTOR START AT EARLIEST TYPE SHARED"
    And Pulsar ingestor "moved_3" reads subscription "moved_3_{{test_id}}" of topic "moved_3_{{test_id}}" declared "OWNED BY INGESTOR START AT EARLIEST TYPE SHARED"
    And Pulsar ingestor "moved_4" reads subscription "moved_4_{{test_id}}" of topic "moved_4_{{test_id}}" declared "OWNED BY INGESTOR START AT EARLIEST TYPE SHARED"
    And Pulsar ingestor "moved_5" reads subscription "moved_5_{{test_id}}" of topic "moved_5_{{test_id}}" declared "OWNED BY INGESTOR START AT EARLIEST TYPE SHARED"
    And Pulsar ingestor "moved_6" reads subscription "moved_6_{{test_id}}" of topic "moved_6_{{test_id}}" declared "OWNED BY INGESTOR START AT EARLIEST TYPE SHARED"
    Then within "30s" Pulsar subscription "moved_6_{{test_id}}" of topic "moved_6_{{test_id}}" has 1 consumer
    When these Plexus statements are executed
      """
      CREATE VHOST edge moved-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/items';
      CREATE HTTP ENDPOINT INGESTOR posted FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING item_codec
        TO output INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION moved_output TO output;
      """
    And http payload is accepted within "30s" by node "node-1" with host "moved-{{test_id}}.example.com" path "/items"
      """
      {"user_id":201}
      """
    Then the relay subscription receives a payload
      """
      "user_id":201
      """
    When the stallable endpoint "pulsar" is paused
    And these Plexus statements begin executing in the background
      """
      BEGIN;
      ALTER PULSAR TOPIC INGESTOR moved_1
        SET FROM direct TOPIC 'replaced_1_{{test_id}}' SUBSCRIPTION 'replaced_1_{{test_id}}' OWNED BY INGESTOR START AT EARLIEST TYPE SHARED
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 2s ON QUIESCE SUSPEND;
      ALTER PULSAR TOPIC INGESTOR moved_2
        SET FROM direct TOPIC 'replaced_2_{{test_id}}' SUBSCRIPTION 'replaced_2_{{test_id}}' OWNED BY INGESTOR START AT EARLIEST TYPE SHARED
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 2s ON QUIESCE SUSPEND;
      ALTER PULSAR TOPIC INGESTOR moved_3
        SET FROM direct TOPIC 'replaced_3_{{test_id}}' SUBSCRIPTION 'replaced_3_{{test_id}}' OWNED BY INGESTOR START AT EARLIEST TYPE SHARED
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 2s ON QUIESCE SUSPEND;
      ALTER PULSAR TOPIC INGESTOR moved_4
        SET FROM direct TOPIC 'replaced_4_{{test_id}}' SUBSCRIPTION 'replaced_4_{{test_id}}' OWNED BY INGESTOR START AT EARLIEST TYPE SHARED
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 2s ON QUIESCE SUSPEND;
      ALTER PULSAR TOPIC INGESTOR moved_5
        SET FROM direct TOPIC 'replaced_5_{{test_id}}' SUBSCRIPTION 'replaced_5_{{test_id}}' OWNED BY INGESTOR START AT EARLIEST TYPE SHARED
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 2s ON QUIESCE SUSPEND;
      ALTER PULSAR TOPIC INGESTOR moved_6
        SET FROM direct TOPIC 'replaced_6_{{test_id}}' SUBSCRIPTION 'replaced_6_{{test_id}}' OWNED BY INGESTOR START AT EARLIEST TYPE SHARED
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 2s ON QUIESCE SUSPEND;
      CREATE RELAY spare SCHEMA item UNPARAMETRIZED;
      CREATE RELAY spare_copy SCHEMA item UNPARAMETRIZED;
      CREATE JUNCTION copier FROM spare UNPARAMETRIZED
        TO spare_copy SET user_id = input.user_id
        FLUSH IMMEDIATE;
      COMMIT;
      """
    And http payload is accepted within "30s" by node "node-1" with host "moved-{{test_id}}.example.com" path "/items"
      """
      {"user_id":202}
      """
    # Removing the subscriptions one after another takes more than a minute. On one node nothing else
    # waits for it, and on three the leader stops waiting after 40 seconds and fails the change.
    Then within "60s" the background Plexus execution reaches a successful outcome
    When http payload is accepted within "30s" by node "node-1" with host "moved-{{test_id}}.example.com" path "/items"
      """
      {"user_id":203}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "user_id":202
      "user_id":203
      """
    # Every subscription the paused broker could not remove is reported, as one that fails to be
    # removed alone is, and the replacements read from the broker's own address.
    And within "30s" the active session observes a server error containing each line
      """
      failed to remove PULSAR subscription 'moved_1_{{test_id}}' of topic 'persistent://public/default/moved_1_{{test_id}}'
      failed to remove PULSAR subscription 'moved_2_{{test_id}}' of topic 'persistent://public/default/moved_2_{{test_id}}'
      failed to remove PULSAR subscription 'moved_3_{{test_id}}' of topic 'persistent://public/default/moved_3_{{test_id}}'
      failed to remove PULSAR subscription 'moved_4_{{test_id}}' of topic 'persistent://public/default/moved_4_{{test_id}}'
      failed to remove PULSAR subscription 'moved_5_{{test_id}}' of topic 'persistent://public/default/moved_5_{{test_id}}'
      failed to remove PULSAR subscription 'moved_6_{{test_id}}' of topic 'persistent://public/default/moved_6_{{test_id}}'
      """
    And within "60s" Pulsar subscription "replaced_1_{{test_id}}" of topic "replaced_1_{{test_id}}" has 1 consumer
    And within "60s" Pulsar subscription "replaced_6_{{test_id}}" of topic "replaced_6_{{test_id}}" has 1 consumer

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # Two ingestors own one subscription, so the node that retires them runs a removal for each. The
  # broker refuses an unsubscribe while another consumer is connected to the subscription, so the
  # removals of one subscription take turns: neither refuses the other, and the subscription goes
  # with neither reported. The junction the transaction creates makes the change a rebuild.
  @pulsar_subscription_replacement
  Scenario Outline: A rebuild that retires two ingestors owning one subscription removes it and reports no failure
    Given Pulsar is running
    And a <cluster_size> node nervix cluster is started
    And the node that runs the Pulsar ingestors is saved as placeholder "runner"
    When these Plexus statements are executed
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA item (user_id I64);
      CREATE WIRE JSON SCHEMA item_wire MODE STRICT (user_id integer);
      CREATE WIRE JSON CODEC item_codec FROM WIRE SCHEMA item_wire TO SCHEMA item;
      CREATE RELAY output SCHEMA item UNPARAMETRIZED;
      CREATE PULSAR CLIENT broker CONFIG { 'addr' = '{{pulsar_addr}}', 'max_message_size' = 1048576 };
      CREATE PLACEMENT runner_only DOMAIN WIDE REQUIRE NODES WHERE node.name = '{{runner}}';
      START;
      CREATE SUBSCRIPTION shared_output TO output;
      """
    And Pulsar ingestor "first" reads subscription "shared_{{test_id}}" of topic "shared_{{test_id}}" declared "OWNED BY INGESTOR START AT EARLIEST TYPE SHARED"
    And Pulsar ingestor "second" reads subscription "shared_{{test_id}}" of topic "shared_{{test_id}}" declared "OWNED BY INGESTOR START AT EARLIEST TYPE SHARED"
    Then within "30s" Pulsar subscription "shared_{{test_id}}" of topic "shared_{{test_id}}" has 2 consumers
    When these Plexus statements are executed
      """
      BEGIN;
      ALTER PULSAR TOPIC INGESTOR first
        SET FROM broker TOPIC 'moved_first_{{test_id}}' SUBSCRIPTION 'moved_first_{{test_id}}' OWNED BY INGESTOR START AT EARLIEST TYPE SHARED
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 2s ON QUIESCE SUSPEND;
      ALTER PULSAR TOPIC INGESTOR second
        SET FROM broker TOPIC 'moved_second_{{test_id}}' SUBSCRIPTION 'moved_second_{{test_id}}' OWNED BY INGESTOR START AT EARLIEST TYPE SHARED
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 2s ON QUIESCE SUSPEND;
      CREATE RELAY spare SCHEMA item UNPARAMETRIZED;
      CREATE RELAY spare_copy SCHEMA item UNPARAMETRIZED;
      CREATE JUNCTION copier FROM spare UNPARAMETRIZED
        TO spare_copy SET user_id = input.user_id
        FLUSH IMMEDIATE;
      COMMIT;
      """
    Then within "60s" Pulsar topic "shared_{{test_id}}" has no durable subscription "shared_{{test_id}}"
    And the active session observes no server error containing "failed to remove PULSAR subscription" within "2s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @pulsar_subscription_ownership
  Scenario Outline: A provisioned Pulsar subscription outlives its dropped ingestor and keeps what arrives meanwhile
    Given Pulsar is running
    And a <cluster_size> node nervix cluster is started
    And Pulsar subscription "provisioned_{{test_id}}" of topic "provisioned_{{test_id}}" is provisioned
    And a Pulsar domain graph reads through "{{pulsar_addr}}"
    And Pulsar ingestor "events" reads subscription "provisioned_{{test_id}}" of topic "provisioned_{{test_id}}" declared "PROVISIONED TYPE SHARED"
    Then within "30s" Pulsar subscription "provisioned_{{test_id}}" of topic "provisioned_{{test_id}}" has 1 consumer
    And within "30s" DESCRIBE INGESTOR "events" on the leader node contains
      """
      options: SUBSCRIPTION 'provisioned_{{test_id}}' PROVISIONED TYPE SHARED INSTANCES 1
      """
    When these Plexus statements are executed
      """
      DROP INGESTOR events;
      """
    Then within "60s" Pulsar subscription "provisioned_{{test_id}}" of topic "provisioned_{{test_id}}" has no consumers
    When Pulsar message is published to topic "provisioned_{{test_id}}"
      """
      {"user_id":42}
      """
    Then within "60s" Pulsar subscription "provisioned_{{test_id}}" of topic "provisioned_{{test_id}}" holds 1 unacknowledged message
    When these Plexus statements are executed
      """
      CREATE SUBSCRIPTION observed TO output;
      """
    And Pulsar ingestor "events" reads subscription "provisioned_{{test_id}}" of topic "provisioned_{{test_id}}" declared "PROVISIONED TYPE SHARED"
    Then the relay subscription receives a payload
      """
      "user_id":42
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @pulsar_subscription_ownership
  Scenario Outline: A Pulsar ingestor reports its provisioned subscription missing until an operator provisions it
    Given Pulsar is running
    And a <cluster_size> node nervix cluster is started
    And a Pulsar domain graph reads through "{{pulsar_addr}}"
    When these Plexus statements are executed
      """
      CREATE SUBSCRIPTION observed TO output;
      """
    And Pulsar ingestor "events" reads subscription "missing_{{test_id}}" of topic "missing_{{test_id}}" declared "PROVISIONED TYPE SHARED"
    Then within "30s" DESCRIBE INGESTOR "events" on the leader node contains
      """
      misconfigured: PULSAR subscription 'missing_{{test_id}}' of topic 'persistent://public/default/missing_{{test_id}}' does not exist
      """
    And Pulsar topic "missing_{{test_id}}" has no durable subscription "missing_{{test_id}}"
    When Pulsar subscription "missing_{{test_id}}" of topic "missing_{{test_id}}" is provisioned
    And Pulsar message is published to topic "missing_{{test_id}}"
      """
      {"user_id":43}
      """
    Then the relay subscription receives a payload
      """
      "user_id":43
      """
    And within "30s" DESCRIBE INGESTOR "events" on the leader node contains
      """
      misconfigured: -
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # The ingestor reads through a scenario-owned stallable endpoint in front of the shared broker.
  # Stopping the domain first closes its consumers while the endpoint still forwards, so pausing
  # the endpoint leaves only the removal that dropping the ingestor starts unable to reach it. The
  # drop completes only once the removal has ended, so it runs on the session the stop opened, which
  # is attached while the removal reports its failure.
  @pulsar_subscription_ownership
  Scenario Outline: Dropping a Pulsar ingestor whose broker cannot be reached reports the subscription it could not remove
    Given Pulsar is running
    And a stallable Pulsar endpoint is configured
    And a <cluster_size> node nervix cluster is started
    And a Pulsar domain graph reads through "{{pulsar_stallable_addr}}"
    And Pulsar ingestor "events" reads subscription "unreachable_{{test_id}}" of topic "unreachable_{{test_id}}" declared "OWNED BY INGESTOR START AT EARLIEST TYPE SHARED"
    Then within "30s" Pulsar subscription "unreachable_{{test_id}}" of topic "unreachable_{{test_id}}" has 1 consumer
    When these Plexus statements are executed
      """
      STOP;
      """
    Then within "60s" Pulsar subscription "unreachable_{{test_id}}" of topic "unreachable_{{test_id}}" has no consumers
    When the stallable endpoint "pulsar" is paused
    And these Plexus statements are executed on the active session
      """
      DROP INGESTOR events;
      """
    Then within "60s" the active session observes a server error containing
      """
      failed to remove PULSAR subscription 'unreachable_{{test_id}}' of topic 'persistent://public/default/unreachable_{{test_id}}'
      """
    And the last server error contains
      """
      failed to retire the source of ingestor 'events' in domain '{{domain}}'
      """
    And Pulsar topic "unreachable_{{test_id}}" holds durable subscription "unreachable_{{test_id}}"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
