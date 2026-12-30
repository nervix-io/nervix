Feature: A request that failed on the way is sent again when its link returns

  # A request one node sends another fails on the way when the connection under it breaks, and so
  # does a fetch that has brought a part of its answer. The node that sent it sends it again as soon
  # as its connection to that member can carry the request, instead of waiting out a pause that
  # another setting paces, or for something new to happen. Each scenario breaks the link under a
  # request and leaves nothing else that completes the operation within the bound: the other setting
  # is long, or no new event comes in. These requests travel only between nodes, so each scenario
  # runs on three.

  Scenario: A subscription interest check whose link broke is asked again when the link returns
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( id I64 );
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      START;
      """
    Then node "node-3" eventually reports interconnect to "node-2" as "connected"
    When the link to node "node-2" breaks under the next "subscription interest visibility check" sent to it
    And these Plexus commands are executed on node "node-3" while timing them
      """
      CREATE SUBSCRIPTION remote_events TO events;
      """
    Then the link to node "node-2" broke under a "subscription interest visibility check"
    And the last cluster operation completes within "10s"

  # The clock's authority sends its progress: node-2 holds the authority of this domain on three
  # nodes, and the last step proves the link to node-3 broke under that progress. Nothing paces a
  # resend there, so only the resend on the link's return delivers the first tick within the bound.
  Scenario: Clock progress whose link broke is delivered again when the link returns
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the active domain is "authority_domain"
    And the leader node is configured with these Plexus commands
      """
      CREATE PACED DOMAIN {{domain}} WITH PERIOD 1h SKEW 10ms;
      """
    And a clock session is opened on node "node-3"
    When the link to node "node-3" breaks under the next "domain clock progress" sent to it
    And these Plexus commands are executed on the leader node
      """
      START AT '2000-01-01T00:00:00Z' TIME RATE 1.0;
      """
    And the clock session attaches to the clock of domain "{{domain}}"
    Then the clock session is attached at generation 1 to a paced clock with period "1h", skew "10ms", logical origin "2000-01-01T00:00:00Z" and time rate "1"
    And within "10s" the clock session receives 1 increasing ticks for generation 1 with period "1h" and time rate "1"
    And the link to node "node-3" broke under a "domain clock progress"

  # A receiver returns a record's terminal acknowledgement to the node that delivered the record to
  # it. A send that failed on the way used to go again only after a quarter of
  # REMOTE_ACK_ALIVE_INTERVAL, the interval at which a delivery reports its records alive, so the
  # interval is four minutes here: a pause of one minute. node-2 delivers the record to node-3, and
  # the link to node-2 breaks under the acknowledgement node-3 returns, so the source commits within
  # the bound only when the acknowledgement goes again as the link returns. The ingestor's ACK
  # TIMEOUT outlasts the bound, so a slow pipeline never makes it deliver the record again.
  Scenario: A record acknowledgement whose link broke is returned again when the link returns
    Given Kafka is running
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And Kafka topic "relinked_ack_in_{{test_id}}" exists with 1 partitions
    And Kafka topic "relinked_ack_out_{{test_id}}" is observed
    When these Plexus statements are executed on the leader node
      """
      ALTER CLUSTER SET REMOTE_ACK_ALIVE_INTERVAL = 4m;
      """
    Then node "node-1" eventually reports status containing "node=node-1 remote-ack-alive-interval running=4m"
    And node "node-2" eventually reports status containing "node=node-2 remote-ack-alive-interval running=4m"
    And node "node-3" eventually reports status containing "node=node-3 remote-ack-alive-interval running=4m"
    Given the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA relinked_ack_event ( event_id STRING, branch_name STRING, sequence I64 );
      CREATE WIRE JSON SCHEMA relinked_ack_wire MODE STRICT (
        event_id string, branch_name string, sequence integer
      );
      CREATE WIRE JSON CODEC relinked_ack_codec
        FROM WIRE SCHEMA relinked_ack_wire TO SCHEMA relinked_ack_event;
      CREATE SCHEMA relinked_ack_key ( branch_name STRING );
      CREATE PARAMETRIZER relinked_ack_branch SCHEMA relinked_ack_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY relinked_ack_records SCHEMA relinked_ack_event PARAMETRIZED BY relinked_ack_branch;
      CREATE KAFKA CLIENT relinked_ack_kafka CONFIG {
        'bootstrap.servers' = '{{kafka_addr}}'
      };
      CREATE KAFKA TOPIC INGESTOR relinked_ack_ingestor
        FROM relinked_ack_kafka TOPIC 'relinked_ack_in_{{test_id}}'
          OFFSET BY CONSUMER GROUP 'relinked_ack_group_{{test_id}}' START AT EARLIEST
          MODE ACK SEQUENTIAL ACK TIMEOUT 2m RETRY POLICY BACKOFF 100ms MAX 1s
          ON QUIESCE SUSPEND DECODE USING relinked_ack_codec
        TO relinked_ack_records INHERIT ALL
          PARAMETRIZED BY relinked_ack_branch SET branch_name = message.branch_name
          FLUSH IMMEDIATE;
      CREATE KAFKA TOPIC EMITTER relinked_ack_emitter
        FROM relinked_ack_records
        ATTACHED
        TO relinked_ack_kafka TOPIC 'relinked_ack_out_{{test_id}}'
          MODE ACK PARALLEL MAX 2 ACK TIMEOUT 30s
          RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING relinked_ack_codec
        INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    And these Plexus commands are executed on the leader node
      """
      RELOCATE INGESTOR relinked_ack_ingestor ONTO NODE node-1 IGNORE PREFERENCES;
      RELOCATE RELAY relinked_ack_records ONTO NODE node-2 IGNORE PREFERENCES;
      RELOCATE EMITTER relinked_ack_emitter ONTO NODE node-3 IGNORE PREFERENCES;
      SHOW CLUSTER STATUS;
      """
    Then the last command output contains
      """
      - domain={{domain}} kind=ingestor name=relinked_ack_ingestor unit=instance:0 owner=node-1
      """
    And the last command output contains
      """
      - domain={{domain}} kind=relay name=relinked_ack_records owner=node-2
      """
    And the last command output contains
      """
      - domain={{domain}} kind=emitter name=relinked_ack_emitter owner=node-3
      """
    When the link to node "node-2" breaks under the next "record acknowledgement" sent to it
    And Kafka message is published to topic "relinked_ack_in_{{test_id}}"
      """
      {"event_id":"relinked-ack","branch_name":"a","sequence":1}
      """
    Then within "20s" Kafka consumer group "relinked_ack_group_{{test_id}}" next offset for topic "relinked_ack_in_{{test_id}}" partition 0 is "at least 1"
    And the link to node "node-2" broke under a "record acknowledgement"
    And within "30s" the observed broker receives exactly these payloads
      """
      {"event_id":"relinked-ack","branch_name":"a","sequence":1}
      """

  # A node reports its progress to the leader whenever its record advances. Both followers hold
  # their reports until each has applied everything the leader applied, and their revision replies
  # stay held, so the leader learns their progress from those reports alone. The link breaks under
  # node-3's report: only that report, sent again once the link returns, completes the statement
  # within the bound.
  @command_completion
  Scenario: A progress report whose link broke is sent again when the link returns
    Given the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And node "node-1" eventually reports leader "node-1"
    And client "reports" is connected to node "node-1"
    And application progress reports from node "node-2" pause before sending
    And application progress reports from node "node-3" pause before sending
    And application revision responses from node "node-2" pause before responding
    And application revision responses from node "node-3" pause before responding
    When client "reports" begins executing these Plexus commands in the background
      """
      CREATE USER owed_report_admin WITH PASSWORD 'created-password';
      """
    Then within "30s" the application progress report pause on node "node-2" is reached
    And within "30s" the application progress report pause on node "node-3" is reached
    And within "20s" node "node-2" applied the authoritative revision node "node-1" applied
    And within "20s" node "node-3" applied the authoritative revision node "node-1" applied
    When the link to node "node-1" breaks under the next "application progress report" sent to it
    And application progress reports from node "node-3" are released
    Then within "10s" the link to node "node-1" broke under a "application progress report"
    When application progress reports from node "node-2" are released
    Then within "10s" the background Plexus execution succeeds after the release
    When application revision responses from node "node-2" are released
    And application revision responses from node "node-3" are released
    Then node "node-1" eventually observes a stable leader

  # A new replica fetches its copy of what a deduplicator remembers: two keys of 2 MiB each, more
  # than a node accepts ahead of its reader, so a link that breaks once the first part of a copy has
  # arrived ends it on its way. The owner offers a copy once, when it saved something new, and no
  # event comes in once the replica is there, so only the replica's own retry asks again. A replica
  # that gives up still starts another copy when an offer reached it meanwhile, so several copies in
  # a row break. The owner is lost once the replica acknowledges the whole copy: a replica without it
  # would let both events pass again.
  Scenario: A replica's copy whose link broke on the way is fetched again when the link returns
    Given runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    Then the current leader node is saved as placeholder "leader"
    And a node other than placeholder "leader" is saved as placeholder "owner"
    And a node other than placeholders "leader" and "owner" is saved as placeholder "replica"
    # Only the owner takes new units at first, so the deduplicator runs there without a replica.
    When these Plexus commands are executed on node "{{leader}}"
      """
      CORDON NODE {{leader}};
      CORDON NODE {{replica}};
      CREATE SCHEMA event ( seq I64 );
      CREATE SCHEMA seen_event ( seq I64, receipt STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE RELAY accepted SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge relinked-copy-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM ingress MODE ACK MAX 8 ACK TIMEOUT 60s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE DEDUPLICATOR unique_events FROM events
        DEDUPLICATE ON SCHEMA seen_event INHERIT seq SET receipt = rpad('', 2097152, '.')
        MAX TIME 30m UNPARAMETRIZED
        TO accepted INHERIT ALL FLUSH IMMEDIATE;
      CREATE PLACEMENT dedup_with_accepted FROM unique_events TO accepted REQUIRE COLOCATION;
      START;
      CREATE SUBSCRIPTION accepted_first TO accepted;
      """
    And http payload is acknowledged within "60s" by node "{{leader}}" with host "relinked-copy-{{test_id}}.example.com" path "/events"
      """
      {"seq":1}
      """
    And http payload is acknowledged within "60s" by node "{{leader}}" with host "relinked-copy-{{test_id}}.example.com" path "/events"
      """
      {"seq":2}
      """
    Then within "60s" the relay subscription receives payloads
      """
      {"seq":1}
      {"seq":2}
      """
    # Save the owner's copy before the replica is assigned and its first request is cut.
    When these Plexus commands are executed on the leader node
      """
      SYNC DURABLE TO OWNER CANCEL AFTER 60s;
      """
    And the link to node "{{owner}}" breaks under each of the next 5 "state copy" requests sent to it
    # The deduplicator stays on its owner. As it has to run together with a relay, it gets a replica
    # as soon as another node takes new units.
    And these Plexus commands are executed on node "{{leader}}"
      """
      UNCORDON NODE {{replica}};
      """
    Then within "60s" the link to node "{{owner}}" broke under 4 "state copy" requests
    # One more copy breaks before a whole one can arrive, and each waits out a longer pause than the
    # one before it, so the acknowledgement held here is the whole copy's.
    When every replica acknowledgement node "{{replica}}" returns to node "{{owner}}" is held before it is sent
    Then within "60s" the link to node "{{owner}}" broke under 5 "state copy" requests
    And a replica acknowledgement node "{{replica}}" returns to node "{{owner}}" waits before it is sent
    When every replica acknowledgement node "{{replica}}" returns to node "{{owner}}" is released to be sent
    And node "{{owner}}" is stopped
    Then within "90s" node "{{leader}}" eventually reports scheduled "deduplicator" "unique_events" owner equals placeholder "replica"
    When these Plexus commands are executed on node "{{leader}}"
      """
      CREATE SUBSCRIPTION accepted_after_loss TO accepted;
      """
    And http payload is acknowledged within "60s" by node "{{leader}}" with host "relinked-copy-{{test_id}}.example.com" path "/events"
      """
      {"seq":1}
      """
    And http payload is acknowledged within "60s" by node "{{leader}}" with host "relinked-copy-{{test_id}}.example.com" path "/events"
      """
      {"seq":2}
      """
    Then the relay subscription does not receive a payload within "1s"
    When http payload is acknowledged within "60s" by node "{{leader}}" with host "relinked-copy-{{test_id}}.example.com" path "/events"
      """
      {"seq":3}
      """
    Then within "60s" the relay subscription receives payloads
      """
      {"seq":3}
      """

  # When a parametrizer gets more partitions, a key that belongs to another partition from then on
  # brings its state along: at the key's first event, the node with the new partition fetches the
  # state from the node that holds the former one, and the event waits until it is there. The link
  # breaks under that fetch. Nothing else asks for the state, so only the fetch that goes again lets
  # the event through. The deduplicator then still knows that event, and the change ends. Tenant
  # "beta" goes from partition 1 of four to partition 5 of eight.
  Scenario: A moved key's state whose link broke on the way is fetched again when the link returns
    Given runtime replication is configured with replica count 1 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    Then the current leader node is saved as placeholder "leader"
    And a node other than placeholder "leader" is saved as placeholder "holder"
    And a node other than placeholders "leader" and "holder" is saved as placeholder "claimant"
    # Only one node takes new units before the change, and only another one takes the new partitions.
    When these Plexus commands are executed on node "{{leader}}"
      """
      CORDON NODE {{leader}};
      CORDON NODE {{claimant}};
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE SCHEMA seen_event ( seq I64, receipt STRING );
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 30m PARTITIONS 4 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE RELAY accepted SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE VHOST edge relinked-key-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM ingress MODE ACK MAX 8 ACK TIMEOUT 60s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE DEDUPLICATOR unique_events FROM events
        DEDUPLICATE ON SCHEMA seen_event INHERIT seq SET receipt = rpad('', 2097152, '.')
        MAX TIME 30m PARAMETRIZED BY by_tenant
        TO accepted INHERIT ALL FLUSH IMMEDIATE;
      START;
      CREATE SUBSCRIPTION accepted_first TO accepted;
      """
    And http payload is acknowledged within "60s" by node "{{holder}}" with host "relinked-key-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":1}
      """
    And http payload is acknowledged within "60s" by node "{{holder}}" with host "relinked-key-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":2}
      """
    Then within "60s" the relay subscription receives payloads
      """
      key={"tenant":"beta"} payload={"seq":1,"tenant":"beta"}
      key={"tenant":"beta"} payload={"seq":2,"tenant":"beta"}
      """
    When the link to node "{{holder}}" breaks under the next "moved key state" sent to it
    And these Plexus commands are executed on node "{{leader}}"
      """
      UNCORDON NODE {{claimant}};
      CORDON NODE {{holder}};
      ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;
      CREATE SUBSCRIPTION accepted_after_change TO accepted;
      """
    And http payload is acknowledged within "60s" by node "{{holder}}" with host "relinked-key-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":1}
      """
    Then the link to node "{{holder}}" broke under a "moved key state"
    And the relay subscription does not receive a payload within "1s"
    When http payload is acknowledged within "60s" by node "{{holder}}" with host "relinked-key-{{test_id}}.example.com" path "/events"
      """
      {"tenant":"beta","seq":3}
      """
    Then within "60s" the relay subscription receives payloads
      """
      key={"tenant":"beta"} payload={"seq":3,"tenant":"beta"}
      """
    And within "90s" DESCRIBE PARAMETRIZER "by_tenant" on node "{{leader}}" reports no partition transition

  # Three servers and two copies: the owner processes two 2 MiB events, the cordoned leader holds
  # both copies, and the taking-over survivor holds only the older copy (event 1) because its
  # transfer of event 2 paused before the owner stopped. When the owner is lost and the taking-over
  # server fetches the newer copy from the surviving replica, the link breaks after the first chunk.
  # Forced recovery must ask for that copy again within its single recovery budget so the first
  # recovery round confirms and neither event 1 nor event 2 passes a second time.
  Scenario: A takeover's copy whose link broke on the way is fetched again when the link returns
    Given runtime replication is configured with replica count 2 and snapshot interval "100ms"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the active domain is "{{domain}}"
    Then the current leader node is saved as placeholder "leader"
    And a node other than placeholder "leader" is saved as placeholder "owner"
    And a node other than placeholders "leader" and "owner" is saved as placeholder "stale"
    # Start the deduplicator on owner with no replicas yet, then give both leader and stale copies
    # of event 1 before cordoning leader so stale is chosen when owner stops.
    When these Plexus commands are executed on node "{{leader}}"
      """
      CORDON NODE {{leader}};
      CORDON NODE {{stale}};
      CREATE SCHEMA event ( seq I64 );
      CREATE SCHEMA seen_event ( seq I64, receipt STRING );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE RELAY accepted SCHEMA event UNPARAMETRIZED;
      CREATE VHOST edge relinked-takeover-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/events';
      CREATE HTTP ENDPOINT INGESTOR event_ingestor FROM ingress MODE ACK MAX 8 ACK TIMEOUT 60s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE DEDUPLICATOR unique_events FROM events
        DEDUPLICATE ON SCHEMA seen_event INHERIT seq SET receipt = rpad('', 2097152, '.')
        MAX TIME 30m UNPARAMETRIZED
        TO accepted INHERIT ALL FLUSH IMMEDIATE;
      CREATE PLACEMENT dedup_with_accepted FROM unique_events TO accepted REQUIRE COLOCATION;
      START;
      CREATE SUBSCRIPTION accepted_first TO accepted;
      """
    And http payload is acknowledged within "60s" by node "{{leader}}" with host "relinked-takeover-{{test_id}}.example.com" path "/events"
      """
      {"seq":1}
      """
    Then within "60s" the relay subscription receives payloads
      """
      {"seq":1}
      """
    When these Plexus commands are executed on the leader node
      """
      SYNC DURABLE TO OWNER CANCEL AFTER 60s;
      """
    And every replica acknowledgement node "{{leader}}" returns to node "{{owner}}" is held before it is sent
    And every replica acknowledgement node "{{stale}}" returns to node "{{owner}}" is held before it is sent
    And these Plexus commands are executed on node "{{leader}}"
      """
      UNCORDON NODE {{leader}};
      UNCORDON NODE {{stale}};
      """
    Then a replica acknowledgement node "{{leader}}" returns to node "{{owner}}" waits before it is sent
    And a replica acknowledgement node "{{stale}}" returns to node "{{owner}}" waits before it is sent
    When every replica acknowledgement node "{{leader}}" returns to node "{{owner}}" is released to be sent
    And every replica acknowledgement node "{{stale}}" returns to node "{{owner}}" is released to be sent
    # Cordon leader (it keeps its copy, but stale must take over), pause stale's transfer of
    # event 2 so stale keeps only the older copy, and let leader confirm the newer copy (1 and 2).
    And these Plexus commands are executed on node "{{leader}}"
      """
      CORDON NODE {{leader}};
      CREATE SUBSCRIPTION accepted_second TO accepted;
      """
    And the next state transfer on node "{{stale}}" pauses after its first chunk
    And every replica acknowledgement node "{{leader}}" returns to node "{{owner}}" is held before it is sent
    And http payload is acknowledged within "60s" by node "{{leader}}" with host "relinked-takeover-{{test_id}}.example.com" path "/events"
      """
      {"seq":2}
      """
    Then within "60s" the relay subscription receives payloads
      """
      {"seq":2}
      """
    And a replica acknowledgement node "{{leader}}" returns to node "{{owner}}" waits before it is sent
    And within "60s" the state transfer pause on node "{{stale}}" is reached
    When every replica acknowledgement node "{{leader}}" returns to node "{{owner}}" is released to be sent
    # Pause the first forced recovery publication so round 1 must confirm staging; break the link
    # to leader under the forced-recovery copy fetch.
    Given the first forced recovery publication is paused
    When the link to node "{{leader}}" breaks under the next "state copy" sent to it
    And node "{{owner}}" is stopped
    Then the first forced recovery publication reaches its pause
    And within "60s" the link to node "{{leader}}" broke under a "state copy"
    When the state transfer pause on node "{{stale}}" is released
    And the first forced recovery publication is released
    Then within "90s" node "{{leader}}" eventually reports scheduled "deduplicator" "unique_events" owner equals placeholder "stale"
    And 1 forced recovery preparation round reached publication
    When these Plexus commands are executed on node "{{leader}}"
      """
      CREATE SUBSCRIPTION accepted_after_loss TO accepted;
      """
    And http payload is acknowledged within "60s" by node "{{leader}}" with host "relinked-takeover-{{test_id}}.example.com" path "/events"
      """
      {"seq":1}
      """
    And http payload is acknowledged within "60s" by node "{{leader}}" with host "relinked-takeover-{{test_id}}.example.com" path "/events"
      """
      {"seq":2}
      """
    Then the relay subscription does not receive a payload within "1s"
    When http payload is acknowledged within "60s" by node "{{leader}}" with host "relinked-takeover-{{test_id}}.example.com" path "/events"
      """
      {"seq":3}
      """
    Then within "60s" the relay subscription receives payloads
      """
      {"seq":3}
      """
