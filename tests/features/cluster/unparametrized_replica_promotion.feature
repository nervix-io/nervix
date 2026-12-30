Feature: A promoted replica continues an unparametrized processor from the copy it holds
  An unparametrized processor runs its work once, outside any branch, so its state has no branch
  key. A replica keeps a copy of that state current, and when the owner is lost the promoted
  replica continues from the copy it holds. It does so before the owner's first periodic lifecycle
  snapshot too: the owner offers its branch lifecycle to its replicas when its work begins, so a
  recovery knows the processor has state to continue.

  # Promotion needs a lost owner and a surviving replica, so this runs on three nodes only.
  Scenario: A promoted replica of an unparametrized deduplicator suppresses the duplicates its copy holds
    Given runtime replication is configured with replica count 1 and snapshot interval "10m"
    And the production sticky scheduler is configured
    And a 3 node nervix cluster is started
    When these Plexus commands are executed through the client on node "node-1"
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA transaction ( tenant STRING, transaction_id STRING, amount I64 );
      CREATE WIRE JSON SCHEMA transaction_wire MODE STRICT (
        tenant string,
        transaction_id string,
        amount integer
      );
      CREATE WIRE JSON CODEC transaction_codec
        FROM WIRE SCHEMA transaction_wire
        TO SCHEMA transaction;
      CREATE RELAY inbound SCHEMA transaction UNPARAMETRIZED;
      CREATE RELAY deduped SCHEMA transaction UNPARAMETRIZED;
      CREATE VHOST edge unparametrized-promotion-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT ingress ON edge PATH '/dedup';
      CREATE HTTP ENDPOINT INGESTOR ingestor_txns
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING transaction_codec
        TO inbound INHERIT ALL UNPARAMETRIZED
        FLUSH IMMEDIATE;
      CREATE IF NOT EXISTS SCHEMA dedup_txns_key (transaction_id STRING);
      CREATE DEDUPLICATOR dedup_txns FROM inbound
        DEDUPLICATE ON SCHEMA dedup_txns_key INHERIT transaction_id
        MAX TIME 10m
        UNPARAMETRIZED
        TO deduped
        INHERIT ALL
        FLUSH IMMEDIATE;
      START;
      DESCRIBE DEDUPLICATOR dedup_txns;
      """
    Then the last command output owner is saved as placeholder "failed_owner"
    And the first replica in the last command output is saved as placeholder "promoted_replica"
    When these Plexus commands are executed on node "{{promoted_replica}}"
      """
      CREATE SUBSCRIPTION before_failover TO deduped;
      """
    And http payload is posted to node "{{promoted_replica}}" with host "unparametrized-promotion-{{test_id}}.example.com" path "/dedup"
      """
      {"tenant":"acme","transaction_id":"txn-1","amount":10}
      """
    And http payload is posted to node "{{promoted_replica}}" with host "unparametrized-promotion-{{test_id}}.example.com" path "/dedup"
      """
      {"tenant":"acme","transaction_id":"txn-2","amount":30}
      """
    Then within "20s" the relay subscription receives payloads containing all fragments
      """
      "transaction_id":"txn-1"
      "transaction_id":"txn-2"
      """
    # The owner publishes the two keys within a second, and its replica's next round copies them.
    # The owner's first periodic lifecycle snapshot is ten minutes away, so only the lifecycle it
    # offered when its work began names the state the replica holds.
    When physical time passes for "5s"
    And runtime state replicas stop following their owners
    And node "{{failed_owner}}" is stopped
    Then node "{{promoted_replica}}" eventually observes a stable leader
    And within "30s" these Plexus commands complete on node "{{promoted_replica}}"
      """
      CREATE SCHEMA failover_probe ( id I64 );
      """
    And within "60s" node "{{promoted_replica}}" eventually reports scheduled "deduplicator" "dedup_txns" owner equals placeholder "promoted_replica"
    When these Plexus commands are executed on node "{{promoted_replica}}"
      """
      CREATE SUBSCRIPTION after_failover TO deduped;
      """
    # The duplicates are posted before the new record, and unparametrized work keeps its order, so a
    # duplicate the promoted replica let through would reach the subscription before txn-3 does.
    Then node "{{promoted_replica}}" eventually accepts http traffic for host "unparametrized-promotion-{{test_id}}.example.com" path "/dedup"
      """
      {"tenant":"acme","transaction_id":"txn-1","amount":10}
      """
    When http payload is posted to node "{{promoted_replica}}" with host "unparametrized-promotion-{{test_id}}.example.com" path "/dedup"
      """
      {"tenant":"acme","transaction_id":"txn-2","amount":30}
      """
    And http payload is posted to node "{{promoted_replica}}" with host "unparametrized-promotion-{{test_id}}.example.com" path "/dedup"
      """
      {"tenant":"acme","transaction_id":"txn-3","amount":50}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "transaction_id":"txn-3"
      """
