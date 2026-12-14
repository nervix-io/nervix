Feature: Error records wait in the branch of the failed row
  A route arm that sends a failed row to an error relay holds the error record until the route's
  FLUSH. The records of each branch wait on their own flush timer, which the branch's first record
  starts, and reach the error relay in that branch, whatever the other branches do. A branch that
  is removed while its records wait keeps them until the route flushes them.

  # Every request is acknowledged only once the error record of its row reaches the error relay, so
  # the time a request is held is the time its record waited. Nothing in these scenarios forces a
  # flush, so a record never leaves before its branch's timer is due.
  @error_route_branches
  Scenario Outline: A <kind>'s error records of two interleaved branches each wait for their own FLUSH on <cluster_size> nodes
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA reading ( tenant STRING, id STRING, divisor I64 );
      CREATE SCHEMA ratio ( tenant STRING, id STRING, ratio I64 );
      CREATE SCHEMA failure ( tenant STRING, id STRING, reason STRING );
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT ( tenant string, id string, divisor integer );
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 1h MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE RELAY ratios SCHEMA ratio <ratios>;
      CREATE RELAY stored SCHEMA failure PARAMETRIZED BY by_tenant;
      CREATE VHOST edge error-branches-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT intake ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_ingestor
        FROM intake MODE ACK MAX 32 ACK TIMEOUT 120s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING reading_codec
        TO readings INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      """
    When these Plexus statements are executed
      """
      <head>
        FLUSH EACH 3s MAX BATCH SIZE 1MiB
        ON EVALUATION ERROR SEND TO stored SET tenant = input.tenant, id = input.id, reason = error.class;
      CREATE SUBSCRIPTION stored_subscription TO stored;
      START;
      """
    And endpoint request "alpha first" is posted on node "node-1" host "error-branches-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"alpha","id":"alpha-1","divisor":0}
      """
    # beta's first record arrives while alpha's records wait: had beta's records joined alpha's
    # timer, they would leave with alpha's, sooner than their own FLUSH.
    And physical time passes for "1500ms"
    And endpoint request "beta first" is posted on node "node-1" host "error-branches-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","id":"beta-1","divisor":0}
      """
    And endpoint request "alpha second" is posted on node "node-1" host "error-branches-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"alpha","id":"alpha-2","divisor":0}
      """
    And endpoint request "beta second" is posted on node "node-1" host "error-branches-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"beta","id":"beta-2","divisor":0}
      """
    Then endpoint request "alpha first" answers HTTP 200 with "completed" cause "none"
    And endpoint request "beta first" answers HTTP 200 with "completed" cause "none"
    And endpoint request "alpha second" answers HTTP 200 with "completed" cause "none"
    And endpoint request "beta second" answers HTTP 200 with "completed" cause "none"
    And endpoint request "alpha first" answered at least "3s" after it was posted
    And endpoint request "beta first" answered at least "3s" after it was posted
    And within "10s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"alpha"} | "id":"alpha-1" | "reason":"evaluation"
      key={"tenant":"alpha"} | "id":"alpha-2" | "reason":"evaluation"
      key={"tenant":"beta"} | "id":"beta-1" | "reason":"evaluation"
      key={"tenant":"beta"} | "id":"beta-2" | "reason":"evaluation"
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | kind       | cluster_size | ratios                    | head                                                                                                                         |
      | junction   | 1            | PARAMETRIZED BY by_tenant | CREATE JUNCTION handling FROM readings PARAMETRIZED BY by_tenant TO ratios INHERIT tenant, id SET ratio = 10 / input.divisor |
      | junction   | 3            | PARAMETRIZED BY by_tenant | CREATE JUNCTION handling FROM readings PARAMETRIZED BY by_tenant TO ratios INHERIT tenant, id SET ratio = 10 / input.divisor |
      | reingestor | 1            | UNPARAMETRIZED            | CREATE REINGESTOR handling FROM readings TO ratios INHERIT tenant, id SET ratio = 10 / input.divisor UNPARAMETRIZED          |
      | reingestor | 3            | UNPARAMETRIZED            | CREATE REINGESTOR handling FROM readings TO ratios INHERIT tenant, id SET ratio = 10 / input.divisor UNPARAMETRIZED          |

  # The branch expires a second after its record failed, long before the route's FLUSH is due. The
  # record still waits for that FLUSH and then reaches the error relay in the removed branch's key.
  @error_route_branches
  Scenario Outline: A <kind>'s branch removed while its error records wait keeps them until the FLUSH on <cluster_size> nodes
    Given branch expiration scan interval is configured as "100ms"
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA reading ( tenant STRING, id STRING, divisor I64 );
      CREATE SCHEMA ratio ( tenant STRING, id STRING, ratio I64 );
      CREATE SCHEMA failure ( tenant STRING, id STRING, reason STRING );
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT ( tenant string, id string, divisor integer );
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE SCHEMA tenant_branch ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 1s MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY readings SCHEMA reading PARAMETRIZED BY by_tenant;
      CREATE RELAY ratios SCHEMA ratio <ratios>;
      CREATE RELAY stored SCHEMA failure PARAMETRIZED BY by_tenant;
      CREATE VHOST edge error-branches-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT intake ON edge PATH '/readings';
      CREATE HTTP ENDPOINT INGESTOR reading_ingestor
        FROM intake MODE ACK MAX 32 ACK TIMEOUT 120s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING reading_codec
        TO readings INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      """
    When these Plexus statements are executed
      """
      <head>
        FLUSH EACH 20s MAX BATCH SIZE 1MiB
        ON EVALUATION ERROR SEND TO stored SET tenant = input.tenant, id = input.id, reason = error.class;
      CREATE SUBSCRIPTION stored_subscription TO stored;
      START;
      """
    And endpoint request "alpha" is posted on node "node-1" host "error-branches-{{test_id}}.example.com" path "/readings"
      """
      {"tenant":"alpha","id":"alpha-1","divisor":0}
      """
    Then cluster observability metric "nervix_branch_evictions_total" with labels eventually totals 1
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      reason="ttl"
      """
    And cluster observability metric "nervix_branches" with labels eventually totals 0
      """
      domain="{{domain}}"
      parametrizer="by_tenant"
      """
    And endpoint request "alpha" has not answered within "100ms"
    And endpoint request "alpha" answers HTTP 200 with "completed" cause "none"
    And endpoint request "alpha" answered at least "20s" after it was posted
    And within "10s" the relay subscription receives exactly one payload for each fragment set
      """
      key={"tenant":"alpha"} | "id":"alpha-1" | "reason":"evaluation"
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | kind       | cluster_size | ratios                    | head                                                                                                                         |
      | junction   | 1            | PARAMETRIZED BY by_tenant | CREATE JUNCTION handling FROM readings PARAMETRIZED BY by_tenant TO ratios INHERIT tenant, id SET ratio = 10 / input.divisor |
      | junction   | 3            | PARAMETRIZED BY by_tenant | CREATE JUNCTION handling FROM readings PARAMETRIZED BY by_tenant TO ratios INHERIT tenant, id SET ratio = 10 / input.divisor |
      | reingestor | 1            | UNPARAMETRIZED            | CREATE REINGESTOR handling FROM readings TO ratios INHERIT tenant, id SET ratio = 10 / input.divisor UNPARAMETRIZED          |
      | reingestor | 3            | UNPARAMETRIZED            | CREATE REINGESTOR handling FROM readings TO ratios INHERIT tenant, id SET ratio = 10 / input.divisor UNPARAMETRIZED          |
