Feature: Typed state inspection through the native host libraries
  Python, Ruby and Java read the same existing envelope through their native library, keeping
  page metadata and refusals distinct and retaining the inspection after its outcome and session.

  @native_binding_inspection @client_conformance_toolchain
  Scenario Outline: A <runtime> client retains typed inspection and refusal on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA inspection_row ( value I64 );
      CREATE RELAY events SCHEMA inspection_row UNPARAMETRIZED
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE RELAY plain SCHEMA inspection_row UNPARAMETRIZED;
      CREATE SCHEMA inspected ( tenant STRING SENSITIVE, secret STRING SENSITIVE, sequence I64 );
      CREATE WIRE JSON SCHEMA inspected_wire MODE STRICT ( tenant string, secret string, sequence integer );
      CREATE WIRE JSON CODEC inspected_codec FROM WIRE SCHEMA inspected_wire TO SCHEMA inspected;
      CREATE SCHEMA inspected_key ( tenant STRING SENSITIVE );
      CREATE PARAMETRIZER by_tenant SCHEMA inspected_key TTL 5m MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY populated SCHEMA inspected PARAMETRIZED BY by_tenant
        WITH MATERIALIZED STATE LAST BY TIMESTAMP;
      CREATE VHOST inspection_edge native-inspection-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT inspection_ingress ON inspection_edge PATH '/rows';
      CREATE HTTP ENDPOINT INGESTOR inspected_in FROM inspection_ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING inspected_codec
        TO populated INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      CREATE SUBSCRIPTION inspection_evidence TO populated;
      START;
      """
    When http payload is posted to node "node-1" with host "native-inspection-{{test_id}}.example.com" path "/rows"
      """
      {"tenant":"alpha-private","secret":"first-private","sequence":1}
      """
    And http payload is posted to node "node-1" with host "native-inspection-{{test_id}}.example.com" path "/rows"
      """
      {"tenant":"beta-private","secret":"second-private","sequence":2}
      """
    Then within "30s" the relay subscription receives payloads containing all fragments
      """
      "sequence":1
      "sequence":2
      """
    When the "<runtime>" client probe inspects typed state on a follower when available
    Then within "180s" the client probe reports
      """
      INSPECTION nodes names=node-1
      INSPECTION license rows=7
      INSPECTION license summary mode STRING required public
      INSPECTION license summary transitions_active U64 required public
      INSPECTION license summary policy STRING required public
      INSPECTION license summary cluster_uid STRING required public
      INSPECTION license summary cluster_key STRING required public
      INSPECTION license summary cluster_key_generation U64 required public
      INSPECTION license summary licensing_time DATETIME required public
      INSPECTION license summary processing STRING required public
      INSPECTION license summary conditions_not_understood U64 required public
      INSPECTION license capabilities condition STRING required public
      INSPECTION license capabilities state STRING required public
      INSPECTION license capabilities permitted_until DATETIME nullable public
      INSPECTION license transitions transition_id STRING required public
      INSPECTION license transitions condition STRING required public
      INSPECTION license transitions started_at DATETIME required public
      INSPECTION license transitions deadline DATETIME required public
      INSPECTION license transitions effective_until DATETIME required public
      INSPECTION license transitions previous_kind STRING required public
      INSPECTION license transitions previous_value U64 nullable public
      INSPECTION license transitions target_kind STRING required public
      INSPECTION license transitions target_value U64 nullable public
      INSPECTION license transitions usage_at_start U64 nullable public
      INSPECTION license transitions acknowledged BOOL required public
      INSPECTION page rows=0
      INSPECTION refused not_materialized
      INSPECTION parametrized rows=2 pages=2
      INSPECTION filtered rows=1
      INSPECTION refused unknown_table
      INSPECTION retained
      PASS
      """

    @client_probe_python
    Examples: Python
      | runtime | cluster_size |
      | python  | 1            |
      | python  | 3            |

    @client_probe_ruby
    Examples: Ruby
      | runtime | cluster_size |
      | ruby    | 1            |
      | ruby    | 3            |

    @client_probe_java
    Examples: Java
      | runtime | cluster_size |
      | java    | 1            |
      | java    | 3            |
