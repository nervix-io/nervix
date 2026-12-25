Feature: A domain can publish a Prometheus exposition endpoint

  Scenario Outline: Every node serves an empty exposition while the domain runs on <nodes> nodes
    Given a <nodes> node nervix cluster is started
    And the active domain is "{{domain}}"
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE VHOST edge scrape-{{test_id}}.example.com;
      CREATE PROMETHEUS ENDPOINT readings ON edge PATH '/metrics';
      START;
      """
    Then every node serves an empty Prometheus exposition for host "scrape-{{test_id}}.example.com" path "/metrics"
    And every node answers "POST" for host "scrape-{{test_id}}.example.com" path "/metrics" with status 405
    When these Plexus commands are executed on the leader node
      """
      STOP;
      """
    Then every node answers "GET" for host "scrape-{{test_id}}.example.com" path "/metrics" with status 404

    Examples:
      | nodes |
      | 1     |
      | 3     |

  Scenario Outline: Every node serves an empty exposition over HTTPS on <nodes> nodes
    Given a <nodes> node nervix cluster is started
    And the active domain is "{{domain}}"
    And node "node-1" has TLS resource directory "scrape_tls" for hosts "scrape-tls-{{test_id}}.example.com"
    And the leader node is configured with these Plexus statements
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE scrape_tls;
      UPLOAD RESOURCE scrape_tls VERSION "{{scrape_tls}}";
      CREATE VHOST edge scrape-tls-{{test_id}}.example.com WITH TLS scrape_tls VERSION 1;
      CREATE PROMETHEUS ENDPOINT readings ON edge PATH '/metrics';
      START;
      """
    Then every node serves an empty Prometheus exposition for host "scrape-tls-{{test_id}}.example.com" path "/metrics" using CA from resource directory "scrape_tls"

    Examples:
      | nodes |
      | 1     |
      | 3     |
