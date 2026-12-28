Feature: Cluster user directory and account inspection
  An authenticated operator can list cluster accounts, identify their own login,
  inspect an account's status and labels, and render a redacted creation template
  without exposing password hashes or credential parameters.

  Scenario Outline: An operator lists and inspects cluster users without revealing a password
    Given a <cluster_size> node nervix cluster is started
    Then the current leader node is saved as placeholder "leader"
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE UNPACED DOMAIN domain_a;
      CREATE UNPACED DOMAIN domain_b;
      CREATE USER Sam WITH PASSWORD 'sam-secret-password' LABELS {
        'team' = 'Operations',
        'empty' = '',
        'region/zone' = 'East / Δ'
      };
      CREATE USER alex WITH PASSWORD 'alex-secret-password';
      CREATE USER zoe WITH PASSWORD 'zoe-secret-password' LABELS {
        'role' = 'Observer'
      };
      """
    Then the last command output contains
      """
      created user 'zoe'
      """
    When this Plexus command is sent without a domain to a follower or the only node
      """
      SHOW USERS FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /kind = "directory"
      /users/0/name = "alex"
      /users/0/status = "enabled"
      /users/1/name = "default"
      /users/1/status = "enabled"
      /users/2/name = "sam"
      /users/2/status = "enabled"
      /users/3/name = "zoe"
      /users/3/status = "enabled"
      """
    And the last command output shows neither "sam-secret-password" nor its bytes
    And the last command output shows neither "alex-secret-password" nor its bytes
    When user "sam" with password "sam-secret-password" runs this Plexus command on node "{{leader}}" in domain "domain_a"
      """
      SHOW CURRENT USER FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /kind = "current_user"
      /current_user = "sam"
      """
    When user "sam" with password "sam-secret-password" runs this Plexus command on node "{{leader}}" in domain "domain_b"
      """
      SHOW USERS FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /kind = "directory"
      /users/0/name = "alex"
      /users/1/name = "default"
      /users/2/name = "sam"
      /users/3/name = "zoe"
      """
    When this Plexus command is sent without a domain to a follower or the only node
      """
      SHOW USERS LIMIT 2 FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /kind = "directory"
      /users/0/name = "alex"
      /users/1/name = "default"
      /next_after = "default"
      """
    When this Plexus command is sent without a domain to a follower or the only node
      """
      SHOW USERS LIMIT 2 AFTER Default FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /kind = "directory"
      /users/0/name = "sam"
      /users/1/name = "zoe"
      /next_after = null
      """
    When this Plexus command is sent without a domain to a follower or the only node
      """
      SHOW CURRENT USER FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /kind = "current_user"
      /current_user = "default"
      """
    When this Plexus command is sent without a domain to a follower or the only node
      """
      DESCRIBE USER Sam FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /kind = "description"
      /name = "sam"
      /status = "enabled"
      /labels/team = "Operations"
      /labels/empty = ""
      /labels/region~1zone = "East / Δ"
      """
    And the last command output shows neither "sam-secret-password" nor its bytes
    When this Plexus command is sent without a domain to a follower or the only node
      """
      DESCRIBE USER alex FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /kind = "description"
      /name = "alex"
      /status = "enabled"
      /labels = {}
      """
    When user "default" with password "nervix-test-password" runs this Plexus command on node "{{leader}}" in domain ""
      """
      DESCRIBE USER ghost_user FORMAT JSON;
      """
    Then the last user inspection failed with refusal "user_not_found"
    When user "default" with password "nervix-test-password" runs this Plexus command on node "{{leader}}" in domain ""
      """
      SHOW CREATE USER ghost_user FORMAT JSON;
      """
    Then the last user inspection failed with refusal "user_not_found"
    When user "default" with password "nervix-test-password" runs this Plexus command on node "{{leader}}" in domain ""
      """
      SHOW USERS LIMIT 999999999 FORMAT JSON;
      """
    Then the last user inspection failed with refusal "invalid_limit"
    When this Plexus command is sent without a domain to a follower or the only node
      """
      SHOW CREATE USER SAM FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /kind = "create_declaration"
      /name = "sam"
      /status = "enabled"
      /labels/team = "Operations"
      /labels/empty = ""
      /labels/region~1zone = "East / Δ"
      """
    And the last command output contains
      """
      CREATE USER sam WITH PASSWORD <password_marker>
      """
    And the last command output shows neither "sam-secret-password" nor its bytes
    When these Plexus commands are executed through the client on the leader node
      """
      SET LABELS ON USER sam { 'team' = 'Platform', 'empty' DROP };
      """
    When this Plexus command is sent without a domain to a follower or the only node
      """
      SHOW LABELS ON USER sam FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /labels/team = "Platform"
      /labels/region~1zone = "East / Δ"
      """
    When this Plexus command is sent without a domain to a follower or the only node
      """
      DESCRIBE USER sam FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /kind = "description"
      /name = "sam"
      /labels/team = "Platform"
      /labels/region~1zone = "East / Δ"
      """
    When this Plexus command is sent without a domain to a follower or the only node
      """
      SHOW CREATE USER sam FORMAT TEXT;
      """
    Then the last command output contains
      """
      CREATE USER sam WITH PASSWORD <password_marker>
      """
    And the last command output contains
      """
      'team' = 'Platform'
      """
    And the last command output contains
      """
      status: enabled
      """
    And the last command output shows neither "sam-secret-password" nor its bytes
    Then user inspection reads work beside an attached transaction in domain "domain_a" without advancing its position
    And completion without a domain on node "{{leader}}" for "DESCRIBE USER " suggests "alex, default, sam, zoe"
    And completion without a domain on node "{{leader}}" for "SHOW CREATE USER " suggests "alex, default, sam, zoe"
    And completion without a domain on node "{{leader}}" for "SHOW USERS LIMIT 2 AFTER " suggests "alex, default, sam, zoe"
    And completion without a domain on node "{{leader}}" for "SHOW LABELS ON USER " suggests "alex, default, sam, zoe"
    And completion without a domain on node "{{leader}}" for "SET LABELS ON USER " suggests "alex, default, sam, zoe"
    When the CLI executes "SHOW USERS;" on node "{{leader}}"
    Then the CLI output contains "sam"
    And the CLI output contains "enabled"
    When the CLI executes "SHOW CURRENT USER;" on node "{{leader}}"
    Then the CLI output contains "default"
    When the CLI executes "DESCRIBE USER sam;" on node "{{leader}}"
    Then the CLI output contains "Platform"
    When the CLI executes "SHOW CREATE USER sam;" on node "{{leader}}"
    Then the CLI output contains "CREATE USER sam WITH PASSWORD <password_marker>"
    And user "sam" and missing user "ghost_user" are refused alike with password "wrong-sign-in-password" on every node
    When the web console is opened as user "sam" with password "sam-secret-password"
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When selector ".prompt-row input" is filled with "SHOW CURRENT USER;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "current_user: sam"
    When selector ".prompt-row input" is filled with "SHOW CREATE USER sam;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "CREATE USER sam WITH PASSWORD <password_marker>"
    And selector ".terminal" does not contain "sam-secret-password"

    Examples:
      | cluster_size | password_marker |
      | 1            | <redacted>      |
      | 3            | <redacted>      |

  Scenario: Tight session bounds cap user directory pages and refuse oversized user descriptions whole
    Given node-1 starts with session-collection-entries = 3
    And node-1 starts with session-subscription-rows-per-frame = 3
    And node-1 starts with session-string-bytes = 8192
    And a 1 node nervix cluster is started
    Then the current leader node is saved as placeholder "leader"
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE USER alpha WITH PASSWORD 'alpha-secret-password';
      CREATE USER beta WITH PASSWORD 'beta-secret-password';
      CREATE USER gamma WITH PASSWORD 'gamma-secret-password';
      SET LABELS ON USER gamma {
        'k1' = '0123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789',
        'k2' = '0123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789',
        'k3' = '0123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789',
        'k4' = '0123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789'
      };
      """
    When user "default" with password "nervix-test-password" runs this Plexus command on node "{{leader}}" in domain ""
      """
      SHOW USERS FORMAT JSON;
      """
    Then the last command output is a JSON document where
      """
      /kind = "directory"
      /users/0/name = "alpha"
      /users/1/name = "beta"
      /users/2/name = "default"
      /next_after = "default"
      """
    When user "default" with password "nervix-test-password" runs this Plexus command on node "{{leader}}" in domain ""
      """
      SHOW USERS LIMIT 4 FORMAT JSON;
      """
    Then the last user inspection failed with refusal "invalid_limit"
    When user "default" with password "nervix-test-password" runs this Plexus command on node "{{leader}}" in domain ""
      """
      DESCRIBE USER gamma FORMAT JSON;
      """
    Then the last user inspection failed with refusal "reply_too_large"
    When user "default" with password "nervix-test-password" runs this Plexus command on node "{{leader}}" in domain ""
      """
      SHOW CREATE USER gamma FORMAT JSON;
      """
    Then the last user inspection failed with refusal "reply_too_large"
