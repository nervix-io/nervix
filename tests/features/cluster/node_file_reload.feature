Feature: Node file reload on SIGHUP
  A node reads the files it was started with again only when SIGHUP asks it to: its interconnect
  credentials, the certificates of its client-session and web-console listeners, its resolver
  configuration and hosts file, and its storage-key document with the secrets it names. It checks
  every file before it changes anything, applies the whole set only when every check passed, and
  logs one outcome for each attempt. Nothing else starts a reload: not a changed file, not time,
  not an earlier failure. The node applies the bytes it checked, never a file read again, and a
  stop never waits for a reload that is still reading. A key document served through a named pipe
  holds a reload between its checks for as long as a scenario needs.

  Scenario: A node presents renewed certificates once SIGHUP asks it to reload its files, and a session it serves keeps running
    Given a nervix-server process is started with a renewable client session certificate
    And a client session is opened on the server process
    When the server process's interconnect certificate is renewed by its authority
    And the server process's client session certificate is renewed by its authority
    Then the server process presents its previous interconnect certificate for "3s"
    And the server process still presents its previous client session certificate
    When the server process receives SIGHUP
    Then the server process log eventually contains "node file reload applied"
    And the server process log contains "changed=interconnect credentials, client session certificate"
    And the server process applied its reload within "10s" of the last SIGHUP
    And the server process eventually presents its renewed interconnect certificate
    And the server process eventually presents its renewed client session certificate
    And the client session opened before the reload runs "SHOW CLUSTER STATUS;"

  Scenario: A reload of files that did not change changes nothing
    Given a nervix-server process is started
    When the server process receives SIGHUP
    Then the server process log eventually contains "node file reload found no change"
    And the server process log contains "file reload signal received; reloading the node's files signal=SIGHUP"
    When the server process receives SIGTERM
    Then the server process exits with status 0
    And the server process log does not contain "node file reload applied"
    And the server process log does not contain "published the trust root"

  Scenario: A node refuses a reload whose files do not all pass, reports each attempt, and applies the set once it is corrected
    Given a nervix-server process is started with a renewable client session certificate
    When the server process's interconnect certificate is renewed by its authority
    And the server process's client session private key is overwritten with "not a private key"
    And the server process receives SIGHUP
    Then the server process log eventually contains "node file reload refused" 1 times
    When the server process receives SIGHUP
    Then the server process log eventually contains "node file reload refused" 2 times
    And the server process log contains "refused=client session certificate: "
    And the server process's file reload lines do not contain "not a private key"
    And the server process's file reload lines name none of its files
    And the server process still presents its previous interconnect certificate
    When the server process's client session certificate is renewed by its authority
    And the server process receives SIGHUP
    Then the server process log eventually contains "node file reload applied"
    And the server process eventually presents its renewed interconnect certificate
    And the server process eventually presents its renewed client session certificate

  Scenario: A node keeps its certificate and its keys when a renewal arrives beside a storage-key secret it cannot read
    Given a storage key document "keys" with scope "acme-prod"
    And a nervix-server process is started with storage keys from document "keys"
    When the server process's interconnect certificate is renewed by its authority
    And the secret of dictionary entry "billing-default" in storage key document "keys" is removed
    And the server process receives SIGHUP
    Then the server process log eventually contains "node file reload refused" 1 times
    When the server process receives SIGHUP
    Then the server process log eventually contains "node file reload refused" 2 times
    And the server process log contains "refused=storage keys: "
    And the server process's file reload lines name none of its files
    And the server process still presents its previous interconnect certificate
    When the secret of dictionary entry "billing-default" in storage key document "keys" is restored
    And the server process receives SIGHUP
    Then the server process log eventually contains "node file reload applied"
    And the server process log contains "changed=interconnect credentials"
    And the server process eventually presents its renewed interconnect certificate

  Scenario: A node keeps every file it had when its interconnect certificate expires between the check and the switch
    Given a storage key document "keys" with scope "acme-prod"
    And a nervix-server process is started with a renewable client session certificate and storage keys from document "keys"
    When the server process's interconnect certificate is renewed by its authority to expire in "30s"
    And the server process's client session certificate is renewed by its authority
    And storage key document "keys" is held behind a named pipe
    And the server process receives SIGHUP
    And the server process is reading storage key document "keys" through its pipe
    And the server process's renewed interconnect certificate has expired
    And storage key document "keys" is written through its pipe
    Then the server process log eventually contains "node file reload refused" 1 times
    And the server process log contains "refused=interconnect credentials: the interconnect refused the credentials when it published them"
    And the server process log contains "has expired"
    And the server process's file reload lines name none of its files
    And the server process still presents its previous interconnect certificate
    And the server process still presents its previous client session certificate
    When the server process's interconnect certificate is renewed by its authority
    And storage key document "keys" is written whole again
    And the server process receives SIGHUP
    Then the server process log eventually contains "node file reload applied" 1 times
    And the server process log contains "changed=interconnect credentials, client session certificate"
    And the server process eventually presents its renewed interconnect certificate
    And the server process eventually presents its renewed client session certificate

  Scenario: A node applies the files its reload checked, though one is replaced before the node switches to them
    Given a storage key document "keys" with scope "acme-prod"
    And a nervix-server process is started with a renewable client session certificate and storage keys from document "keys"
    When the server process's client session certificate is renewed by its authority
    And storage key document "keys" is held behind a named pipe
    And the server process receives SIGHUP
    And the server process is reading storage key document "keys" through its pipe
    And the server process's client session certificate is renewed by its authority again
    And storage key document "keys" is written through its pipe
    Then the server process log eventually contains "node file reload applied" 1 times
    And the server process log contains "changed=client session certificate"
    And the server process eventually presents the client session certificate its reload read
    When storage key document "keys" is written whole again
    And the server process receives SIGHUP
    Then the server process log eventually contains "node file reload applied" 2 times
    And the server process eventually presents its renewed client session certificate

  Scenario Outline: <signal> stops a node whose reload still waits for a file, and the process exits within its task grace period
    Given a storage key document "keys" with scope "acme-prod"
    And a nervix-server process is started with storage keys from document "keys"
    When storage key document "keys" is held behind a named pipe
    And the server process receives SIGHUP
    And the server process is reading storage key document "keys" through its pipe
    And the server process receives <signal>
    Then the server process exits with status 0
    And the server process log contains "node file reload abandoned because the node is stopping"
    And the server process log contains "the process did not exit within the task grace period after its node stopped; exiting now"
    And the server process log contains "step=stopping the native runtime and its blocking threads"
    And the server process log does not contain "node file reload refused"
    And the server process log does not contain "node file reload applied"

    Examples:
      | signal  |
      | SIGINT  |
      | SIGTERM |

  Scenario: SIGHUP reloads only the member it reaches, and the cluster keeps committing over that member's renewed credentials
    Given a 3 node nervix-server process cluster is started
    And the server process cluster is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the server process cluster leader is saved as placeholder "leader"
    And a server process cluster node other than placeholder "leader" is saved as placeholder "renewed"
    And a server process cluster node other than placeholders "leader" and "renewed" is saved as placeholder "bystander"
    When the interconnect certificate of server process node "{{renewed}}" is renewed by its authority
    And server process node "{{renewed}}" receives SIGHUP
    Then the log of server process node "{{renewed}}" eventually contains "node file reload applied" 1 times
    And the log of server process node "{{renewed}}" eventually contains "changed=interconnect credentials" 1 times
    And server process node "{{renewed}}" eventually presents its renewed interconnect certificate
    And the log of server process node "{{leader}}" does not contain "node file reload"
    And the log of server process node "{{bystander}}" does not contain "node file reload"
    When these Plexus commands are executed on the server process cluster
      """
      CREATE SCHEMA committed_after_the_renewal (id I64);
      """
    Then the server process cluster has schema "committed_after_the_renewal"
    When server process node "{{bystander}}" receives SIGHUP
    Then the log of server process node "{{bystander}}" eventually contains "node file reload found no change" 1 times
    And the log of server process node "{{leader}}" does not contain "node file reload"

  Scenario: A node presents its renewed web console certificate once SIGHUP asks it to reload its files
    Given a nervix-server process is started with a renewable web console certificate
    When the server process's web console certificate is renewed by its authority
    Then the server process presents its previous web console certificate for "3s"
    When the server process receives SIGHUP
    Then the server process log eventually contains "node file reload applied" 1 times
    And the server process log contains "changed=web console certificate"
    And the server process applied its reload within "10s" of the last SIGHUP
    And the server process eventually presents its renewed web console certificate

  Scenario: Peers reach a node at the address their hosts file gives it only once they reload their files
    Given cluster peers are addressed by "hosts file names"
    And a 3 node nervix cluster is started
    When node "node-2" is stopped
    And node "node-2" moves to another address behind its name
    And the hosts file gives node "node-2" the address it listens on now
    And node "node-1" is asked to reload its files
    And node "node-3" is asked to reload its files
    Then node "node-1"'s file reload changed its "name resolution"
    And node "node-3"'s file reload changed its "name resolution"
    When node "node-2" is started
    Then node "node-1" eventually reports interconnect to "node-2" as "connected"
    And node "node-3" eventually reports interconnect to "node-2" as "connected"
    And node "node-1" eventually reports raft voters "node-1,node-2,node-3"
    And the DNS fixture received no questions for node names
