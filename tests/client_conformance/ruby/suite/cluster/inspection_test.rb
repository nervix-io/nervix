# frozen_string_literal: true

module RubySuite
  class InspectionTest < ClusterTest
    def test_node_preview_retains_committed_facts
      # ANCHOR: node_inspection
      outcome = execute("SHOW NODES WHERE node.name = 'node-1';")
      assert_instance_of NX::Outcome, outcome
      nodes = outcome.node_inspection
      outcome = nil
      GC.start
      assert_instance_of NX::NodeInspection, nodes
      assert_equal ['node-1'], nodes.names
      assert_includes nodes.json, '"architecture":'
      assert_includes nodes.json, '"lost":null'
      row = JSON.parse(nodes.json).fetch('nodes').first
      assert_equal 'host', row.dig('record', 'physical_memory', 0, 'id')
      memory = row.dig('memory', 'Reported')
      assert_equal row.dig('record', 'incarnation'), memory.fetch('incarnation')
      assert_operator memory.dig('room', 'bytes'), :<=, memory.dig('data', 'room_bytes')
      # ANCHOR_END: node_inspection
      assert_nil execute('DESCRIBE LICENSE;').node_inspection
    end

    def test_user_inspection_lists_and_describes_accounts_without_password
      user = unique('inspected')
      completed("CREATE USER #{user} WITH PASSWORD 'host-secret-password' LABELS { 'team' = 'Operations', 'empty' = '' };")
      # ANCHOR: user_inspection
      dir_outcome = execute('SHOW USERS LIMIT 1;')
      assert_instance_of NX::Outcome, dir_outcome
      paged = dir_outcome.user_inspection
      assert_instance_of NX::UserInspection, paged
      assert_equal NX::UserInspectionKind::DIRECTORY, paged.kind
      assert_kind_of Integer, paged.revision
      refute_nil paged.next_after

      full_outcome = execute('SHOW USERS;')
      assert_instance_of NX::Outcome, full_outcome
      directory = full_outcome.user_inspection
      assert_instance_of NX::UserInspection, directory
      assert directory.users.any? { |entry| entry['name'] == user && entry['status'] == NX::UserAccessStatus::ENABLED }
      refute_includes directory.json, 'host-secret-password'

      cur_outcome = execute('SHOW CURRENT USER;')
      assert_instance_of NX::Outcome, cur_outcome
      current = cur_outcome.user_inspection
      assert_instance_of NX::UserInspection, current
      assert_equal NX::UserInspectionKind::CURRENT_USER, current.kind
      assert_equal 'default', current.current_user
      assert_nil current.name

      desc_outcome = execute("DESCRIBE USER #{user};")
      assert_instance_of NX::Outcome, desc_outcome
      described = desc_outcome.user_inspection
      assert_instance_of NX::UserInspection, described
      assert_equal NX::UserInspectionKind::DESCRIPTION, described.kind
      assert_equal user, described.name
      assert_nil described.current_user
      assert_equal NX::UserAccessStatus::ENABLED, described.status
      assert_equal({ 'empty' => '', 'team' => 'Operations' }, described.labels)
      assert_operator described.policy_revision, :>, 0
      assert_equal [64, 128, 1024, 16_384], [described.max_count, described.max_key_bytes, described.max_value_bytes, described.max_bytes]
      refute_includes described.json, 'host-secret-password'

      create_outcome = execute("SHOW CREATE USER #{user};")
      assert_instance_of NX::Outcome, create_outcome
      created = create_outcome.user_inspection
      assert_instance_of NX::UserInspection, created
      assert_equal NX::UserInspectionKind::CREATE_DECLARATION, created.kind
      assert_includes created.declaration, "CREATE USER #{user} WITH PASSWORD <redacted>"
      refute_includes created.declaration, 'host-secret-password'

      miss_outcome = execute("DESCRIBE USER missing_#{user};")
      assert_instance_of NX::Outcome, miss_outcome
      missing = miss_outcome.user_inspection
      assert_instance_of NX::UserInspection, missing
      assert_equal NX::UserInspectionKind::REFUSED, missing.kind
      assert_equal NX::UserInspectionRefusal::USER_NOT_FOUND, missing.refusal
      refute_equal NX::UserInspectionRefusal::INVALID_LIMIT, missing.refusal
      refute_equal NX::UserInspectionRefusal::REPLY_TOO_LARGE, missing.refusal
      assert_includes missing.refusal_detail, "missing_#{user}"
      # ANCHOR_END: user_inspection
      assert_nil execute('DESCRIBE LICENSE;').user_inspection
    end

    def test_cluster_status_names_the_node_and_the_graphs_it_loaded
      # ANCHOR: cluster_status
      outcome = execute('SHOW CLUSTER STATUS;')
      assert_instance_of NX::Outcome, outcome
      status = outcome.cluster_status
      assert_instance_of NX::ClusterStatus, status
      refused = status.refused
      unless refused.nil?
        assert_instance_of NX::RefusedGraphs, refused
        flunk "revision #{refused.revision}, domain #{refused.domain}: #{refused.reason}"
      end
      assert_kind_of Integer, status.loaded_revision
      status.under_replicated_units.each do |unit|
        assert_instance_of NX::UnderReplicatedUnit, unit
        flunk "#{unit.domain} #{unit.entity_kind} #{unit.entity} #{unit.unit_kind} #{unit.unit_index} #{unit.replicas}/#{unit.requested_replicas}"
      end
      assert_empty status.under_replicated_units
      expected = {
        'node' => status.node,
        'graphs' => { 'loaded_revision' => status.loaded_revision, 'refused' => nil },
        'under_replicated_units' => []
      }
      assert_equal expected, JSON.parse(status.json)
      # ANCHOR_END: cluster_status
      assert_includes outcome.message, "- node=#{status.node} loaded_revision=#{status.loaded_revision}"
      assert_nil execute('DESCRIBE LICENSE;').cluster_status
    end

    def test_state_memory_is_the_state_line_of_the_node_that_holds_it
      relay = unique('remembered')
      ingestor = unique('remember_in')
      completed("CREATE RELAY #{relay} SCHEMA suite_row UNPARAMETRIZED WITH MATERIALIZED STATE LAST BY TIMESTAMP;")
      completed("CREATE CLIENT PRODUCER INGESTOR #{ingestor} FROM SCHEMA suite_row " \
                'MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s ' \
                "ON QUIESCE SUSPEND TIMESTAMP NOW TO #{relay} INHERIT ALL UNPARAMETRIZED " \
                'FLUSH IMMEDIATE;')
      writing = producer(session, ingestor)
      submission = writing.submit(build(writing.schema, 72), cancel: RubySuite.deadline)
      assert_equal NX::SubmissionResult::COMPLETED, writing.rejoin(submission, cancel: RubySuite.deadline).result
      # The relay keeps its last row as state, on whichever node owns it.
      RubySuite.wait_until('no node held state memory') { state_memory.any?(&:positive?) }
    end

    def test_inspection_metadata_and_verified_frames_survive_their_parents
      relay = unique('inspected')
      ingestor = unique('inspect_in')
      completed("CREATE RELAY #{relay} SCHEMA suite_row UNPARAMETRIZED WITH MATERIALIZED STATE LAST BY TIMESTAMP;")
      completed("CREATE CLIENT PRODUCER INGESTOR #{ingestor} FROM SCHEMA suite_row " \
                "MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s " \
                "ON QUIESCE SUSPEND TIMESTAMP NOW TO #{relay} INHERIT ALL UNPARAMETRIZED " \
                'FLUSH IMMEDIATE;')
      writing = producer(session, ingestor)
      begin
        submission = writing.submit(build(writing.schema, 71), cancel: RubySuite.deadline)
        assert_equal NX::SubmissionResult::COMPLETED, writing.rejoin(submission, cancel: RubySuite.deadline).result
      ensure
        writing.close(cancel: RubySuite.deadline)
      end
      reader = cluster.connect
      begin
        # ANCHOR: inspection
        license_inspection = execute('DESCRIBE LICENSE;', reader).state_inspection
        assert_instance_of NX::Inspection, license_inspection
        assert_nil license_inspection.domain
        assert_nil license_inspection.entity_name
        assert_equal 'LICENSE', license_inspection.entity_kind
        assert_nil license_inspection.rejection
        assert_nil license_inspection.rejection_detail
        assert_nil license_inspection.table
        license_counts = license_inspection.counts
        assert_instance_of NX::InspectionCounts, license_counts
        assert_equal [0, 7], [license_counts.branches, license_counts.rows]
        assert_operator license_counts.bytes, :>, 0
        assert_nil license_counts.private_state_bytes
        assert_nil license_counts.shared_state_input_bytes
        assert_equal 1, license_inspection.unit_count
        license_unit = license_inspection.units.fetch(0)
        assert_instance_of NX::InspectionUnit, license_unit
        assert_equal NX::InspectionUnitKind::SINGLE, license_unit.kind
        assert_nil license_unit.index
        assert_equal license_unit.owner, license_unit.origin_node
        assert_operator license_unit.origin_incarnation, :>, 0
        assert_instance_of Array, license_unit.replicas
        assert_equal 32, license_unit.origin_fingerprint.bytesize
        assert_operator license_unit.origin_generation, :>=, 0
        assert_operator license_unit.origin_revision, :>=, 0
        assert_equal NX::InspectionStage::STORED, license_unit.origin_stage
        assert_equal 7, license_unit.counts.rows
        summary, _, transitions = license_unit.sections
        assert_instance_of NX::InspectionSection, summary
        assert_equal 'summary', summary.name
        assert_equal 0, summary.omitted_rows
        assert_nil summary.watermark_low
        assert_nil summary.watermark_high
        assert_equal 1, summary.frames.fetch(0).row_count
        facts = (summary.schema.fields + transitions.schema.fields).to_h { |field| [field.name, field.type] }
        assert_equal NX::FieldType::STRING, facts.fetch('policy')
        assert_equal NX::FieldType::DATETIME, facts.fetch('licensing_time')
        assert_equal NX::FieldType::U64, facts.fetch('cluster_key_generation')
        assert_equal NX::FieldType::BOOL, facts.fetch('acknowledged')
        outcome = execute("SHOW RELAY #{relay} MATERIALIZED STATE record WHERE state.id = 71 LIMIT 1 FORMAT JSON;", reader)
        assert_instance_of NX::Outcome, outcome
        inspection = outcome.state_inspection
        assert_instance_of NX::Inspection, inspection
        assert_nil inspection.rejection
        assert_nil inspection.rejection_detail
        assert_nil inspection.counts
        assert_nil inspection.unit_count
        assert_empty inspection.units
        assert_equal [cluster.domain, 'RELAY', relay], [inspection.domain, inspection.entity_kind, inspection.entity_name]
        assert_nil inspection.continuation
        refute_empty inspection.json
        table = inspection.table
        assert_instance_of NX::InspectionTable, table
        assert_equal 'record', table.name
        assert_equal 1, table.rows
        assert_nil table.continuation
        assert_empty table.branch_failures
        table.branch_failures.each do |failure|
          assert_instance_of NX::InspectionBranchFailure, failure
          assert_kind_of String, failure.branch_fingerprint unless failure.branch_fingerprint.nil?
          assert_kind_of Integer, failure.reason
          assert_kind_of String, failure.detail unless failure.detail.nil?
        end
        col0 = table.columns.fetch(0)
        assert_instance_of NX::InspectionColumn, col0
        assert_equal NX::InspectionColumnScope::STATE, col0.scope
        assert_equal 'id', col0.name
        assert_equal 'state.id', col0.display_name
        schema = table.schema
        assert_equal 'id', schema.fields.fetch(0).name
        assert schema.fields.fetch(10).sensitive
        frame = table.frames.fetch(0)
        assert_instance_of NX::InspectionFrame, frame
        assert_equal 1, frame.row_count
        assert_equal schema.fields.map(&:name), frame.schema.fields.map(&:name)
        buffer = frame.frame
        assert buffer.readonly?
        expected = buffer.get_string
        refused = execute("SHOW RELAY #{relay} MATERIALIZED STATE missing FORMAT JSON;", reader).state_inspection
        assert_equal NX::InspectionRejection::UNKNOWN_TABLE, refused.rejection
        assert_includes refused.rejection_detail, 'record'
        assert_nil refused.table
        assert_nil refused.counts
        assert_nil refused.unit_count
        assert_nil refused.continuation
        assert_empty refused.units
        reader.close
        outcome = inspection = table = col0 = frame = nil
        GC.start
        GC.compact
        assert_equal expected, buffer.get_string
        assert_equal 'id', schema.fields.fetch(0).name
        # ANCHOR_END: inspection
      ensure
        reader.close
      end
    end

    def test_held_rows_name_the_columns_of_their_ordering_key
      held = unique('held')
      ordered = unique('ordered')
      key = unique('held_key')
      reorderer = unique('holding')
      ingestor = unique('held_in')
      completed("CREATE RELAY #{held} SCHEMA suite_row UNPARAMETRIZED;")
      completed("CREATE RELAY #{ordered} SCHEMA suite_row UNPARAMETRIZED;")
      completed("CREATE SCHEMA #{key} (amount I64, id U32);")
      completed("CREATE REORDERER #{reorderer} FROM #{held} DETACHED " \
                "BY SCHEMA #{key} INHERIT id SET amount = -input.amount MAX TIME 1h UNPARAMETRIZED " \
                "TO #{ordered} INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;")
      completed("CREATE CLIENT PRODUCER INGESTOR #{ingestor} FROM SCHEMA suite_row " \
                "MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s " \
                "ON QUIESCE SUSPEND TIMESTAMP NOW TO #{held} INHERIT ALL UNPARAMETRIZED " \
                'FLUSH IMMEDIATE;')
      writing = producer(session, ingestor)
      begin
        # The key negates the row's amount, so the held row's key reads -5 beside its own 5.
        submission = writing.submit(build(writing.schema, 73, amount: 5), cancel: RubySuite.deadline)
        assert_equal NX::SubmissionResult::COMPLETED, writing.rejoin(submission, cancel: RubySuite.deadline).result
      ensure
        writing.close(cancel: RubySuite.deadline)
      end
      # ANCHOR: ordering_key
      read = "SHOW REORDERER #{reorderer} STATE pending WHERE ordering_key.amount < 0 FORMAT JSON;"
      held_rows = -> { execute(read).state_inspection.table }
      RubySuite.wait_until('the reorderer did not hold the row') { held_rows.call.rows == 1 }
      columns = held_rows.call.columns
      key_columns = columns.select { |column| column.scope == NX::InspectionColumnScope::ORDERING_KEY }
      # The key's fields keep their declared names, in the key schema's order, beside the held
      # row's own amount and id.
      assert_equal %w[ordering_key.amount ordering_key.id], key_columns.map(&:display_name)
      assert_includes columns.map(&:display_name), 'state.amount'
      # ANCHOR_END: ordering_key
    end

    def test_waiting_records_name_the_columns_of_their_correlation_key
      orders = unique('orders')
      payments = unique('payments')
      paired = unique('paired')
      key = unique('pair_key')
      pairs = unique('pair_row')
      correlator = unique('pairing')
      ingestor = unique('orders_in')
      completed("CREATE RELAY #{orders} SCHEMA suite_row UNPARAMETRIZED;")
      completed("CREATE RELAY #{payments} SCHEMA suite_row UNPARAMETRIZED;")
      completed("CREATE SCHEMA #{key} (amount I64, id U32);")
      completed("CREATE SCHEMA #{pairs} (id U32);")
      completed("CREATE RELAY #{paired} SCHEMA #{pairs} UNPARAMETRIZED;")
      completed("CREATE CORRELATOR #{correlator} LEFT FROM #{orders} RIGHT FROM #{payments} " \
                "DETACHED CORRELATE BY SCHEMA #{key} " \
                'LEFT INHERIT id SET amount = -left.amount RIGHT INHERIT id SET amount = -right.amount ' \
                'MATCH EARLIEST MAX TIME 1h ON CORRELATION TIMEOUT DROP, DROP UNPARAMETRIZED ' \
                "TO #{paired} SET id = left.id FLUSH EACH 1h MAX BATCH SIZE 1MiB;")
      completed("CREATE CLIENT PRODUCER INGESTOR #{ingestor} FROM SCHEMA suite_row " \
                "MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s " \
                "ON QUIESCE SUSPEND TIMESTAMP NOW TO #{orders} INHERIT ALL UNPARAMETRIZED " \
                'FLUSH IMMEDIATE;')
      writing = producer(session, ingestor)
      begin
        # The key negates the order's amount, so the waiting order's key reads -5 beside its own 5.
        submission = writing.submit(build(writing.schema, 73, amount: 5), cancel: RubySuite.deadline)
        assert_equal NX::SubmissionResult::COMPLETED, writing.rejoin(submission, cancel: RubySuite.deadline).result
      ensure
        writing.close(cancel: RubySuite.deadline)
      end
      # ANCHOR: correlation_key
      read = "SHOW CORRELATOR #{correlator} STATE left WHERE correlation_key.amount < 0 FORMAT JSON;"
      waiting_orders = -> { execute(read).state_inspection.table }
      RubySuite.wait_until('the correlator did not hold the order') { waiting_orders.call.rows == 1 }
      columns = waiting_orders.call.columns
      key_columns = columns.select { |column| column.scope == NX::InspectionColumnScope::CORRELATION_KEY }
      # The key's fields keep their declared names, in the key schema's order, beside the waiting
      # order's own amount and id.
      assert_equal %w[correlation_key.amount correlation_key.id], key_columns.map(&:display_name)
      assert_includes columns.map(&:display_name), 'state.amount'
      # ANCHOR_END: correlation_key
    end

    private

    # The bytes in the `State` line of every node that reports its held memory, in node order. The
    # same reply shows the figures in the server's own text, and both must agree.
    def state_memory
      outcome = execute('SHOW NODES;')
      nodes = JSON.parse(outcome.node_inspection.json).fetch('nodes')
      lines = nodes.filter_map { |node| node.dig('memory', 'Reported', 'held', 'lines') }.flatten
      typed = lines.select { |line| line.fetch('holder') == 'State' }.map { |line| line.fetch('bytes') }
      assert_equal outcome.message.scan(/ state=(\d+)/).flatten.map(&:to_i), typed
      typed
    end
  end
end
