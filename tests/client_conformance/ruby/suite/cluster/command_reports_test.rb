# frozen_string_literal: true

module RubySuite
  # The typed reports of a DROP, a STOP, a change of state rows and a SYNC, the memory warnings of a
  # change and the memory report of a domain: what a dropped entity discarded, how a stop ended and
  # what it cut, what each partition changed, how far each partition of a domain came, what a change is
  # planned to need that its servers lack, and what a graph holds beside what it asked for. Each test
  # creates its own graph.
  class CommandReportsTest < ClusterTest
    def test_a_drop_report_says_what_the_dropped_entity_discarded
      rows_held_by_a_reorderer(session, cluster.domain) do |reorderer, ordered|
        # ANCHOR: drop_report
        outcome = execute("DROP REORDERER #{reorderer};")
        assert_instance_of NX::Outcome, outcome
        report = outcome.drop_report
        outcome = nil
        GC.start
        assert_instance_of NX::DropReport, report
        assert_equal 1, report.entities.length
        entity = report.entities.fetch(0)
        assert_instance_of NX::DroppedEntity, entity
        assert_equal ['REORDERER', reorderer], [entity.kind, entity.name]
        assert_equal({ NX::DiscardedWorkKind::HELD_ROWS => 2 }, entity.discarded)
        assert_empty report.unreported
        # ANCHOR_END: drop_report
        empty = execute("DROP RELAY #{ordered};").drop_report
        assert_equal({}, empty.entities.fetch(0).discarded)
      end
      assert_nil execute('SHOW NODES;').drop_report
      assert_nil execute('SHOW NODES;').stop_report
      assert_nil execute('SHOW NODES;').sync_report
    end

    def test_a_stop_report_says_how_the_stop_ended_and_what_it_cut
      domain = "#{cluster.domain}_#{unique('stop')}"
      completed("CREATE UNPACED DOMAIN #{domain};")
      owner = cluster.connect(domain: domain)
      begin
        completed('START;', owner)
        rows_held_by_a_reorderer(owner, domain) do |reorderer, _ordered|
          # ANCHOR: stop_report
          outcome = execute('STOP;', owner)
          assert_instance_of NX::Outcome, outcome
          report = outcome.stop_report
          assert_instance_of NX::StopReport, report
          assert_equal domain, report.domain
          assert_equal NX::StopEnding::COMPLETED, report.ending
          assert_nil report.enforcing_request
          cuts = report.nodes.flat_map do |node|
            assert_instance_of NX::StopNode, node
            # A node that left or restarted before it reported has no cuts to show.
            refute_nil node.cuts, node.node
            node.cuts
          end
          assert_equal 1, cuts.length
          cut = cuts.fetch(0)
          assert_instance_of NX::StopCut, cut
          assert_equal ['REORDERER', reorderer], [cut.entity_kind, cut.entity]
          assert_equal NX::StopCutKind::REORDERER_ROWS, cut.kind
          assert_equal NX::StopCutReason::NOT_SAVED_YET, cut.reason
          assert_equal 2, cut.items
          # ANCHOR_END: stop_report
          assert_nil outcome.drop_report
        end
        completed('START;', owner)
        enforced = execute('STOP ENFORCE AFTER 0s;', owner)
        assert_equal NX::StopEnding::ENFORCED_BY_OPERATOR, enforced.stop_report.ending
        assert_equal enforced.execution_reference, enforced.stop_report.enforcing_request
      ensure
        owner.close
      end
    end

    def test_memory_warnings_say_what_a_change_needs_that_its_servers_lack
      domain = "#{cluster.domain}_#{unique('memory')}"
      completed("CREATE UNPACED DOMAIN #{domain};")
      owner = cluster.connect(domain: domain)
      begin
        assert_nil completed('CREATE SCHEMA purchase ( customer STRING, amount I64 );', owner).memory_warnings
        # ANCHOR: memory_warnings
        # No server has a pebibyte of room, so the change does not fit. It is made all the same.
        outcome = completed(
          'CREATE RELAY purchases SCHEMA purchase UNPARAMETRIZED MEMORY REQUEST 1024TiB;', owner
        )
        assert_instance_of NX::Outcome, outcome
        warnings = outcome.memory_warnings
        assert_instance_of NX::MemoryWarnings, warnings
        assert_equal 1, warnings.shortfalls.length
        shortfall = warnings.shortfalls.fetch(0)
        assert_instance_of NX::ServerShortfall, shortfall
        assert_equal 1, shortfall.nodes.length
        node = shortfall.nodes.fetch(0)
        assert_instance_of NX::NodeShortfall, node
        assert_equal ['RELAY', 'purchases', 1], [node.entity_kind, node.entity, node.units]
        # What it stands on: the request of the statement, not what the graph's limits allow.
        assert_equal NX::PlanBasis::REQUEST, node.basis
        planned = node.planned
        assert_instance_of NX::PlannedMemory, planned
        assert_equal [2**50, false], [planned.bytes, planned.at_least]
        # No other server has the room either.
        assert_nil node.elsewhere
        room = shortfall.room
        assert_instance_of NX::MemoryRoom, room
        assert_equal (2**50) - room.bytes, shortfall.short_by.bytes, shortfall.server
        # ANCHOR_END: memory_warnings
        assert_equal [2**50, false], [shortfall.planned.bytes, shortfall.planned.at_least]
        refute shortfall.short_by.at_least
        assert_equal room.bound == NX::MemoryRoomBound::CONTROL_GROUP, !room.control_group.nil?
        # A figure the server could not read makes its room incomplete, and changes nothing else.
        assert_includes [true, false], room.complete
        assert_empty warnings.awaiting
        warnings.crowded.each do |crowded|
          assert_instance_of NX::CrowdedParametrizer, crowded
          flunk "#{crowded.parametrizer}: #{crowded.partitions} partitions, #{crowded.max_branches} branches"
        end

        # The relay keeps one batch in each partition, and their number is not known.
        expected = {
          %w[INGESTOR orders_in] => [6000 * (2**20), false, NX::PlanBasis::REQUEST],
          %w[RELAY orders] => [2**20, true, NX::PlanBasis::MAXIMUM]
        }
        assert_equal expected, memory_pending_before_a_broker_answers(owner)
      ensure
        owner.close
      end
    end

    def test_a_memory_report_shows_what_a_graph_holds_beside_its_request_and_its_limit
      assert_nil execute('SHOW NODES;').domain_memory
      domain = "#{cluster.domain}_#{unique('report')}"
      completed("CREATE UNPACED DOMAIN #{domain};")
      owner = cluster.connect(domain: domain)
      begin
        graph_with_a_window_and_a_destination(owner)
        branches = completed('DESCRIBE DOMAIN;', owner).domain_memory.branches.fetch(0)
        assert_instance_of NX::LiveBranches, branches
        assert_equal ['by_customer', 3], [branches.parametrizer, branches.max_branches]
        # A stopped domain has no live branches to count.
        assert_nil branches.counted
        completed('START;', owner)
        rows_held_by_a_reorderer(owner, domain) do |reorderer, _ordered|
          RubySuite.wait_until('the rows of the reorderer were not measured') do
            rows_are_measured?(owner, reorderer)
          end
          # ANCHOR: domain_memory
          outcome = completed('DESCRIBE DOMAIN;', owner)
          assert_instance_of NX::Outcome, outcome
          memory = outcome.domain_memory
          assert_instance_of NX::DomainMemory, memory
          nodes = memory.graph_nodes.to_h { |node| [[node.entity_kind, node.entity], node] }

          # The window asks for 2 MiB for each branch, and its parametrizer allows three.
          window = nodes.fetch(['WINDOW PROCESSOR', 'per_hundred'])
          assert_instance_of NX::GraphNodeMemory, window
          plan = window.plan
          assert_instance_of NX::GraphNodePlan, plan
          assert_equal [2 << 20, 6 << 20], [plan.request_bytes, plan.planned.bytes]
          window.servers.each do |on_server|
            assert_instance_of NX::GraphNodeOnServer, on_server
            # Without an answer there is nothing to show, and no figure of another time either.
            refute_nil on_server.holdings, on_server.server
            on_server.holdings.each do |holdings|
              assert_instance_of NX::GraphNodeHoldings, holdings
              limited = holdings.limits.fetch(0)
              assert_instance_of NX::LimitedUse, limited
              assert_equal [NX::LimitedResource::WINDOW_STATE, 1 << 20], [limited.resource, limited.limit_bytes]
              assert_operator limited.fullest_bytes, :<=, limited.limit_bytes
            end
          end

          # The reorderer keeps two rows. Everything it holds is measured.
          kept = nodes.fetch(['REORDERER', reorderer]).totals.fetch(0)
          assert_instance_of NX::MemoryTotal, kept
          assert_equal NX::PhysicalMemoryClass::HOST, kept.memory_class
          assert_operator kept.held.bytes, :>, 0
          refute kept.held.at_least

          # Nobody measures the request an HTTP client sends, so the figure is a lower bound. The
          # answers it reads are measured, and there are none.
          holdings = nodes.fetch(%w[EMITTER invoices]).servers.fetch(0).holdings.fetch(0)
          assert_instance_of NX::GraphNodeHoldings, holdings
          assert holdings.held.at_least
          buffers = holdings.buffers.to_h { |buffer| [buffer.buffer, buffer] }
          assert_nil buffers.fetch('request_body').held_bytes
          assert_equal 0, buffers.fetch('response_body').held_bytes
          # ANCHOR_END: domain_memory
          assert_equal NX::PlanBasis::REQUEST, plan.basis
          assert_operator plan.maximum.bytes, :>=, 3 << 20
          assert_nil nodes.fetch(['REORDERER', reorderer]).plan.request_bytes
          assert_window_awaits_its_first_customer(window)
          buffers.each_value do |buffer|
            assert_instance_of NX::ConnectorBuffer, buffer
            assert_equal %w[HTTP REQUEST], [buffer.connector, buffer.entity], buffer.buffer
            # What bounds a buffer is told only where nobody measures it.
            assert_equal buffer.held_bytes.nil?, !buffer.bounded_by.nil?, buffer.buffer
          end
          request_body = buffers.fetch('request_body')
          assert_instance_of NX::ConnectorBuffer, request_body
          assert_equal 'unknown', request_body.accounting
          assert_equal request_body.bounded_by, request_body.declared_bound
          assert_equal 'operation', request_body.owner
          assert_nil request_body.owner_count
          assert_nil request_body.shared_client
          assert_equal 1, request_body.limits.length
          request_limit = request_body.limits.fetch(0)
          assert_instance_of NX::ConnectorBufferLimit, request_limit
          assert_equal [1, 'requests', 'per_owner'], [request_limit.amount, request_limit.unit, request_limit.scope]
          assert_equal 'measured', buffers.fetch('response_body').accounting
          assert_operator memory.totals.fetch(0).held.bytes, :>=, kept.held.bytes
          assert_report_adds_up(memory)
          # The producer closes once its rows are answered, which the stop does.
          completed('STOP;', owner)
        end
      ensure
        owner.close
      end
    end

    def test_a_state_change_report_says_what_each_partition_changed
      deduplicator = readings_seen_by_a_deduplicator
      # ANCHOR: state_change
      # One sensor's reading is zero, so the condition cannot be evaluated in that sensor's branch,
      # which keeps its key. The other three sensors' keys go.
      outcome = execute("DELETE DEDUPLICATOR #{deduplicator} STATE keys WHERE 100 / state.reading > 10;")
      assert_instance_of NX::Outcome, outcome
      assert_equal NX::Disposition::FAILED, outcome.disposition
      report = outcome.state_change
      assert_instance_of NX::StateChangeReport, report
      assert_equal ['DEDUPLICATOR', deduplicator], [report.entity_kind, report.entity]
      assert_equal ['keys', NX::StateChangeOperation::DELETE], [report.table, report.operation]
      assert_equal 1, report.failed_branches.length
      failed = report.failed_branches.fetch(0)
      assert_instance_of NX::FailedBranchChange, failed
      assert_equal NX::StateChangeFailure::CONDITION_FAILED, failed.failure
      # A branch key can be sensitive, so its fingerprint names the branch.
      assert_equal 32, failed.branch.bytesize
      assert_equal 0, report.failed_branches_not_shown
      deleted = 0
      report.partitions.each do |change|
        assert_instance_of NX::PartitionStateChange, change
        if change.partition == failed.partition
          assert_equal NX::PartitionChangeOutcome::FAILED, change.outcome
          assert_equal NX::StateChangeFailure::CONDITION_FAILED, change.failure
        else
          assert_equal NX::PartitionChangeOutcome::APPLIED, change.outcome
          assert_nil change.failure
        end
        deleted += change.rows_changed
      end
      assert_equal 3, deleted
      # ANCHOR_END: state_change
      assert_equal [0, 1], report.partitions.map(&:partition)
      examined = 0
      changed = 0
      report.partitions.each do |change|
        assert_instance_of NX::PartitionStateChange, change
        examined += change.branches_examined
        changed += change.branches_changed
        assert_equal 0, change.rows_in_flight
        assert_nil change.cancellation
      end
      assert_equal [4, 3], [examined, changed]
      assert_nil outcome.drop_report

      cancelled = execute("DELETE DEDUPLICATOR #{deduplicator} STATE keys CANCEL AFTER 0s;")
      assert_equal NX::Disposition::FAILED, cancelled.disposition
      assert_empty cancelled.state_change.failed_branches
      cancelled.state_change.partitions.each do |change|
        assert_equal NX::PartitionChangeOutcome::CANCELLED, change.outcome
        assert_equal NX::StateChangeCancellation::LIMIT_PASSED, change.cancellation
        assert_equal [0, 0], [change.branches_examined, change.rows_changed]
      end

      applied = completed("DELETE DEDUPLICATOR #{deduplicator} STATE keys;").state_change
      assert_equal [NX::PartitionChangeOutcome::APPLIED], applied.partitions.map(&:outcome).uniq
      assert_equal 1, applied.partitions.sum(&:rows_changed)

      relay = "signals_#{deduplicator}"
      RubySuite.wait_until('the relay did not keep four readings') do
        records_kept(relay, 'state.reading >= 0') == 4
      end
      # Dividing by the reading fails for the sensor whose reading is zero, which keeps its record.
      updated = execute("UPDATE RELAY #{relay} MATERIALIZED STATE record SET reading = 100 / state.reading;")
      assert_equal NX::Disposition::FAILED, updated.disposition
      report = updated.state_change
      assert_equal ['RELAY', relay], [report.entity_kind, report.entity]
      assert_equal ['record', NX::StateChangeOperation::UPDATE], [report.table, report.operation]
      assert_equal [NX::StateChangeFailure::ASSIGNMENT_FAILED], report.failed_branches.map(&:failure)
      assert_equal 3, report.partitions.sum(&:rows_changed)
      assert_equal 1, records_kept(relay, 'state.reading = 0')
      assert_equal 3, records_kept(relay, 'state.reading > 10')
      assert_nil execute('SHOW NODES;').state_change

      # Stateful inferencer UPDATE and DELETE in a dedicated domain so cluster.domain keeps no resources.
      infer_domain = "#{cluster.domain}_#{unique('infer')}"
      completed("CREATE UNPACED DOMAIN #{infer_domain};")
      infer = cluster.connect(domain: infer_domain)
      begin
        completed('CREATE RESOURCE inference;', infer)
        upload = infer.prepare("UPLOAD RESOURCE inference VERSION '#{cluster.onnx_fixtures}';")
        uploaded = infer.execute(upload, cancel: RubySuite.deadline)
        assert_equal NX::Disposition::COMPLETED, uploaded.disposition, uploaded.message
        [
          'CREATE SCHEMA feat ( sensor U32, x F32, y F32 );',
          'CREATE SCHEMA scored ( score ARRAY<F32, 1> );',
          'CREATE SCHEMA running_state ( total ARRAY<F32, 2> );',
          'CREATE SCHEMA sensor_key ( sensor U32 );',
          'CREATE PARAMETRIZER by_sensor SCHEMA sensor_key TTL 1h PARTITIONS 2 MAX BRANCHES 64 EVICT LRU;',
          'CREATE RELAY feats SCHEMA feat PARAMETRIZED BY by_sensor;',
          'CREATE RELAY scores SCHEMA scored PARAMETRIZED BY by_sensor;',
          'CREATE CLIENT PRODUCER INGESTOR feats_in FROM SCHEMA feat ' \
          'MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s ON QUIESCE SUSPEND ' \
          'TIMESTAMP NOW TO feats INHERIT ALL PARAMETRIZED BY by_sensor SET sensor = message.sensor FLUSH IMMEDIATE;',
          'CREATE INFERENCER running FROM feats ' \
          "USING RESOURCE inference VERSION 1 FILE 'running_sum.onnx' WORKING MEMORY RELEASED " \
          "INPUTS { 'features' DENSE TENSOR<F32>[2] = [input.x, input.y], 'state_in' DENSE TENSOR<F32>[2] = state.total } " \
          "STATE SCHEMA running_state INITIALIZE { total = [1.0, 10.0] } SAVE { total = 'state_out' DENSE TENSOR<F32>[2] } " \
          "OUTPUT SCHEMA { 'score' DENSE TENSOR<F32>[1] } PARAMETRIZED BY by_sensor " \
          'TO scores SET score = score FLUSH IMMEDIATE;',
          'START;'
        ].each { |statement| completed(statement, infer) }
        fields = NX::Fields.new
        fields.add('sensor', NX::FieldType::U32)
        fields.add('x', NX::FieldType::F32)
        fields.add('y', NX::FieldType::F32)
        writing = infer.open_ingestor(infer_domain, 'feats_in', fields,
                                      batches: 1, bytes: 1 << 20, cancel: RubySuite.deadline)
        begin
          builder = NX::BatchBuilder.new(writing.schema, 2)
          builder.fixed(0, 0, [1, 2].pack('L2'))
          builder.fixed(1, 0, [1.0, 100.0].pack('f2'))
          builder.fixed(2, 0, [10.0, 1000.0].pack('f2'))
          outcome = writing.rejoin(writing.submit(builder.finish, cancel: RubySuite.deadline), cancel: RubySuite.deadline)
          assert_equal NX::SubmissionResult::COMPLETED, outcome.result
        ensure
          writing.close(cancel: RubySuite.deadline)
        end
        infer_rows = lambda do |where|
          completed("SHOW INFERENCER running STATE state #{where} FORMAT JSON;", infer)
            .state_inspection.table.rows
        end
        RubySuite.wait_until('the inferencer carrying two branch states') { infer_rows.call('') == 2 }
        updated_infer = completed(
          'UPDATE INFERENCER running STATE state SET total = [50.0, 500.0] WHERE branch.sensor = 1;',
          infer
        ).state_change
        assert_equal ['INFERENCER', 'running'], [updated_infer.entity_kind, updated_infer.entity]
        assert_equal ['state', NX::StateChangeOperation::UPDATE], [updated_infer.table, updated_infer.operation]
        assert_equal 1, updated_infer.partitions.sum(&:rows_changed)
        assert_equal 1, infer_rows.call('WHERE max(state.total) > 400.0 AND max(state.total) < 600.0')

        deleted_infer = completed(
          'DELETE INFERENCER running STATE state WHERE branch.sensor = 2;',
          infer
        ).state_change
        assert_equal ['INFERENCER', 'running'], [deleted_infer.entity_kind, deleted_infer.entity]
        assert_equal ['state', NX::StateChangeOperation::DELETE], [deleted_infer.table, deleted_infer.operation]
        assert_equal 1, deleted_infer.partitions.sum(&:rows_changed)
        assert_equal 1, infer_rows.call('')
      ensure
        infer.close
      end
    end

    def test_a_sync_report_says_how_far_each_partition_came
      domain = "#{cluster.domain}_#{unique('sync')}"
      emitter = unique('receipts')
      completed("CREATE UNPACED DOMAIN #{domain};")
      owner = cluster.connect(domain: domain)
      begin
        completed('START;', owner)
        [
          "CREATE SCHEMA row_#{emitter} ( id U32 );",
          "CREATE RELAY rows_#{emitter} SCHEMA row_#{emitter} UNPARAMETRIZED;",
          "CREATE CLIENT CONSUMER EMITTER #{emitter} FROM rows_#{emitter} TO SCHEMA row_#{emitter} " \
          'MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s ' \
          'INHERIT ALL BATCH MAX MESSAGES 16 MAX SIZE 1MiB FLUSH IMMEDIATE;'
        ].each { |statement| completed(statement, owner) }
        rows_held_by_a_reorderer(owner, domain) do |reorderer, _ordered|
          # ANCHOR: sync_report
          outcome = execute('SYNC DURABLE TO OWNER;', owner)
          assert_instance_of NX::Outcome, outcome
          assert_equal NX::Disposition::COMPLETED, outcome.disposition, outcome.message
          report = outcome.sync_report
          assert_instance_of NX::SyncReport, report
          assert_equal domain, report.domain
          assert_equal NX::SyncLevel::DURABLE_TO_OWNER, report.level
          assert_equal NX::SyncEnding::REACHED, report.ending
          report.partitions.each do |partition|
            assert_instance_of NX::PartitionSync, partition
            assert_equal NX::PartitionSyncOutcome::REACHED, partition.outcome
            refute_nil partition.owner
          end
          # What an emitter has not sent yet has no saved form, so no SYNC covers it.
          assert_equal 1, report.unsaved.length
          kept = report.unsaved.fetch(0)
          assert_instance_of NX::UnsavedStates, kept
          assert_equal ['EMITTER', emitter], [kept.entity_kind, kept.entity]
          assert_equal [NX::OwnershipStateComponent::EMITTER_UNCOMMITTED_RECORDS], kept.states
          # ANCHOR_END: sync_report
          assert_nil report.level_replicas
          assert_nil report.cancel_after_nanos
          entities = report.partitions.map do |partition|
            assert_instance_of NX::PartitionSync, partition
            assert_equal NX::InspectionUnitKind::SINGLE, partition.unit_kind
            assert_nil partition.unit_index
            assert_equal 0, partition.asked
            assert_nil partition.waiting_for
            assert_nil partition.failure
            [partition.entity_kind, partition.entity]
          end
          assert_equal [['EMITTER', emitter], ['INGESTOR', "readings_in_#{reorderer}"], ['REORDERER', reorderer]], entities
          completed('ALTER CLUSTER SET RUNTIME_STATE_REPLICA_COUNT = 8;', owner)
          begin
            RubySuite.wait_until('no partition waited for more servers') do
              every_partition_waits_for_more_servers?(owner)
            end
          ensure
            completed('ALTER CLUSTER SET RUNTIME_STATE_REPLICA_COUNT = 0;', owner)
          end
          assert_nil completed('STOP;', owner).sync_report
        end
      ensure
        owner.close
      end
    end

    private

    # What the ingestor of a Kafka topic and its relay are planned to need while no broker has said
    # how many partitions the topic has, which none does before the domain starts: the bytes, whether
    # it can be more, and what the figure stands on.
    def memory_pending_before_a_broker_answers(owner)
      [
        'CREATE SCHEMA customer_key ( customer STRING );',
        'CREATE PARAMETRIZER by_customer SCHEMA customer_key ' \
        'TTL 5m PARTITIONS INHERITED MAX BRANCHES 3000 EVICT LRU;',
        'CREATE RELAY orders SCHEMA purchase PARAMETRIZED BY by_customer;',
        'CREATE WIRE JSON SCHEMA order_wire MODE STRICT ( customer string, amount integer );',
        'CREATE WIRE JSON CODEC order_codec FROM WIRE SCHEMA order_wire TO SCHEMA purchase;',
        "CREATE KAFKA CLIENT broker CONFIG { 'bootstrap.servers' = '127.0.0.1:9' };"
      ].each { |statement| assert_nil completed(statement, owner).memory_warnings }
      warnings = completed(
        "CREATE KAFKA TOPIC INGESTOR orders_in FROM broker TOPIC 'orders' OFFSET BY DOMAIN " \
        'INSTANCES PER TRANSPORT PARTITION MODE NO ACK ON QUIESCE SUSPEND ' \
        'DECODE USING order_codec MEMORY REQUEST 2MiB ' \
        'TO orders INHERIT ALL PARAMETRIZED BY by_customer SET customer = message.customer ' \
        'FLUSH EACH 1s MAX BATCH SIZE 1MiB;', owner
      ).memory_warnings
      assert_empty warnings.shortfalls
      assert_empty warnings.crowded
      pending = {}
      warnings.awaiting.each do |awaiting|
        assert_instance_of NX::AwaitingMemory, awaiting
        planned = awaiting.planned
        assert_instance_of NX::PlannedMemory, planned
        pending[[awaiting.entity_kind, awaiting.entity]] = [planned.bytes, planned.at_least, awaiting.basis]
      end
      pending
    end

    # A window processor that asks for memory and limits its state, for up to three customers, and an
    # emitter that writes what the windows give to an HTTP service. No record reaches either.
    def graph_with_a_window_and_a_destination(owner)
      [
        'CREATE SCHEMA purchase ( customer STRING, amount I64 );',
        'CREATE SCHEMA customer_key ( customer STRING );',
        'CREATE PARAMETRIZER by_customer SCHEMA customer_key TTL 5m MAX BRANCHES 3 EVICT LRU;',
        'CREATE RELAY purchases SCHEMA purchase PARAMETRIZED BY by_customer;',
        'CREATE RELAY largest SCHEMA purchase PARAMETRIZED BY by_customer;',
        'CREATE WINDOW PROCESSOR per_hundred FROM purchases WIDTH 100 MESSAGES STEP 100 MESSAGES ' \
        'MAX STATE SIZE 1MiB PARAMETRIZED BY by_customer MEMORY REQUEST 2MiB ' \
        'TO largest SET customer = FIRST(input.customer), amount = MAX(input.amount);',
        "CREATE HTTP CLIENT billing CONFIG { endpoint = 'http://127.0.0.1:9', timeout_ms = 5000 };",
        'CREATE HTTP REQUEST EMITTER invoices FROM largest ATTACHED ' \
        "TO billing METHOD 'POST' PATH '/invoices' ON RESPONSE 2xx OK ON RESPONSE ANY REFUSED " \
        'MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s WITHOUT BODY FLUSH IMMEDIATE;'
      ].each { |statement| completed(statement, owner) }
    end

    # Whether every server answered the memory report, every branch was counted and the rows the
    # reorderer keeps are among what is held.
    def rows_are_measured?(owner, reorderer)
      memory = completed('DESCRIBE DOMAIN;', owner).domain_memory
      return false unless memory.servers.all? { |server| server.unavailable.nil? }
      return false unless memory.branches.all? { |branches| branches.counted && branches.uncounted.empty? }

      memory.graph_nodes.any? { |node| node.entity == reorderer && node.totals.fetch(0).held.bytes.positive? }
    end

    # No customer bought anything yet, so no copy of the window runs on the server it is planned for.
    def assert_window_awaits_its_first_customer(window)
      assert_equal 1, window.servers.length
      on_server = window.servers.fetch(0)
      assert_instance_of NX::GraphNodeOnServer, on_server
      planned = on_server.planned
      assert_instance_of NX::PlannedMemory, planned
      assert_equal [6 << 20, false], [planned.bytes, planned.at_least]
      limits = on_server.holdings.fetch(0).limits
      assert_equal 1, limits.length
      limited = limits.fetch(0)
      assert_instance_of NX::LimitedUse, limited
      assert_equal [0, 0], [limited.copies, limited.used_bytes]
    end

    # The figures of each graph node, of each server and of the graph describe the same bytes, all of
    # them in the servers' RAM, and every server and every branch is among them.
    def assert_report_adds_up(memory)
      assert_instance_of NX::DomainMemory, memory
      memory.graph_nodes.each do |node|
        assert_instance_of NX::GraphNodeMemory, node
        # Nothing is planned for a parametrizer, which holds what its live branches cost.
        assert_equal node.entity_kind == 'PARAMETRIZER', node.plan.nil?, "#{node.entity_kind} #{node.entity}"
        held = node.servers.sum do |on_server|
          refute_nil on_server.holdings, "#{node.entity} on #{on_server.server}"
          on_server.holdings.sum do |holdings|
            assert_instance_of NX::GraphNodeHoldings, holdings
            assert_equal NX::PhysicalMemoryClass::HOST, holdings.memory.memory_class
            assert_equal holdings.own_bytes + holdings.shared_bytes, holdings.held.bytes, node.entity
            holdings.held.bytes
          end
        end
        assert_equal [held], node.totals.map { |total| total.held.bytes }, node.entity
      end
      assert_equal 1, memory.totals.length
      total = memory.totals.fetch(0)
      assert_instance_of NX::MemoryTotal, total
      assert_equal NX::PhysicalMemoryClass::HOST, total.memory_class
      measured = total.held
      assert_instance_of NX::MeasuredMemory, measured
      assert measured.at_least
      assert_equal measured.bytes, memory.servers.sum { |server| bytes_in_ram(server) }
      assert_equal 1, memory.branches.length
      branches = memory.branches.fetch(0)
      assert_instance_of NX::LiveBranches, branches
      assert_equal 0, branches.counted
      branches.uncounted.each do |uncounted|
        assert_instance_of NX::UncountedPartitions, uncounted
        flunk "#{uncounted.reason}: #{uncounted.partitions} of #{uncounted.server}, #{uncounted.detail}"
      end
      assert_empty memory.crowded
    end

    # What the graph holds on one server, which has nothing but its RAM.
    def bytes_in_ram(server)
      assert_instance_of NX::ServerMemory, server
      assert_nil server.unavailable, server.server
      reading = server.reading
      assert_instance_of NX::ServerReading, reading
      assert_operator reading.held_bytes, :<=, reading.data_limit_bytes
      assert_instance_of NX::MemoryRoom, reading.room
      assert_equal 1, reading.memories.length
      in_ram = reading.memories.fetch(0)
      assert_instance_of NX::HeldInMemory, in_ram
      ram = in_ram.memory
      assert_instance_of NX::PhysicalMemory, ram
      assert_equal NX::PhysicalMemoryClass::HOST, ram.memory_class
      assert_nil ram.gpu
      assert_nil ram.gpu_instance
      in_ram.held.bytes
    end

    # How many of the records the relay keeps satisfy the condition.
    def records_kept(relay, condition)
      completed("SHOW RELAY #{relay} MATERIALIZED STATE record WHERE #{condition} FORMAT JSON;")
        .state_inspection.table.rows
    end

    # A deduplicator that has let one reading of each of four sensors through and remembers it in the
    # sensor's own branch, where relay signals_<name> keeps the reading as its record. The first
    # sensor's reading is zero. Returns the deduplicator's name.
    def readings_seen_by_a_deduplicator
      deduplicator = unique('seen')
      [
        "CREATE SCHEMA signal_#{deduplicator} ( sensor U32, reading I64 );",
        "CREATE SCHEMA sensor_#{deduplicator} ( sensor U32 );",
        "CREATE SCHEMA reading_key_#{deduplicator} ( reading I64 );",
        "CREATE PARAMETRIZER by_sensor_#{deduplicator} SCHEMA sensor_#{deduplicator} " \
        'TTL 1h PARTITIONS 2 MAX BRANCHES 64 EVICT LRU;',
        "CREATE RELAY signals_#{deduplicator} SCHEMA signal_#{deduplicator} " \
        "PARAMETRIZED BY by_sensor_#{deduplicator} WITH MATERIALIZED STATE LAST BY TIMESTAMP;",
        "CREATE RELAY fresh_#{deduplicator} SCHEMA signal_#{deduplicator} " \
        "PARAMETRIZED BY by_sensor_#{deduplicator};",
        "CREATE CLIENT PRODUCER INGESTOR signals_in_#{deduplicator} FROM SCHEMA signal_#{deduplicator} " \
        'MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s ON QUIESCE SUSPEND ' \
        "TIMESTAMP NOW TO signals_#{deduplicator} INHERIT ALL " \
        "PARAMETRIZED BY by_sensor_#{deduplicator} SET sensor = message.sensor FLUSH IMMEDIATE;",
        "CREATE DEDUPLICATOR #{deduplicator} FROM signals_#{deduplicator} " \
        "DEDUPLICATE ON SCHEMA reading_key_#{deduplicator} INHERIT reading MAX TIME 1h " \
        "PARAMETRIZED BY by_sensor_#{deduplicator} TO fresh_#{deduplicator} INHERIT ALL FLUSH IMMEDIATE;"
      ].each { |statement| completed(statement) }
      fields = NX::Fields.new
      fields.add('sensor', NX::FieldType::U32)
      fields.add('reading', NX::FieldType::I64)
      writing = session.open_ingestor(cluster.domain, "signals_in_#{deduplicator}", fields,
                                      batches: 1, bytes: 1 << 20, cancel: RubySuite.deadline)
      begin
        builder = NX::BatchBuilder.new(writing.schema, 4)
        builder.fixed(0, 0, [1, 2, 3, 4].pack('L4'))
        builder.fixed(1, 0, [0, 4, 5, 8].pack('q4'))
        submission = writing.submit(builder.finish, cancel: RubySuite.deadline)
        outcome = writing.rejoin(submission, cancel: RubySuite.deadline)
        assert_equal NX::SubmissionResult::COMPLETED, outcome.result
      ensure
        writing.close(cancel: RubySuite.deadline)
      end
      deduplicator
    end

    # Asks for more replicas than the cluster has servers, which only the statement's own limit ends.
    # A partition that was still saving then waited for that, so the caller asks again.
    def every_partition_waits_for_more_servers?(owner)
      # ANCHOR: sync_report_cancelled
      outcome = execute('SYNC IN MEMORY TO 8 REPLICAS CANCEL AFTER 1s;', owner)
      assert_equal NX::Disposition::FAILED, outcome.disposition
      report = outcome.sync_report
      assert_instance_of NX::SyncReport, report
      assert_equal NX::SyncEnding::CANCELLED_BY_LIMIT, report.ending
      waits = report.partitions.map do |partition|
        assert_instance_of NX::PartitionSync, partition
        assert_equal NX::PartitionSyncOutcome::CANCELLED, partition.outcome
        assert_operator partition.confirmed, :<, partition.asked
        partition.waiting_for
      end
      # ANCHOR_END: sync_report_cancelled
      assert_equal NX::SyncLevel::IN_MEMORY_TO_REPLICAS, report.level
      assert_equal 8, report.level_replicas
      assert_equal 1_000_000_000, report.cancel_after_nanos
      assert_equal 3, waits.length
      waits.all? do |wait|
        assert_instance_of NX::SyncWait, wait
        next false unless wait.kind == NX::SyncWaitKind::SERVERS

        # A server beside the owner keeps each copy, and the cluster has at most three.
        assert_operator wait.assigned, :<, 3
        assert_nil wait.states
        assert_nil wait.nodes
        true
      end
    end

    # Two rows a reorderer holds back until its route's hourly flush, published through a client
    # ingestor whose producer stays open with their submission pending. Yields the reorderer's name and
    # the name of the relay it writes to.
    def rows_held_by_a_reorderer(owner, domain)
      reorderer = unique('held')
      ordered = "ordered_#{reorderer}"
      [
        "CREATE SCHEMA reading_#{reorderer} ( id U32 );",
        "CREATE RELAY readings_#{reorderer} SCHEMA reading_#{reorderer} UNPARAMETRIZED;",
        "CREATE RELAY #{ordered} SCHEMA reading_#{reorderer} UNPARAMETRIZED;",
        "CREATE CLIENT PRODUCER INGESTOR readings_in_#{reorderer} FROM SCHEMA reading_#{reorderer} " \
        'MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s ON QUIESCE SUSPEND ' \
        "TIMESTAMP NOW TO readings_#{reorderer} INHERIT ALL UNPARAMETRIZED " \
        'FLUSH IMMEDIATE;',
        "CREATE REORDERER #{reorderer} FROM readings_#{reorderer} BY SCHEMA reading_#{reorderer} " \
        'INHERIT id MAX TIME 1h ' \
        "UNPARAMETRIZED TO #{ordered} INHERIT ALL FLUSH EACH 1h MAX BATCH SIZE 1MiB;"
      ].each { |statement| completed(statement, owner) }
      fields = NX::Fields.new
      fields.add('id', NX::FieldType::U32)
      writing = owner.open_ingestor(domain, "readings_in_#{reorderer}", fields,
                                    batches: 1, bytes: 1 << 20, cancel: RubySuite.deadline)
      begin
        builder = NX::BatchBuilder.new(writing.schema, 2)
        builder.fixed(0, 0, [1, 2].pack('L2'))
        writing.submit(builder.finish, cancel: RubySuite.deadline)
        RubySuite.wait_until('the reorderer did not hold both rows') do
          state = execute("SHOW REORDERER #{reorderer} STATE pending FORMAT JSON;", owner)
          table = state.state_inspection&.table
          !table.nil? && table.rows == 2
        end
        yield reorderer, ordered
      ensure
        writing.close(cancel: RubySuite.deadline)
      end
    end
  end
end
