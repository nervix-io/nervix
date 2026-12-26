# frozen_string_literal: true

module RubySuite
  class NoticesTest < ClusterTest
    def test_a_junction_message_error_is_a_classified_runtime_notice
      assert_instance_of NX::Session, session
      prefix = unique('notice')
      scorer = "#{prefix}_scorer"
      completed("CREATE RELAY #{prefix}_readings SCHEMA suite_row UNPARAMETRIZED;")
      completed("CREATE RELAY #{prefix}_ratios SCHEMA suite_row UNPARAMETRIZED;")
      completed("CREATE CLIENT PRODUCER INGESTOR #{prefix}_in FROM SCHEMA suite_row " \
                'MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s ' \
                "ON QUIESCE SUSPEND TIMESTAMP NOW TO #{prefix}_readings INHERIT ALL UNPARAMETRIZED " \
                'FLUSH IMMEDIATE;')
      # The divisor is always zero, so the junction's route fails every row it receives.
      completed("CREATE JUNCTION #{scorer} FROM #{prefix}_readings UNPARAMETRIZED TO #{prefix}_ratios " \
                'INHERIT ALL SET amount = input.amount / (input.amount - input.amount) ' \
                'FLUSH IMMEDIATE;')
      # A notice reaches only the sessions open when it is published, so this session was opened
      # before the row is submitted.
      writing = producer(session, "#{prefix}_in")
      # ANCHOR: runtime_notice
      submission = writing.submit(build(writing.schema, 401), cancel: RubySuite.deadline)
      settled = writing.rejoin(submission, cancel: RubySuite.deadline)
      # The route fails the row and reports its error.
      assert_equal NX::SubmissionResult::ROW_OUTCOMES, settled.result
      assert_equal [[0, NX::SubmissionRowResult::REJECTED]], settled.incomplete.map { |row| [row.row, row.result] }
      token = RubySuite.deadline
      notice = nil
      loop do
        notice = session.next_notice(cancel: token)
        assert_instance_of NX::Notice, notice
        # Other notices may come first: select by the typed fields, never by the text.
        break if notice.error_node == scorer
      end
      assert_instance_of NX::Notice, notice
      assert_equal NX::NoticeKind::RUNTIME, notice.kind
      assert_equal NX::NoticeLevel::ERROR, notice.level
      assert_equal 'evaluation', notice.error_class
      assert_equal 'junction', notice.error_node_kind
      # The text is for display; this check only shows what it says.
      assert_includes notice.message, "junction '#{scorer}' message error in domain '#{cluster.domain}'"
      # ANCHOR_END: runtime_notice
    end

    def test_a_record_too_large_for_its_destination_is_a_destination_limit_notice
      prefix = unique('audit')
      emitter = "#{prefix}_log"
      completed("CREATE RELAY #{prefix}_rows SCHEMA suite_row UNPARAMETRIZED;")
      completed("CREATE SCHEMA #{prefix}_event (facility U8, severity U8, message STRING);")
      completed("CREATE SYSLOG CODEC #{prefix}_codec TO SCHEMA #{prefix}_event;")
      # The emitter refuses the record before it sends anything, so nothing listens at the address.
      completed("CREATE SYSLOG CLIENT #{prefix}_collector " \
                "CONFIG { 'protocol' = 'udp', 'addr' = '127.0.0.1:1' };")
      # A datagram carries at most 65,507 bytes, and the message alone is longer than that.
      completed("CREATE SYSLOG COLLECTOR EMITTER #{emitter} FROM #{prefix}_rows TO #{prefix}_collector " \
                "MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING #{prefix}_codec " \
                "SET facility = CAST::< U8 >(1), severity = CAST::< U8 >(3), message = repeat('x', 65508) " \
                'FLUSH IMMEDIATE;')
      completed("CREATE CLIENT PRODUCER INGESTOR #{prefix}_in FROM SCHEMA suite_row " \
                'MODE ACK SEQUENTIAL ACK TIMEOUT 60s RETRY POLICY BACKOFF 100ms MAX 1s ' \
                "ON QUIESCE SUSPEND TIMESTAMP NOW TO #{prefix}_rows INHERIT ALL UNPARAMETRIZED " \
                'FLUSH IMMEDIATE;')
      writing = producer(session, "#{prefix}_in")
      submission = writing.submit(build(writing.schema, 402), cancel: RubySuite.deadline)
      settled = writing.rejoin(submission, cancel: RubySuite.deadline)
      assert_equal NX::SubmissionResult::ROW_OUTCOMES, settled.result
      assert_equal [[0, NX::SubmissionRowResult::REJECTED]], settled.incomplete.map { |row| [row.row, row.result] }
      token = RubySuite.deadline
      notice = session.next_notice(cancel: token)
      notice = session.next_notice(cancel: token) until notice.error_node == emitter
      assert_equal NX::NoticeKind::RUNTIME, notice.kind
      assert_equal NX::NoticeLevel::ERROR, notice.level
      # The class names the destination's own limit, not the general `limit` it refines.
      assert_equal 'destination_limit', notice.error_class
      assert_equal 'emitter', notice.error_node_kind
      assert_includes notice.message, "emitter '#{emitter}' message error in domain '#{cluster.domain}'"
    end

    def test_notice_waits_end_at_their_deadline_or_from_another_thread
      assert_instance_of NX::Session, session
      # A wait returns any notice that arrives first, and ends at its deadline when none does.
      RubySuite.wait_until('no notice wait ended at its deadline') do
        session.next_notice(cancel: NX::Cancel.new(deadline: 0.1))
        false
      rescue NX::DeadlineError
        true
      end
      # ANCHOR: notice_thread
      token = NX::Cancel.new(deadline: WAIT)
      reader = Thread.new do
        # Read notices on their own thread until the application cancels the wait.
        loop { session.next_notice(cancel: token) }
      rescue NX::CancelledError => error
        error
      end
      token.trigger
      assert reader.join(WAIT), 'a cancelled notice wait did not end'
      assert_equal NX::FailureKind::CANCELLED, reader.value.kind
      # ANCHOR_END: notice_thread
    ensure
      token&.trigger
      reader&.join(WAIT)
    end
  end
end
