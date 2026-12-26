# encoding: UTF-8
# frozen_string_literal: true

# The peer answers the public wire; no Ruby object is ever called from its runtime worker.
module RubyLifetime
  NX = Nervix::Client
  def self.connect
    NX::Session.connect(URI, domain: nil, username: nil, password: nil, tls: nil,
                        ca_certificate: nil, seeds: nil, connect_timeout: nil,
                        request_timeout: 10, retry_timeout: nil, backup_wait_timeout: nil, cancel: nil)
  end

  def self.run
    session = connect
    execution = session.prepare('SHOW DOMAINS;', cancel: nil)
    reference = execution.reference
    fields = NX::Fields.new
    fields.add('id', NX::FieldType::U32)
    token = NX::Cancel.new(deadline: 10)
    producer = session.open_ingestor('ruby_test', 'input', fields, batches: 2, bytes: 4096, cancel: token)
    weak = WeakRef.new(session)
    session.close
    RubyBoundary.failure(NX::ClosedError) { session.prepare('SHOW DOMAINS;', cancel: nil) }
    session = nil
    GC.start(full_mark: true, immediate_sweep: true)
    GC.compact
    RubyBoundary.check(!weak.weakref_alive?, 'the producer kept the Ruby session object alive')
    RubyBoundary.check(execution.reference == reference, 'collection changed the prepared execution')
    RubyBoundary.check(producer.state == NX::EndpointState::ACTIVE, 'the producer lost its runtime')
    builder = NX::BatchBuilder.new(producer.schema, 2)
    builder.fixed(0, 0, [4_294_967_295, 42].pack('L*'))
    id = producer.submit(builder.finish, cancel: nil)
    result = producer.rejoin(id, cancel: token)
    RubyBoundary.check(result.result == NX::SubmissionResult::ROW_OUTCOMES, 'an orphaned producer did not read row outcomes')
    RubyBoundary.check(result.row_count == 2 && result.incomplete.length == 1, 'the submission keeps two original positions')
    row = result.incomplete.fetch(0)
    RubyBoundary.check(row.row == 1 && row.result == NX::SubmissionRowResult::REJECTED, 'only the second row failed')
    RubyBoundary.check(!row.message.empty?, 'the rejected row carries a diagnostic')
    RubyBoundary.failure(NX::TypeMismatchError) { result.refusal }
    producer.close(cancel: token)
    RubyBoundary.check(producer.state == NX::EndpointState::CLOSED, 'the retained producer did not close')

    session = connect
    producer = session.open_ingestor('ruby_test', 'input', fields, batches: 2, bytes: 4096, cancel: token)
    id = producer.submit_ipc('malformed result', cancel: token)
    result = producer.rejoin(id, cancel: token)
    RubyBoundary.check(result.result == NX::SubmissionResult::OUTCOME_UNKNOWN, 'a missing first part leaves the batch unknown')
    RubyBoundary.check(result.uncertainty == NX::Uncertainty::SESSION_LOST, 'a malformed sequence closes the exchange')
    RubyBoundary.check(result.incomplete.empty?, 'the unknown outcome has no row results')
  end
end
RubyLifetime.run
