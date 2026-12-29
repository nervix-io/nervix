//! The one-record entry point and the route that waits for branch ownership.
//!
//! Layer: data plane.
//!
//! - **Owns.** Preparing a source record, waiting for its branch decision, and handing admitted
//!   records to the branch runtime.
//! - **Depends on.** The branch table view, route runtime, domain clock and source acknowledgements.
//! - **Must not know.** Plexus text, connector protocols or placement computation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use super::*;
use crate::runtime::parametrizer_partition::BranchOwnershipError;

/// What the route does with a batch once it knows about the batch's branch.
enum AdmittedBatch {
    /// The route buffers the batch for its branch, or for the unparametrized execution.
    Buffer(RelayRecordBatch),
    /// The batch failed or was refused, and its acknowledgements are answered.
    Answered,
    /// An in-place swap woke an owner question on a resting partition; carry these parts to the
    /// local replacement route in arrival order.
    Carry(Vec<RelayRecordBatch>),
    /// An enforced stop ends the route, which refuses the batch, held in these parts, and everything
    /// else.
    Enforced(Vec<RelayRecordBatch>),
}

/// Leave every later row in the route's existing input while only the current record and its
/// acknowledgement wait for a branch. A batch has one branch key, but can have several rows.
pub(super) fn split_first_record_for_place(
    batch: &RelayRecordBatch,
) -> Result<
    (RelayRecordBatch, Option<RelayRecordBatch>),
    Report<super::relay_batch::RelayRecordBatchError>,
> {
    let first = batch.slice(0, 1)?;
    let remainder = (batch.record_batch().num_rows() > 1)
        .then(|| batch.slice(1, batch.record_batch().num_rows() - 1))
        .transpose()?;
    Ok((first, remainder))
}

/// Refuses `batch` for an enforced stop, so that its source sends it again.
pub(super) fn refuse_batch_for_stop(batch: &RelayRecordBatch) {
    for ack in &batch.acks {
        ack.no_ack(ENFORCED_ROUTE_STOP);
    }
}

/// Refuses `batch`, whose branch the ending route `ingestor` could not learn, so that its source
/// sends it again.
pub(super) fn refuse_unnamed_batch(
    domain: &DomainName,
    ingestor: &IngestorName,
    batch: &RelayRecordBatch,
    error: &Report<BranchOwnershipError>,
) {
    debug!(
        domain = domain.as_str(),
        ingestor = ingestor.as_str(),
        scope = %BranchScope::from(&batch.key),
        error = %format_args!("{error:#}"),
        "an ending route refused a batch of a branch it does not know"
    );
    for ack in &batch.acks {
        ack.no_ack(UNNAMED_BRANCH_AT_ROUTE_STOP);
    }
}

impl IngestorRouteTask {
    /// Reports a failure of the route this task buffers, which names no row, and refuses `acks`.
    pub(super) fn handle_batch_failure<C: error_stack::Context>(
        &self,
        acks: &[AckSet],
        error: &Report<C>,
    ) {
        if self.template.branch.owner.node.kind == ModelKind::Ingestor {
            self.runtime_handle.handle_batch_failure_for_acks(
                &self.domain,
                &NodeRef::new(self.template.branch.owner.node.kind, &self.ingestor),
                acks.iter(),
                // The entrypoint's own route machinery failed, as a processor's internal error.
                MessageErrorClass::INTERNAL,
                error,
            );
        } else {
            self.runtime_handle
                .handle_internal_processor_error_for_acks(
                    &self.domain,
                    self.template.branch.owner.node.kind,
                    &self.ingestor,
                    acks.iter(),
                    error,
                );
        }
    }

    pub(in crate::runtime) async fn prepare_input(
        &self,
        input: EntrypointInput,
    ) -> Vec<RelayRecordBatch> {
        let branches = match prepare_parametrized_entrypoint_input(
            &self.executor,
            &self.remote_ack_timing,
            input,
            self.template.ack_boundary,
        )
        .await
        {
            Ok(branches) => branches,
            Err(failure) => {
                self.handle_batch_failure(
                    &failure.preserved,
                    &failure
                        .error
                        .change_context(BranchEntrypointError::PrepareRouteInput),
                );
                return Vec::new();
            }
        };
        let mut prepared = Vec::with_capacity(branches.len());
        for branch in branches {
            nervix_primitives::task::consume_budget().await;
            match branch {
                Ok(batch) => prepared.push(batch),
                Err(failure) => self.handle_batch_failure(
                    &failure.preserved,
                    &failure
                        .error
                        .change_context(BranchEntrypointError::PrepareBranchBatch),
                ),
            }
        }
        prepared
    }

    /// Hands the buffer of `key` to its branch, once the branch supervisor can take it. A supervisor
    /// that an enforced stop ended takes nothing more, so the batch is refused for that stop.
    async fn flush_key(&mut self, key: &Option<BranchKey>, ending: &watch::Receiver<RouteEnding>) {
        let Some(pending) = self.pending.remove(key) else {
            return;
        };
        // The hand-over counts the batch before the route stops counting it, so the node holds it
        // as work until its branch has dispatched it into the root relay.
        let work = NodeQuiesceWorkGuard::begin(self.quiesce.counters());
        self.quiesce.remove_batches(pending.batches.len());
        let acks = pending
            .batches
            .iter()
            .flat_map(|batch| batch.acks.iter().cloned())
            .collect::<Vec<_>>();
        let batch = match RelayRecordBatch::concat(pending.batches) {
            Ok(batch) => batch,
            Err(error) => {
                self.handle_batch_failure(
                    &acks,
                    &error.change_context(RouteOutputError::Concatenate {
                        relay: self.template.branch.root_relay.clone(),
                    }),
                );
                return;
            }
        };
        if let Err(error) = self
            .branch_sender
            .send(Box::new(BranchHandOver { batch, work }))
            .await
        {
            let BranchHandOver { batch, work } = *error.0;
            let enforced = ending.borrow().stop() == Some(RouteStop::Now);
            if enforced {
                refuse_batch_for_stop(&batch);
            } else {
                self.handle_batch_failure(
                    &batch.acks,
                    &Report::new(RouteOutputError::Forward {
                        relay: self.template.branch.root_relay.clone(),
                    }),
                );
            }
            // The refused batch leaves the node's count only once its refusal is reported.
            drop(work);
        }
    }

    fn carried_key(&self) -> CarriedRouteKey {
        CarriedRouteKey {
            domain: self.domain.clone(),
            owner: self.template.branch.owner.clone(),
            root_relay: self.template.branch.root_relay.clone(),
        }
    }

    fn finish_carried(&mut self, stop: RouteStop) {
        if self.carried.is_empty() {
            return;
        }
        if stop == RouteStop::ReplaceInPlace {
            self.runtime_handle
                .store_carried_route_items(self.carried_key(), std::mem::take(&mut self.carried));
            return;
        }
        let reason = if stop == RouteStop::Now {
            ENFORCED_ROUTE_STOP
        } else {
            UNNAMED_BRANCH_AT_ROUTE_STOP
        };
        for item in self.carried.drain(..) {
            if !item.is_abandoned() {
                item.refuse(reason);
            }
        }
    }

    /// Takes `input` into the route's branch buffers, once the branch of each of its batches is
    /// known. Returns whether the route goes on: an enforced stop that ended it meanwhile refused
    /// what was left of the input.
    pub(super) async fn accept(
        &mut self,
        input: EntrypointInput,
        domain_clock: &DomainClock,
        ending: &watch::Receiver<RouteEnding>,
    ) -> bool {
        if self.carrying {
            self.carried.push_back(CarriedRouteItem::Raw(input));
            return true;
        }
        let mut prepared = self.prepare_input(input).await.into_iter();
        while let Some(batch) = prepared.next() {
            nervix_primitives::task::consume_budget().await;
            match self.admit(batch, domain_clock, ending).await {
                AdmittedBatch::Buffer(batch) => {
                    self.accept_prepared(batch, domain_clock, ending).await;
                }
                AdmittedBatch::Answered => {}
                AdmittedBatch::Carry(batches) => {
                    self.flush_all(ending).await;
                    self.carrying = true;
                    self.carried.extend(
                        batches
                            .into_iter()
                            .chain(prepared)
                            .map(CarriedRouteItem::Prepared),
                    );
                    return true;
                }
                AdmittedBatch::Enforced(held) => {
                    for refused in held.into_iter().chain(prepared) {
                        refuse_batch_for_stop(&refused);
                    }
                    return false;
                }
            }
        }
        true
    }

    /// Accepts one already-prepared batch carried over from an outgoing copy of this route.
    async fn accept_carried_prepared(
        &mut self,
        batch: RelayRecordBatch,
        domain_clock: &DomainClock,
        ending: &watch::Receiver<RouteEnding>,
    ) -> bool {
        if self.carrying {
            self.carried.push_back(CarriedRouteItem::Prepared(batch));
            return true;
        }
        match self.admit(batch, domain_clock, ending).await {
            AdmittedBatch::Buffer(batch) => {
                self.accept_prepared(batch, domain_clock, ending).await;
                true
            }
            AdmittedBatch::Answered => true,
            AdmittedBatch::Carry(batches) => {
                self.flush_all(ending).await;
                self.carrying = true;
                self.carried
                    .extend(batches.into_iter().map(CarriedRouteItem::Prepared));
                true
            }
            AdmittedBatch::Enforced(held) => {
                for refused in held {
                    refuse_batch_for_stop(&refused);
                }
                false
            }
        }
    }

    /// Learns the branch of `batch`, and counts the batch in it, before the route buffers it: a
    /// branch this node knows is told that it took input, and any other key is placed by the owner
    /// of its partition first.
    async fn admit(
        &self,
        batch: RelayRecordBatch,
        domain_clock: &DomainClock,
        ending: &watch::Receiver<RouteEnding>,
    ) -> AdmittedBatch {
        let branch_key = batch.key.clone();
        let (Some(parametrizer), Some(key)) = (
            self.template.branch.parametrizer.as_ref(),
            branch_key.as_ref(),
        ) else {
            return AdmittedBatch::Buffer(batch);
        };
        let accepted_at = match domain_clock.snapshot() {
            Ok(snapshot) => snapshot.now(),
            Err(error) => {
                self.handle_batch_failure(
                    &batch.acks,
                    &error.change_context(BranchEntrypointError::AcceptedInputClock),
                );
                return AdmittedBatch::Answered;
            }
        };
        let question = OwnerQuestion {
            runtime_handle: &self.runtime_handle,
            domain: &self.domain,
            ingestor: &self.ingestor,
            parametrizer,
            key,
            accepted_at,
            ending,
        };
        let mut counted =
            self.runtime_handle
                .count_entrypoint_input(&self.domain, parametrizer, key);
        while let Ok(Some(hold)) = counted {
            nervix_primitives::task::consume_budget().await;
            match question.report(hold).await {
                ReportedActivity::Settled(branch) => return self.settle(batch, None, branch),
                ReportedActivity::Changed(current) => counted = current,
            }
        }
        // The source may have delivered several records in one input. Only the first record and its
        // acknowledgement enter this wait; the remainder stays behind it in the input already held
        // by this route.
        let (first, remainder) = match split_first_record_for_place(&batch) {
            Ok(parts) => parts,
            Err(error) => {
                self.handle_batch_failure(
                    &batch.acks,
                    &error.change_context(BranchEntrypointError::PrepareBranchBatch),
                );
                return AdmittedBatch::Answered;
            }
        };
        drop(batch);
        let branch = question.place().await;
        self.settle(first, remainder, branch)
    }

    /// What the route does with a batch, held as `first` and `remainder`, once `branch` settled the
    /// question about its branch.
    fn settle(
        &self,
        first: RelayRecordBatch,
        remainder: Option<RelayRecordBatch>,
        branch: RouteBranch,
    ) -> AdmittedBatch {
        let hold = match branch {
            RouteBranch::Held(hold) => hold,
            RouteBranch::Unnamed(error) => {
                for refused in std::iter::once(&first).chain(&remainder) {
                    refuse_unnamed_batch(&self.domain, &self.ingestor, refused, &error);
                }
                return AdmittedBatch::Answered;
            }
            RouteBranch::Carry => {
                return AdmittedBatch::Carry(std::iter::once(first).chain(remainder).collect());
            }
            RouteBranch::Enforced => {
                return AdmittedBatch::Enforced(std::iter::once(first).chain(remainder).collect());
            }
        };
        let mut batch = first;
        if let Some(remainder) = remainder {
            // The owner waited for only the first record. Once it answers, keep the existing branch
            // batch together so downstream processors and emitters see the same batch shape they saw
            // before this wait.
            let acks = batch
                .acks
                .iter()
                .chain(remainder.acks.iter())
                .cloned()
                .collect::<Vec<_>>();
            batch = match RelayRecordBatch::concat(vec![batch, remainder]) {
                Ok(batch) => batch,
                Err(error) => {
                    self.handle_batch_failure(
                        &acks,
                        &error.change_context(BranchEntrypointError::PrepareBranchBatch),
                    );
                    return AdmittedBatch::Answered;
                }
            };
        }
        batch.acks.count_in(hold);
        AdmittedBatch::Buffer(batch)
    }

    async fn accept_prepared(
        &mut self,
        mut batch: RelayRecordBatch,
        domain_clock: &DomainClock,
        ending: &watch::Receiver<RouteEnding>,
    ) {
        let key = batch.key.clone();
        let estimated_bytes = batch.estimated_bytes();
        if !self.pending.contains_key(&key) {
            #[cfg(feature = "testing")]
            self.runtime_handle
                .fault_injection()
                .pause_ingestor_branch_buffer_if_armed(
                    &self.domain,
                    &self.template.branch.owner.node,
                    key.as_ref().map(BranchKey::fingerprint),
                )
                .await;
            let snapshot = match domain_clock.snapshot() {
                Ok(snapshot) => snapshot,
                Err(error) => {
                    self.handle_batch_failure(
                        &batch.acks,
                        &error.change_context(RouteOutputError::BufferClock),
                    );
                    return;
                }
            };
            let mut flush_timer = BranchBufferTimer::default();
            if let Err(error) =
                flush_timer.arm_flush(self.template.flush_policy, domain_clock, &snapshot)
            {
                self.handle_batch_failure(
                    &batch.acks,
                    &error.change_context(RouteOutputError::StartFlushDeadline {
                        relay: self.template.branch.root_relay.clone(),
                    }),
                );
                return;
            }
            self.pending.insert(
                key.clone(),
                PendingIngestorRouteBatch {
                    batches: Vec::new(),
                    estimated_bytes: 0,
                    flush_timer,
                    held: self.held.buffer(),
                },
            );
        }
        let pending = self
            .pending
            .get_mut(&key)
            .verified("the branch buffer is inserted above when it is absent");
        pending.estimated_bytes = pending
            .estimated_bytes
            .checked_add(estimated_bytes)
            .assured("both counts estimate bytes of batches this node already holds");
        pending.held.take(&mut batch);
        pending.batches.push(batch);
        let buffered_bytes = pending.estimated_bytes;
        self.quiesce.add_batch();
        if self
            .template
            .flush_policy
            .size_boundary_reached(buffered_bytes)
        {
            self.flush_key(&key, ending).await;
        }
    }

    async fn flush_due(
        &mut self,
        domain_clock: &DomainClock,
        ending: &watch::Receiver<RouteEnding>,
    ) -> BranchBufferTimingResult<()> {
        let snapshot = domain_clock
            .snapshot()
            .map_err(|error| error.change_context(BranchBufferTimingError::LogicalDeadline))?;
        #[cfg_attr(
            nervix_lint,
            expect(
                nervix::branch_inversion,
                reason = "the entry point groups work by branch outside the parametrizer partition; move the work to its branch in https://app.clickup.com/t/86bd1z13v"
            )
        )]
        let mut keys = Vec::new();
        for (key, pending) in &self.pending {
            if pending.flush_timer.is_due(domain_clock, &snapshot)? {
                keys.push(key.clone());
            }
        }
        for key in keys {
            nervix_primitives::task::consume_budget().await;
            self.flush_key(&key, ending).await;
        }
        Ok(())
    }

    async fn flush_all(&mut self, ending: &watch::Receiver<RouteEnding>) {
        #[cfg_attr(
            nervix_lint,
            expect(
                nervix::branch_inversion,
                reason = "the entry point groups work by branch outside the parametrizer partition; move the work to its branch in https://app.clickup.com/t/86bd1z13v"
            )
        )]
        let keys = self.pending.keys().cloned().collect::<Vec<_>>();
        for key in keys {
            nervix_primitives::task::consume_budget().await;
            self.flush_key(&key, ending).await;
        }
    }

    /// Releases every branch buffer for one force-flush generation.
    ///
    /// A generation covers the route input this node already holds, so the messages that are
    /// ready on the channel are accepted into their branch buffers before those buffers are
    /// released. The cut is the count the channel holds when the generation arrives: input that
    /// lands after it belongs to the next generation, so a producing source cannot extend one
    /// flush indefinitely.
    async fn force_flush(
        &mut self,
        input: &mut mpsc::Receiver<EntrypointInput>,
        domain_clock: &DomainClock,
        ending: &watch::Receiver<RouteEnding>,
    ) -> bool {
        let ready = input.len();
        for _ in 0..ready {
            nervix_primitives::task::consume_budget().await;
            let Ok(message) = input.try_recv() else {
                break;
            };
            if !self.accept(message, domain_clock, ending).await {
                return false;
            }
        }
        self.flush_all(ending).await;
        true
    }

    /// Accepts everything the owner already handed this route, then releases every buffer.
    ///
    /// Closing the channel first is what bounds the drain. A source that publishes afterwards
    /// sees a closed route and reports the failure through its own error policy, rather than
    /// adding to a buffer that nothing will publish. An enforced stop that arrives meanwhile ends
    /// the drain and refuses what is left.
    async fn drain_and_flush(
        &mut self,
        input: &mut mpsc::Receiver<EntrypointInput>,
        domain_clock: &DomainClock,
        ending: &watch::Receiver<RouteEnding>,
    ) {
        input.close();
        while let Some(message) = input.recv().await {
            nervix_primitives::task::consume_budget().await;
            if !self.accept(message, domain_clock, ending).await {
                self.refuse_held(input).await;
                return;
            }
        }
        self.flush_all(ending).await;
    }

    /// Refuses, for an enforced stop, every batch this route buffered and every one it has not
    /// taken yet, so nothing it held reaches a branch.
    async fn refuse_held(&mut self, input: &mut mpsc::Receiver<EntrypointInput>) {
        input.close();
        while let Some(message) = input.recv().await {
            nervix_primitives::task::consume_budget().await;
            for ack in message.acks.iter() {
                ack.no_ack(ENFORCED_ROUTE_STOP.to_string());
            }
        }
        for (_, pending) in self.pending.drain() {
            self.quiesce.remove_batches(pending.batches.len());
            for batch in pending.batches {
                for ack in batch.acks.iter() {
                    ack.no_ack(ENFORCED_ROUTE_STOP.to_string());
                }
            }
        }
        for item in self.carried.drain(..) {
            item.refuse(ENFORCED_ROUTE_STOP);
        }
    }

    /// Ends this route as `stop` asks: a planned stop hands everything it holds and has not taken
    /// yet to its branches, an in-place replacement carries batches whose owner rests to the local
    /// successor route, and an enforced stop refuses all of it.
    async fn end(
        &mut self,
        stop: RouteStop,
        input: &mut mpsc::Receiver<EntrypointInput>,
        domain_clock: &DomainClock,
        ending: &watch::Receiver<RouteEnding>,
    ) {
        match stop {
            RouteStop::Finish | RouteStop::ReplaceInPlace | RouteStop::FinishWithDomain => {
                self.drain_and_flush(input, domain_clock, ending).await;
                self.finish_carried(stop);
            }
            RouteStop::Now => self.refuse_held(input).await,
        }
    }

    /// Processes items carried over from an outgoing in-place copy of this route before reading
    /// newly arrived input. Returns `Some(stop)` if the route was told to end while draining.
    async fn drain_initial_carried(
        &mut self,
        domain_clock: &DomainClock,
        ending: &watch::Receiver<RouteEnding>,
        input: &mut mpsc::Receiver<EntrypointInput>,
    ) -> Option<RouteStop> {
        let mut initial = self
            .runtime_handle
            .take_carried_route_items(&self.carried_key());
        while let Some(item) = initial.pop_front() {
            nervix_primitives::task::consume_budget().await;
            let continued = match item {
                CarriedRouteItem::Raw(message) => self.accept(message, domain_clock, ending).await,
                CarriedRouteItem::Prepared(batch) => {
                    self.accept_carried_prepared(batch, domain_clock, ending)
                        .await
                }
            };
            if !continued {
                for refused in initial {
                    refused.refuse(ENFORCED_ROUTE_STOP);
                }
                self.refuse_held(input).await;
                return Some(RouteStop::Now);
            }
            let told = *ending.borrow();
            if let RouteEnding::Ending(stop) = told {
                if stop == RouteStop::Now {
                    for refused in initial {
                        refused.refuse(ENFORCED_ROUTE_STOP);
                    }
                    self.refuse_held(input).await;
                    return Some(RouteStop::Now);
                }
                if self.carrying {
                    self.carried.extend(initial);
                    return Some(stop);
                }
            }
        }
        let told = *ending.borrow();
        if let RouteEnding::Ending(stop) = told {
            return Some(stop);
        }
        None
    }

    /// Whether a route buffer holds a batch no flush has published yet.
    fn holds_output(&self) -> bool {
        self.pending
            .values()
            .any(|pending| !pending.batches.is_empty())
    }

    pub(super) fn flush_deadlines(&self) -> Vec<BranchBufferDeadline> {
        self.pending
            .values()
            .filter_map(|pending| pending.flush_timer.deadline())
            .collect()
    }

    fn pending_acks(&self) -> Vec<AckSet> {
        self.pending
            .values()
            .flat_map(|pending| &pending.batches)
            .flat_map(|batch| batch.acks.iter().cloned())
            .collect()
    }

    pub(super) async fn run(
        mut self,
        mut input: mpsc::Receiver<EntrypointInput>,
        mut ending: watch::Receiver<RouteEnding>,
        mut force_flush: DomainForceFlushParticipant,
    ) {
        let domain_clock = match self.runtime_handle.bind_domain_clock(&self.domain) {
            Ok(clock) => clock,
            Err(error) => {
                self.runtime_handle.events().report_error(format!(
                    "{} '{}' in domain '{}' could not bind its route flush clock: {error:#}",
                    self.template.branch.owner.node.kind.as_str(),
                    self.ingestor.as_str(),
                    self.domain.as_str(),
                ));
                return;
            }
        };
        let ownership_entity = DomainNodeRef::node_in(
            self.domain.clone(),
            self.template.branch.owner.node.kind,
            ModelName::from(&self.template.branch.owner.node.identifier),
        );
        let ownership_freeze = OwnershipHandoffFreezeWatch::for_unit(
            &self.runtime_handle,
            DomainNodeUnitRef::new(ownership_entity, self.template.branch.owner.unit),
        );
        if let Some(stop) = self
            .drain_initial_carried(&domain_clock, &ending, &mut input)
            .await
        {
            if stop != RouteStop::Now {
                self.end(stop, &mut input, &domain_clock, &ending).await;
            }
            return;
        }
        loop {
            nervix_primitives::task::consume_budget().await;
            self.runtime_handle
                .inner
                .fault_injection
                .pause_ingestor_route_poll_if_armed(
                    &self.domain,
                    self.template.branch.owner.node.kind,
                    &RelayName::from(&self.template.branch.owner.node.identifier),
                )
                .await;
            let freeze = ownership_freeze.observe();
            let ownership_frozen = freeze.is_frozen();
            let flush_deadlines = self.flush_deadlines();
            let has_flush_deadlines = !flush_deadlines.is_empty();
            // A planned move freezes an ingestor's unit only once its routes hold nothing, so a
            // frozen route that has nothing buffered and nothing handed to it answers a force flush
            // at once, releasing nothing. A later step of the same move can need the domain's next
            // flush, which starts only once every participant answered this one.
            let answers_flush_frozen = ownership_frozen && input.is_empty() && !self.holds_output();
            nervix_primitives::select! {
                biased;
                changed = ending.changed() => {
                    let stop = match changed {
                        // The runtime that owned this route is gone without asking for an ending,
                        // so the route finishes what it holds.
                        Err(_) => RouteStop::Finish,
                        Ok(()) => match *ending.borrow_and_update() {
                            RouteEnding::Ending(stop) => stop,
                            // What feeds the route ends first, and the route takes what it is
                            // handed meanwhile.
                            RouteEnding::Running | RouteEnding::Announced(_) => continue,
                        },
                    };
                    self.end(stop, &mut input, &domain_clock, &ending).await;
                    break;
                }
                completion = force_flush.changed(), if !ownership_frozen || answers_flush_frozen => {
                    let Ok(completion) = completion else {
                        // The domain's coordinator is gone, so this domain is being torn down and
                        // no later generation can arrive. Release everything this route holds
                        // rather than leaving it for a generation that cannot be requested.
                        self.drain_and_flush(&mut input, &domain_clock, &ending).await;
                        break;
                    };
                    if ownership_frozen {
                        // A message handed over since the loop looked makes the route answer once
                        // it thawed, as a flush takes in what the channel holds first. Dropping the
                        // completion gives the generation's claim back.
                        if input.is_empty() {
                            completion.complete();
                        }
                        continue;
                    }
                    if !self.force_flush(&mut input, &domain_clock, &ending).await {
                        self.refuse_held(&mut input).await;
                        break;
                    }
                    completion.complete();
                    let told = *ending.borrow();
                    if let RouteEnding::Ending(stop) = told {
                        self.end(stop, &mut input, &domain_clock, &ending).await;
                        break;
                    }
                }
                // A frozen entity that still holds output keeps its obligation outstanding rather
                // than publishing into a branch runtime whose state is being captured. Waking on
                // the freeze change is what re-enables the arm above.
                _ = freeze.changed(), if ownership_frozen => {}
                result = wait_for_branch_buffer_deadlines(&domain_clock, flush_deadlines),
                    if has_flush_deadlines =>
                {
                    if let Err(error) = result {
                        let acks = self.pending_acks();
                        self.handle_batch_failure(
                            &acks,
                            &error.change_context(RouteOutputError::WaitFlushDeadline),
                        );
                        self.flush_all(&ending).await;
                        break;
                    }
                    if let Err(error) = self.flush_due(&domain_clock, &ending).await {
                        let acks = self.pending_acks();
                        let relay = self.template.branch.root_relay.clone();
                        self.handle_batch_failure(
                            &acks,
                            &error.change_context(RouteOutputError::InspectFlushDeadline { relay }),
                        );
                        self.flush_all(&ending).await;
                        break;
                    }
                }
                message = input.recv() => {
                    let Some(message) = message else {
                        self.flush_all(&ending).await;
                        let stop = ending.borrow().stop().unwrap_or(RouteStop::Finish);
                        self.finish_carried(stop);
                        break;
                    };
                    if !self.accept(message, &domain_clock, &ending).await {
                        self.refuse_held(&mut input).await;
                        break;
                    }
                    let told = *ending.borrow();
                    if let RouteEnding::Ending(stop) = told {
                        self.end(stop, &mut input, &domain_clock, &ending).await;
                        break;
                    }
                }
            }
        }
    }
}

impl IngestorRouteRuntime {
    pub(in crate::runtime) fn new(
        runtime_handle: Runtime,
        domain: DomainName,
        ingestor: IngestorName,
        template: IngestorRouteTemplate,
        expiration_scan_interval: Duration,
    ) -> Arc<Self> {
        let branch_runtime = BranchExecutionRuntime::new(
            runtime_handle.clone(),
            domain.clone(),
            ingestor.clone(),
            template.branch.clone(),
            expiration_scan_interval,
        );
        let (sender, input) = mpsc::channel(BRANCH_HANDOFF_CAPACITY);
        let (ending, ending_rx) = watch::channel(RouteEnding::Running);
        let runtime = Arc::new(Self {
            sender,
            ending,
            task: nervix_primitives::sync::blocking::Mutex::new(None),
            branch_runtime: branch_runtime.clone(),
        });
        // The obligation is registered before the task starts, so a generation requested between
        // the spawn and the first poll is still owed by this route rather than missed.
        let quiesce = OutputBufferQuiesceGauge::new(
            runtime_handle.unit_quiesce_counters(&domain, template.branch.owner.clone()),
        );
        let force_flush = runtime_handle.force_flush_participant(&domain, quiesce.counters());
        let executor = runtime_handle.unit_executor(&quiesce.counters());
        let task = nervix_primitives::task::spawn(
            IngestorRouteTask {
                executor,
                remote_ack_timing: runtime_handle.remote_ack_timing().clone(),
                held: super::held_batches::HeldBatchLine::of(
                    runtime_handle.executor(),
                    nervix_models::HeldMemoryHolder::Buffers,
                ),
                runtime_handle,
                domain,
                ingestor,
                template,
                branch_sender: branch_runtime.sender(),
                pending: HashMap::default(),
                quiesce,
                carrying: false,
                carried: std::collections::VecDeque::new(),
            }
            .run(input, ending_rx, force_flush),
        );
        *runtime.task.lock() = Some(task);
        runtime
    }

    pub(in crate::runtime) fn sender(&self) -> mpsc::Sender<EntrypointInput> {
        self.sender.clone()
    }

    /// Tells this route that the operation which will stop it as `stop` says has begun. The route
    /// still takes what it is handed, but waits for the owner of a branch's partition only as
    /// `stop` lets it.
    ///
    /// Whoever waits for what feeds the route calls this first: a route that waits for an owner
    /// takes no input, so a feeder with input for it does not end either.
    pub(in crate::runtime) fn begin_stop(&self, stop: RouteStop) {
        self.branch_runtime.begin_stop(stop);
        RouteEnding::announce(&self.ending, stop);
    }

    /// Stops this route as `stop` asks and waits until it and its branches have ended, with no
    /// limit of its own.
    ///
    /// A planned stop hands what the route task buffered to the branches before they finish, so
    /// the route task ends first. An enforced stop asks both at once, so the branches' deliveries
    /// end while the route task refuses what it held.
    pub(in crate::runtime) async fn stop(&self, stop: RouteStop) {
        match stop {
            RouteStop::Finish | RouteStop::ReplaceInPlace | RouteStop::FinishWithDomain => {
                self.branch_runtime.begin_stop(stop);
                self.ending.send_replace(RouteEnding::Ending(stop));
            }
            RouteStop::Now => {
                // The route task learns of the stop first, so it knows why its branches take
                // nothing more.
                self.ending.send_replace(RouteEnding::Ending(stop));
                self.branch_runtime.request_stop(stop);
            }
        }
        let task = self.task.lock().take();
        if let Some(task) = task {
            task.join_after_shutdown("branch entrypoint").await;
        }
        self.branch_runtime.stop(stop).await;
    }
}
