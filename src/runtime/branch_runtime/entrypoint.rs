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

fn refuse_accepted_batches_for_stop(batches: impl IntoIterator<Item = RelayRecordBatch>) {
    for batch in batches {
        for ack in &batch.acks {
            ack.no_ack(ENFORCED_ROUTE_STOP);
        }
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
            self.runtime_handle.executor(),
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

    pub(super) async fn flush_key(&mut self, key: &Option<BranchKey>) {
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
            .send(BranchHandOver { batch, work })
            .await
        {
            let BranchHandOver { batch, work } = error.0;
            self.handle_batch_failure(
                &batch.acks,
                &Report::new(RouteOutputError::Forward {
                    relay: self.template.branch.root_relay.clone(),
                }),
            );
            // The refused batch leaves the node's count only once its refusal is reported.
            drop(work);
        }
    }

    pub(super) async fn accept(
        &mut self,
        input: EntrypointInput,
        domain_clock: &DomainClock,
        mut stop_rx: Option<&mut watch::Receiver<Option<RouteStop>>>,
    ) -> bool {
        let mut prepared = self.prepare_input(input).await.into_iter();
        'batch: while let Some(mut batch) = prepared.next() {
            nervix_primitives::task::consume_budget().await;
            let branch_key = batch.key.clone();
            if let (Some(parametrizer), Some(key)) = (
                self.template.branch.parametrizer.as_ref(),
                branch_key.as_ref(),
            ) {
                let accepted_at = match domain_clock.snapshot() {
                    Ok(snapshot) => snapshot.now(),
                    Err(error) => {
                        self.handle_batch_failure(
                            &batch.acks,
                            &error.change_context(BranchEntrypointError::AcceptedInputClock),
                        );
                        continue;
                    }
                };
                let mut counted =
                    self.runtime_handle
                        .count_entrypoint_input(&self.domain, parametrizer, key);
                'resolve: loop {
                    match counted {
                        Ok(Some(hold)) => {
                            let incarnation = hold.branch().incarnation();
                            let mut reported = false;
                            let mut changed = false;
                            loop {
                                let result = nervix_primitives::select! {
                                    result = self.runtime_handle.report_branch_activity(
                                        &self.domain, parametrizer, key, incarnation,
                                        accepted_at,
                                    ) => Some(result),
                                    () = wait_for_enforced_route_stop(&mut stop_rx) => None,
                                };
                                match result {
                                    Some(Ok(())) => {
                                        reported = true;
                                        break;
                                    }
                                    Some(Err(error)) => {
                                        if self
                                            .runtime_handle
                                            .refresh_branch_partition_view(
                                                &self.domain,
                                                parametrizer,
                                                key,
                                            )
                                            .await
                                            .is_ok()
                                        {
                                            let living =
                                                self.runtime_handle.entrypoint_branch_incarnation(
                                                    &self.domain,
                                                    parametrizer,
                                                    key,
                                                );
                                            if living.ok().flatten() != Some(incarnation) {
                                                changed = true;
                                                break;
                                            }
                                        }
                                        self.runtime_handle.events().report_error(format!(
                                            "branch activity for '{}' in domain '{}' will retry: \
                                             {error:#}",
                                            self.ingestor.as_str(),
                                            self.domain.as_str(),
                                        ));
                                        nervix_primitives::select! {
                                            () = nervix_primitives::declare_timer!(
                                                retry,
                                                "Retry reporting branch activity after an owner or transport failure",
                                                setting = "ownership-handoff-poll-interval" => nervix_primitives::time::sleep(
                                                    self.runtime_handle.branch_follow_retry_interval()
                                                )
                                            ) => {},
                                            () = wait_for_enforced_route_stop(&mut stop_rx) => break,
                                        }
                                    }
                                    None => break,
                                }
                            }
                            if changed {
                                counted = self.runtime_handle.count_entrypoint_input(
                                    &self.domain,
                                    parametrizer,
                                    key,
                                );
                                continue 'resolve;
                            }
                            if !reported {
                                refuse_accepted_batches_for_stop(
                                    std::iter::once(batch).chain(prepared),
                                );
                                return false;
                            }
                            batch.acks.count_in(hold);
                            break 'resolve;
                        }
                        Ok(None) | Err(_) => {
                            // The source may have delivered several records in one input. Only the
                            // first record and its acknowledgement enter this wait; the remainder
                            // stays behind it in the input already held by this route.
                            let (first, remainder) = match split_first_record_for_place(&batch) {
                                Ok(parts) => parts,
                                Err(error) => {
                                    self.handle_batch_failure(
                                        &batch.acks,
                                        &error.change_context(
                                            BranchEntrypointError::PrepareBranchBatch,
                                        ),
                                    );
                                    continue 'batch;
                                }
                            };
                            drop(batch);
                            let request = self.runtime_handle.next_branch_place_request();
                            let mut placed = None;
                            loop {
                                let result = nervix_primitives::select! {
                                    result = self.runtime_handle.place_entrypoint_input(
                                        &self.domain, parametrizer, key, accepted_at, request,
                                    ) => Some(result),
                                    () = wait_for_enforced_route_stop(&mut stop_rx) => None,
                                };
                                match result {
                                    Some(Ok(hold)) => {
                                        placed = Some(hold);
                                        break;
                                    }
                                    Some(Err(error)) => {
                                        self.runtime_handle.events().report_error(format!(
                                            "branch place for '{}' in domain '{}' will retry: \
                                             {error:#}",
                                            self.ingestor.as_str(),
                                            self.domain.as_str(),
                                        ));
                                        nervix_primitives::select! {
                                            () = nervix_primitives::declare_timer!(
                                                retry,
                                                "Retry placing a branch after an owner or transport failure",
                                                setting = "ownership-handoff-poll-interval" => nervix_primitives::time::sleep(
                                                    self.runtime_handle.branch_follow_retry_interval()
                                                )
                                            ) => {},
                                            () = wait_for_enforced_route_stop(&mut stop_rx) => {
                                                break;
                                            }
                                        }
                                    }
                                    None => break,
                                }
                                continue;
                            }
                            if stop_rx
                                .as_ref()
                                .is_some_and(|rx| *rx.borrow() == Some(RouteStop::Now))
                            {
                                if let Err(error) = self
                                    .runtime_handle
                                    .withdraw_entrypoint_branch(
                                        &self.domain,
                                        parametrizer,
                                        key,
                                        request,
                                    )
                                    .await
                                {
                                    self.runtime_handle.events().report_error(format!(
                                        "branch place withdrawal for '{}' in domain '{}' failed: \
                                         {error:#}",
                                        self.ingestor.as_str(),
                                        self.domain.as_str(),
                                    ));
                                }
                                refuse_accepted_batches_for_stop(
                                    std::iter::once(first).chain(remainder).chain(prepared),
                                );
                                return false;
                            }
                            // The owner waited for only the first record. Once it answers, keep
                            // the existing branch batch together so downstream processors and
                            // emitters see the same batch shape they saw before this wait.
                            let mut resumed = if let Some(remainder) = remainder {
                                let acks = first
                                    .acks
                                    .iter()
                                    .chain(remainder.acks.iter())
                                    .cloned()
                                    .collect::<Vec<_>>();
                                match RelayRecordBatch::concat(vec![first, remainder]) {
                                    Ok(batch) => batch,
                                    Err(error) => {
                                        self.handle_batch_failure(
                                            &acks,
                                            &error.change_context(
                                                BranchEntrypointError::PrepareBranchBatch,
                                            ),
                                        );
                                        continue 'batch;
                                    }
                                }
                            } else {
                                first
                            };
                            if let Some(hold) = placed {
                                resumed.acks.count_in(hold);
                            }
                            self.accept_prepared(resumed, domain_clock).await;
                            continue 'batch;
                        }
                    }
                }
            }
            self.accept_prepared(batch, domain_clock).await;
        }
        true
    }

    async fn accept_prepared(&mut self, mut batch: RelayRecordBatch, domain_clock: &DomainClock) {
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
            self.flush_key(&key).await;
        }
    }

    pub(super) async fn flush_due(
        &mut self,
        domain_clock: &DomainClock,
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
            self.flush_key(&key).await;
        }
        Ok(())
    }

    pub(super) async fn flush_all(&mut self) {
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
            self.flush_key(&key).await;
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
        stop_rx: &mut watch::Receiver<Option<RouteStop>>,
    ) -> bool {
        let ready = input.len();
        for _ in 0..ready {
            nervix_primitives::task::consume_budget().await;
            let Ok(message) = input.try_recv() else {
                break;
            };
            if !self.accept(message, domain_clock, Some(stop_rx)).await {
                return false;
            }
        }
        self.flush_all().await;
        true
    }

    /// Accepts everything the owner already handed this route, then releases every buffer.
    ///
    /// Closing the channel first is what bounds the drain. A source that publishes afterwards
    /// sees a closed route and reports the failure through its own error policy, rather than
    /// adding to a buffer that nothing will publish.
    async fn drain_and_flush(
        &mut self,
        input: &mut mpsc::Receiver<EntrypointInput>,
        domain_clock: &DomainClock,
    ) {
        input.close();
        while let Some(message) = input.recv().await {
            nervix_primitives::task::consume_budget().await;
            self.accept(message, domain_clock, None).await;
        }
        self.flush_all().await;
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
    }

    /// Ends this route as `stop` asks: a planned stop hands everything it holds and has not taken
    /// yet to its branches, and an enforced stop refuses all of it.
    async fn end(
        &mut self,
        stop: RouteStop,
        input: &mut mpsc::Receiver<EntrypointInput>,
        domain_clock: &DomainClock,
    ) {
        match stop {
            RouteStop::Finish => self.drain_and_flush(input, domain_clock).await,
            RouteStop::Now => self.refuse_held(input).await,
        }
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
        mut stop_rx: watch::Receiver<Option<RouteStop>>,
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
                changed = stop_rx.changed() => {
                    let stop = match changed {
                        // The runtime that owned this route is gone without asking for an ending,
                        // so the route finishes what it holds.
                        Err(_) => RouteStop::Finish,
                        Ok(()) => match *stop_rx.borrow_and_update() {
                            Some(stop) => stop,
                            None => continue,
                        },
                    };
                    self.end(stop, &mut input, &domain_clock).await;
                    break;
                }
                completion = force_flush.changed(), if !ownership_frozen || answers_flush_frozen => {
                    let Ok(completion) = completion else {
                        // The domain's coordinator is gone, so this domain is being torn down and
                        // no later generation can arrive. Release everything this route holds
                        // rather than leaving it for a generation that cannot be requested.
                        self.drain_and_flush(&mut input, &domain_clock).await;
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
                    if !self.force_flush(&mut input, &domain_clock, &mut stop_rx).await {
                        self.end(RouteStop::Now, &mut input, &domain_clock).await;
                        break;
                    }
                    completion.complete();
                    let pending_stop = *stop_rx.borrow();
                    if let Some(stop) = pending_stop {
                        self.end(stop, &mut input, &domain_clock).await;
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
                        self.flush_all().await;
                        break;
                    }
                    if let Err(error) = self.flush_due(&domain_clock).await {
                        let acks = self.pending_acks();
                        let relay = self.template.branch.root_relay.clone();
                        self.handle_batch_failure(
                            &acks,
                            &error.change_context(RouteOutputError::InspectFlushDeadline { relay }),
                        );
                        self.flush_all().await;
                        break;
                    }
                }
                message = input.recv() => {
                    let Some(message) = message else {
                        self.flush_all().await;
                        break;
                    };
                    if !self.accept(message, &domain_clock, Some(&mut stop_rx)).await {
                        self.end(RouteStop::Now, &mut input, &domain_clock).await;
                        break;
                    }
                    let pending_stop = *stop_rx.borrow();
                    if let Some(stop) = pending_stop {
                        self.end(stop, &mut input, &domain_clock).await;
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
        let (stop, stop_rx) = watch::channel(None);
        let runtime = Arc::new(Self {
            sender,
            stop,
            task: nervix_primitives::sync::blocking::Mutex::new(None),
            branch_runtime: branch_runtime.clone(),
        });
        // The obligation is registered before the task starts, so a generation requested between
        // the spawn and the first poll is still owed by this route rather than missed.
        let quiesce = OutputBufferQuiesceGauge::new(
            runtime_handle.unit_quiesce_counters(&domain, template.branch.owner.clone()),
        );
        let force_flush = runtime_handle.force_flush_participant(&domain, quiesce.counters());
        let task = nervix_primitives::task::spawn(
            IngestorRouteTask {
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
            }
            .run(input, stop_rx, force_flush),
        );
        *runtime.task.lock() = Some(task);
        runtime
    }

    pub(in crate::runtime) fn sender(&self) -> mpsc::Sender<EntrypointInput> {
        self.sender.clone()
    }

    /// Stops this route as `stop` asks and waits until it and its branches have ended, with no
    /// limit of its own.
    ///
    /// A planned stop hands what the route task buffered to the branches before they finish, so
    /// the route task ends first. An enforced stop tells the branches first, so their deliveries
    /// end while the route task refuses what it held.
    pub(in crate::runtime) async fn stop(&self, stop: RouteStop) {
        if stop == RouteStop::Now {
            self.branch_runtime.request_stop(stop);
        }
        self.stop.send_replace(Some(stop));
        let task = self.task.lock().take();
        if let Some(task) = task {
            task.join_after_shutdown("branch entrypoint").await;
        }
        self.branch_runtime.stop(stop).await;
    }
}
