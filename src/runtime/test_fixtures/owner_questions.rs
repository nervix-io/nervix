//! What a [`SilentOwner`] is asked, and what it answers after all.
//!
//! Layer: test harness.
//!
//! - **Owns.** Which kinds of questions such an owner was asked, the answers a test can have it give
//!   late, and what a test sees and says of the owner's table.
//! - **Depends on.** The handler of the owner's transport, which hands every question over.
//! - **Must not know.** Which unit asks, or what it does with the answer.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::collections::BTreeMap;

use nervix_interconnect::{
    BranchClaimRequest, BranchExchangeRefusal, BranchOwnershipAnswer, BranchOwnershipRequest,
    BranchOwnershipResponse, KeyTakeover, PartitionCatalogEntry, PartitionCatalogKey,
    PartitionCatalogShard, PartitionCatalogStatus, PartitionTransitionAnswer,
    PartitionTransitionRequest, PartitionTransitionResponse,
};
use nervix_models::Unit;

use super::*;

/// What a [`SilentOwner`] was asked so far.
#[derive(Debug, Default)]
pub(super) struct OwnerQuestions {
    /// About one of its branches, or for its table.
    pub(super) about_branches: bool,
    /// How many times whether the table another node holds is still its own.
    pub(super) about_table: u64,
    /// How many times for a partition claim catalog shard.
    pub(super) about_catalogs: u64,
    /// How many times whether a partition has taken over a given-away key.
    pub(super) about_takeovers: u64,
}

impl OwnerQuestions {
    /// Takes note of `request`.
    pub(super) fn note(&mut self, request: &BranchOwnershipRequest) {
        if let BranchOwnershipRequest::ConfirmTable { .. } = request {
            self.about_table = self
                .about_table
                .checked_add(1)
                .assured("a test asks an owner a handful of times");
        } else {
            self.about_branches = true;
        }
    }

    /// Takes note of a partition-transition claim `request`.
    pub(super) fn note_claim(&mut self, request: &BranchClaimRequest) {
        match &request.0 {
            PartitionTransitionRequest::CatalogShard { .. } => {
                self.about_catalogs = self
                    .about_catalogs
                    .checked_add(1)
                    .assured("a test asks an owner a handful of times");
            }
            PartitionTransitionRequest::Takeover { .. } => {
                self.about_takeovers = self
                    .about_takeovers
                    .checked_add(1)
                    .assured("a test asks an owner a handful of times");
            }
            PartitionTransitionRequest::Locate { .. }
            | PartitionTransitionRequest::Release { .. }
            | PartitionTransitionRequest::Forget { .. }
            | PartitionTransitionRequest::ClaimStatus { .. } => {}
        }
    }
}

/// How a [`SilentOwner`] answers partition-transition catalog and takeover questions.
#[derive(Debug, Clone, Default)]
pub(super) struct ClaimAnswers {
    /// Whether claim requests wait silently instead of answering right away.
    pub(super) silent: bool,
    /// Keys held by `holder` that were given to `claimant`.
    pub(super) catalogs: BTreeMap<(Unit, Unit), Vec<BranchKey>>,
    /// Keys whose takeover the claimant has settled.
    pub(super) settled: Vec<BranchKey>,
}

impl ClaimAnswers {
    /// Answers `request` once the test lets claims answer.
    pub(super) async fn to(
        request: BranchClaimRequest,
        mut answers: watch::Receiver<Self>,
    ) -> PartitionTransitionResponse {
        loop {
            nervix_primitives::task::consume_budget().await;
            let state = answers.borrow_and_update().clone();
            if !state.silent {
                let result = match &request.0 {
                    PartitionTransitionRequest::CatalogShard { subject, .. } => {
                        let keys = state
                            .catalogs
                            .get(&(subject.holder, subject.claimant))
                            .into_iter()
                            .flatten()
                            .map(|key| PartitionCatalogEntry {
                                key: PartitionCatalogKey::from(key),
                                status: PartitionCatalogStatus::Claimable,
                            })
                            .collect();
                        Ok(PartitionTransitionAnswer::CatalogShard(
                            PartitionCatalogShard { keys, next: None },
                        ))
                    }
                    PartitionTransitionRequest::Takeover { key, .. } => {
                        let settled = BranchKey::from_remote_key(key.clone())
                            .ok()
                            .flatten()
                            .is_some_and(|key| state.settled.contains(&key));
                        Ok(PartitionTransitionAnswer::Takeover(if settled {
                            KeyTakeover::Settled
                        } else {
                            KeyTakeover::Pending
                        }))
                    }
                    PartitionTransitionRequest::Locate { subject, .. }
                    | PartitionTransitionRequest::Release { subject, .. }
                    | PartitionTransitionRequest::Forget { subject, .. }
                    | PartitionTransitionRequest::ClaimStatus { subject, .. } => Err(
                        nervix_interconnect::RemoteOperationFailure::rejected(subject.operation()),
                    ),
                };
                return PartitionTransitionResponse { result };
            }
            answers
                .changed()
                .await
                .assured("the owner lives as long as the test asks it");
        }
    }
}

/// What a [`SilentOwner`] answers after all.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum LateAnswer {
    /// That the table is its own, to whoever asks about its table.
    TableConfirmed,
    /// That its node runs no graph, to everybody.
    RunsNoGraph,
}

impl LateAnswer {
    /// The answer to `request`, once the test has the owner give one.
    pub(super) async fn to(
        request: BranchOwnershipRequest,
        mut answers: watch::Receiver<Option<Self>>,
    ) -> BranchOwnershipResponse {
        loop {
            nervix_primitives::task::consume_budget().await;
            let answer = *answers.borrow_and_update();
            match (answer, &request) {
                (Some(Self::RunsNoGraph), _) => {
                    return BranchOwnershipResponse {
                        result: Err(BranchExchangeRefusal::RunsNoGraph),
                    };
                }
                (Some(Self::TableConfirmed), BranchOwnershipRequest::ConfirmTable { .. }) => {
                    return BranchOwnershipResponse {
                        result: Ok(BranchOwnershipAnswer::TableConfirmed),
                    };
                }
                (Some(Self::TableConfirmed) | None, _) => {}
            }
            answers
                .changed()
                .await
                .assured("the owner lives as long as the test asks it");
        }
    }
}
