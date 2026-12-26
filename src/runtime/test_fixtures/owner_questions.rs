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

use nervix_interconnect::{
    BranchExchangeRefusal, BranchOwnershipAnswer, BranchOwnershipRequest, BranchOwnershipResponse,
};

use super::*;

/// What a [`SilentOwner`] was asked so far.
#[derive(Debug, Default)]
pub(super) struct OwnerQuestions {
    /// About one of its branches, or for its table.
    pub(super) about_branches: bool,
    /// How many times whether the table another node holds is still its own.
    pub(super) about_table: u64,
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
