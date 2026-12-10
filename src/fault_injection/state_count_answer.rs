//! The owner's answer to a `DESCRIBE` count read that a scenario holds back while the owner lives.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** The one-shot observation and release of one unit's count answer.
//! - **Depends on.** Vocabulary identities and the shared reached/release barrier.
//! - **Must not know.** How the owner reads its state or how the coordinator waits for it.

#![cfg_attr(
    nervix_lint,
    nervix::context(outside, reason = "owns a testing-only count answer barrier")
)]

use nervix_models::{ClusterNodeName, DomainName, DomainNodeRef, ParametrizerName, Unit};

use super::{CommandPausePoint, FaultInjection};

impl FaultInjection {
    /// Holds the owner's answer to the next count read of `unit` of `entity`, wherever the
    /// owner runs, until the scenario releases it. The owner stays alive meanwhile.
    pub fn pause_state_count_answer(&self, entity: DomainNodeRef, unit: Unit) {
        self.arm_command_pause(CommandPausePoint::StateCountAnswer(entity, unit));
    }

    pub async fn wait_for_state_count_answer_pause(&self, entity: &DomainNodeRef, unit: Unit) {
        self.wait_for_command_pause(&CommandPausePoint::StateCountAnswer(entity.clone(), unit))
            .await;
    }

    pub fn release_state_count_answer_pause(&self, entity: &DomainNodeRef, unit: Unit) {
        self.release_command_pause(&CommandPausePoint::StateCountAnswer(entity.clone(), unit));
    }

    pub(crate) async fn pause_state_count_answer_if_armed(
        &self,
        entity: DomainNodeRef,
        unit: Unit,
    ) {
        self.pause_command_if_armed(CommandPausePoint::StateCountAnswer(entity, unit))
            .await;
    }

    /// Holds one owner's next holdings answer to a parametrizer inspection.
    pub fn pause_parametrizer_holdings_answer(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        owner: &ClusterNodeName,
    ) {
        self.arm_command_pause(holdings_answer(domain, parametrizer, owner));
    }

    pub async fn wait_for_parametrizer_holdings_answer_pause(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        owner: &ClusterNodeName,
    ) {
        self.wait_for_command_pause(&holdings_answer(domain, parametrizer, owner))
            .await;
    }

    pub fn release_parametrizer_holdings_answer_pause(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        owner: &ClusterNodeName,
    ) {
        self.release_command_pause(&holdings_answer(domain, parametrizer, owner));
    }

    pub(crate) async fn pause_parametrizer_holdings_answer_if_armed(
        &self,
        domain: &DomainName,
        parametrizer: &ParametrizerName,
        owner: &ClusterNodeName,
    ) {
        self.pause_command_if_armed(holdings_answer(domain, parametrizer, owner))
            .await;
    }
}

fn holdings_answer(
    domain: &DomainName,
    parametrizer: &ParametrizerName,
    owner: &ClusterNodeName,
) -> CommandPausePoint {
    CommandPausePoint::ParametrizerHoldingsAnswer {
        domain: domain.clone(),
        parametrizer: parametrizer.clone(),
        owner: owner.clone(),
    }
}
