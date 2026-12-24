//! Fault controls at the start of a backup archive's download.
//!
//! Layer: test harness, outside the product layer order.
//!
//! - **Owns.** The pause of one node's next archive download between the opening of the archive and
//!   its first frame, and the observation that a download reached the pause.
//! - **Depends on.** Vocabulary identities and the shared command pauses.
//! - **Must not know.** How an archive is assembled, retained or streamed, or who downloads it.

use nervix_models::ClusterNodeName;

use super::{CommandPausePoint, FaultInjection};

impl FaultInjection {
    /// Holds the next backup archive download on `node_id`, once, after the node opened the
    /// retained archive and before it streams any frame of it, so the archive is not collected.
    pub fn pause_backup_download_on(&self, node_id: ClusterNodeName) {
        self.arm_command_pause(CommandPausePoint::BackupDownload(node_id));
    }

    pub async fn wait_for_backup_download_pause(&self, node_id: &ClusterNodeName) {
        self.wait_for_command_pause(&CommandPausePoint::BackupDownload(node_id.clone()))
            .await;
    }

    pub fn release_backup_download_pause(&self, node_id: &ClusterNodeName) {
        self.release_command_pause(&CommandPausePoint::BackupDownload(node_id.clone()));
    }

    pub(crate) async fn pause_backup_download_if_armed(&self, node_id: &ClusterNodeName) {
        self.pause_command_if_armed(CommandPausePoint::BackupDownload(node_id.clone()))
            .await;
    }
}
