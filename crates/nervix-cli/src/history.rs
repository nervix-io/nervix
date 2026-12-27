//! Password-filtering REPL history and line-editor construction for `nervix-cli`.
//!
//! Layer: edges.
//!
//! - **Owns.** Filtering user-password submissions out of Reedline's in-memory and file-backed
//!   history without modifying existing history files on disk, and assembling the interactive
//!   Reedline editor.
//! - **Depends on.** The shared Plexus user-password classifier and Reedline.
//! - **Must not know.** Server transport, statement execution, or formatting internals.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "interactive terminal history filtering boundary")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        outside,
        reason = "CLI history persistence belongs to the interactive terminal edge"
    )
)]

use error_stack::Report as StackReport;
use nervix_primitives::sync::{Arc, blocking::Mutex};
use reedline::{
    DefaultHinter, Emacs, FileBackedHistory, History, HistoryItem, HistoryItemId, HistorySessionId,
    KeyCode, KeyModifiers, ListMenu, MenuBuilder, Reedline, ReedlineEvent, ReedlineMenu,
    SearchQuery,
};

use super::{ClientError, HISTORY_FILE, completion::GrpcCompleter};

/// Wraps [`FileBackedHistory`] so submissions containing user password positions are never stored
/// in memory, written to `.nervix_client_history`, recalled, or offered as inline hints, without
/// rewriting existing entries on disk.
pub(super) struct SecretFilteringHistory {
    inner: FileBackedHistory,
    buffer_prefix: Arc<Mutex<String>>,
}

impl SecretFilteringHistory {
    pub(super) fn new(inner: FileBackedHistory, buffer_prefix: Arc<Mutex<String>>) -> Self {
        Self {
            inner,
            buffer_prefix,
        }
    }
}

impl History for SecretFilteringHistory {
    fn save(&mut self, mut item: HistoryItem) -> reedline::Result<HistoryItem> {
        let prefix = self.buffer_prefix.lock().clone();
        let combined = format!("{prefix}{}", item.command_line);
        if nervix_plexus::user::should_omit_from_history(&combined) {
            zeroize::Zeroize::zeroize(&mut item.command_line);
            return Ok(item);
        }
        self.inner.save(item)
    }

    fn load(&self, id: HistoryItemId) -> reedline::Result<HistoryItem> {
        self.inner.load(id)
    }

    fn count(&self, query: SearchQuery) -> reedline::Result<i64> {
        self.inner.count(query)
    }

    fn search(&self, query: SearchQuery) -> reedline::Result<Vec<HistoryItem>> {
        self.inner.search(query)
    }

    fn update(
        &mut self,
        id: HistoryItemId,
        updater: &dyn Fn(HistoryItem) -> HistoryItem,
    ) -> reedline::Result<()> {
        self.inner.update(id, updater)
    }

    fn clear(&mut self) -> reedline::Result<()> {
        self.inner.clear()
    }

    fn delete(&mut self, id: HistoryItemId) -> reedline::Result<()> {
        self.inner.delete(id)
    }

    fn sync(&mut self) -> std::io::Result<()> {
        self.inner.sync()
    }

    fn session(&self) -> Option<HistorySessionId> {
        self.inner.session()
    }
}

pub(super) fn create_line_editor(
    completer: GrpcCompleter,
    buffer_prefix: Arc<Mutex<String>>,
) -> Result<Reedline, StackReport<ClientError>> {
    let file_history = FileBackedHistory::with_file(200, HISTORY_FILE.into())
        .map_err(|cause| StackReport::new(cause).change_context(ClientError::InitHistory))?;
    let history = Box::new(SecretFilteringHistory::new(file_history, buffer_prefix));
    let completion_menu = ListMenu::default()
        .with_name("completion_menu")
        .with_only_buffer_difference(false);
    let mut keybindings = reedline::default_emacs_keybindings();
    keybindings.add_binding(
        KeyModifiers::NONE,
        KeyCode::Tab,
        ReedlineEvent::UntilFound(vec![
            ReedlineEvent::Menu("completion_menu".to_string()),
            ReedlineEvent::MenuNext,
        ]),
    );
    let edit_mode = Box::new(Emacs::new(keybindings));
    let hinter = Box::new(DefaultHinter::default());
    Ok(Reedline::create()
        .with_history(history)
        .with_hinter(hinter)
        .with_completer(Box::new(completer))
        .with_menu(ReedlineMenu::EngineCompleter(Box::new(completion_menu)))
        .with_edit_mode(edit_mode))
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use super::*;

    #[test]
    fn secret_filtering_history_omits_password_lines_and_keeps_existing_and_ordinary_entries() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join(".nervix_client_history");
        std::fs::write(&path, "PRIOR ENTRY FROM EARLIER RELEASE;\n").expect("seed prior file");

        let file_history = FileBackedHistory::with_file(200, path.clone()).expect("open history");
        let buffer_prefix = Arc::new(Mutex::new(String::new()));
        let mut history = SecretFilteringHistory::new(file_history, buffer_prefix.clone());

        let item = |line: &str| HistoryItem {
            id: None,
            start_timestamp: None,
            command_line: line.to_string(),
            session_id: None,
            hostname: None,
            cwd: None,
            duration: None,
            exit_status: None,
            more_info: None,
        };

        history
            .save(item("LIST DOMAINS;"))
            .expect("ordinary command saves");
        history
            .save(item("CREATE USER sam WITH PASSWORD 'secret-single-101';"))
            .expect("single-line secret ignored");
        history
            .save(item("CREATE USER sam WITH PASSWORD 'secret-unclosed-102"))
            .expect("unclosed secret ignored");
        history
            .save(item("CREATE USER sam WITH PASSWORD 'secret-esc\\'103';"))
            .expect("escaped secret ignored");

        // Multiline input: line 1 stops at PASSWORD, line 2 supplies only the secret literal.
        history
            .save(item("CREATE USER sam WITH PASSWORD"))
            .expect("prefix line ignored");
        *buffer_prefix.lock() = "CREATE USER sam WITH PASSWORD\n".to_string();
        history
            .save(item("'secret-multiline-104';"))
            .expect("continuation secret ignored");
        *buffer_prefix.lock() = String::new();

        history.sync().expect("sync history");
        let disk = std::fs::read_to_string(&path).expect("read history file");
        assert!(disk.contains("PRIOR ENTRY FROM EARLIER RELEASE;"));
        assert!(disk.contains("LIST DOMAINS;"));
        assert!(!disk.contains("secret-single-101"));
        assert!(!disk.contains("secret-unclosed-102"));
        assert!(!disk.contains("secret-esc"));
        assert!(!disk.contains("secret-multiline-104"));
    }
}
