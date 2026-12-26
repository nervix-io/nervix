//! What is wrong with the TLS files a driver reads itself, once it refused them.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Looking at the files a client names, and at the trust store of its host where the
//!   driver takes that, to say which of them cannot be read, is damaged or lacks what the client
//!   needs from it; and running that work, which blocks on files, on the node's bounded executor.
//! - **Depends on.** The client configuration's TLS files, the reading of the host's trust store
//!   and the bounded executor.
//! - **Must not know.** Which driver refused the files, how it words a refusal, or who retries the
//!   client.
//!
//! # Why the driver's own reason is not reported
//!
//! A driver that reads TLS files itself puts the PEM parser's error into its own, and that error
//! repeats what the parser read: a private key that lost its line breaks is shown whole. The
//! driver's connector recognises such a refusal, drops it with everything it carries, and reports
//! what this module finds in its place.
//!
//! The files are looked at only once the driver refused them. A client whose files are usable pays
//! nothing for it, a file the driver takes is never refused here, and a file that is replaced
//! counts as soon as the driver reads it again.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::path::PathBuf;

use error_stack::Report;
use nervix_execution::{Executor, MemoryClass};

use super::HostTrustStore;
use crate::client_config::{ClientConfigError, ClientConfigResult, ClientTlsPaths, TlsFile};

/// What a driver trusts when its client names no CA file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DriverTrust {
    /// The authorities the driver carries, so it reads no file of its host.
    Bundled,
    /// The trust store of its host, which it takes only when it can read it whole.
    Host,
}

/// The TLS files one client's driver reads itself.
#[derive(Clone)]
pub struct DriverTlsFiles {
    read: ReadFiles,
    executor: Executor,
}

/// The files the driver reads for one client.
#[derive(Clone)]
struct ReadFiles {
    paths: ClientTlsPaths,
    trust: DriverTrust,
}

impl DriverTlsFiles {
    /// The files at `paths`, for a driver that trusts `trust` when they name no CA file. A refused
    /// one is looked at on `executor`.
    pub fn new(paths: ClientTlsPaths, trust: DriverTrust, executor: Executor) -> Self {
        Self {
            read: ReadFiles { paths, trust },
            executor,
        }
    }

    /// What is wrong with the files the driver refused, as the node finds them now.
    ///
    /// The driver's own error stays out of the report, which a connector puts beneath the failure
    /// the refusal caused.
    pub async fn refusal(&self) -> Report<ClientConfigError> {
        let read = self.read.clone();
        // The driver just held the same files at its own expense, so the look adds no charge.
        let nothing = self.executor.charge_nothing(MemoryClass::Management);
        let looked_at = self
            .executor
            .run_blocking(nothing, move |_charge, _cancellation| read.check())
            .await;
        match looked_at {
            Ok(Err(refusal)) => refusal,
            Ok(Ok(())) => Report::new(ClientConfigError::RefusedTlsFiles),
            Err(unanswered) => unanswered.change_context(ClientConfigError::RefusedTlsFiles),
        }
    }
}

impl ReadFiles {
    /// Refuses the first file that cannot be used.
    ///
    /// Every file is searched for damage to its end before one is refused for what it lacks. Some
    /// drivers also read the private key beside a certificate, or the certificates beside a private
    /// key, and what one of them refused is then the damage.
    fn check(&self) -> ClientConfigResult<()> {
        let ca = Self::file(self.paths.ca_file.as_ref(), "TLS CA certificate")?;
        let private_key = Self::file(self.paths.key_file.as_ref(), "TLS private key")?;
        let certificate = Self::file(self.paths.cert_file.as_ref(), "TLS certificate")?;
        for file in [&ca, &private_key, &certificate].into_iter().flatten() {
            // Looking for certificates reads every section, those of a private key included.
            file.certificates()?;
        }
        if let Some(private_key) = &private_key {
            private_key.required_private_key()?;
        }
        if let Some(certificate) = &certificate {
            certificate.required_certificates()?;
        }
        if ca.is_none() && self.trust == DriverTrust::Host {
            let parts = HostTrustStore::read().unread;
            if !parts.is_empty() {
                return Err(Report::new(ClientConfigError::ReadHostTrust { parts }));
            }
        }
        Ok(())
    }

    fn file(path: Option<&PathBuf>, label: &'static str) -> ClientConfigResult<Option<TlsFile>> {
        match path {
            Some(path) => Ok(Some(TlsFile::read(path.clone(), label)?)),
            None => Ok(None),
        }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::{fs, path::Path};

    use meticulous::{OptionExt as _, ResultExt as _};
    use nervix_execution::ExecutionError;
    use nervix_tls::PemDamage;
    use tempfile::TempDir;

    use super::{
        super::tests::{TlsFixture, tls_reader},
        *,
    };
    use crate::client_config::{client_tls_paths, tests::DamagedKeyFile};

    /// One file a client names.
    #[derive(Clone, Copy)]
    struct NamedFile {
        /// What a report calls the file.
        label: &'static str,
        path: fn(&mut ClientTlsPaths) -> &mut Option<PathBuf>,
    }

    const AUTHORITY: NamedFile = NamedFile {
        label: "TLS CA certificate",
        path: |paths| &mut paths.ca_file,
    };
    const CERTIFICATE: NamedFile = NamedFile {
        label: "TLS certificate",
        path: |paths| &mut paths.cert_file,
    };
    const PRIVATE_KEY: NamedFile = NamedFile {
        label: "TLS private key",
        path: |paths| &mut paths.key_file,
    };

    impl NamedFile {
        const ALL: [Self; 3] = [AUTHORITY, CERTIFICATE, PRIVATE_KEY];

        fn name(self, paths: &mut ClientTlsPaths, file: PathBuf) {
            *(self.path)(paths) = Some(file);
        }
    }

    /// A client whose three files are usable.
    struct UsableFiles {
        directory: TempDir,
        paths: ClientTlsPaths,
    }

    impl UsableFiles {
        fn written() -> Self {
            let fixture = TlsFixture::generate();
            let directory = tempfile::tempdir().assured("a temporary directory can be created");
            let mut paths = client_tls_paths(tls_reader(&[]));
            for (named, content) in [
                (AUTHORITY, fixture.authority_pem()),
                (CERTIFICATE, fixture.server_certificate_pem()),
                (PRIVATE_KEY, fixture.server_key_pem()),
            ] {
                let file = directory.path().join(format!("{}.pem", named.label));
                fs::write(&file, content).assured("the fixture is writable");
                named.name(&mut paths, file);
            }
            Self { directory, paths }
        }

        /// The path of a file beside the usable ones that holds `content`.
        fn beside(&self, content: &str) -> PathBuf {
            let file = self.directory.path().join("beside.pem");
            fs::write(&file, content).assured("the fixture is writable");
            file
        }

        /// The client's files, except that `named` is the one at `file`.
        fn with(&self, named: NamedFile, file: &Path) -> ClientTlsPaths {
            let mut paths = self.paths.clone();
            named.name(&mut paths, file.to_path_buf());
            paths
        }
    }

    async fn refusal(paths: ClientTlsPaths, trust: DriverTrust) -> Report<ClientConfigError> {
        DriverTlsFiles::new(paths, trust, Executor::default())
            .refusal()
            .await
    }

    fn shown(refusal: &Report<ClientConfigError>) -> String {
        ClientConfigError::unusable_tls_file(refusal)
            .assured("an operator is shown every refusal of a client's TLS files")
    }

    #[nervix_primitives::test]
    async fn a_damaged_file_is_named_with_its_damage_and_never_shown() {
        let usable = UsableFiles::written();
        for damaged in DamagedKeyFile::ALL {
            let file = usable.beside(damaged.content);
            for named in NamedFile::ALL {
                let paths = usable.with(named, &file);
                let refused = refusal(paths, DriverTrust::Bundled).await;
                damaged.assert_withheld_by(&refused);
                let label = named.label;
                assert_eq!(
                    shown(&refused),
                    format!("{label} '{}' {}", file.display(), damaged.damage)
                );
            }
        }
    }

    #[nervix_primitives::test]
    async fn a_file_that_cannot_be_read_is_named_with_the_filesystems_reason() {
        let usable = UsableFiles::written();
        let missing = usable.directory.path().join("missing.pem");
        for named in NamedFile::ALL {
            let refused = refusal(usable.with(named, &missing), DriverTrust::Bundled).await;
            let unread = format!("failed to read {} '{}': ", named.label, missing.display());
            let shown = shown(&refused);
            assert!(
                shown.starts_with(&unread),
                "{shown} does not start with {unread}"
            );
        }
    }

    /// A CA file without a certificate is one a driver may take, so only an identity file is
    /// refused for what it lacks.
    #[nervix_primitives::test]
    async fn an_identity_file_is_named_with_what_it_lacks() {
        let usable = UsableFiles::written();
        let lacking = usable.beside("no section is written here\n");
        for (named, damage) in [
            (CERTIFICATE, PemDamage::NoCertificate),
            (PRIVATE_KEY, PemDamage::NoPrivateKey),
        ] {
            let refused = refusal(usable.with(named, &lacking), DriverTrust::Bundled).await;
            assert_eq!(
                shown(&refused),
                format!("{} '{}' {damage}", named.label, lacking.display())
            );
        }
        let refused = refusal(usable.with(AUTHORITY, &lacking), DriverTrust::Bundled).await;
        assert!(matches!(
            refused.current_context(),
            ClientConfigError::RefusedTlsFiles
        ));
    }

    /// Damage counts wherever it stands: behind the private key a driver may stop at, and in a file
    /// beside one that only lacks something.
    #[nervix_primitives::test]
    async fn damage_is_found_to_the_end_of_every_file_before_what_a_file_lacks() {
        let [one_line, _] = DamagedKeyFile::ALL;
        let usable = UsableFiles::written();
        let private_key = usable.paths.key_file.as_ref();
        let private_key = private_key.assured("the usable client names a private key");
        let private_key = fs::read_to_string(private_key).assured("the fixture is readable");
        let damaged_behind = usable.beside(&format!("{private_key}{}", one_line.content));
        let mut paths = usable.with(PRIVATE_KEY, &damaged_behind);
        let lacking = usable.directory.path().join("lacking.pem");
        fs::write(&lacking, "no section is written here\n").assured("the fixture is writable");
        CERTIFICATE.name(&mut paths, lacking);
        let refused = refusal(paths, DriverTrust::Bundled).await;
        one_line.assert_withheld_by(&refused);
        assert_eq!(
            shown(&refused),
            format!(
                "TLS private key '{}' {}",
                damaged_behind.display(),
                one_line.damage
            )
        );
    }

    /// The node finds nothing wrong when a file was replaced meanwhile, or when the driver reads by
    /// rules of its own. The report then says that a reason is withheld.
    #[nervix_primitives::test]
    async fn files_the_node_finds_nothing_wrong_with_are_refused_without_the_drivers_reason() {
        let usable = UsableFiles::written();
        let executor = Executor::default();
        let files = DriverTlsFiles::new(usable.paths.clone(), DriverTrust::Host, executor.clone());
        assert_eq!(
            executor.ordinary_blocking().submitted,
            0,
            "a client whose files are not refused reads none here"
        );
        let refused = files.refusal().await;
        assert!(matches!(
            refused.current_context(),
            ClientConfigError::RefusedTlsFiles
        ));
        assert_eq!(executor.ordinary_blocking().submitted, 1);
        assert_eq!(
            shown(&refused),
            "the driver refused the client's TLS files for a reason that may repeat what they \
             hold, so it is withheld"
        );
        assert!(refused.downcast_ref::<ExecutionError>().is_none());
    }

    /// Names the check a child process runs.
    const CHILD: &str = "NERVIX_TEST_DRIVER_FILES_HOST_TRUST";

    #[nervix_primitives::test]
    async fn a_host_trust_store_that_cannot_be_read_whole_is_described_and_never_shown() {
        if std::env::var_os(CHILD).is_some() {
            describe_the_host_trust_store().await;
            return;
        }
        // The trust store is found through the process environment. Isolate those paths in this one
        // child, never in the test process that runs alongside the other connector tests.
        let directory = tempfile::tempdir().assured("a temporary directory can be created");
        let store = directory.path().join("missing.pem");
        let certificates = directory.path().join("certificates");
        fs::create_dir(&certificates).assured("the store directory is writable");
        for (index, damaged) in DamagedKeyFile::ALL.iter().enumerate() {
            fs::write(
                certificates.join(format!("damaged-{index}.pem")),
                damaged.content,
            )
            .assured("the damaged fixture is writable");
        }
        let executable = std::env::current_exe().assured("the running test has an executable");
        let mut child = tokio::process::Command::new(executable);
        child
            .args([
                "--exact",
                "tls::driver_files::tests::a_host_trust_store_that_cannot_be_read_whole_is_described_and_never_shown",
                "--nocapture",
            ])
            .env(CHILD, &store)
            .env("SSL_CERT_FILE", &store)
            .env("SSL_CERT_DIR", &certificates)
            .kill_on_drop(true);
        let output =
            nervix_primitives::time::timeout(std::time::Duration::from_secs(60), child.output())
                .await
                .assured("the isolated check finishes within its supervision bound")
                .assured("the child check starts");
        let reported = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && reported.contains("1 passed"),
            "{reported}{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    /// The check the child process runs, whose trust store names one missing file and a directory
    /// of damaged ones.
    async fn describe_the_host_trust_store() {
        let missing = std::env::var_os(CHILD).assured("the parent names the missing file");
        let no_files = client_tls_paths(tls_reader(&[]));
        let refused = refusal(no_files.clone(), DriverTrust::Host).await;
        let shown = shown(&refused);
        let missing = Path::new(&missing).display().to_string();
        assert!(shown.starts_with("failed to read the host's TLS trust store: "));
        assert!(shown.contains(&missing), "{shown} does not name {missing}");
        for damaged in DamagedKeyFile::ALL {
            damaged.assert_withheld_by(&refused);
            let described = format!("a file of it {}", damaged.damage);
            assert!(
                shown.contains(&described),
                "{shown} does not say {described}"
            );
        }

        // A driver that trusts authorities of its own reads no file of its host, and neither does
        // one whose client names a CA file.
        let bundled = refusal(no_files, DriverTrust::Bundled).await;
        let named = refusal(UsableFiles::written().paths, DriverTrust::Host).await;
        for refused in [bundled, named] {
            assert!(matches!(
                refused.current_context(),
                ClientConfigError::RefusedTlsFiles
            ));
        }
    }
}
