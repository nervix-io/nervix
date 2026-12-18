//! The offline metadata provisioning a scenario drives through the real `nervix-cli`: the providers
//! configuration, wrapping keys and metadata secret files it writes, the commands it runs, and what
//! it checks of the documents, of the files left behind and of everything the CLI printed.
//!
//! Layer: test harness.
//! - **Owns.** The scenario's provisioning directory, its keys and secrets, its Cloud KMS front,
//!   tokens and metadata server, the CLI runs and their output, and opening the documents through
//!   the provisioning library.
//! - **Depends on.** The scenario world, the CLI the build left beside the scenario executable, the
//!   environment's Cloud KMS emulator and front, and the public contract of the provisioning
//!   library, its conformance suite and the key set.
//! - **Must not know.** How the CLI reads, wraps or publishes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the offline metadata provisioning fixture")
)]

use std::{
    collections::BTreeMap,
    ffi::OsString,
    os::{fd::OwnedFd, unix::fs::PermissionsExt as _},
    path::PathBuf,
    process::{ExitStatus, Output},
    time::Duration,
};

use base64::Engine as _;
use cucumber::{given, then, when};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_dns::DnsConfiguration;
use nervix_primitives::sync::StdArc;
use nervix_recovery::Discarded as _;
use nervix_storage_keys::{
    DocumentLimits, Name, Selector, SelectorComponent, SelectorValue,
    document::Document,
    keyset::{KeySet, Resolved},
    provisioning::{
        Authority, Outward, ProvidersConfig, WrappedMetadata,
        conformance::{self, Fixture},
    },
};
use nervix_test_environment::{
    CLOUD_KMS_ADDR, DependencyEnvironment,
    azure_key_vault::{self, AzureKeyVault, OPEN, PROVISION, TENANT},
    cloud_kms::{CloudKmsFront, Fault, MetadataServer, Method},
};
use tempfile::TempDir;
use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _};

use super::ScenarioWorld;

/// How long one CLI run, one wait for the CLI to open its input and one wait for its exit may take.
const CLI_WAIT: Duration = Duration::from_secs(60);

/// The time a scenario gives Azure fixture shutdown before reporting a teardown failure.
const AZURE_FIXTURE_SHUTDOWN: Duration = Duration::from_secs(60);

/// The bounds the fixture reads a providers configuration with: the key document's defaults.
const LIMITS: DocumentLimits = DocumentLimits {
    max_document_bytes: 16 * 1024 * 1024,
    max_entries: 100_000,
};

/// A wrapping key, by the provider that declares it and its name there.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct KeyName {
    provider: String,
    key: String,
}

/// The kind of a Google Cloud KMS wrapping key, as a scenario and a document name it.
const GOOGLE_CLOUD_KMS: &str = "google_cloud_kms";

/// The project every Cloud KMS key of a scenario belongs to.
const GOOGLE_PROJECT: &str = "acme-prod";

/// How long one Cloud KMS request of a scenario may take, its attempts and the pause between them.
const GOOGLE_TIMEOUT_MS: u64 = 20_000;
const GOOGLE_ATTEMPTS: u32 = 3;
const GOOGLE_RETRY_DELAY_MS: u64 = 50;

/// The full resource name of the Cloud KMS key a scenario calls `key` in provider `provider`.
fn google_key_name(key: &KeyName) -> String {
    format!(
        "projects/{GOOGLE_PROJECT}/locations/europe-west3/keyRings/{}/cryptoKeys/{}",
        key.provider, key.key
    )
}

/// A scenario's Cloud KMS: its front over the shared emulator, the token its providers present,
/// and the metadata server that issues a workload's tokens once a scenario starts one.
struct GoogleKms {
    front: StdArc<CloudKmsFront>,
    token: String,
    metadata: Option<MetadataServer>,
    /// The front's certificate authority and every provider's token file, outside the provisioning
    /// directory.
    credentials: TempDir,
}

impl GoogleKms {
    fn token_file(&self) -> PathBuf {
        self.credentials.path().join("access.token")
    }

    fn ca_file(&self) -> PathBuf {
        self.credentials.path().join("front-ca.pem")
    }
}

/// A CLI started in the background, with what it printed to standard error so far.
struct RunningCli {
    child: tokio::process::Child,
    stderr: Vec<u8>,
}

/// The vault fixture, caller permissions and keys a single scenario owns.
struct AzureFixture {
    environment: DependencyEnvironment,
    vault: AzureKeyVault,
    keys: Vec<String>,
    caller: &'static str,
}

impl AzureFixture {
    async fn start() -> Self {
        // Testcontainers can synchronously drop a network while another fixture is creating one.
        // Start and stop each environment on its own task so this cannot block the Cucumber
        // task that polls all scenarios.
        nervix_primitives::task::spawn(async {
            let scope = format!("az{}", uuid::Uuid::now_v7().simple());
            let mut environment = DependencyEnvironment::from_environment(scope);
            let vault = environment
                .start_azure_key_vault()
                .await
                .assured("the Azure Key Vault fixture starts");
            Self {
                environment,
                vault,
                keys: Vec::new(),
                caller: PROVISION,
            }
        })
        .await
        .assured("the Azure Key Vault fixture startup task finishes")
    }
}

/// One scenario's provisioning directory and everything the scenario wrote and ran there.
#[derive(Default)]
pub(super) struct MetadataProvisioning {
    directory: Option<TempDir>,
    scope: String,
    providers: serde_json::Map<String, serde_json::Value>,
    /// The bytes each local wrapping key's file decodes to.
    wrapping_keys: BTreeMap<KeyName, Vec<u8>>,
    /// The text each metadata secret file holds.
    secret_texts: BTreeMap<String, String>,
    /// The secret each metadata secret file or opened document holds.
    secrets: BTreeMap<String, [u8; 32]>,
    /// Material of the wrong length a metadata secret file holds, which must not appear either.
    withheld: Vec<Vec<u8>>,
    /// Everything every CLI run printed.
    outputs: Vec<Output>,
    running: Option<RunningCli>,
    /// What each scenario key is called on the CLI's command line, where it differs from its name.
    cli_keys: BTreeMap<KeyName, String>,
    google: Option<GoogleKms>,
    azure: Option<AzureFixture>,
}

impl Drop for MetadataProvisioning {
    /// Give the scenario's own files and directory back to their owner, so the directory is
    /// removed whatever a step took away.
    fn drop(&mut self) {
        let Some(directory) = &self.directory else {
            return;
        };
        let owner_only = std::fs::Permissions::from_mode(0o700);
        std::fs::set_permissions(directory.path(), owner_only.clone()).discarded(
            "a directory that keeps a narrowed mode only stays behind in the system's temporary \
             directory",
        );
        if let Ok(entries) = std::fs::read_dir(directory.path()) {
            for entry in entries.flatten() {
                std::fs::set_permissions(entry.path(), owner_only.clone()).discarded(
                    "a file that keeps a narrowed mode only stays behind in the system's \
                     temporary directory",
                );
            }
        }
    }
}

fn base64_text(bytes: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

fn random_bytes(length: usize) -> Vec<u8> {
    let mut bytes = vec![0; length];
    nervix_crypto::random::fill(&mut bytes);
    bytes
}

fn provisioning(world: &mut ScenarioWorld) -> &mut MetadataProvisioning {
    world
        .metadata_provisioning
        .as_mut()
        .verified("the background creates the provisioning directory first")
}

impl MetadataProvisioning {
    fn directory(&self) -> &TempDir {
        self.directory
            .as_ref()
            .verified("the background creates the provisioning directory first")
    }

    fn path(&self, file: &str) -> PathBuf {
        self.directory().path().join(file)
    }

    fn key_file(key: &KeyName) -> String {
        format!("{}-{}.key", key.provider, key.key)
    }

    fn write_providers(&self) {
        let configuration = serde_json::json!({"scope": self.scope, "providers": self.providers});
        let text = serde_json::to_vec_pretty(&configuration).assured("a JSON value serializes");
        std::fs::write(self.path("providers.json"), text)
            .assured("the scenario's directory is writable");
    }

    fn write_key(&mut self, key: &KeyName, length: usize) {
        let bytes = random_bytes(length);
        let file = self.path(&Self::key_file(key));
        std::fs::write(&file, format!("{}\n", base64_text(&bytes)))
            .assured("the scenario's directory is writable");
        self.wrapping_keys.insert(key.clone(), bytes);
    }

    /// The `--key` a command names scenario key `key` of `provider` with.
    fn cli_key(&self, provider: &str, key: &str) -> String {
        let named = KeyName {
            provider: provider.to_owned(),
            key: key.to_owned(),
        };
        match self.cli_keys.get(&named) {
            Some(cli_key) => cli_key.clone(),
            None => key.to_owned(),
        }
    }

    fn google(&self) -> &GoogleKms {
        self.google
            .as_ref()
            .verified("a preceding step declared a google_cloud_kms wrapping key")
    }

    /// Start the scenario's Cloud KMS front over the emulator at `emulator`, once.
    async fn start_google(&mut self, emulator: &str) {
        if self.google.is_some() {
            return;
        }
        let front = CloudKmsFront::start(emulator)
            .await
            .unwrap_or_else(|error| panic!("the Cloud KMS front starts: {error}"));
        let credentials = tempfile::Builder::new()
            .prefix("nervix-metadata-provisioning-credentials-")
            .tempdir()
            .assured("a temporary directory");
        let token = format!(
            "ya29.scenario-{}",
            base64_text(&random_bytes(18)).replace(['+', '/', '='], "")
        );
        front.grant(&token, None, None);
        let google = GoogleKms {
            front: StdArc::new(front),
            token,
            metadata: None,
            credentials,
        };
        std::fs::write(google.ca_file(), google.front.ca_pem()).assured("writable");
        std::fs::write(google.token_file(), format!("{}\n", google.token)).assured("writable");
        self.google = Some(google);
    }

    /// Declare provider `provider` of kind google_cloud_kms, reaching the scenario's front with the
    /// scenario's token.
    fn declare_google_provider(&mut self, provider: &str) {
        let google = self.google();
        let declaration = serde_json::json!({
            "kind": GOOGLE_CLOUD_KMS,
            "endpoint": google.front.endpoint(),
            "project": GOOGLE_PROJECT,
            "credentials": {"access_token": {"file": google.token_file()}},
            "ca_file": google.ca_file(),
            "timeout_ms": GOOGLE_TIMEOUT_MS,
            "attempts": GOOGLE_ATTEMPTS,
            "retry_delay_ms": GOOGLE_RETRY_DELAY_MS,
        });
        self.providers
            .entry(provider.to_owned())
            .or_insert(declaration);
        self.write_providers();
    }

    async fn declare_google_key(&mut self, key: KeyName) {
        let name = google_key_name(&key);
        self.google()
            .front
            .create_key(&name)
            .await
            .unwrap_or_else(|error| panic!("the Cloud KMS key {name} is created: {error}"));
        self.declare_google_provider(&key.provider);
        self.cli_keys.insert(key, name);
    }

    fn declare_key(&mut self, kind: &str, key: KeyName, length: usize) {
        if kind != "local" {
            panic!(
                "no scenario fixture provisions a {kind} wrapping key; the task that adds the \
                 {kind} kind adds its fixture"
            );
        }
        self.write_key(&key, length);
        let file = self.path(&Self::key_file(&key));
        let provider = self
            .providers
            .entry(key.provider.clone())
            .or_insert_with(|| serde_json::json!({"kind": "local", "keys": {}}));
        provider["keys"][&key.key] = serde_json::json!({"secret": {"file": file}});
        self.write_providers();
    }

    async fn declare_azure_key(&mut self, key: KeyName) {
        let fixture = self
            .azure
            .as_mut()
            .verified("the scenario starts Azure Key Vault first");
        let remote_key = fixture
            .vault
            .create_key()
            .await
            .assured("the emulator provisions a fresh RSA key");
        let provider = self.providers.entry(key.provider).or_insert_with(|| {
            serde_json::json!({
                "kind": "azure_key_vault",
                "vault": fixture.vault.endpoint,
                "tenant": TENANT,
                "ca_file": fixture.vault.ca_file,
                "identity": {"kind": "managed_identity"},
                "keys": {},
            })
        });
        provider["keys"][key.key] = serde_json::json!(remote_key);
        fixture.keys.push(remote_key);
        self.write_providers();
    }

    pub(super) async fn cleanup_azure(&mut self) {
        let Some(mut fixture) = self.azure.take() else {
            return;
        };
        let cleanup = nervix_primitives::task::spawn(async move {
            for key in fixture.keys {
                if let Err(error) = fixture.vault.remove_key(&key).await {
                    super::append_cucumber_log_line(&format!(
                        "Azure fixture key cleanup failed: {error}"
                    ));
                }
            }
            if let Err(error) = fixture.environment.shutdown().await {
                super::append_cucumber_log_line(&format!("Azure fixture teardown failed: {error}"));
            }
        });
        nervix_primitives::time::timeout(AZURE_FIXTURE_SHUTDOWN, cleanup)
            .await
            .assured("Azure fixture teardown finishes within 60 seconds")
            .assured("the Azure fixture teardown task finishes");
    }

    fn write_secret_text(&mut self, file: &str, text: String) {
        std::fs::write(self.path(file), &text).assured("the scenario's directory is writable");
        self.secret_texts.insert(file.to_owned(), text);
    }

    fn last_output(&self) -> &Output {
        self.outputs.last().verified("a preceding step ran the CLI")
    }

    fn arguments(&self, command: &str, rest: &[(&str, OsString)], replace: bool) -> Vec<OsString> {
        let mut arguments: Vec<OsString> = ["storage-keys", "metadata", command]
            .into_iter()
            .map(OsString::from)
            .collect();
        arguments.push("--config".into());
        arguments.push(self.path("providers.json").into_os_string());
        for (option, value) in rest {
            arguments.push(OsString::from(*option));
            arguments.push(value.clone());
        }
        if replace {
            arguments.push("--replace".into());
        }
        arguments
    }

    fn command(
        &self,
        arguments: &[OsString],
        caller: Option<&'static str>,
    ) -> tokio::process::Command {
        let mut command = tokio::process::Command::new(super::scenario_cli_binary());
        command.args(arguments).kill_on_drop(true);
        if let Some(fixture) = &self.azure {
            command
                .env("IDENTITY_ENDPOINT", &fixture.vault.identity_endpoint)
                .env("IDENTITY_HEADER", caller.unwrap_or(fixture.caller));
        }
        command
    }

    async fn run(&mut self, arguments: Vec<OsString>) {
        let mut command = self.command(&arguments, None);
        let output = nervix_primitives::time::timeout(CLI_WAIT, command.output())
            .await
            .unwrap_or_else(|_| panic!("the CLI did not end within {CLI_WAIT:?}"))
            .unwrap_or_else(|error| panic!("the CLI could not start: {error}"));
        self.outputs.push(output);
    }

    /// The document `file` holds, opened through key `key` of provider `provider` as the current
    /// providers configuration declares it.
    async fn open(&mut self, file: &str, provider: &str, key: &str) -> [u8; 32] {
        let bytes = std::fs::read(self.path(file)).assured("the CLI wrote the document");
        let document = WrappedMetadata::parse(&bytes)
            .unwrap_or_else(|report| panic!("{file} is a wrapped document: {report:?}"));
        let configuration =
            std::fs::read(self.path("providers.json")).assured("the fixture wrote it");
        let configuration = ProvidersConfig::parse(&configuration, &LIMITS)
            .unwrap_or_else(|report| panic!("the configuration is valid: {report:?}"));
        let record = document.association().authority();
        assert_eq!(record.provider().as_str(), provider);
        assert_eq!(record.key().as_str(), self.cli_key(provider, key));
        let secret =
            if record.kind() == nervix_storage_keys::provisioning::AuthorityKind::AzureKeyVault {
                self.open_azure(file).await
            } else {
                let authority = configuration
                    .resolve_authority(
                        record.provider(),
                        record.key(),
                        Some(record),
                        Some(&outward()),
                    )
                    .await
                    .unwrap_or_else(|report| panic!("the key is usable: {report:?}"));
                let secret = document
                    .open(&authority)
                    .await
                    .unwrap_or_else(|report| panic!("{file} opens: {report:?}"));
                *secret.expose()
            };
        self.secrets.insert(file.to_owned(), secret);
        secret
    }

    /// Open Azure through the real child CLI with an identity that has unwrap and has no GET
    /// permission. The resulting fixture document is local and can be opened in this process.
    async fn open_azure(&mut self, input: &str) -> [u8; 32] {
        let scratch = tempfile::tempdir().assured("an observation directory");
        let config_file = scratch.path().join("provider.json");
        let output_file = scratch.path().join("result.json");
        let mut providers = self.providers.clone();
        providers.insert(
            "observation".to_owned(),
            serde_json::json!({
                "kind": "local",
                "keys": {"key": {"secret": {"base64": base64_text(&random_bytes(32))}}},
            }),
        );
        let config = serde_json::json!({ "scope": self.scope, "providers": providers }).to_string();
        std::fs::write(&config_file, &config).assured("the observation configuration is writable");
        let arguments = [
            "storage-keys".into(),
            "metadata".into(),
            "rewrap".into(),
            "--config".into(),
            config_file.into_os_string(),
            "--input".into(),
            self.path(input).into_os_string(),
            "--provider".into(),
            "observation".into(),
            "--key".into(),
            "key".into(),
            "--output".into(),
            output_file.clone().into_os_string(),
        ];
        let mut command = self.command(&arguments, Some(OPEN));
        let output = nervix_primitives::time::timeout(CLI_WAIT, command.output())
            .await
            .assured("the historical lookup finishes")
            .assured("the CLI starts");
        assert!(
            output.status.success(),
            "historical open failed: {}",
            described(&output)
        );
        self.outputs.push(output);
        let config = ProvidersConfig::parse(config.as_bytes(), &LIMITS)
            .assured("valid fixture configuration");
        let document =
            WrappedMetadata::parse(&std::fs::read(output_file).assured("an observed document"))
                .assured("the observation document is valid");
        let authority = config
            .source_authority(document.association().authority())
            .await
            .assured("the observation wraps under a local key");
        *document
            .open(&authority)
            .await
            .assured("the observation opens")
            .expose()
    }

    fn secret_of(&self, file: &str) -> [u8; 32] {
        *self
            .secrets
            .get(file)
            .verified("a preceding step wrote or opened this secret")
    }
}

fn name(text: &str) -> Name {
    Name::new(text).assured("the scenario's names follow the name rule")
}

fn described(output: &Output) -> String {
    format!(
        "status {}; stdout: {}; stderr: {}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

/// The lookup token a node derives for one customer from `secret` as its metadata secret.
async fn lookup_token(scope: &str, secret: [u8; 32]) -> nervix_storage_keys::LookupToken {
    let document = serde_json::json!({"scope": scope, "metadata": {"secret": {"base64": base64_text(&secret)}}});
    let text = serde_json::to_vec(&document).assured("a JSON value serializes");
    let document = Document::parse(&text, &LIMITS).assured("a valid key document");
    let keys = KeySet::adopt(Resolved::resolve(document).await, None)
        .assured("a document with only a metadata secret is adopted");
    let selector = Selector::new(vec![SelectorComponent {
        field: name("customer"),
        value: SelectorValue::Signed(42),
    }])
    .assured("a one-component selector is valid");
    keys.metadata()
        .assured("the metadata authority is adopted")
        .lookup_token(&selector)
}

#[given(expr = "a metadata provisioning directory for scope {string}")]
fn given_provisioning_directory(world: &mut ScenarioWorld, scope: String) {
    let directory = tempfile::Builder::new()
        .prefix("nervix-metadata-provisioning-")
        .tempdir()
        .assured("a temporary directory");
    let mut fixture = MetadataProvisioning::default();
    fixture.directory = Some(directory);
    fixture.scope = scope;
    fixture.write_providers();
    world.metadata_provisioning = Some(fixture);
}

/// Start the suite's Cloud KMS emulator and the scenario's front over it.
async fn start_google(world: &mut ScenarioWorld) {
    super::initialize_scenario_identity(world);
    world
        .dependencies
        .start_cloud_kms(&world.test_id)
        .await
        .expect("the Cloud KMS emulator container should start");
    let emulator = world
        .dependencies
        .endpoints()
        .get(CLOUD_KMS_ADDR)
        .expect("the Cloud KMS emulator publishes its endpoint")
        .to_owned();
    provisioning(world).start_google(&emulator).await;
}

#[given(expr = "a {word} wrapping key {string} in provider {string}")]
async fn given_wrapping_key(
    world: &mut ScenarioWorld,
    kind: String,
    key: String,
    provider: String,
) {
    let name = KeyName { provider, key };
    if kind == GOOGLE_CLOUD_KMS {
        start_google(world).await;
        provisioning(world).declare_google_key(name).await;
    } else if kind == "azure_key_vault" {
        let fixture = provisioning(world);
        if fixture.azure.is_none() {
            fixture.azure = Some(AzureFixture::start().await);
        }
        fixture.declare_azure_key(name).await;
    } else {
        provisioning(world).declare_key(&kind, name, 32);
    }
}

#[given(expr = "a {word} wrapping key {string} in provider {string} holding {int} bytes")]
fn given_wrapping_key_of_length(
    world: &mut ScenarioWorld,
    kind: String,
    key: String,
    provider: String,
    length: usize,
) {
    provisioning(world).declare_key(&kind, KeyName { provider, key }, length);
}

#[when(expr = "{word} wrapping key {string} of provider {string} is replaced by a different key")]
async fn when_wrapping_key_replaced(
    world: &mut ScenarioWorld,
    kind: String,
    key: String,
    provider: String,
) {
    let name = KeyName { provider, key };
    let fixture = provisioning(world);
    if kind == GOOGLE_CLOUD_KMS {
        let resource = google_key_name(&name);
        fixture
            .google()
            .front
            .replace_key(&resource)
            .await
            .unwrap_or_else(|error| panic!("the Cloud KMS key {resource} is replaced: {error}"));
    } else if kind == "azure_key_vault" {
        fixture.declare_azure_key(name).await;
    } else {
        assert_eq!(kind, "local");
        fixture.write_key(&name, 32);
    }
}

#[when(expr = "Azure Key Vault rotates key {string} of provider {string}")]
async fn when_azure_key_rotates(world: &mut ScenarioWorld, key: String, provider: String) {
    let fixture = provisioning(world);
    let azure = fixture
        .azure
        .as_ref()
        .verified("the Azure fixture is running");
    let remote = fixture.providers[&provider]["keys"][&key]
        .as_str()
        .verified("the key exists");
    azure
        .vault
        .rotate(remote)
        .await
        .assured("the emulator installs another key version");
}

#[given(expr = "the Azure identity can only unwrap keys")]
fn given_azure_open_only(world: &mut ScenarioWorld) {
    provisioning(world)
        .azure
        .as_mut()
        .verified("the Azure fixture is running")
        .caller = OPEN;
}

#[then(expr = "Azure documents {string} and {string} use different key versions")]
fn then_azure_versions_differ(world: &mut ScenarioWorld, earlier: String, later: String) {
    use nervix_storage_keys::provisioning::AuthorityRecord;
    let fixture = provisioning(world);
    let read = |file| {
        let bytes = std::fs::read(fixture.path(file)).assured("the CLI wrote the Azure document");
        let wrapped = WrappedMetadata::parse(&bytes).assured("a valid Azure wrapped document");
        let AuthorityRecord::AzureKeyVault { kid, .. } = wrapped.association().authority() else {
            panic!("expected an Azure document");
        };
        kid.as_str().to_owned()
    };
    assert_ne!(read(&earlier), read(&later));
}

#[given(expr = "{word} wrapping key {string} of provider {string} may not be read")]
fn given_wrapping_key_unreadable(
    world: &mut ScenarioWorld,
    kind: String,
    key: String,
    provider: String,
) {
    assert_eq!(
        kind, "local",
        "only a local key's file is withheld by the fixture"
    );
    let fixture = provisioning(world);
    let file = fixture.path(&MetadataProvisioning::key_file(&KeyName { provider, key }));
    std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o000)).assured("chmod");
    assert!(
        std::fs::read(&file).is_err(),
        "this scenario needs a user that file permissions apply to, not root"
    );
}

#[given(expr = "provider {string} is declared with the unsupported kind {string}")]
fn given_unsupported_provider(world: &mut ScenarioWorld, provider: String, kind: String) {
    let fixture = provisioning(world);
    fixture.providers.insert(
        provider,
        serde_json::json!({"kind": kind, "address": "https://keys.example.test"}),
    );
    fixture.write_providers();
}

#[given(expr = "a metadata secret file {string}")]
fn given_metadata_secret_file(world: &mut ScenarioWorld, file: String) {
    let fixture = provisioning(world);
    let secret: [u8; 32] = nervix_crypto::random::bytes();
    fixture.write_secret_text(&file, format!("{}\n", base64_text(&secret)));
    fixture.secrets.insert(file, secret);
}

#[given(expr = "a metadata secret file {string} holding {int} bytes")]
fn given_metadata_secret_file_of_length(world: &mut ScenarioWorld, file: String, length: usize) {
    let fixture = provisioning(world);
    let material = random_bytes(length);
    fixture.write_secret_text(&file, format!("{}\n", base64_text(&material)));
    fixture.withheld.push(material);
}

#[given(expr = "a metadata secret file {string} that is not base64")]
fn given_metadata_secret_file_not_base64(world: &mut ScenarioWorld, file: String) {
    provisioning(world).write_secret_text(&file, "zq7!x9#k2@w4^v8&p1\n".to_owned());
}

#[given(expr = "a metadata secret file {string} that the CLI waits on")]
fn given_metadata_secret_pipe(world: &mut ScenarioWorld, file: String) {
    let path = provisioning(world).path(&file);
    nix::unistd::mkfifo(
        &path,
        nix::sys::stat::Mode::S_IRUSR | nix::sys::stat::Mode::S_IWUSR,
    )
    .unwrap_or_else(|error| panic!("failed to create {}: {error}", path.display()));
}

#[given(expr = "file {string} holds {string}")]
fn given_file_holds(world: &mut ScenarioWorld, file: String, contents: String) {
    let path = provisioning(world).path(&file);
    std::fs::write(path, contents).assured("the scenario's directory is writable");
}

#[given("the provisioning directory may not be written")]
fn given_directory_not_writable(world: &mut ScenarioWorld) {
    let fixture = provisioning(world);
    let directory = fixture.directory().path().to_path_buf();
    std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(0o500)).assured("chmod");
    assert!(
        std::fs::write(directory.join("probe"), b"x").is_err(),
        "this scenario needs a user that file permissions apply to, not root"
    );
}

#[when(expr = "the providers configuration changes to scope {string}")]
fn when_scope_changes(world: &mut ScenarioWorld, scope: String) {
    let fixture = provisioning(world);
    fixture.scope = scope;
    fixture.write_providers();
}

#[when(expr = "wrapped document {string} is changed to name scope {string}")]
fn when_document_scope_changes(world: &mut ScenarioWorld, file: String, scope: String) {
    let path = provisioning(world).path(&file);
    let mut document: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&path).assured("the CLI wrote the document"))
            .assured("a wrapped document is JSON");
    document["scope"] = serde_json::json!(scope);
    std::fs::write(
        &path,
        serde_json::to_vec_pretty(&document).assured("serializes"),
    )
    .assured("the document is the scenario's own");
}

fn target(
    fixture: &MetadataProvisioning,
    provider: &str,
    key: &str,
) -> [(&'static str, OsString); 2] {
    [
        ("--provider", OsString::from(provider)),
        ("--key", OsString::from(fixture.cli_key(provider, key))),
    ]
}

async fn generate(
    world: &mut ScenarioWorld,
    key: &str,
    provider: &str,
    output: &str,
    replace: bool,
) {
    let fixture = provisioning(world);
    let mut rest = target(fixture, provider, key).to_vec();
    rest.push(("--output", fixture.path(output).into_os_string()));
    let arguments = fixture.arguments("generate", &rest, replace);
    fixture.run(arguments).await;
}

#[when(
    expr = "the CLI generates a metadata secret under key {string} of provider {string} into \
            {string}"
)]
async fn when_generates(world: &mut ScenarioWorld, key: String, provider: String, output: String) {
    generate(world, &key, &provider, &output, false).await;
}

#[when(
    expr = "the CLI generates a metadata secret under key {string} of provider {string} into \
            {string}, replacing it"
)]
async fn when_generates_replacing(
    world: &mut ScenarioWorld,
    key: String,
    provider: String,
    output: String,
) {
    generate(world, &key, &provider, &output, true).await;
}

fn wrap_arguments(
    fixture: &MetadataProvisioning,
    file: &str,
    key: &str,
    provider: &str,
    output: &str,
    replace: bool,
) -> Vec<OsString> {
    let mut rest = target(fixture, provider, key).to_vec();
    rest.push(("--input-file", fixture.path(file).into_os_string()));
    rest.push(("--output", fixture.path(output).into_os_string()));
    fixture.arguments("wrap", &rest, replace)
}

#[when(
    expr = "the CLI wraps metadata secret file {string} under key {string} of provider {string} \
            into {string}"
)]
async fn when_wraps(
    world: &mut ScenarioWorld,
    file: String,
    key: String,
    provider: String,
    output: String,
) {
    let fixture = provisioning(world);
    let arguments = wrap_arguments(fixture, &file, &key, &provider, &output, false);
    fixture.run(arguments).await;
}

#[when(expr = "the CLI rewraps {string} under key {string} of provider {string} into {string}")]
async fn when_rewraps(
    world: &mut ScenarioWorld,
    input: String,
    key: String,
    provider: String,
    output: String,
) {
    let fixture = provisioning(world);
    let mut rest = vec![("--input", fixture.path(&input).into_os_string())];
    rest.extend(target(fixture, &provider, &key));
    rest.push(("--output", fixture.path(&output).into_os_string()));
    let arguments = fixture.arguments("rewrap", &rest, false);
    fixture.run(arguments).await;
}

#[when(
    expr = "the CLI starts wrapping metadata secret file {string} under key {string} of provider \
            {string} into {string}, replacing it"
)]
fn when_starts_wrapping(
    world: &mut ScenarioWorld,
    file: String,
    key: String,
    provider: String,
    output: String,
) {
    let fixture = provisioning(world);
    let arguments = wrap_arguments(fixture, &file, &key, &provider, &output, true);
    let mut command = fixture.command(&arguments, None);
    command
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    let child = command
        .spawn()
        .unwrap_or_else(|error| panic!("the CLI could not start: {error}"));
    fixture.running = Some(RunningCli {
        child,
        stderr: Vec::new(),
    });
}

/// Open the pipe's writing end once the CLI holds its reading end: a pipe nobody reads refuses a
/// writer that does not wait.
async fn open_writer(path: &std::path::Path) -> OwnedFd {
    let opened = nervix_primitives::time::timeout(CLI_WAIT, async {
        loop {
            nervix_primitives::task::consume_budget().await;
            let flags = nix::fcntl::OFlag::O_WRONLY | nix::fcntl::OFlag::O_NONBLOCK;
            match nix::fcntl::open(path, flags, nix::sys::stat::Mode::empty()) {
                Ok(writer) => return writer,
                Err(nix::errno::Errno::ENXIO) => {
                    nervix_primitives::time::sleep(Duration::from_millis(20)).await;
                }
                Err(error) => panic!("the pipe's writing end could not open: {error}"),
            }
        }
    })
    .await;
    opened.unwrap_or_else(|_| panic!("the CLI did not open its input within {CLI_WAIT:?}"))
}

#[when(expr = "the CLI is interrupted while it waits for metadata secret file {string}")]
async fn when_interrupted(world: &mut ScenarioWorld, file: String) {
    let fixture = provisioning(world);
    let path = fixture.path(&file);
    let mut running = fixture
        .running
        .take()
        .verified("a preceding step started the CLI");
    let writer = open_writer(&path).await;
    let raw = running.child.id().verified("the CLI still runs");
    let pid = nix::unistd::Pid::from_raw(
        i32::try_from(raw).assured("a process id fits the operating system's pid type"),
    );
    nix::sys::signal::kill(pid, nix::sys::signal::Signal::SIGINT)
        .unwrap_or_else(|error| panic!("the CLI could not be interrupted: {error}"));
    let mut stderr = tokio::io::BufReader::new(
        running
            .child
            .stderr
            .take()
            .verified("the CLI was started with its standard error piped"),
    );
    let reported = nervix_primitives::time::timeout(CLI_WAIT, async {
        loop {
            nervix_primitives::task::consume_budget().await;
            let mut line = Vec::new();
            let read = stderr
                .read_until(b'\n', &mut line)
                .await
                .assured("the CLI's standard error is readable");
            running.stderr.extend_from_slice(&line);
            if read == 0 || String::from_utf8_lossy(&line).contains("cancelled") {
                return;
            }
        }
    })
    .await;
    reported
        .unwrap_or_else(|_| panic!("the CLI did not report the interruption within {CLI_WAIT:?}"));
    // The CLI no longer waits for the secret; closing the pipe ends the read the interrupted
    // command left behind, as the writer's own Ctrl-C would.
    drop(writer);
    let status: ExitStatus = nervix_primitives::time::timeout(CLI_WAIT, running.child.wait())
        .await
        .unwrap_or_else(|_| panic!("the CLI did not end within {CLI_WAIT:?}"))
        .unwrap_or_else(|error| panic!("the CLI could not be reaped: {error}"));
    stderr
        .read_to_end(&mut running.stderr)
        .await
        .assured("the CLI's standard error is readable");
    let mut stdout = Vec::new();
    if let Some(mut piped) = running.child.stdout.take() {
        piped
            .read_to_end(&mut stdout)
            .await
            .assured("the CLI's standard output is readable");
    }
    fixture.outputs.push(Output {
        status,
        stdout,
        stderr: running.stderr,
    });
}

#[then("the CLI metadata command succeeds")]
fn then_succeeds(world: &mut ScenarioWorld) {
    let output = provisioning(world).last_output();
    assert!(output.status.success(), "{}", described(output));
}

#[then(expr = "the CLI metadata command fails with {string}")]
fn then_fails_with(world: &mut ScenarioWorld, expected: String) {
    let output = provisioning(world).last_output();
    assert_eq!(output.status.code(), Some(1), "{}", described(output));
    assert!(
        String::from_utf8_lossy(&output.stderr).contains(&expected),
        "expected {expected:?} in {}",
        described(output)
    );
}

#[then("the CLI metadata command is cancelled")]
fn then_cancelled(world: &mut ScenarioWorld) {
    let output = provisioning(world).last_output();
    assert_eq!(output.status.code(), Some(130), "{}", described(output));
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("cancelled"),
        "{}",
        described(output)
    );
}

#[then(
    expr = "wrapped document {string} names scope {string} and key {string} of {word} provider \
            {string}"
)]
fn then_document_names(
    world: &mut ScenarioWorld,
    file: String,
    scope: String,
    key: String,
    kind: String,
    provider: String,
) {
    let fixture = provisioning(world);
    let path = fixture.path(&file);
    let document = WrappedMetadata::parse(&std::fs::read(path).assured("the CLI wrote it"))
        .unwrap_or_else(|report| panic!("{file} is a wrapped document: {report:?}"));
    let association = document.association();
    assert_eq!(association.scope().as_str(), scope);
    assert_eq!(association.authority().kind().as_ref(), kind);
    assert_eq!(association.authority().provider().as_str(), provider);
    assert_eq!(
        association.authority().key().as_str(),
        fixture.cli_key(&provider, &key)
    );
}

#[then(expr = "wrapped document {string} is readable only by its owner")]
fn then_owner_only(world: &mut ScenarioWorld, file: String) {
    let path = provisioning(world).path(&file);
    let mode = std::fs::metadata(path)
        .assured("the CLI wrote the document")
        .permissions()
        .mode();
    assert_eq!(mode & 0o777, 0o600, "mode {mode:o}");
}

#[then(expr = "wrapped document {string} opens under key {string} of provider {string}")]
async fn then_opens(world: &mut ScenarioWorld, file: String, key: String, provider: String) {
    provisioning(world).open(&file, &provider, &key).await;
}

#[then(
    expr = "wrapped document {string} opens under key {string} of provider {string} to the secret \
            of {string}"
)]
async fn then_opens_to(
    world: &mut ScenarioWorld,
    file: String,
    key: String,
    provider: String,
    source: String,
) {
    let fixture = provisioning(world);
    let opened = fixture.open(&file, &provider, &key).await;
    assert!(
        opened == fixture.secret_of(&source),
        "{file} holds the secret of {source}"
    );
}

#[then(expr = "wrapped documents {string} and {string} hold different secrets")]
fn then_different_secrets(world: &mut ScenarioWorld, left: String, right: String) {
    let fixture = provisioning(world);
    assert!(fixture.secret_of(&left) != fixture.secret_of(&right));
}

#[then(
    expr = "wrapped document {string} derives the same lookup tokens as metadata secret file \
            {string}"
)]
async fn then_same_lookup_tokens(world: &mut ScenarioWorld, file: String, source: String) {
    let fixture = provisioning(world);
    let scope = fixture.scope.clone();
    let opened = fixture.secret_of(&file);
    let original = fixture.secret_of(&source);
    assert_eq!(
        lookup_token(&scope, opened).await,
        lookup_token(&scope, original).await
    );
}

#[then(expr = "file {string} still holds {string}")]
fn then_file_holds(world: &mut ScenarioWorld, file: String, contents: String) {
    let path = provisioning(world).path(&file);
    assert_eq!(
        std::fs::read_to_string(path).assured("the file is the scenario's own"),
        contents
    );
}

#[then(expr = "file {string} does not exist")]
fn then_file_absent(world: &mut ScenarioWorld, file: String) {
    let path = provisioning(world).path(&file);
    assert!(
        std::fs::symlink_metadata(&path).is_err(),
        "{} exists",
        path.display()
    );
}

#[then(expr = "the provisioning directory holds exactly {string}")]
fn then_directory_holds(world: &mut ScenarioWorld, expected: String) {
    let fixture = provisioning(world);
    let mut entries: Vec<String> = std::fs::read_dir(fixture.directory().path())
        .assured("the scenario's directory is readable")
        .map(|entry| {
            entry
                .assured("a directory entry")
                .file_name()
                .to_string_lossy()
                .into_owned()
        })
        .collect();
    entries.sort();
    let mut expected: Vec<String> = expected.split(", ").map(str::to_owned).collect();
    expected.sort();
    assert_eq!(entries, expected);
}

#[then("no metadata secret appears in the CLI's output or in a wrapped document")]
fn then_no_secret_appears(world: &mut ScenarioWorld) {
    let fixture = provisioning(world);
    let mut secrets: Vec<Vec<u8>> = fixture
        .secrets
        .values()
        .map(|secret| secret.to_vec())
        .collect();
    secrets.extend(fixture.wrapping_keys.values().cloned());
    secrets.extend(fixture.withheld.iter().cloned());
    let mut forms = Vec::new();
    for secret in &secrets {
        forms.push(secret.clone());
        forms.push(base64_text(secret).into_bytes());
    }
    let mut places: Vec<(String, Vec<u8>)> = Vec::new();
    for output in &fixture.outputs {
        places.push(("the CLI's output".to_owned(), output.stdout.clone()));
        places.push(("the CLI's errors".to_owned(), output.stderr.clone()));
    }
    for entry in std::fs::read_dir(fixture.directory().path()).assured("readable") {
        let path = entry.assured("a directory entry").path();
        let is_document = path
            .extension()
            .is_some_and(|extension| extension == "json")
            && path
                .file_name()
                .is_some_and(|name| name != "providers.json");
        if is_document {
            places.push((
                path.display().to_string(),
                std::fs::read(&path).assured("readable"),
            ));
        }
    }
    for (place, bytes) in &places {
        if fixture.azure.is_some() {
            assert!(
                !azure_key_vault::contains_credential(bytes),
                "an Azure identity credential appears in {place}",
            );
        }
        for form in &forms {
            assert!(
                !bytes
                    .windows(form.len())
                    .any(|window| window == form.as_slice()),
                "a secret appears in {place}"
            );
        }
    }
}

#[then(expr = "the CLI's output shows no text of metadata secret file {string}")]
fn then_no_secret_text(world: &mut ScenarioWorld, file: String) {
    let fixture = provisioning(world);
    let text = fixture
        .secret_texts
        .get(&file)
        .verified("a preceding step wrote this file")
        .trim_end()
        .to_owned();
    let output = fixture.last_output();
    for stream in [&output.stdout, &output.stderr] {
        let printed = String::from_utf8_lossy(stream);
        for window in text.as_bytes().windows(6) {
            let fragment = String::from_utf8_lossy(window);
            assert!(
                !printed.contains(fragment.as_ref()),
                "the CLI printed {fragment:?} of the secret file: {printed}"
            );
        }
    }
}

#[given(expr = "google_cloud_kms provider {string} obtains its tokens from a metadata server")]
async fn given_metadata_credentials(world: &mut ScenarioWorld, provider: String) {
    let fixture = provisioning(world);
    let google = fixture
        .google
        .as_mut()
        .verified("a preceding step declared a google_cloud_kms wrapping key");
    if google.metadata.is_none() {
        let server = MetadataServer::start(google.front.clone(), Duration::from_secs(3600))
            .await
            .unwrap_or_else(|error| panic!("the metadata server starts: {error}"));
        google.metadata = Some(server);
    }
    let endpoint = google
        .metadata
        .as_ref()
        .verified("started above")
        .endpoint();
    fixture.providers[&provider]["credentials"] =
        serde_json::json!({"metadata": {"endpoint": endpoint}});
    fixture.write_providers();
}

#[then("the metadata server issued the token the CLI used")]
fn then_metadata_issued(world: &mut ScenarioWorld) {
    let google = provisioning(world).google();
    let issued = google
        .metadata
        .as_ref()
        .verified("a preceding step started the metadata server")
        .issued();
    assert!(issued >= 1, "the metadata server issued {issued} tokens");
}

fn method(text: &str) -> Method {
    match text {
        "encrypt" => Method::Encrypt,
        "decrypt" => Method::Decrypt,
        other => panic!("no Cloud KMS method {other:?}"),
    }
}

#[given(expr = "the Cloud KMS front answers the next {int} {word} request(s) with {word}")]
fn given_fault(world: &mut ScenarioWorld, count: usize, operation: String, fault: String) {
    let fault = match fault.as_str() {
        "unavailability" => Fault::Unavailable,
        "quota-exhaustion" => Fault::QuotaExhausted,
        "damage" => Fault::Damaged,
        "no-verification" => Fault::Unverified,
        "external-protection" => Fault::ExternalKey,
        other => panic!("no Cloud KMS fault {other:?}"),
    };
    provisioning(world)
        .google()
        .front
        .inject(method(&operation), fault, count);
}

#[then(expr = "the Cloud KMS front received {int} {word} request(s)")]
fn then_front_received(world: &mut ScenarioWorld, count: u64, operation: String) {
    let received = provisioning(world).google().front.calls(method(&operation));
    assert_eq!(received, count, "{operation} requests");
}

#[given(expr = "the scenario's Cloud KMS token may use only key {string} of provider {string}")]
fn given_token_scoped(world: &mut ScenarioWorld, key: String, provider: String) {
    let fixture = provisioning(world);
    let name = google_key_name(&KeyName { provider, key });
    let google = fixture.google();
    google
        .front
        .grant(&google.token, Some(&[name.as_str()]), None);
}

#[given("the scenario's Cloud KMS token has expired")]
fn given_token_expired(world: &mut ScenarioWorld) {
    let google = provisioning(world).google();
    google
        .front
        .grant(&google.token, None, Some(Duration::ZERO));
}

#[when(expr = "the primary version of google_cloud_kms key {string} of provider {string} changes")]
async fn when_primary_changes(world: &mut ScenarioWorld, key: String, provider: String) {
    let name = google_key_name(&KeyName { provider, key });
    provisioning(world)
        .google()
        .front
        .rotate_key(&name)
        .await
        .unwrap_or_else(|error| panic!("the Cloud KMS key {name} rotates: {error}"));
}

#[then(expr = "wrapped document {string} names version {int} of key {string} of provider {string}")]
fn then_document_version(
    world: &mut ScenarioWorld,
    file: String,
    version: u64,
    key: String,
    provider: String,
) {
    let fixture = provisioning(world);
    let document = WrappedMetadata::parse(
        &std::fs::read(fixture.path(&file)).assured("the CLI wrote the document"),
    )
    .unwrap_or_else(|report| panic!("{file} is a wrapped document: {report:?}"));
    let named = document
        .wrapped()
        .version()
        .map(|version| version.as_str().to_owned());
    let expected = format!(
        "{}/cryptoKeyVersions/{version}",
        fixture.cli_key(&provider, &key)
    );
    assert_eq!(named.as_deref(), Some(expected.as_str()));
}

#[then("no access token appears in the CLI's output or in a wrapped document")]
fn then_no_token_appears(world: &mut ScenarioWorld) {
    let fixture = provisioning(world);
    let token = fixture.google().token.clone();
    let mut places: Vec<(String, Vec<u8>)> = Vec::new();
    for output in &fixture.outputs {
        places.push(("the CLI's output".to_owned(), output.stdout.clone()));
        places.push(("the CLI's errors".to_owned(), output.stderr.clone()));
    }
    for entry in std::fs::read_dir(fixture.directory().path()).assured("readable") {
        let path = entry.assured("a directory entry").path();
        places.push((
            path.display().to_string(),
            std::fs::read(&path).unwrap_or_default(),
        ));
    }
    for (place, bytes) in &places {
        assert!(
            !bytes
                .windows(token.len())
                .any(|window| window == token.as_bytes()),
            "the access token appears in {place}"
        );
    }
}

/// The network the fixture reaches a key service through in process: the system's resolver
/// configuration, as the CLI uses without `--dns-*` options, and the default outward TLS policy.
fn outward() -> Outward {
    Outward::new(DnsConfiguration::system())
}

/// Two Cloud KMS keys of one provider, as the conformance suite exercises a kind.
struct ProvidedKeys {
    config: ProvidersConfig,
    outward: Outward,
    provider: Name,
    first: Name,
    second: Name,
}

impl ProvidedKeys {
    async fn opened(&self, key: &Name) -> Authority {
        self.config
            .resolve_authority(&self.provider, key, None, Some(&self.outward))
            .await
            .unwrap_or_else(|report| panic!("the key is usable: {report:?}"))
    }
}

impl Fixture for ProvidedKeys {
    type Authority = Authority;

    fn authority(&self) -> impl std::future::Future<Output = Authority> + Send {
        self.opened(&self.first)
    }

    fn other_authority(&self) -> impl std::future::Future<Output = Authority> + Send {
        self.opened(&self.second)
    }
}

#[then(
    expr = "the google_cloud_kms keys {string} and {string} of provider {string} pass the \
            wrapping authority conformance suite"
)]
async fn then_conformance(
    world: &mut ScenarioWorld,
    first: String,
    second: String,
    provider: String,
) {
    let fixture = provisioning(world);
    let configuration =
        std::fs::read(fixture.path("providers.json")).assured("the fixture wrote it");
    let keys = ProvidedKeys {
        config: ProvidersConfig::parse(&configuration, &LIMITS)
            .unwrap_or_else(|report| panic!("the configuration is valid: {report:?}")),
        outward: outward(),
        provider: name(&provider),
        first: name(&fixture.cli_key(&provider, &first)),
        second: name(&fixture.cli_key(&provider, &second)),
    };
    if let Err(report) = conformance::run(&keys).await {
        panic!("the Cloud KMS authority does not conform: {report:?}");
    }
}
