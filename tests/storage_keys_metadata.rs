//! The offline metadata provisioning a scenario drives through the real `nervix-cli`: the providers
//! configuration, wrapping keys and metadata secret files it writes, the commands it runs, and what
//! it checks of the documents, of the files left behind and of everything the CLI printed.
//!
//! Layer: test harness.
//! - **Owns.** The scenario's provisioning directory, its keys and secrets, the AWS KMS emulator's
//!   keys and the AWS identity the CLI runs with, its Cloud KMS front, tokens and metadata server,
//!   the Azure Key Vault fixture and its callers, the CLI runs and their output, and opening the
//!   documents through the provisioning library.
//! - **Depends on.** The scenario world, its dependency environment, the CLI the build left beside
//!   the scenario executable, the environment's Cloud KMS emulator and front, and the public
//!   contract of the provisioning library, its conformance suite and the key set.
//! - **Must not know.** How the CLI reads, wraps or publishes.
//!
//! An AWS KMS document is opened by the CLI itself, rewrapping it under a local key the fixture keeps
//! outside the provisioning directory, because only the CLI runs with the scenario's AWS identity:
//! the scenario process never takes AWS credentials from its own environment or files.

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

use aws_sdk_kms::{
    Client as KmsClient,
    config::{BehaviorVersion, Credentials, Region},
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
        Authority, AuthorityKind, Outward, ProviderDeclaration, ProvidersConfig, VaultAuthority,
        VaultDeclaration, WrappedMetadata,
        conformance::{self, Fixture},
    },
};
use nervix_test_environment::{
    CLOUD_KMS_ADDR, DependencyEnvironment, VAULT_ADDR,
    azure_key_vault::{self, AzureKeyVault, OPEN, PROVISION, TENANT},
    cloud_kms::{CloudKmsFront, Fault, MetadataServer, Method},
    vault::VaultAdmin,
};
use tempfile::TempDir;
use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _};

use super::{ScenarioWorld, initialize_scenario_identity};
use crate::common::dependencies::{AWS_KMS_ACCOUNT, AWS_KMS_ENDPOINT, AWS_KMS_TLS_ENDPOINT};

/// How long one CLI run, one wait for the CLI to open its input and one wait for its exit may take.
const CLI_WAIT: Duration = Duration::from_secs(60);

/// The time a scenario gives Azure fixture shutdown before reporting a teardown failure.
const AZURE_FIXTURE_SHUTDOWN: Duration = Duration::from_secs(60);

/// The bounds the fixture reads a providers configuration with: the key document's defaults.
const LIMITS: DocumentLimits = DocumentLimits {
    max_document_bytes: 16 * 1024 * 1024,
    max_entries: 100_000,
};

/// The region the fixture creates every AWS KMS key in and declares its providers in.
const AWS_REGION: &str = "us-east-1";

/// The access key of the fixture's own emulator client, which provisions keys and reads their
/// metadata; a request signed with it is the fixture's, never the CLI's.
const SETUP_ACCESS_KEY_ID: &str = "AKIANERVIXSCENARIOS0";

/// The local provider and key an AWS KMS document is rewrapped under so that the scenario can read
/// its secret, declared only in the configuration of that verifying run.
const VERIFYING_PROVIDER: &str = "nervix-verifying";
const VERIFYING_KEY: &str = "opened";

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

/// Temporary AWS credentials, as STS issues them: an access key, its secret and a session token.
#[derive(Debug, Clone)]
struct TemporaryCredentials {
    access_key_id: String,
    secret_access_key: String,
    session_token: String,
}

impl TemporaryCredentials {
    /// Credentials of the emulator's default account that no other scenario uses.
    fn fresh() -> Self {
        let id: [u8; 8] = nervix_crypto::random::bytes();
        let secret: [u8; 30] = nervix_crypto::random::bytes();
        let token: [u8; 48] = nervix_crypto::random::bytes();
        Self {
            access_key_id: format!("ASIA{}", faster_hex::hex_string(&id).to_uppercase()),
            secret_access_key: base64_text(&secret),
            session_token: base64_text(&token),
        }
    }
}

/// Where the CLI's AWS SDK finds its credentials in this scenario.
#[derive(Debug, Clone)]
enum AwsIdentity {
    /// Temporary credentials in the CLI's environment.
    Environment(TemporaryCredentials),
    /// Temporary credentials of a named profile in the scenario's own credentials file.
    Profile {
        name: String,
        credentials: TemporaryCredentials,
    },
    /// A web identity token the SDK exchanges with AWS STS for the role's temporary credentials.
    WebIdentity { role_arn: String, token: String },
}

/// The AWS side of one scenario: the emulator's keys it created and the identity the CLI uses.
struct AwsKms {
    /// The scenario's AWS configuration and credentials files and its web identity token.
    directory: TempDir,
    /// Plain HTTP to the emulator, for provisioning keys and reading its request recording.
    setup: KmsClient,
    setup_endpoint: String,
    /// The emulator behind its TLS front, the endpoint every provider declares.
    endpoint: String,
    /// The dev CA, which every provider trusts for that endpoint.
    ca_file: PathBuf,
    /// What each declared key's `key_id` says: a key ARN or an alias.
    key_ids: BTreeMap<KeyName, String>,
    /// Each alias a scenario named, by the label the scenario gives it.
    aliases: BTreeMap<String, String>,
    identity: AwsIdentity,
}

impl AwsKms {
    fn config_file(&self) -> PathBuf {
        self.directory.path().join("config")
    }

    fn credentials_file(&self) -> PathBuf {
        self.directory.path().join("credentials")
    }

    fn token_file(&self) -> PathBuf {
        self.directory.path().join("web-identity-token")
    }

    /// A new customer-managed symmetric key of the emulator's default account, and its ARN.
    async fn create_key(&self) -> String {
        let created = self
            .setup
            .create_key()
            .description("nervix storage keys scenario")
            .send()
            .await
            .unwrap_or_else(|error| panic!("the emulator creates a key: {error:?}"));
        created
            .key_metadata()
            .and_then(|metadata| metadata.arn())
            .verified("CreateKey answers with the new key's ARN")
            .to_owned()
    }

    /// The ARN of the key `key_id` names now: a key ARN names itself, an alias its target.
    async fn arn_of(&self, key_id: &str) -> String {
        let described = self
            .setup
            .describe_key()
            .key_id(key_id)
            .send()
            .await
            .unwrap_or_else(|error| panic!("the emulator describes {key_id}: {error:?}"));
        described
            .key_metadata()
            .and_then(|metadata| metadata.arn())
            .verified("DescribeKey answers with the key's ARN")
            .to_owned()
    }

    fn key_id(&self, key: &KeyName) -> &str {
        self.key_ids
            .get(key)
            .verified("a preceding step declared this AWS KMS key")
    }

    /// The emulator's recording of every request it received, in order.
    async fn recorded_requests(&self) -> Vec<serde_json::Value> {
        let url = format!(
            "{}/moto-api/recorder/download-recording",
            self.setup_endpoint
        );
        let recording = reqwest::get(&url)
            .await
            .and_then(reqwest::Response::error_for_status)
            .unwrap_or_else(|error| panic!("the emulator serves its recording: {error}"))
            .text()
            .await
            .unwrap_or_else(|error| panic!("the emulator's recording is text: {error}"));
        recording
            .lines()
            .filter(|line| !line.trim().is_empty())
            .map(|line| serde_json::from_str(line).assured("each recorded request is JSON"))
            .collect()
    }
}

/// One recorded request's header `name`, matched without regard to case.
fn recorded_header<'request>(
    request: &'request serde_json::Value,
    name: &str,
) -> Option<&'request str> {
    let headers = request.get("headers")?.as_object()?;
    headers
        .iter()
        .find(|(header, _)| header.eq_ignore_ascii_case(name))
        .and_then(|(_, value)| value.as_str())
}

/// One recorded request's body as text.
fn recorded_body(request: &serde_json::Value) -> String {
    let body = request
        .get("body")
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default();
    let encoded = request
        .get("body_encoded")
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false);
    if !encoded {
        return body.to_owned();
    }
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(body)
        .assured("the recorder encodes a binary body as base64");
    String::from_utf8_lossy(&bytes).into_owned()
}

/// The access key and region of a SigV4 `Authorization` header, whose credential scope must name
/// the `service`.
fn signature_scope(authorization: &str, service: &str) -> (String, String) {
    let credential = authorization
        .strip_prefix("AWS4-HMAC-SHA256 Credential=")
        .unwrap_or_else(|| panic!("a SigV4 signature: {authorization}"));
    let scope = credential
        .split(',')
        .next()
        .verified("split always yields a first part");
    let parts: Vec<&str> = scope.split('/').collect();
    let [access_key_id, _date, region, signed_service, terminator] = parts.as_slice() else {
        panic!("a five-part SigV4 credential scope: {scope}");
    };
    assert_eq!(*signed_service, service, "{authorization}");
    assert_eq!(*terminator, "aws4_request", "{authorization}");
    ((*access_key_id).to_owned(), (*region).to_owned())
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

/// One Vault provider of a scenario: a Transit mount of its own, the policy its token carries,
/// which grants exactly the keys the scenario granted it, and that token.
struct VaultProvider {
    mount: String,
    policy: String,
    granted: Vec<String>,
    token: String,
}

/// What a scenario provisioned in the suite's Vault: a mount, a policy and a token for each of its
/// Vault providers, and every token it issued, none of which may appear in what the CLI prints.
struct VaultFixture {
    admin: VaultAdmin,
    address: String,
    ca_file: PathBuf,
    providers: BTreeMap<String, VaultProvider>,
    tokens: Vec<String>,
}

impl VaultFixture {
    fn provider(&self, provider: &str) -> &VaultProvider {
        self.providers
            .get(provider)
            .verified("a preceding step declared a Vault key of this provider")
    }

    /// The paths of the Transit operations on `key` of `mount`, which a policy grants `update` on.
    fn paths(mount: &str, key: &str) -> [String; 3] {
        [
            format!("{mount}/datakey/plaintext/{key}"),
            format!("{mount}/encrypt/{key}"),
            format!("{mount}/decrypt/{key}"),
        ]
    }

    /// Rewrite `provider`'s policy to grant exactly the keys it was granted.
    async fn write_policy(&self, provider: &str) {
        let declared = self.provider(provider);
        let mut paths = Vec::new();
        for key in &declared.granted {
            paths.extend(Self::paths(&declared.mount, key));
        }
        self.admin
            .write_policy(&declared.policy, &paths)
            .await
            .assured("the scenario Vault takes the policy");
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
    /// Everything every CLI run a step judges printed.
    outputs: Vec<Output>,
    /// Everything every CLI run that only opened a document for the fixture printed.
    verifications: Vec<Output>,
    /// The directory of the local key AWS KMS documents are opened under, once one is opened.
    verifying: Option<TempDir>,
    running: Option<RunningCli>,
    /// What each scenario key is called on the CLI's command line, where it differs from its name.
    cli_keys: BTreeMap<KeyName, String>,
    google: Option<GoogleKms>,
    aws: Option<AwsKms>,
    /// Listeners that never accept, so a connection to one completes and is never answered; each
    /// stays bound until the scenario ends.
    silent: Vec<nervix_primitives::net::TcpListener>,
    azure: Option<AzureFixture>,
    vault: Option<VaultFixture>,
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

/// The AWS side of the scenario, which the first AWS KMS step creates with the emulator running.
async fn aws_kms(world: &mut ScenarioWorld) -> &mut AwsKms {
    if provisioning(world).aws.is_none() {
        initialize_scenario_identity(world);
        world
            .dependencies
            .start_aws_kms(&world.test_id)
            .await
            .expect("the AWS KMS emulator should start");
        let endpoints = world.dependencies.endpoints();
        let setup_endpoint = endpoints
            .get(AWS_KMS_ENDPOINT)
            .assured("the emulator publishes its plain endpoint")
            .to_owned();
        let endpoint = endpoints
            .get(AWS_KMS_TLS_ENDPOINT)
            .assured("the emulator publishes its TLS endpoint")
            .to_owned();
        let ca_file = endpoints
            .tls_ca_path()
            .assured("the emulator's TLS front publishes the dev CA")
            .to_path_buf();
        let setup_config = aws_sdk_kms::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new(AWS_REGION))
            .endpoint_url(&setup_endpoint)
            .credentials_provider(Credentials::new(
                SETUP_ACCESS_KEY_ID,
                "nervix-scenario-setup",
                None,
                None,
                "nervix-scenarios",
            ))
            .build();
        let directory = tempfile::Builder::new()
            .prefix("nervix-metadata-aws-")
            .tempdir()
            .assured("a temporary directory");
        provisioning(world).aws = Some(AwsKms {
            directory,
            setup: KmsClient::from_conf(setup_config),
            setup_endpoint,
            endpoint,
            ca_file,
            key_ids: BTreeMap::new(),
            aliases: BTreeMap::new(),
            identity: AwsIdentity::Environment(TemporaryCredentials::fresh()),
        });
    }
    provisioning(world)
        .aws
        .as_mut()
        .verified("created just above")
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

    fn declare_local_key(&mut self, key: KeyName, length: usize) {
        self.write_key(&key, length);
        let file = self.path(&Self::key_file(&key));
        let provider = self
            .providers
            .entry(key.provider.clone())
            .or_insert_with(|| serde_json::json!({"kind": "local", "keys": {}}));
        provider["keys"][&key.key] = serde_json::json!({"secret": {"file": file}});
        self.write_providers();
    }

    /// Declare `key` in its AWS KMS provider as `key_id`, a key ARN or an alias.
    fn declare_aws_key(&mut self, key: KeyName, key_id: String) {
        let aws = self
            .aws
            .as_mut()
            .verified("an AWS KMS step created the AWS side");
        let declaration = serde_json::json!({
            "kind": "aws_kms",
            "region": AWS_REGION,
            "account": AWS_KMS_ACCOUNT,
            "endpoint": aws.endpoint,
            "trust": {"ca_file": aws.ca_file},
            "keys": {},
        });
        aws.key_ids.insert(key.clone(), key_id.clone());
        let provider = self
            .providers
            .entry(key.provider.clone())
            .or_insert(declaration);
        provider["keys"][&key.key] = serde_json::json!({"key_id": key_id});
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

    fn vault(&mut self) -> &mut VaultFixture {
        self.vault
            .as_mut()
            .verified("a preceding step started the scenario Vault")
    }

    /// The token file of Vault provider `provider`, which is readable only by its owner.
    fn write_token(&self, provider: &str, token: &str) -> PathBuf {
        let file = self.path(&format!("{provider}.token"));
        std::fs::write(&file, token).assured("the scenario's directory is writable");
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o600)).assured("chmod");
        file
    }

    /// Create key `key` of Vault provider `provider` in the provider's own mount, and grant it to
    /// the provider's token unless `granted` is false. A provider's first key enables its mount
    /// and issues its token.
    async fn declare_vault_key(&mut self, key: KeyName, granted: bool) {
        let fixture = self.vault();
        if !fixture.providers.contains_key(&key.provider) {
            let mount = format!("metadata-{}", uuid::Uuid::now_v7().simple());
            fixture
                .admin
                .enable_transit(&mount)
                .await
                .assured("the scenario Vault enables a Transit mount");
            let policy = format!("{mount}-{}", key.provider);
            fixture
                .admin
                .write_policy(&policy, &[])
                .await
                .assured("the scenario Vault takes the policy");
            let token = fixture
                .admin
                .create_token(&policy)
                .await
                .assured("the scenario Vault issues a token");
            fixture.tokens.push(token.clone());
            fixture.providers.insert(
                key.provider.clone(),
                VaultProvider {
                    mount,
                    policy,
                    granted: Vec::new(),
                    token,
                },
            );
        }
        let mount = fixture.provider(&key.provider).mount.clone();
        fixture
            .admin
            .create_key(&mount, &key.key)
            .await
            .assured("the scenario Vault creates the Transit key");
        if granted {
            self.grant_vault_key(&key).await;
        }
        let fixture = self.vault();
        let declared = fixture.provider(&key.provider);
        let token = declared.token.clone();
        let mut declaration = serde_json::json!({
            "kind": "vault",
            "address": fixture.address,
            "mount": declared.mount,
            "ca_file": fixture.ca_file,
        });
        declaration["token_file"] = serde_json::json!(self.write_token(&key.provider, &token));
        self.providers.insert(key.provider.clone(), declaration);
        self.write_providers();
    }

    /// Grant key `key` to its provider's token, whether or not Vault holds it.
    async fn grant_vault_key(&mut self, key: &KeyName) {
        let fixture = self.vault();
        let declared = fixture
            .providers
            .get_mut(&key.provider)
            .verified("a preceding step declared a Vault key of this provider");
        declared.granted.push(key.key.clone());
        fixture.write_policy(&key.provider).await;
    }

    /// Withdraw key `key` from its provider's token, whose policy then no longer grants it.
    async fn withhold_vault_key(&mut self, key: &KeyName) {
        let fixture = self.vault();
        let declared = fixture
            .providers
            .get_mut(&key.provider)
            .verified("a preceding step declared a Vault key of this provider");
        declared.granted.retain(|granted| granted != &key.key);
        fixture.write_policy(&key.provider).await;
    }

    /// Remove what the scenario provisioned in the suite's Vault: every mount with its keys, every
    /// policy and every token.
    pub(super) async fn clean_up_vault(&mut self) -> std::io::Result<()> {
        let Some(fixture) = self.vault.take() else {
            return Ok(());
        };
        for token in &fixture.tokens {
            fixture.admin.revoke_token(token).await?;
        }
        for declared in fixture.providers.values() {
            fixture.admin.disable_transit(&declared.mount).await?;
            fixture.admin.delete_policy(&declared.policy).await?;
        }
        Ok(())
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

    /// The CLI with `arguments`, in an environment that holds no AWS setting of the machine's and
    /// exactly the AWS identity of the scenario, if it has one, and, when the scenario runs Azure
    /// Key Vault, its identity endpoint answering as `caller`, or as the fixture's caller.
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
        for (name, _) in std::env::vars_os() {
            if name.to_string_lossy().starts_with("AWS_") {
                command.env_remove(name);
            }
        }
        command.env("AWS_EC2_METADATA_DISABLED", "true");
        let Some(aws) = &self.aws else {
            return command;
        };
        command
            .env("AWS_CONFIG_FILE", aws.config_file())
            .env("AWS_SHARED_CREDENTIALS_FILE", aws.credentials_file());
        match &aws.identity {
            AwsIdentity::Environment(credentials) => {
                command
                    .env("AWS_ACCESS_KEY_ID", &credentials.access_key_id)
                    .env("AWS_SECRET_ACCESS_KEY", &credentials.secret_access_key)
                    .env("AWS_SESSION_TOKEN", &credentials.session_token);
            }
            AwsIdentity::Profile { .. } => {}
            AwsIdentity::WebIdentity { role_arn, .. } => {
                command
                    .env("AWS_ROLE_ARN", role_arn)
                    .env("AWS_WEB_IDENTITY_TOKEN_FILE", aws.token_file())
                    .env("AWS_ENDPOINT_URL_STS", &aws.endpoint);
            }
        }
        command
    }

    async fn run_output(&self, arguments: &[OsString]) -> Output {
        nervix_primitives::time::timeout(CLI_WAIT, self.command(arguments, None).output())
            .await
            .unwrap_or_else(|_| panic!("the CLI did not end within {CLI_WAIT:?}"))
            .unwrap_or_else(|error| panic!("the CLI could not start: {error}"))
    }

    async fn run(&mut self, arguments: Vec<OsString>) {
        let output = self.run_output(&arguments).await;
        self.outputs.push(output);
    }

    /// The document `file` holds, opened through the key it records, which must be key `key` of
    /// provider `provider` as the current providers configuration declares it.
    async fn open(&mut self, file: &str, provider: &str, key: &str) -> [u8; 32] {
        let bytes = std::fs::read(self.path(file)).assured("the CLI wrote the document");
        let document = WrappedMetadata::parse(&bytes)
            .unwrap_or_else(|report| panic!("{file} is a wrapped document: {report:?}"));
        let record = document.association().authority();
        assert_eq!(record.provider().as_str(), provider);
        assert_eq!(record.key().as_str(), self.cli_key(provider, key));
        let secret = match record.kind() {
            AuthorityKind::Local => {
                let configuration =
                    std::fs::read(self.path("providers.json")).assured("the fixture wrote it");
                let configuration = ProvidersConfig::parse(&configuration, &LIMITS)
                    .unwrap_or_else(|report| panic!("the configuration is valid: {report:?}"));
                let authority = configuration
                    .source_authority(record)
                    .await
                    .unwrap_or_else(|report| panic!("the key is usable: {report:?}"));
                let secret = document
                    .open(&authority)
                    .await
                    .unwrap_or_else(|report| panic!("{file} opens: {report:?}"));
                *secret.expose()
            }
            AuthorityKind::Vault | AuthorityKind::GoogleCloudKms => {
                let configuration =
                    std::fs::read(self.path("providers.json")).assured("the fixture wrote it");
                let configuration = ProvidersConfig::parse(&configuration, &LIMITS)
                    .unwrap_or_else(|report| panic!("the configuration is valid: {report:?}"));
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
            }
            AuthorityKind::AwsKms => self.open_through_the_cli(file).await,
            AuthorityKind::AzureKeyVault => self.open_azure(file).await,
        };
        self.secrets.insert(file.to_owned(), secret);
        secret
    }

    /// Open the AWS KMS document `file` holds through the CLI, which rewraps it under the
    /// fixture's local verifying key, then read that rewrapped document's secret locally.
    async fn open_through_the_cli(&mut self, file: &str) -> [u8; 32] {
        if self.verifying.is_none() {
            let directory = tempfile::Builder::new()
                .prefix("nervix-metadata-verifying-")
                .tempdir()
                .assured("a temporary directory");
            let verifying_key = random_bytes(32);
            std::fs::write(
                directory.path().join("opened.key"),
                format!("{}\n", base64_text(&verifying_key)),
            )
            .assured("the verifying directory is writable");
            self.wrapping_keys.insert(
                KeyName {
                    provider: VERIFYING_PROVIDER.to_owned(),
                    key: VERIFYING_KEY.to_owned(),
                },
                verifying_key,
            );
            self.verifying = Some(directory);
        }
        let verifying = self
            .verifying
            .as_ref()
            .verified("created just above")
            .path()
            .to_path_buf();
        let verifying_provider = serde_json::json!({
            "kind": "local",
            "keys": {VERIFYING_KEY: {"secret": {"file": verifying.join("opened.key")}}},
        });
        let mut providers = self.providers.clone();
        providers.insert(VERIFYING_PROVIDER.to_owned(), verifying_provider.clone());
        let configuration = serde_json::json!({"scope": self.scope, "providers": providers});
        let configuration_file = verifying.join("providers.json");
        std::fs::write(
            &configuration_file,
            serde_json::to_vec_pretty(&configuration).assured("a JSON value serializes"),
        )
        .assured("the verifying directory is writable");
        let output_file = verifying.join(format!("{}.json", self.verifications.len()));
        let arguments: Vec<OsString> = vec![
            "storage-keys".into(),
            "metadata".into(),
            "rewrap".into(),
            "--config".into(),
            configuration_file.into_os_string(),
            "--input".into(),
            self.path(file).into_os_string(),
            "--provider".into(),
            VERIFYING_PROVIDER.into(),
            "--key".into(),
            VERIFYING_KEY.into(),
            "--output".into(),
            output_file.clone().into_os_string(),
        ];
        let output = self.run_output(&arguments).await;
        assert!(
            output.status.success(),
            "{file} opens through the CLI: {}",
            described(&output)
        );
        self.verifications.push(output);
        let bytes = std::fs::read(&output_file).assured("the CLI wrote the rewrapped document");
        let rewrapped = WrappedMetadata::parse(&bytes)
            .unwrap_or_else(|report| panic!("the rewrapped document is valid: {report:?}"));
        let local = serde_json::json!({
            "scope": self.scope,
            "providers": {VERIFYING_PROVIDER: verifying_provider},
        });
        let local = ProvidersConfig::parse(
            &serde_json::to_vec(&local).assured("a JSON value serializes"),
            &LIMITS,
        )
        .unwrap_or_else(|report| panic!("the verifying configuration is valid: {report:?}"));
        let authority = local
            .authority(&name(VERIFYING_PROVIDER), &name(VERIFYING_KEY))
            .await
            .unwrap_or_else(|report| panic!("the verifying key is usable: {report:?}"));
        let secret = rewrapped
            .open(&authority)
            .await
            .unwrap_or_else(|report| panic!("the rewrapped document opens: {report:?}"));
        *secret.expose()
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

    /// Every CLI run's output, the runs a step judges and those that only opened a document.
    fn every_output(&self) -> impl Iterator<Item = &Output> {
        self.outputs.iter().chain(self.verifications.iter())
    }

    /// Every wrapped document the scenario's directory holds, with its path.
    fn documents(&self) -> Vec<(String, Vec<u8>)> {
        let mut documents = Vec::new();
        for entry in std::fs::read_dir(self.directory().path()).assured("readable") {
            let path = entry.assured("a directory entry").path();
            let is_document = path
                .extension()
                .is_some_and(|extension| extension == "json")
                && path
                    .file_name()
                    .is_some_and(|name| name != "providers.json");
            if is_document {
                documents.push((
                    path.display().to_string(),
                    std::fs::read(&path).assured("readable"),
                ));
            }
        }
        documents
    }

    /// Everything any CLI run printed and every document, each by where it was found.
    fn places(&self) -> Vec<(String, Vec<u8>)> {
        let mut places: Vec<(String, Vec<u8>)> = Vec::new();
        for output in self.every_output() {
            places.push(("the CLI's output".to_owned(), output.stdout.clone()));
            places.push(("the CLI's errors".to_owned(), output.stderr.clone()));
        }
        places.extend(self.documents());
        places
    }

    /// Assert that none of `forms` appears in anything any CLI run printed or in a document.
    fn assert_absent(&self, forms: &[Vec<u8>], what: &str) {
        for (place, bytes) in &self.places() {
            for form in forms {
                assert!(
                    !bytes
                        .windows(form.len())
                        .any(|window| window == form.as_slice()),
                    "{what} appears in {place}"
                );
            }
        }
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

fn document_json(path: &std::path::Path) -> serde_json::Value {
    serde_json::from_slice(&std::fs::read(path).assured("the CLI wrote the document"))
        .assured("a wrapped document is JSON")
}

fn write_document_json(path: &std::path::Path, document: &serde_json::Value) {
    std::fs::write(
        path,
        serde_json::to_vec_pretty(document).assured("serializes"),
    )
    .assured("the document is the scenario's own");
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

/// Declare a `kind` wrapping key `key` in provider `provider`, of `length` bytes when it is local.
async fn declare_key(world: &mut ScenarioWorld, kind: &str, key: KeyName, length: usize) {
    match kind {
        "local" => provisioning(world).declare_local_key(key, length),
        "aws_kms" => {
            let arn = aws_kms(world).await.create_key().await;
            provisioning(world).declare_aws_key(key, arn);
        }
        GOOGLE_CLOUD_KMS => {
            start_google(world).await;
            provisioning(world).declare_google_key(key).await;
        }
        "azure_key_vault" => {
            let fixture = provisioning(world);
            if fixture.azure.is_none() {
                fixture.azure = Some(AzureFixture::start().await);
            }
            fixture.declare_azure_key(key).await;
        }
        "vault" => {
            start_vault(world).await;
            provisioning(world).declare_vault_key(key, true).await;
        }
        _ => panic!(
            "no scenario fixture provisions a {kind} wrapping key; the task that adds the {kind} \
             kind adds its fixture"
        ),
    }
}
/// Start the suite's Vault, once, and give the scenario its admin, its address and the
/// certificate authority its TLS listener's certificate chains to.
async fn start_vault(world: &mut ScenarioWorld) {
    if provisioning(world).vault.is_some() {
        return;
    }
    let test_id = world.test_id.clone();
    world
        .dependencies
        .start_vault(&test_id)
        .await
        .assured("the scenario Vault starts");
    let endpoints = world.dependencies.endpoints();
    let fixture = VaultFixture {
        admin: VaultAdmin::new(endpoints).assured("the scenario Vault's admin address is known"),
        address: endpoints
            .get(VAULT_ADDR)
            .assured("the scenario Vault's address is known")
            .to_owned(),
        ca_file: endpoints
            .tls_ca_path()
            .assured("the scenario certificate authority is generated")
            .to_path_buf(),
        providers: BTreeMap::new(),
        tokens: Vec::new(),
    };
    provisioning(world).vault = Some(fixture);
}

#[given(expr = "a(n) {word} wrapping key {string} in provider {string}")]
async fn given_wrapping_key(
    world: &mut ScenarioWorld,
    kind: String,
    key: String,
    provider: String,
) {
    declare_key(world, &kind, KeyName { provider, key }, 32).await;
}

#[given(expr = "a(n) {word} wrapping key {string} in provider {string} holding {int} bytes")]
async fn given_wrapping_key_of_length(
    world: &mut ScenarioWorld,
    kind: String,
    key: String,
    provider: String,
    length: usize,
) {
    declare_key(world, &kind, KeyName { provider, key }, length).await;
}

#[given(expr = "an aws_kms wrapping key {string} in provider {string} that alias {string} names")]
async fn given_aliased_key(
    world: &mut ScenarioWorld,
    key: String,
    provider: String,
    alias: String,
) {
    let test_id = {
        initialize_scenario_identity(world);
        world.test_id.clone()
    };
    let aws = aws_kms(world).await;
    let arn = aws.create_key().await;
    let alias_name = format!("alias/nervix-{test_id}-{alias}");
    aws.setup
        .create_alias()
        .alias_name(&alias_name)
        .target_key_id(&arn)
        .send()
        .await
        .unwrap_or_else(|error| panic!("the emulator creates {alias_name}: {error:?}"));
    aws.aliases.insert(alias, alias_name.clone());
    provisioning(world).declare_aws_key(KeyName { provider, key }, alias_name);
}

#[when(expr = "alias {string} moves to another AWS KMS key")]
async fn when_alias_moves(world: &mut ScenarioWorld, alias: String) {
    let aws = aws_kms(world).await;
    let alias_name = aws
        .aliases
        .get(&alias)
        .verified("a preceding step created this alias")
        .clone();
    let arn = aws.create_key().await;
    aws.setup
        .update_alias()
        .alias_name(&alias_name)
        .target_key_id(&arn)
        .send()
        .await
        .unwrap_or_else(|error| panic!("the emulator moves {alias_name}: {error:?}"));
}

#[when(expr = "{word} wrapping key {string} of provider {string} is replaced by a different key")]
async fn when_wrapping_key_replaced(
    world: &mut ScenarioWorld,
    kind: String,
    key: String,
    provider: String,
) {
    let key = KeyName { provider, key };
    match kind.as_str() {
        "local" => provisioning(world).write_key(&key, 32),
        "aws_kms" => {
            let arn = aws_kms(world).await.create_key().await;
            provisioning(world).declare_aws_key(key, arn);
        }
        GOOGLE_CLOUD_KMS => {
            let resource = google_key_name(&key);
            provisioning(world)
                .google()
                .front
                .replace_key(&resource)
                .await
                .unwrap_or_else(|error| {
                    panic!("the Cloud KMS key {resource} is replaced: {error}")
                });
        }
        "azure_key_vault" => provisioning(world).declare_azure_key(key).await,
        "vault" => {
            let vault = provisioning(world).vault();
            let mount = vault.provider(&key.provider).mount.clone();
            vault
                .admin
                .replace_key(&mount, &key.key)
                .await
                .assured("the scenario Vault replaces the key with another of the same name");
        }
        _ => panic!("no scenario fixture replaces a {kind} wrapping key"),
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

#[given(expr = "vault key {string} is in provider {string} but not granted to its token")]
async fn given_vault_key_not_granted(world: &mut ScenarioWorld, key: String, provider: String) {
    start_vault(world).await;
    provisioning(world)
        .declare_vault_key(KeyName { provider, key }, false)
        .await;
}

#[given(
    expr = "the token of vault provider {string} is granted key {string}, which Vault does not \
            hold"
)]
async fn given_vault_key_granted_but_absent(
    world: &mut ScenarioWorld,
    provider: String,
    key: String,
) {
    provisioning(world)
        .grant_vault_key(&KeyName { provider, key })
        .await;
}

#[when(
    expr = "Vault Agent replaces the token of vault provider {string} and the old token is revoked"
)]
async fn when_vault_agent_replaces_token(world: &mut ScenarioWorld, provider: String) {
    let fixture = provisioning(world);
    let vault = fixture.vault();
    let declared = vault.provider(&provider);
    let (policy, old) = (declared.policy.clone(), declared.token.clone());
    let token = vault
        .admin
        .create_token(&policy)
        .await
        .assured("the scenario Vault issues the next token");
    vault.tokens.push(token.clone());
    vault
        .providers
        .get_mut(&provider)
        .verified("checked just above")
        .token = token.clone();
    fixture.write_token(&provider, &token);
    fixture
        .vault()
        .admin
        .revoke_token(&old)
        .await
        .assured("the scenario Vault revokes the previous token");
}

#[when(expr = "the token of vault provider {string} is revoked")]
async fn when_vault_token_revoked(world: &mut ScenarioWorld, provider: String) {
    let vault = provisioning(world).vault();
    let token = vault.provider(&provider).token.clone();
    vault
        .admin
        .revoke_token(&token)
        .await
        .assured("the scenario Vault revokes the token");
}

#[when(expr = "Vault rotates key {string} of provider {string}")]
async fn when_vault_rotates(world: &mut ScenarioWorld, key: String, provider: String) {
    let vault = provisioning(world).vault();
    let mount = vault.provider(&provider).mount.clone();
    vault
        .admin
        .rotate_key(&mount, &key)
        .await
        .assured("the scenario Vault rotates the key");
}

#[when(
    expr = "Vault opens with key {string} of provider {string} only what version {int} or later \
            wrapped"
)]
async fn when_vault_minimum_version(
    world: &mut ScenarioWorld,
    key: String,
    provider: String,
    version: u64,
) {
    let vault = provisioning(world).vault();
    let mount = vault.provider(&provider).mount.clone();
    vault
        .admin
        .set_min_decryption_version(&mount, &key, version)
        .await
        .assured("the scenario Vault sets the key's minimum decryption version");
}

#[then(expr = "Vault holds no key {string} in the mount of provider {string}")]
async fn then_vault_key_absent(world: &mut ScenarioWorld, key: String, provider: String) {
    let vault = provisioning(world).vault();
    let mount = vault.provider(&provider).mount.clone();
    assert!(
        !vault
            .admin
            .key_exists(&mount, &key)
            .await
            .assured("the scenario Vault answers"),
        "Vault holds a key {key:?} that the scenario never created"
    );
}

#[given(expr = "vault provider {string} is declared at an address where nothing answers")]
async fn given_vault_address_unanswered(world: &mut ScenarioWorld, provider: String) {
    let (listener, port) = loopback_listener().await;
    drop(listener);
    let fixture = provisioning(world);
    fixture.providers[&provider]["address"] =
        serde_json::json!(format!("https://127.0.0.1:{port}"));
    fixture.write_providers();
}

#[given(expr = "vault provider {string} trusts only another certificate authority")]
fn given_vault_other_authority(world: &mut ScenarioWorld, provider: String) {
    let key = rcgen::KeyPair::generate().assured("the key generator has entropy");
    let mut authority =
        rcgen::CertificateParams::new(Vec::new()).assured("a certificate without names");
    authority.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    let pem = authority
        .self_signed(&key)
        .assured("an authority signs its own certificate")
        .pem();
    let fixture = provisioning(world);
    let file = fixture.path("other-ca.pem");
    std::fs::write(&file, pem).assured("the scenario's directory is writable");
    fixture.providers[&provider]["ca_file"] = serde_json::json!(file);
    fixture.write_providers();
}

/// Two Transit keys of one Vault provider, as the conformance suite takes them.
struct VaultKeys {
    provider: Name,
    primary: Name,
    other: Name,
    declaration: VaultDeclaration,
    outward: Outward,
}

impl VaultKeys {
    async fn key(&self, key: &Name) -> VaultAuthority {
        VaultAuthority::prepare(
            self.provider.clone(),
            key.clone(),
            &self.declaration,
            &self.outward,
        )
        .await
        .unwrap_or_else(|report| panic!("the Vault key is usable: {report:?}"))
    }
}

impl conformance::Fixture for VaultKeys {
    type Authority = VaultAuthority;

    async fn authority(&self) -> VaultAuthority {
        self.key(&self.primary).await
    }

    async fn other_authority(&self) -> VaultAuthority {
        self.key(&self.other).await
    }
}

#[then(
    expr = "vault keys {string} and {string} of provider {string} pass the wrapping-authority \
            conformance suite"
)]
async fn then_vault_conforms(
    world: &mut ScenarioWorld,
    primary: String,
    other: String,
    provider: String,
) {
    let fixture = provisioning(world);
    let configuration =
        std::fs::read(fixture.path("providers.json")).assured("the fixture wrote it");
    let configuration = ProvidersConfig::parse(&configuration, &LIMITS)
        .unwrap_or_else(|report| panic!("the configuration is valid: {report:?}"));
    let declared = configuration
        .providers()
        .get(&name(&provider))
        .verified("the scenario declared the provider");
    let ProviderDeclaration::Vault(declaration) = declared else {
        panic!("provider {provider:?} is not a Vault provider: {declared:?}");
    };
    let keys = VaultKeys {
        provider: name(&provider),
        primary: name(&primary),
        other: name(&other),
        declaration: declaration.clone(),
        outward: outward(),
    };
    if let Err(report) = conformance::run(&keys).await {
        panic!("the Vault authority does not conform: {report:?}");
    }
}

#[then(expr = "wrapped document {string} holds the whole Vault ciphertext of key version {int}")]
fn then_vault_ciphertext_version(world: &mut ScenarioWorld, file: String, version: u64) {
    let path = provisioning(world).path(&file);
    let document = WrappedMetadata::parse(&std::fs::read(path).assured("the CLI wrote it"))
        .unwrap_or_else(|report| panic!("{file} is a wrapped document: {report:?}"));
    let text = std::str::from_utf8(document.wrapped().as_bytes()).unwrap_or_else(|error| {
        panic!("{file} holds a Transit ciphertext, which is text: {error}")
    });
    let prefix = format!("vault:v{version}:");
    let Some(body) = text.strip_prefix(&prefix) else {
        panic!("{file} holds {text:?}, not a ciphertext of key version {version}");
    };
    let sealed = base64::engine::general_purpose::STANDARD
        .decode(body)
        .unwrap_or_else(|error| panic!("{file}'s ciphertext body is base64: {error}"));
    assert_eq!(
        sealed.len(),
        12 + 32 + 16,
        "the document keeps the nonce, the sealed 32 bytes and the tag Vault wrote"
    );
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

/// Disable the AWS KMS key `key` names now.
async fn disable_aws_key(world: &mut ScenarioWorld, key: &KeyName) {
    let aws = aws_kms(world).await;
    let key_id = aws.key_id(key).to_owned();
    let arn = aws.arn_of(&key_id).await;
    aws.setup
        .disable_key()
        .key_id(&arn)
        .send()
        .await
        .unwrap_or_else(|error| panic!("the emulator disables {arn}: {error:?}"));
}

#[given(expr = "{word} wrapping key {string} of provider {string} may not be used")]
async fn given_wrapping_key_unusable(
    world: &mut ScenarioWorld,
    kind: String,
    key: String,
    provider: String,
) {
    match kind.as_str() {
        "local" => given_wrapping_key_unreadable(world, kind, key, provider),
        "aws_kms" => disable_aws_key(world, &KeyName { provider, key }).await,
        GOOGLE_CLOUD_KMS => {
            // The scenario's token may then use no key at all, this one included.
            let google = provisioning(world).google();
            google.front.grant(&google.token, Some(&[]), None);
        }
        "vault" => {
            provisioning(world)
                .withhold_vault_key(&KeyName { provider, key })
                .await;
        }
        _ => panic!("no scenario fixture withholds a {kind} wrapping key"),
    }
}

#[when(expr = "aws_kms wrapping key {string} of provider {string} is disabled")]
async fn when_aws_key_disabled(world: &mut ScenarioWorld, key: String, provider: String) {
    disable_aws_key(world, &KeyName { provider, key }).await;
}

#[given(expr = "the key policy of aws_kms key {string} of provider {string} denies describing it")]
async fn given_key_policy_denies(world: &mut ScenarioWorld, key: String, provider: String) {
    let aws = aws_kms(world).await;
    let key_id = aws.key_id(&KeyName { provider, key }).to_owned();
    let arn = aws.arn_of(&key_id).await;
    let policy = serde_json::json!({
        "Version": "2012-10-17",
        "Statement": [{
            "Sid": "nervix-scenario-denies-describing",
            "Effect": "Deny",
            "Principal": {"AWS": "*"},
            "Action": "kms:DescribeKey",
            "Resource": "*",
        }],
    });
    aws.setup
        .put_key_policy()
        .key_id(&arn)
        .policy_name("default")
        .policy(policy.to_string())
        .send()
        .await
        .unwrap_or_else(|error| panic!("the emulator takes the key policy of {arn}: {error:?}"));
}

#[given(expr = "provider {string} declares {string} as {string}")]
fn given_provider_member(
    world: &mut ScenarioWorld,
    provider: String,
    member: String,
    value: String,
) {
    let fixture = provisioning(world);
    let declaration = fixture
        .providers
        .get_mut(&provider)
        .verified("a preceding step declared this provider");
    declaration[&member] = serde_json::json!(value);
    fixture.write_providers();
}

#[given(expr = "provider {string} declares account {string}")]
fn given_provider_account(world: &mut ScenarioWorld, provider: String, account: String) {
    given_provider_member(world, provider, "account".to_owned(), account);
}

#[given(expr = "provider {string} declares region {string}")]
fn given_provider_region(world: &mut ScenarioWorld, provider: String, region: String) {
    given_provider_member(world, provider, "region".to_owned(), region);
}

/// A loopback listener on a port the system chose, and that port.
async fn loopback_listener() -> (nervix_primitives::net::TcpListener, u16) {
    let listener = nervix_primitives::net::TcpListener::bind("127.0.0.1:0")
        .await
        .assured("an ephemeral loopback port binds");
    let port = listener
        .local_addr()
        .assured("a bound listener has an address")
        .port();
    (listener, port)
}

#[given(expr = "provider {string} declares an endpoint nothing listens on")]
async fn given_unreachable_endpoint(world: &mut ScenarioWorld, provider: String) {
    let (listener, port) = loopback_listener().await;
    drop(listener);
    given_provider_member(
        world,
        provider,
        "endpoint".to_owned(),
        format!("https://127.0.0.1:{port}"),
    );
}

/// The provider's endpoint takes every connection and never answers on it: the listener never
/// accepts, so the system completes each connection and the TLS handshake waits for an answer that
/// never comes, until the provider's timeout ends the request.
#[given(
    expr = "provider {string} declares an endpoint that never answers and a timeout of {int} \
            milliseconds"
)]
async fn given_silent_endpoint(world: &mut ScenarioWorld, provider: String, timeout_ms: u64) {
    let (listener, port) = loopback_listener().await;
    let fixture = provisioning(world);
    fixture.silent.push(listener);
    let declaration = fixture
        .providers
        .get_mut(&provider)
        .verified("a preceding step declared this provider");
    declaration["endpoint"] = serde_json::json!(format!("https://127.0.0.1:{port}"));
    declaration["timeout_ms"] = serde_json::json!(timeout_ms);
    fixture.write_providers();
}

#[given(
    expr = "the CLI's AWS credentials are temporary credentials of profile {string}, which \
            provider {string} names"
)]
async fn given_profile_credentials(world: &mut ScenarioWorld, profile: String, provider: String) {
    let aws = aws_kms(world).await;
    let credentials = TemporaryCredentials::fresh();
    std::fs::write(
        aws.credentials_file(),
        format!(
            "[{profile}]\naws_access_key_id = {}\naws_secret_access_key = {}\naws_session_token = \
             {}\n",
            credentials.access_key_id, credentials.secret_access_key, credentials.session_token
        ),
    )
    .assured("the scenario's AWS directory is writable");
    aws.identity = AwsIdentity::Profile {
        name: profile.clone(),
        credentials,
    };
    given_provider_member(world, provider, "profile".to_owned(), profile);
}

#[given(expr = "the CLI's AWS credentials come from a web identity token for role {string}")]
async fn given_web_identity(world: &mut ScenarioWorld, role_arn: String) {
    let aws = aws_kms(world).await;
    let token: [u8; 24] = nervix_crypto::random::bytes();
    let token = format!("eyJ.nervix-scenario.{}", faster_hex::hex_string(&token));
    std::fs::write(aws.token_file(), &token).assured("the scenario's AWS directory is writable");
    aws.identity = AwsIdentity::WebIdentity { role_arn, token };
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
    let mut document = document_json(&path);
    document["scope"] = serde_json::json!(scope);
    write_document_json(&path, &document);
}

#[when(
    expr = "wrapped document {string} is changed to record the key ARN of key {string} of \
            provider {string}"
)]
async fn when_document_records_another_arn(
    world: &mut ScenarioWorld,
    file: String,
    key: String,
    provider: String,
) {
    let aws = aws_kms(world).await;
    let key_id = aws.key_id(&KeyName { provider, key }).to_owned();
    let arn = aws.arn_of(&key_id).await;
    let path = provisioning(world).path(&file);
    let mut document = document_json(&path);
    document["authority"]["key_arn"] = serde_json::json!(arn);
    write_document_json(&path, &document);
}

#[when(expr = "the wrapped secret of wrapped document {string} is altered")]
fn when_wrapped_secret_altered(world: &mut ScenarioWorld, file: String) {
    let path = provisioning(world).path(&file);
    let mut document = document_json(&path);
    let wrapped = document["wrapped"]
        .as_str()
        .verified("a wrapped document holds its wrapped secret as text");
    let mut bytes = base64::engine::general_purpose::STANDARD
        .decode(wrapped)
        .assured("a wrapped secret is standard base64");
    let middle = bytes.len() / 2;
    let byte = bytes
        .get_mut(middle)
        .verified("a wrapped secret holds at least one byte");
    *byte ^= 0x01;
    document["wrapped"] = serde_json::json!(base64_text(&bytes));
    write_document_json(&path, &document);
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

#[then(expr = "wrapped document {string} records the key ARN alias {string} names")]
async fn then_document_records_alias_target(
    world: &mut ScenarioWorld,
    file: String,
    alias: String,
) {
    let aws = aws_kms(world).await;
    let alias_name = aws
        .aliases
        .get(&alias)
        .verified("a preceding step created this alias")
        .clone();
    let arn = aws.arn_of(&alias_name).await;
    let document = document_json(&provisioning(world).path(&file));
    assert_eq!(document["authority"]["key_arn"], arn, "{file}");
}

#[then(expr = "wrapped documents {string} and {string} record different key ARNs")]
fn then_different_arns(world: &mut ScenarioWorld, left: String, right: String) {
    let fixture = provisioning(world);
    let left_document = document_json(&fixture.path(&left));
    let right_document = document_json(&fixture.path(&right));
    assert!(left_document["authority"]["key_arn"].is_string());
    assert_ne!(
        left_document["authority"]["key_arn"],
        right_document["authority"]["key_arn"]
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
    fixture.assert_absent(&forms, "a secret");
    if let Some(vault) = &fixture.vault {
        let tokens: Vec<Vec<u8>> = vault
            .tokens
            .iter()
            .map(|token| token.clone().into_bytes())
            .collect();
        fixture.assert_absent(&tokens, "a Vault token");
    }
    if fixture.azure.is_some() {
        for (place, bytes) in &fixture.places() {
            assert!(
                !azure_key_vault::contains_credential(bytes),
                "an Azure identity credential appears in {place}",
            );
        }
    }
}

#[then("no AWS credential appears in the CLI's output or in a wrapped document")]
fn then_no_credential_appears(world: &mut ScenarioWorld) {
    let fixture = provisioning(world);
    let aws = fixture
        .aws
        .as_ref()
        .verified("an AWS KMS step created the AWS side");
    let credentials = match &aws.identity {
        AwsIdentity::Environment(credentials) | AwsIdentity::Profile { credentials, .. } => {
            credentials.clone()
        }
        AwsIdentity::WebIdentity { .. } => {
            panic!("this step checks credentials the fixture issued itself")
        }
    };
    let forms = vec![
        credentials.secret_access_key.into_bytes(),
        credentials.session_token.into_bytes(),
    ];
    fixture.assert_absent(&forms, "an AWS credential");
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

/// The AWS KMS requests the emulator recorded for the key `key` declares: those whose body names
/// the declared key ID or the key's current ARN.
async fn kms_requests_for(world: &mut ScenarioWorld, key: &KeyName) -> Vec<serde_json::Value> {
    let aws = aws_kms(world).await;
    let key_id = aws.key_id(key).to_owned();
    let arn = aws.arn_of(&key_id).await;
    let requests: Vec<serde_json::Value> = aws
        .recorded_requests()
        .await
        .into_iter()
        .filter(|request| {
            recorded_header(request, "X-Amz-Target")
                .is_some_and(|target| target.starts_with("TrentService."))
        })
        .filter(|request| {
            let body = recorded_body(request);
            body.contains(&key_id) || body.contains(&arn)
        })
        .filter(|request| !signed_by_the_fixture(request))
        .collect();
    assert!(
        !requests.is_empty(),
        "the CLI made AWS KMS requests for key {key_id}"
    );
    requests
}

/// Whether the fixture's own emulator client signed `request`.
fn signed_by_the_fixture(request: &serde_json::Value) -> bool {
    let Some(authorization) = recorded_header(request, "Authorization") else {
        return false;
    };
    let (access_key_id, _) = signature_scope(authorization, "kms");
    access_key_id == SETUP_ACCESS_KEY_ID
}

/// Assert that every request was signed for `region` with temporary credentials, and return the
/// access key and session token each was signed with.
fn assert_signed(requests: &[serde_json::Value], region: &str) -> Vec<(String, String)> {
    let mut signers = Vec::new();
    for request in requests {
        let authorization = recorded_header(request, "Authorization")
            .unwrap_or_else(|| panic!("a signed request: {request}"));
        let (access_key_id, signed_region) = signature_scope(authorization, "kms");
        assert_eq!(signed_region, region, "{request}");
        let token = recorded_header(request, "X-Amz-Security-Token")
            .unwrap_or_else(|| panic!("a request signed with temporary credentials: {request}"));
        signers.push((access_key_id, token.to_owned()));
    }
    signers
}

#[then(
    expr = "every AWS KMS request the CLI made for key {string} of provider {string} was signed \
            for region {string} with its environment's temporary credentials"
)]
async fn then_signed_with_environment(
    world: &mut ScenarioWorld,
    key: String,
    provider: String,
    region: String,
) {
    let requests = kms_requests_for(world, &KeyName { provider, key }).await;
    let fixture = provisioning(world);
    let aws = fixture.aws.as_ref().verified("created by the step above");
    let AwsIdentity::Environment(credentials) = &aws.identity else {
        panic!("the CLI's credentials are its environment's in this scenario");
    };
    for (access_key_id, token) in assert_signed(&requests, &region) {
        assert_eq!(access_key_id, credentials.access_key_id);
        assert_eq!(token, credentials.session_token);
    }
}

#[then(
    expr = "every AWS KMS request the CLI made for key {string} of provider {string} was signed \
            for region {string} with profile {string}'s temporary credentials"
)]
async fn then_signed_with_profile(
    world: &mut ScenarioWorld,
    key: String,
    provider: String,
    region: String,
    profile: String,
) {
    let requests = kms_requests_for(world, &KeyName { provider, key }).await;
    let fixture = provisioning(world);
    let aws = fixture.aws.as_ref().verified("created by the step above");
    let AwsIdentity::Profile { name, credentials } = &aws.identity else {
        panic!("the CLI's credentials are a profile's in this scenario");
    };
    assert_eq!(name, &profile);
    for (access_key_id, token) in assert_signed(&requests, &region) {
        assert_eq!(access_key_id, credentials.access_key_id);
        assert_eq!(token, credentials.session_token);
    }
}

#[then(
    expr = "every AWS KMS request the CLI made for key {string} of provider {string} was signed \
            for region {string} with the temporary credentials AWS STS issued"
)]
async fn then_signed_with_issued_credentials(
    world: &mut ScenarioWorld,
    key: String,
    provider: String,
    region: String,
) {
    let requests = kms_requests_for(world, &KeyName { provider, key }).await;
    for (access_key_id, _token) in assert_signed(&requests, &region) {
        assert!(
            access_key_id.starts_with("ASIA"),
            "AWS STS issues temporary access keys: {access_key_id}"
        );
    }
}

#[then(expr = "the CLI asked AWS STS for role {string} with its web identity token")]
async fn then_asked_sts(world: &mut ScenarioWorld, role_arn: String) {
    let aws = aws_kms(world).await;
    let AwsIdentity::WebIdentity { token, .. } = aws.identity.clone() else {
        panic!("the CLI's credentials come from a web identity in this scenario");
    };
    let asked = aws.recorded_requests().await.into_iter().any(|request| {
        let body = recorded_body(&request);
        let pairs: BTreeMap<String, String> = url::form_urlencoded::parse(body.as_bytes())
            .into_owned()
            .collect();
        pairs.get("Action").map(String::as_str) == Some("AssumeRoleWithWebIdentity")
            && pairs.get("RoleArn") == Some(&role_arn)
            && pairs.get("WebIdentityToken") == Some(&token)
    });
    assert!(
        asked,
        "AWS STS was asked for {role_arn} with the scenario's token"
    );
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
